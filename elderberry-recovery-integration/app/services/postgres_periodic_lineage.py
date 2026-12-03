"""Bounded, non-authorizing lineage collection."""

import shutil
import time
from pathlib import Path

from app.db.postgres_lineage_repository import (
    PostgresLineageRepository,
)
from app.services.postgres_live_lineage import (
    collect_live_lineage,
)


from app.services.postgres_verifier import (
    wal_lsn_to_integer,
)


def validate_streaming_positions(aws, onprem):
    try:
        replica = aws["cross_site_replica"]

        primary = wal_lsn_to_integer(
            aws["primary_lsn"]
        )
        sent = wal_lsn_to_integer(
            replica["sent_lsn"]
        )
        written = wal_lsn_to_integer(
            replica["write_lsn"]
        )
        flushed = wal_lsn_to_integer(
            replica["flush_lsn"]
        )
        replayed = wal_lsn_to_integer(
            replica["replay_lsn"]
        )
        received = wal_lsn_to_integer(
            onprem["receive_lsn"]
        )
        local_replay = wal_lsn_to_integer(
            onprem["replay_lsn"]
        )

        return (
            replica["application_name"]
                == "example-db-onprem"
            and primary >= sent >= written
                >= flushed >= replayed >= 0
            and received >= local_replay >= 0
            and received >= replayed
        )

    except (KeyError, TypeError, ValueError):
        return False


class PeriodicLineageCollector:

    def __init__(
        self,
        *,
        connection,
        process_lock,
        fencing_target_id,
        cluster_uid,
        database_target_id,
        interval=15,
        max_bytes=128 * 1024 * 1024,
        min_free_bytes=2 * 1024**3,
        collector=collect_live_lineage,
    ):
        if type(interval) is not int or not 15 <= interval <= 60:
            raise ValueError("INVALID_INTERVAL")

        for value in (max_bytes, min_free_bytes):
            if type(value) is not int or value <= 0:
                raise ValueError("INVALID_STORAGE_LIMIT")

        if not callable(collector):
            raise TypeError("INVALID_COLLECTOR")

        self.connection = connection
        self.lock = process_lock
        self.repository = PostgresLineageRepository(
            connection=connection,
            process_lock=process_lock,
        )
        self.target = {
            "fencing_target_id": fencing_target_id,
            "cluster_uid": cluster_uid,
            "database_target_id": database_target_id,
        }
        self.interval = interval
        self.max_bytes = max_bytes
        self.min_free_bytes = min_free_bytes
        self.collector = collector
        self.next_due = 0
        self.running = False

    def _guard(self):
        self.lock.assert_owned()
        self.repository._guard()
        self.repository._assert_schema()

    def _blocked(self):
        self._guard()

        active = self.connection.execute("""
            SELECT EXISTS (
                SELECT 1
                FROM main.recovery_events
                WHERE incident_status = 'OPEN'
            )
        """).fetchone()[0]

        locked = self.connection.execute("""
            SELECT EXISTS (
                SELECT 1
                FROM main.recovery_execution_locks
            )
        """).fetchone()[0]

        if active or locked:
            return "ACTIVE_RECOVERY"

        rows = self.connection.execute(
            "PRAGMA database_list"
        ).fetchall()

        paths = [
            Path(row[2])
            for row in rows
            if row[1] == "main" and row[2]
        ]

        if len(paths) != 1:
            raise RuntimeError("DATABASE_PATH_REQUIRED")

        path = paths[0]

        size = sum(
            candidate.stat().st_size
            for candidate in (
                path,
                Path(str(path) + "-wal"),
                Path(str(path) + "-shm"),
                Path(str(path) + "-journal"),
            )
            if candidate.exists()
        )

        # Reserve space for the next small record and
        # SQLite page/journal overhead.
        reserve = 1024 * 1024

        if size + reserve >= self.max_bytes:
            return "STORAGE_LIMIT"

        if (
            shutil.disk_usage(path.parent).free
            < self.min_free_bytes + reserve
        ):
            return "DISK_RESERVE"

        return None

    def tick(self):
        self._guard()

        if self.running:
            return "COLLECTION_BUSY"

        if time.monotonic() < self.next_due:
            return "NOT_DUE"

        self.running = True

        try:
            reason = self._blocked()

            if reason:
                return reason

            try:
                aws, onprem = self.collector()
            except Exception:
                self._guard()
                return "OBSERVATION_UNAVAILABLE"

            self._guard()

            if (
                aws.get("in_recovery") is not False
                or onprem.get("in_recovery") is not True
                or onprem.get("receiver_status") != "streaming"
                or type(aws.get("cross_site_replica")) is not dict
                or aws["cross_site_replica"].get("state")
                    != "streaming"
                or type(aws.get("current_wal_timeline")) is not int
                or aws["current_wal_timeline"]
                    != onprem.get("receiver_timeline")
            ):
                return "REPLICATION_NOT_HEALTHY"

            reason = self._blocked()

            if reason:
                return reason

            if not validate_streaming_positions(
                aws, onprem
            ):
                return "INVALID_STREAMING_POSITIONS"

            self.repository.record_pair(
                aws=aws,
                onprem=onprem,
                **self.target,
                require_idle_incident=True,
            )

            self._guard()

            return "BASELINE_RECORDED"

        finally:
            self.running = False
            self.next_due = (
                time.monotonic() + self.interval
            )
