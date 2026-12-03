"""Post-fencing WAL assessment without mutation authority."""

from app.db.postgres_lineage_repository import (
    PostgresLineageBaseline,
)
from app.services.postgres_verifier import (
    wal_lsn_to_integer,
)


def assess_postfencing_wal(*, baseline, onprem):
    if type(baseline) is not PostgresLineageBaseline:
        return "UNKNOWN", "Invalid lineage baseline"

    if type(onprem) is not dict:
        return "UNKNOWN", "Standby observation unavailable"

    try:
        from datetime import datetime, timezone
        from app.services.postgres_lineage_validation import (
            _validate_observation,
        )

        _validate_observation(
            onprem,
            site="onprem",
            standby=True,
            now=datetime.now(timezone.utc),
        )

        if baseline.primary_wal_lsn is None:
            return "UNKNOWN", "Historical WAL baseline unavailable"

        if baseline.wal_timeline is None:
            return "UNKNOWN", "Historical timeline unavailable"

        if onprem.get("in_recovery") is not True:
            return "FAIL", "Expected standby role not confirmed"

        system_identifier = onprem.get("system_identifier")

        if not system_identifier:
            return "UNKNOWN", "Standby system identity unavailable"

        if system_identifier != baseline.system_identifier:
            return "FAIL", "PostgreSQL system identity mismatch"

        timeline = onprem.get("receiver_timeline")

        if timeline is None:
            timeline = onprem.get("checkpoint_timeline")

        if type(timeline) is not int or timeline <= 0:
            return "UNKNOWN", "Standby timeline unavailable"

        if timeline != baseline.wal_timeline:
            return "FAIL", "WAL timeline mismatch"

        primary = wal_lsn_to_integer(
            baseline.primary_wal_lsn
        )

        previous_receive = wal_lsn_to_integer(
            baseline.standby_receive_lsn
        )

        previous_replay = wal_lsn_to_integer(
            baseline.standby_replay_lsn
        )

        received = wal_lsn_to_integer(
            onprem["receive_lsn"]
        )

        replayed = wal_lsn_to_integer(
            onprem["replay_lsn"]
        )

        if not received >= replayed >= 0:
            return "FAIL", "Standby WAL positions inconsistent"

        if (
            received < previous_receive
            or replayed < previous_replay
        ):
            return "FAIL", "Standby WAL regression detected"

        if replayed < received:
            return "FAIL", "Received WAL not fully replayed"

        if replayed < primary:
            return "FAIL", "Historical primary WAL not fully replayed"

        return (
            "UNKNOWN",
            "Historical WAL baseline satisfied; "
            "freshness, fencing and recovery policy "
            "verification required",
        )

    except Exception as exc:
        return (
            "UNKNOWN",
            "WAL assessment unavailable: "
            + type(exc).__name__,
        )
