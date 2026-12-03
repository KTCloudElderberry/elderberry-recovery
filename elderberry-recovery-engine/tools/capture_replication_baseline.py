"""Capture read-only pre-outage replication evidence."""

import json
import os
import sys
import tempfile

from datetime import datetime, timezone
from pathlib import Path

from app.services.postgres_verifier import (
    observe_live_replication,
    wal_lsn_to_integer,
)


def main():

    if os.environ.get(
        "ELDERBERRY_AUTO_RECOVERY_ENABLED"
    ) != "false":
        raise RuntimeError(
            "Automatic recovery must be disabled"
        )

    root = (
        Path.home()
        / "elderberry-recovery-integration"
    ).resolve(strict=True)

    if Path.cwd().resolve() != root:
        raise RuntimeError("Unexpected project directory")

    started = datetime.now(timezone.utc)

    primary = observe_live_replication("aws")
    standby = observe_live_replication("onprem")

    finished = datetime.now(timezone.utc)

    if not 0 <= (
        finished - started
    ).total_seconds() <= 30:
        raise RuntimeError("Observation expired")

    if primary["in_recovery"] is not False:
        raise RuntimeError("AWS primary role unconfirmed")

    if standby["in_recovery"] is not True:
        raise RuntimeError("Onprem standby role unconfirmed")

    if standby["receiver_status"] != "streaming":
        raise RuntimeError("Standby is not streaming")

    if (
        not primary.get("system_identifier")
        or primary["system_identifier"]
        != standby.get("system_identifier")
    ):
        raise RuntimeError("System identity mismatch")

    if (
        not primary.get("current_wal_timeline")
        or primary["current_wal_timeline"]
        != standby.get("receiver_timeline")
    ):
        raise RuntimeError("Timeline mismatch")

    replica = primary.get("cross_site_replica")

    if (
        not isinstance(replica, dict)
        or replica.get("application_name")
        != "example-db-onprem"
        or replica.get("state") != "streaming"
    ):
        raise RuntimeError("Replica identity unconfirmed")

    current = wal_lsn_to_integer(
        primary["primary_lsn"]
    )

    received = wal_lsn_to_integer(
        standby["receive_lsn"]
    )

    replayed = wal_lsn_to_integer(
        standby["replay_lsn"]
    )

    if replayed > received:
        raise RuntimeError("Standby WAL state inconsistent")

    payload = {
        "schema_version": 1,
        "started_at": started.isoformat(),
        "captured_at": finished.isoformat(),
        "primary": primary,
        "standby": standby,
        "observed_primary_replay_gap_bytes": (
            current - replayed
        ),
        "standby_replay_gap_bytes": (
            received - replayed
        ),
        "promotion_authorized": False,
        "replication_authorized": False,
    }

    directory = root / "runtime" / "replication-evidence"

    directory.mkdir(mode=0o700, exist_ok=True)

    if directory.is_symlink():
        raise RuntimeError("Invalid evidence directory")

    if (
        directory.stat().st_uid != os.geteuid()
        or directory.stat().st_mode & 0o077
    ):
        raise RuntimeError("Unsafe evidence directory")

    fd, temporary = tempfile.mkstemp(
        prefix=".baseline-",
        dir=directory,
    )

    destination = directory / (
        "baseline-"
        + finished.strftime("%Y%m%dT%H%M%S%fZ")
        + ".json"
    )

    try:
        with os.fdopen(fd, "w") as stream:
            json.dump(
                payload,
                stream,
                sort_keys=True,
                allow_nan=False,
            )
            stream.flush()
            os.fsync(stream.fileno())

        os.replace(temporary, destination)

        directory_fd = os.open(
            directory,
            os.O_RDONLY | os.O_DIRECTORY,
        )

        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)

    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)

    print("PASS: Replication evidence captured")
    print("Evidence:", destination)
    print("Promotion authorized: NO")


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        print(
            "BLOCKED:",
            type(error).__name__,
            file=sys.stderr,
        )
        sys.exit(1)
