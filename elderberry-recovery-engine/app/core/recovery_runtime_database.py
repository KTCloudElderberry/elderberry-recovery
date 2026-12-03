"""Validate recovery execution database identity."""

import os
import sqlite3
import stat
from pathlib import Path


class RuntimeDatabaseError(RuntimeError):
    pass


def validate_runtime_database(
    *,
    connection: sqlite3.Connection,
    process_lock,
    expected_path: Path,
) -> Path:
    process_lock.assert_owned()

    if connection.in_transaction:
        raise RuntimeDatabaseError(
            "Idle connection required"
        )

    if connection.execute(
        "PRAGMA foreign_keys"
    ).fetchone()[0] != 1:
        raise RuntimeDatabaseError(
            "Foreign keys disabled"
        )

    expected = Path(expected_path)

    if not expected.is_absolute():
        raise RuntimeDatabaseError(
            "Absolute database path required"
        )

    if expected.is_symlink():
        raise RuntimeDatabaseError(
            "Database symlink prohibited"
        )

    if not expected.is_file():
        raise RuntimeDatabaseError(
            "Database file unavailable"
        )

    resolved = expected.resolve(strict=True)

    if resolved != expected:
        raise RuntimeDatabaseError(
            "Noncanonical database path prohibited"
        )

    metadata = resolved.stat()

    if not stat.S_ISREG(metadata.st_mode):
        raise RuntimeDatabaseError(
            "Regular database file required"
        )

    if metadata.st_uid != os.geteuid():
        raise RuntimeDatabaseError(
            "Database owner mismatch"
        )

    if metadata.st_mode & 0o022:
        raise RuntimeDatabaseError(
            "Unsafe database write permissions"
        )

    databases = connection.execute(
        "PRAGMA database_list"
    ).fetchall()

    main = [
        row[2]
        for row in databases
        if row[1] == "main"
    ]

    if len(main) != 1 or not main[0]:
        raise RuntimeDatabaseError(
            "Persistent database required"
        )

    if Path(main[0]).resolve(strict=True) != resolved:
        raise RuntimeDatabaseError(
            "Database identity mismatch"
        )

    if any(
        row[1] not in ("main", "temp")
        for row in databases
    ):
        raise RuntimeDatabaseError(
            "Attached database prohibited"
        )

    process_lock.assert_owned()

    return resolved


def validate_execution_database(
    *,
    connection: sqlite3.Connection,
    process_lock,
) -> Path:
    """Restrict execution to the designated runtime database."""

    databases = connection.execute(
        "PRAGMA database_list"
    ).fetchall()

    main = [
        row[2]
        for row in databases
        if row[1] == "main"
    ]

    if len(main) != 1 or not main[0]:
        raise RuntimeDatabaseError(
            "Persistent database required"
        )

    database = Path(main[0])

    integration_database = (
        Path.home()
        / "elderberry-recovery-integration"
        / "runtime"
        / "integration-recovery.db"
    )

    if database == integration_database:

        if os.environ.get(
            "ELDERBERRY_AUTO_RECOVERY_ENABLED"
        ) != "true":
            raise RuntimeDatabaseError(
                "Automatic recovery disabled"
            )

        if os.environ.get(
            "ELDERBERRY_DB_PATH"
        ) != str(integration_database):
            raise RuntimeDatabaseError(
                "Explicit runtime database required"
            )

        return validate_runtime_database(
            connection=connection,
            process_lock=process_lock,
            expected_path=integration_database,
        )

    if (
        database.parent.parent == Path("/tmp")
        and database.parent.name.startswith(
            "pytest-elderberry-"
        )
        and database.name == "recovery.sqlite3"
    ):
        return validate_runtime_database(
            connection=connection,
            process_lock=process_lock,
            expected_path=database,
        )

    raise RuntimeDatabaseError(
        "Unauthorized execution database"
    )
