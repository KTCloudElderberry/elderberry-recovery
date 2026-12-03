"""Read-only observation of the configured recovery probe target."""

from datetime import datetime, timezone
from time import monotonic

from app.models.postgres_write_verification import (
    PostgresWriteRequest,
)

from app.services.postgres_live_writer import (
    connect_writer,
)

from app.services.postgres_live_identity import (
    observe_live_primary_identity,
)

from app.services.postgres_primary_identity import (
    validate_sql_identity,
    assert_identity_stable,
)

from app.services.postgres_live_readback import (
    SQL_IDENTITY,
)


PROBE_TARGET_SQL = """
SELECT
    c.relkind::text,
    has_schema_privilege(current_user, n.oid, 'USAGE'),
    has_table_privilege(current_user, c.oid, 'SELECT'),
    has_table_privilege(current_user, c.oid, 'INSERT'),
    c.relrowsecurity,
    c.relforcerowsecurity
FROM pg_catalog.pg_class AS c
JOIN pg_catalog.pg_namespace AS n
    ON n.oid = c.relnamespace
WHERE n.nspname = %s
  AND c.relname = %s
"""


def observe_live_probe_target(
    *,
    request,
    expected_system_identifier,
):
    import os

    started = datetime.now(timezone.utc)
    started_clock = monotonic()

    if type(request) is not PostgresWriteRequest:
        raise PermissionError("Invalid probe request")

    request = PostgresWriteRequest.model_validate(
        request.model_dump()
    )

    if (
        request.database_name != "coupon"
        or request.probe_schema != "recovery_check"
        or request.probe_table != "write_probe"
    ):
        raise PermissionError("Unexpected probe target")

    if (
        type(expected_system_identifier) is not str
        or not expected_system_identifier.isascii()
        or not expected_system_identifier.isdecimal()
        or int(expected_system_identifier) <= 0
    ):
        raise PermissionError("Invalid trusted system identifier")

    writer = os.environ.get(
        "ELDERBERRY_POSTGRES_WRITER_USER"
    )

    monitor = os.environ.get(
        "ELDERBERRY_POSTGRES_MONITOR_USER"
    )

    if not writer or not monitor or writer == monitor:
        raise PermissionError("Separate credentials required")

    primary = observe_live_primary_identity()

    if (
        primary["cluster_uid"] != request.cluster_uid
        or primary["primary_instance"] != request.primary_instance
    ):
        raise PermissionError("Probe primary mismatch")

    connection = connect_writer(read_only=True)

    try:
        with connection.cursor() as cursor:
            cursor.execute("SET TRANSACTION READ ONLY")

            cursor.execute(SQL_IDENTITY)
            identity = cursor.fetchone()

            validate_sql_identity(
                primary=primary,
                row=identity,
                expected_user=writer,
                expected_system_identifier=(
                    expected_system_identifier
                ),
                read_only=True,
            )

            cursor.execute(
                PROBE_TARGET_SQL,
                (
                    request.probe_schema,
                    request.probe_table,
                ),
            )

            rows = cursor.fetchall()

            if (
                type(rows) is not list
                or len(rows) != 1
                or type(rows[0]) is not tuple
                or len(rows[0]) != 6
            ):
                raise PermissionError("Probe target unavailable")

            row = rows[0]

            if (
                row[0] != "r"
                or row[1] is not True
                or row[2] is not True
                or row[3] is not True
                or row[4] is not False
                or row[5] is not False
            ):
                raise PermissionError(
                    "Probe target privileges or policy rejected"
                )

            after = observe_live_primary_identity()

            assert_identity_stable(
                before=primary,
                after=after,
            )

            cursor.execute(SQL_IDENTITY)
            final_identity = cursor.fetchone()

            if final_identity != identity:
                raise PermissionError("SQL identity changed")

            validate_sql_identity(
                primary=after,
                row=final_identity,
                expected_user=writer,
                expected_system_identifier=(
                    expected_system_identifier
                ),
                read_only=True,
            )

        checked_at = datetime.now(timezone.utc)

        if (
            not 0 <= (
                checked_at - started
            ).total_seconds() <= 30
            or not 0 <= monotonic() - started_clock <= 30
        ):
            raise TimeoutError("Probe observation expired")

        return {
            "event_id": request.event_id,
            "incident_id": request.incident_id,
            "operation_id": request.operation_id,
            "cluster_uid": request.cluster_uid,
            "primary_instance": request.primary_instance,
            "database_target_id": request.database_target_id,
            "system_identifier": expected_system_identifier,
            "probe_schema": request.probe_schema,
            "probe_table": request.probe_table,
            "primary_identity": primary,
            "checked_at": checked_at,
            "probe_table_exists": True,
            "schema_usage_confirmed": True,
            "select_privilege_confirmed": True,
            "insert_privilege_confirmed": True,
            "read_only_transaction_confirmed": True,
            "actual_write_verified": False,
            "write_authorized": False,
            "execution_authorized": False,
        }

    finally:
        try:
            connection.rollback()
        finally:
            connection.close()
