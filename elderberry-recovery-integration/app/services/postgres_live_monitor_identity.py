"""Independent read-only PostgreSQL monitor identity observation."""

import os
from datetime import datetime, timezone
from time import monotonic

from app.models.postgres_write_verification import (
    PostgresWriteRequest,
)

from app.services.postgres_verifier import (
    connect_live_postgres,
)

from app.services.postgres_live_identity import (
    observe_live_primary_identity,
)

from app.services.postgres_primary_identity import (
    validate_sql_identity,
    assert_identity_stable,
)

from app.services.postgres_live_readback import SQL_IDENTITY


def observe_live_monitor_identity(
    *,
    request,
    expected_system_identifier,
):
    started_at = datetime.now(timezone.utc)
    started_clock = monotonic()

    if type(request) is not PostgresWriteRequest:
        raise PermissionError("Invalid monitor request")

    request = PostgresWriteRequest.model_validate(
        request.model_dump()
    )

    if (
        request.database_name != "coupon"
        or request.probe_schema != "recovery_check"
        or request.probe_table != "write_probe"
    ):
        raise PermissionError("Unexpected database target")

    if (
        type(expected_system_identifier) is not str
        or not expected_system_identifier.isascii()
        or not expected_system_identifier.isdecimal()
        or int(expected_system_identifier) <= 0
    ):
        raise PermissionError("Invalid trusted system identifier")

    monitor = os.environ.get(
        "ELDERBERRY_POSTGRES_MONITOR_USER"
    )

    writer = os.environ.get(
        "ELDERBERRY_POSTGRES_WRITER_USER"
    )

    if not monitor or not writer or monitor == writer:
        raise PermissionError("Separate credentials required")

    before = observe_live_primary_identity()

    if (
        before["cluster_uid"] != request.cluster_uid
        or before["primary_instance"] != request.primary_instance
    ):
        raise PermissionError("Monitor primary mismatch")

    connection = connect_live_postgres(site="onprem")

    try:
        with connection.cursor() as cursor:
            cursor.execute("SET TRANSACTION READ ONLY")

            cursor.execute(SQL_IDENTITY)
            first = cursor.fetchone()

            validate_sql_identity(
                primary=before,
                row=first,
                expected_user=monitor,
                expected_system_identifier=(
                    expected_system_identifier
                ),
                read_only=True,
            )

            after = observe_live_primary_identity()

            assert_identity_stable(
                before=before,
                after=after,
            )

            cursor.execute(SQL_IDENTITY)
            second = cursor.fetchone()

            if second != first:
                raise PermissionError("Monitor SQL identity changed")

            validate_sql_identity(
                primary=after,
                row=second,
                expected_user=monitor,
                expected_system_identifier=(
                    expected_system_identifier
                ),
                read_only=True,
            )

        checked_at = datetime.now(timezone.utc)

        if (
            not 0 <= (
                checked_at - started_at
            ).total_seconds() <= 30
            or not 0 <= monotonic() - started_clock <= 30
        ):
            raise TimeoutError("Monitor observation expired")

        return {
            "event_id": request.event_id,
            "incident_id": request.incident_id,
            "operation_id": request.operation_id,
            "cluster_uid": request.cluster_uid,
            "primary_instance": request.primary_instance,
            "database_target_id": request.database_target_id,
            "database": request.database_name,
            "system_identifier": expected_system_identifier,
            "server_address": before["server_address"],
            "server_port": before["server_port"],
            "primary_identity": before,
            "checked_at": checked_at,
            "primary_role_confirmed": True,
            "monitor_identity_confirmed": True,
            "database_identity_confirmed": True,
            "read_only_transaction_confirmed": True,
            "write_authorized": False,
            "execution_authorized": False,
        }

    finally:
        try:
            connection.rollback()
        finally:
            connection.close()
