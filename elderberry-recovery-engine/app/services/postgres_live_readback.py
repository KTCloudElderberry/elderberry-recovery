"""Independent read-only PostgreSQL verification.

No write, retry or stage advancement authority.
"""

import os

from datetime import datetime, timezone
from time import monotonic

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

from app.services.postgres_write_transaction import (
    validate_probe_request,
    prepare_readback,
    validate_probe_rows,
)


SQL_IDENTITY = """
SELECT
    current_database(),
    pg_is_in_recovery(),
    current_setting('transaction_read_only'),
    inet_server_addr()::text,
    inet_server_port(),
    current_user,
    (
        SELECT system_identifier::text
        FROM pg_control_system()
    )
"""


def _validate_primary_request(*, request, primary):
    if (
        primary["cluster_uid"] != request.cluster_uid
        or primary["primary_instance"]
            != request.primary_instance
    ):
        raise PermissionError(
            "Primary request identity mismatch"
        )


def _observe_readback(
    *,
    request,
    expected_system_identifier,
    expected_user,
    observe_primary,
    connect_monitor,
):
    started = monotonic()

    request = validate_probe_request(request)

    if (
        type(expected_system_identifier) is not str
        or not expected_system_identifier.isascii()
        or not expected_system_identifier.isdecimal()
        or int(expected_system_identifier) <= 0
    ):
        raise PermissionError(
            "Trusted PostgreSQL system identifier required"
        )

    if type(expected_user) is not str or not expected_user:
        raise PermissionError(
            "Trusted monitor identity required"
        )

    before = observe_primary()

    _validate_primary_request(
        request=request,
        primary=before,
    )

    connection = connect_monitor()

    try:
        connection.execute(
            "SET TRANSACTION READ ONLY"
        )

        with connection.cursor() as cursor:
            cursor.execute(SQL_IDENTITY)

            first_identity = cursor.fetchone()

            validate_sql_identity(
                primary=before,
                row=first_identity,
                expected_user=expected_user,
                expected_system_identifier=(
                    expected_system_identifier
                ),
                read_only=True,
            )

            statement, parameters = prepare_readback(
                request=request,
            )

            cursor.execute(
                statement,
                parameters,
            )

            observed_rows = cursor.fetchall()

            validate_probe_rows(
                request=request,
                rows=observed_rows,
            )

            cursor.execute(SQL_IDENTITY)

            second_identity = cursor.fetchone()

            if first_identity != second_identity:
                raise PermissionError(
                    "SQL server identity changed"
                )

            after = observe_primary()

            assert_identity_stable(
                before=before,
                after=after,
            )

            _validate_primary_request(
                request=request,
                primary=after,
            )

            validate_sql_identity(
                primary=after,
                row=second_identity,
                expected_user=expected_user,
                expected_system_identifier=(
                    expected_system_identifier
                ),
                read_only=True,
            )

            validate_probe_request(request)

            if monotonic() - started > 30:
                raise TimeoutError(
                    "Readback observation expired"
                )

            return {
                "event_id": request.event_id,
                "incident_id": request.incident_id,
                "operation_id": request.operation_id,
                "promotion_operation_id":
                    request.promotion_operation_id,
                "fencing_operation_id":
                    request.fencing_operation_id,
                "cluster_uid": request.cluster_uid,
                "primary_instance":
                    request.primary_instance,
                "database_target_id":
                    request.database_target_id,
                "system_identifier":
                    expected_system_identifier,
                "checked_at":
                    datetime.now(timezone.utc).isoformat(),
                "primary_role_confirmed": True,
                "read_only_transaction_confirmed": True,
                "probe_record_confirmed": True,
                "observed_operation_id": observed_rows[0][0],
                "observed_probe_token": observed_rows[0][1],
                "server_identity_confirmed": True,
                "journal_verified": False,
                "write_authorized": False,
                "next_stage_authorized": False,
                "retry_authorized": False,
                "lock_release_authorized": False,
            }

    finally:
        try:
            connection.rollback()
        finally:
            connection.close()


def observe_live_write_readback(
    *,
    request,
    expected_system_identifier,
):
    monitor = os.environ.get(
        "ELDERBERRY_POSTGRES_MONITOR_USER"
    )

    writer = os.environ.get(
        "ELDERBERRY_POSTGRES_WRITER_USER"
    )

    if not monitor or not writer or monitor == writer:
        raise PermissionError(
            "Independent monitor and writer identities required"
        )

    return _observe_readback(
        request=request,
        expected_system_identifier=(
            expected_system_identifier
        ),
        expected_user=monitor,
        observe_primary=observe_live_primary_identity,
        connect_monitor=lambda: connect_live_postgres(
            "onprem"
        ),
    )
