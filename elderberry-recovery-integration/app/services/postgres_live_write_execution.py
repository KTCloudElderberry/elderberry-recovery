"""PostgreSQL writer transaction implementation.

The public live execution entry remains fail-closed
until persistent fencing and trusted identity are available.
"""

from datetime import datetime, timezone

from app.services.postgres_live_readback import (
    SQL_IDENTITY,
)

from app.services.postgres_primary_identity import (
    validate_sql_identity,
    assert_identity_stable,
)

from app.services.postgres_write_transaction import (
    validate_probe_request,
    prepare_insert,
    validate_probe_rows,
)


def execute_live_write(*, request):
    raise PermissionError(
        "POSTGRES_PERSISTENT_FENCING_REQUIRED"
    )


def _execute_writer_transaction(
    *,
    request,
    connection,
    primary,
    expected_user,
    expected_system_identifier,
    observe_primary,
    assert_interlock,
):
    try:
        request = validate_probe_request(request)

        if (
            primary["cluster_uid"] != request.cluster_uid
            or primary["primary_instance"]
                != request.primary_instance
        ):
            raise PermissionError(
                "Writer primary identity mismatch"
            )

        assert_interlock()

        connection.execute(
            "SET TRANSACTION READ WRITE"
        )

        connection.execute(
            "SET LOCAL synchronous_commit = 'on'"
        )

        with connection.cursor() as cursor:
            cursor.execute(SQL_IDENTITY)

            first_identity = cursor.fetchone()

            validate_sql_identity(
                primary=primary,
                row=first_identity,
                expected_user=expected_user,
                expected_system_identifier=(
                    expected_system_identifier
                ),
                read_only=False,
            )

            statement, parameters = prepare_insert(
                request=request,
            )

            assert_interlock()

            validate_probe_request(request)

            cursor.execute(
                statement,
                parameters,
            )

            rows = cursor.fetchall()

            validate_probe_rows(
                request=request,
                rows=rows,
            )

            cursor.execute(SQL_IDENTITY)

            second_identity = cursor.fetchone()

            if first_identity != second_identity:
                raise PermissionError(
                    "Writer SQL identity changed"
                )

            current_primary = observe_primary()

            assert_identity_stable(
                before=primary,
                after=current_primary,
            )

            validate_sql_identity(
                primary=current_primary,
                row=second_identity,
                expected_user=expected_user,
                expected_system_identifier=(
                    expected_system_identifier
                ),
                read_only=False,
            )

            assert_interlock()

            validate_probe_request(request)

            connection.commit()

            return {
                "operation_id": request.operation_id,
                "completed_at": (
                    datetime.now(timezone.utc)
                    .isoformat()
                ),
                "observed_operation_id": rows[0][0],
                "observed_probe_token": rows[0][1],
                "transaction_commit_returned": True,
                "independent_verification_required": True,
                "journal_result_persisted": False,
                "write_verified": False,
                "next_stage_authorized": False,
                "retry_authorized": False,
                "lock_release_authorized": False,
            }

    except BaseException:
        connection.rollback()
        raise

    finally:
        connection.close()
