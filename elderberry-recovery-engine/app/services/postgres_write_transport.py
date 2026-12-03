"""PostgreSQL SQL transport.

Live write authorization is deliberately unavailable.
Readback and transaction sequencing do not grant
recovery stage advancement authority.
"""

from app.services.postgres_write_transaction import (
    IDENTITY_SQL,
    IsolatedProbeConnection,
    prepare_insert,
    prepare_readback,
    validate_probe_request,
    validate_probe_rows,
    validate_transaction_identity,
)


class PostgresWriteTransport:

    def submit_live(self, *, request):
        raise PermissionError(
            "POSTGRES_TRUSTED_LIVE_CONTEXT_REQUIRED"
        )

    @staticmethod
    def _execute_transaction(
        *,
        request,
        connection,
        expected_server_address,
        expected_server_port,
        before_insert,
        before_commit,
    ):
        if type(connection) is not IsolatedProbeConnection:
            raise PermissionError(
                "Live transaction connection prohibited"
            )

        try:
            request = validate_probe_request(request)

            connection.execute(
                "SET TRANSACTION READ WRITE"
            )

            connection.execute(
                "SET LOCAL synchronous_commit = 'on'"
            )

            connection.execute(IDENTITY_SQL)

            validate_transaction_identity(
                request=request,
                identity=connection.fetchone(),
                expected_server_address=(
                    expected_server_address
                ),
                expected_server_port=(
                    expected_server_port
                ),
                read_only=False,
            )

            statement, parameters = prepare_insert(
                request=request,
            )

            before_insert()

            validate_probe_request(request)

            connection.execute(
                statement,
                parameters,
            )

            validate_probe_rows(
                request=request,
                rows=connection.fetchall(),
            )

            before_commit()

            validate_probe_request(request)

            connection.commit()

            return {
                "operation_id": request.operation_id,
                "synthetic_commit_confirmed": True,
                "live_commit_confirmed": False,
                "independent_verification_required": True,
                "next_stage_authorized": False,
                "retry_authorized": False,
                "lock_release_authorized": False,
            }

        except BaseException:
            connection.rollback()
            raise

        finally:
            connection.close()

    @staticmethod
    def _observe_readback(
        *,
        request,
        connection,
        expected_server_address,
        expected_server_port,
    ):
        if type(connection) is not IsolatedProbeConnection:
            raise PermissionError(
                "Live readback context required"
            )

        try:
            request = validate_probe_request(request)

            connection.execute(
                "SET TRANSACTION READ ONLY"
            )

            connection.execute(IDENTITY_SQL)

            validate_transaction_identity(
                request=request,
                identity=connection.fetchone(),
                expected_server_address=(
                    expected_server_address
                ),
                expected_server_port=(
                    expected_server_port
                ),
                read_only=True,
            )

            statement, parameters = prepare_readback(
                request=request,
            )

            connection.execute(
                statement,
                parameters,
            )

            validate_probe_rows(
                request=request,
                rows=connection.fetchall(),
            )

            validate_probe_request(request)

            return {
                "operation_id": request.operation_id,
                "synthetic_readback_confirmed": True,
                "live_write_verified": False,
                "next_stage_authorized": False,
                "retry_authorized": False,
                "lock_release_authorized": False,
            }

        finally:
            try:
                connection.rollback()
            finally:
                connection.close()
