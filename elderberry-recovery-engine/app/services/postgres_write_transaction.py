"""PostgreSQL probe transaction contract.

This module prepares SQL and validates transaction observations.
It does not open live connections or grant execution authority.
"""

from datetime import datetime, timedelta, timezone
from ipaddress import ip_address
from uuid import UUID

from app.models.postgres_write_verification import (
    PostgresWriteRequest,
)


IDENTITY_SQL = """
SELECT
    current_database(),
    pg_is_in_recovery(),
    current_setting('transaction_read_only'),
    inet_server_addr()::text,
    inet_server_port()
"""

INSERT_SQL = """
INSERT INTO recovery_check.write_probe (
    operation_id,
    probe_token
)
VALUES (%s, %s)
RETURNING operation_id::text, probe_token
"""

READBACK_SQL = """
SELECT operation_id::text, probe_token
FROM recovery_check.write_probe
WHERE operation_id = %s
"""


def validate_probe_request(request):
    if type(request) is not PostgresWriteRequest:
        raise TypeError("Invalid PostgreSQL write request")

    request = PostgresWriteRequest.model_validate(
        request.model_dump()
    )

    if (
        request.database_name != "coupon"
        or request.probe_schema != "recovery_check"
        or request.probe_table != "write_probe"
        or request.namespace != "database"
        or request.cluster_name != "example-db-onprem"
    ):
        raise PermissionError(
            "Unexpected PostgreSQL probe target"
        )

    for value in (
        request.operation_id,
        request.promotion_operation_id,
        request.fencing_operation_id,
    ):
        identity = UUID(value)

        if identity.int == 0 or str(identity) != value:
            raise ValueError("Invalid operation identity")

    if not (
        timedelta(0)
        <= datetime.now(timezone.utc) - request.requested_at
        <= timedelta(seconds=30)
    ):
        raise PermissionError("Write request expired")

    return request


def validate_transaction_identity(
    *,
    request,
    identity,
    expected_server_address,
    expected_server_port,
    read_only,
):
    request = validate_probe_request(request)

    if type(read_only) is not bool:
        raise TypeError("Invalid transaction mode")

    if type(expected_server_port) is not int:
        raise ValueError("Invalid expected server port")

    if not 1 <= expected_server_port <= 65535:
        raise ValueError("Invalid expected server port")

    if (
        type(identity) is not tuple
        or len(identity) != 5
    ):
        raise RuntimeError(
            "PostgreSQL identity unavailable"
        )

    database, recovery, mode, address, port = identity

    if (
        database != request.database_name
        or recovery is not False
        or mode != ("on" if read_only else "off")
        or type(port) is not int
        or port != expected_server_port
        or ip_address(address)
            != ip_address(expected_server_address)
    ):
        raise PermissionError(
            "PostgreSQL transaction identity mismatch"
        )

    return True


def prepare_insert(*, request):
    request = validate_probe_request(request)

    return (
        INSERT_SQL,
        (
            request.operation_id,
            request.probe_token,
        ),
    )


def prepare_readback(*, request):
    request = validate_probe_request(request)

    return (
        READBACK_SQL,
        (request.operation_id,),
    )


def validate_probe_rows(*, request, rows):
    request = validate_probe_request(request)

    if type(rows) is not list or len(rows) != 1:
        raise RuntimeError(
            "Exactly one probe record required"
        )

    expected = (
        request.operation_id,
        request.probe_token,
    )

    if type(rows[0]) is not tuple or rows[0] != expected:
        raise RuntimeError(
            "PostgreSQL probe identity mismatch"
        )

    return True


def execute_isolated_transaction(
    *,
    request,
    connection,
    expected_server_address,
    expected_server_port,
):
    """Exercise transaction sequencing using a synthetic connection."""

    if type(connection) is not IsolatedProbeConnection:
        raise PermissionError(
            "Live transaction authority is not implemented"
        )

    request = validate_probe_request(request)

    try:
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
            expected_server_address=expected_server_address,
            expected_server_port=expected_server_port,
            read_only=False,
        )

        statement, parameters = prepare_insert(
            request=request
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

        connection.commit()

        return {
            "operation_id": request.operation_id,
            "synthetic_commit_confirmed": True,
            "independent_verification_required": True,
            "live_mutation_authorized": False,
            "next_stage_authorized": False,
            "retry_authorized": False,
            "lock_release_authorized": False,
        }

    except BaseException:
        connection.rollback()
        raise

    finally:
        connection.close()


class IsolatedProbeConnection:
    """In-memory transaction test double; never connects to a DB."""

    def __init__(
        self,
        *,
        identity,
        rows,
        fail_at=None,
    ):
        self.identity = identity
        self.rows = rows
        self.fail_at = fail_at
        self.calls = []

    def execute(self, statement, parameters=None):
        self.calls.append(
            ("execute", statement, parameters)
        )

        if (
            statement == INSERT_SQL
            and self.fail_at == "insert"
        ):
            raise RuntimeError("Synthetic insert failure")

    def fetchone(self):
        return self.identity

    def fetchall(self):
        return self.rows

    def commit(self):
        self.calls.append(("commit",))

        if self.fail_at == "commit":
            raise RuntimeError("Synthetic commit uncertainty")

    def rollback(self):
        self.calls.append(("rollback",))

    def close(self):
        self.calls.append(("close",))
