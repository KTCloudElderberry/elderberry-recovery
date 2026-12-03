"""Pinned TLS connection for PostgreSQL recovery probes."""

import os
from pathlib import Path

import psycopg


HOST = "postgres.example.invalid"
HOSTADDR = "192.0.2.40"
PORT = 30432
DATABASE = "coupon"
PROBE_SCHEMA = "recovery_check"
PROBE_TABLE = "write_probe"


def connect_writer(*, read_only=True):
    if type(read_only) is not bool:
        raise TypeError("Invalid transaction mode")

    if not read_only:
        raise PermissionError(
            "Journal-bound write authorization required"
        )

    username = os.environ.get(
        "ELDERBERRY_POSTGRES_WRITER_USER"
    )

    password = os.environ.get(
        "ELDERBERRY_POSTGRES_WRITER_PASSWORD"
    )

    monitor = os.environ.get(
        "ELDERBERRY_POSTGRES_MONITOR_USER"
    )

    if not username or not password:
        raise RuntimeError("Writer credentials unavailable")

    if not monitor or username == monitor:
        raise RuntimeError(
            "Separate monitoring and writer identities required"
        )

    ca = Path.home() / ".postgresql/onprem-db-ca.crt"

    if not ca.is_file() or ca.is_symlink():
        raise RuntimeError("Invalid PostgreSQL CA")

    return psycopg.connect(
        host=HOST,
        hostaddr=HOSTADDR,
        port=PORT,
        dbname=DATABASE,
        user=username,
        password=password,
        sslmode="verify-full",
        sslrootcert=str(ca),
        gssencmode="disable",
        connect_timeout=5,
        target_session_attrs="any",
        application_name="elderberry-recovery-writer",
        options=(
            "-c default_transaction_read_only=on "
            "-c statement_timeout=5000 "
            "-c lock_timeout=2000 "
            "-c idle_in_transaction_session_timeout=10000"
        ),
        autocommit=False,
    )


def inspect_writer_connection():
    connection = connect_writer(read_only=True)

    try:
        with connection.cursor() as cursor:
            cursor.execute("SET TRANSACTION READ ONLY")

            cursor.execute("""
                SELECT current_database(),
                       pg_is_in_recovery(),
                       current_setting('transaction_read_only'),
                       current_user,
                       inet_server_addr()::text,
                       inet_server_port()
            """)

            row = cursor.fetchone()

            if (
                row is None
                or row[0] != DATABASE
                or type(row[1]) is not bool
                or row[2] != "on"
                or row[3] != os.environ.get(
                    "ELDERBERRY_POSTGRES_WRITER_USER"
                )
                or not row[4]
                or not row[5]
            ):
                raise RuntimeError(
                    "Unexpected writer connection identity"
                )

            return {
                "database": row[0],
                "standby": row[1],
                "read_only": True,
                "writer_identity_confirmed": True,
                "write_authorized": False,
            }

    finally:
        connection.rollback()
        connection.close()



def observe_live_writer_identity(
    *,
    request,
    expected_system_identifier,
):
    """Validate writer identity without granting write authority."""

    from datetime import datetime, timezone
    from time import monotonic

    from app.models.postgres_write_verification import (
        PostgresWriteRequest,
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

    started_at = datetime.now(timezone.utc)
    started = monotonic()

    if type(request) is not PostgresWriteRequest:
        raise TypeError("Exact PostgreSQL request required")

    request = PostgresWriteRequest.model_validate(
        request.model_dump()
    )

    if (
        request.database_name != DATABASE
        or request.probe_schema != PROBE_SCHEMA
        or request.probe_table != PROBE_TABLE
    ):
        raise PermissionError("Writer target mismatch")

    if (
        type(expected_system_identifier) is not str
        or not expected_system_identifier.isascii()
        or not expected_system_identifier.isdecimal()
        or int(expected_system_identifier) <= 0
    ):
        raise PermissionError("Trusted system identity required")

    writer = os.environ.get(
        "ELDERBERRY_POSTGRES_WRITER_USER"
    )
    monitor = os.environ.get(
        "ELDERBERRY_POSTGRES_MONITOR_USER"
    )

    if not writer or not monitor or writer == monitor:
        raise PermissionError("Independent identities required")

    before = observe_live_primary_identity()

    if (
        before["cluster_uid"] != request.cluster_uid
        or before["primary_instance"]
            != request.primary_instance
    ):
        raise PermissionError("Primary request mismatch")

    connection = connect_writer(read_only=True)

    try:
        with connection.cursor() as cursor:
            cursor.execute("SET TRANSACTION READ ONLY")

            cursor.execute(SQL_IDENTITY)
            first = cursor.fetchone()

            validate_sql_identity(
                primary=before,
                row=first,
                expected_user=writer,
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

            if first != second:
                raise PermissionError("Writer identity changed")

            validate_sql_identity(
                primary=after,
                row=second,
                expected_user=writer,
                expected_system_identifier=(
                    expected_system_identifier
                ),
                read_only=True,
            )

            checked_at = datetime.now(timezone.utc)

            if (
                not 0 <= monotonic() - started <= 30
                or not 0 <= (
                    checked_at - started_at
                ).total_seconds() <= 30
            ):
                raise TimeoutError("Writer observation expired")

            return {
                "event_id": request.event_id,
                "incident_id": request.incident_id,
                "operation_id": request.operation_id,
                "cluster_uid": request.cluster_uid,
                "primary_instance": request.primary_instance,
                "database_target_id": request.database_target_id,
                "database": DATABASE,
                "system_identifier": expected_system_identifier,
                "server_address": after["server_address"],
                "server_port": after["server_port"],
                "primary_identity": after,
                "checked_at": checked_at,
                "primary_role_confirmed": True,
                "writer_identity_confirmed": True,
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
