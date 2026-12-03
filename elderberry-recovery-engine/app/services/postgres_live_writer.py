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
