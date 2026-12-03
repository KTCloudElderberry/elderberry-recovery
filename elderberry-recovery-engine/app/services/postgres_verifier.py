def verify_postgres_readonly(
    connection_factory,
) -> tuple[bool | None, bool | None]:
    """Verify PostgreSQL connectivity and SELECT 1 without writes.

    Returns:
        (None, None): Connection could not be established.
        (True, None): Connected, but query verification was inconclusive.
        (True, False): Query returned an unexpected result.
        (True, True): Connection and read query both succeeded.
    """

    connection = None
    cursor = None

    try:
        connection = connection_factory()
    except Exception:
        return None, None

    if connection is None:
        return None, None

    try:
        cursor = connection.cursor()
        cursor.execute("SELECT 1")
        row = cursor.fetchone()

        if row is None:
            return True, False

        if (
            not isinstance(row, (tuple, list))
            or len(row) != 1
            or type(row[0]) is not int
            or row[0] != 1
        ):
            return True, False

        return True, True

    except Exception:
        return True, None

    finally:
        if cursor is not None:
            try:
                cursor.close()
            except Exception:
                pass

        try:
            connection.close()
        except Exception:
            pass


def connect_live_postgres(site):
    """Open a TLS-verified, read-only PostgreSQL connection."""

    import os
    from pathlib import Path
    import psycopg

    targets = {
        "aws": (
            "coupon-db-rw.database.svc.cluster.local",
            "198.51.100.115",
            5432,
            "aws-db-ca.crt",
        ),
        "onprem": (
            "postgres.example.invalid",
            "192.0.2.40",
            30432,
            "onprem-db-ca.crt",
        ),
    }

    if site not in targets:
        raise ValueError("Unsupported PostgreSQL site")

    username = os.environ.get(
        "ELDERBERRY_POSTGRES_MONITOR_USER"
    )

    password = os.environ.get(
        "ELDERBERRY_POSTGRES_MONITOR_PASSWORD"
    )

    if not username or not password:
        raise RuntimeError(
            "PostgreSQL monitoring credentials unavailable"
        )

    host, hostaddr, port, ca_name = targets[site]

    ca = Path.home() / ".postgresql" / ca_name

    if not ca.is_file() or ca.is_symlink():
        raise RuntimeError("Invalid PostgreSQL CA")

    return psycopg.connect(
        host=host,
        hostaddr=hostaddr,
        port=port,
        dbname="coupon",
        user=username,
        password=password,
        sslmode="verify-full",
        sslrootcert=str(ca),
        gssencmode="disable",
        connect_timeout=5,
        target_session_attrs="any",
        application_name="elderberry-recovery-monitor",
        options=(
            "-c default_transaction_read_only=on "
            "-c statement_timeout=5000 "
            "-c lock_timeout=2000"
        ),
        autocommit=False,
    )


def observe_live_replication(site):
    """Collect PostgreSQL role and WAL state without writes."""

    import time
    from datetime import datetime, timezone

    started_at = datetime.now(timezone.utc)
    started_monotonic = time.monotonic()

    connection = connect_live_postgres(site)

    try:
        with connection.cursor() as cursor:

            cursor.execute("SET TRANSACTION READ ONLY")

            cursor.execute("""
                SELECT
                    current_database(),
                    pg_is_in_recovery(),
                    current_setting('transaction_read_only'),
                    inet_server_addr()::text,
                    inet_server_port()
            """)

            identity = cursor.fetchone()

            if (
                identity is None
                or identity[0] != "coupon"
                or type(identity[1]) is not bool
                or identity[2] != "on"
                or not identity[3]
                or not identity[4]
            ):
                raise RuntimeError(
                    "Invalid PostgreSQL observation identity"
                )

            in_recovery = identity[1]

            observation = {
                "site": site,
                "database": identity[0],
                "in_recovery": in_recovery,
                "transaction_read_only": True,
                "server_address": identity[3],
                "server_port": identity[4],
                "primary_lsn": None,
                "receive_lsn": None,
                "replay_lsn": None,
                "receiver_status": None,
                "receiver_timeline": None,
                "receiver_sender_host": None,
                "receiver_sender_port": None,
                "replication_authorized": False,
                "promotion_authorized": False,
            }

            cursor.execute("""
                SELECT system_identifier::text
                FROM pg_control_system()
            """)

            system = cursor.fetchone()

            if (
                system is None
                or not isinstance(system[0], str)
                or not system[0].isdigit()
                or int(system[0]) <= 0
            ):
                raise RuntimeError(
                    "PostgreSQL system identity unavailable"
                )

            cursor.execute("""
                SELECT timeline_id, prev_timeline_id
                FROM pg_control_checkpoint()
            """)

            timeline = cursor.fetchone()

            if (
                timeline is None
                or type(timeline[0]) is not int
                or timeline[0] <= 0
            ):
                raise RuntimeError(
                    "PostgreSQL timeline unavailable"
                )

            observation["system_identifier"] = system[0]
            observation["checkpoint_timeline"] = timeline[0]
            observation["previous_timeline"] = timeline[1]

            if in_recovery:

                cursor.execute("""
                    SELECT
                        pg_last_wal_receive_lsn()::text,
                        pg_last_wal_replay_lsn()::text
                """)

                row = cursor.fetchone()

                if row is None:
                    raise RuntimeError(
                        "Standby WAL state unavailable"
                    )

                observation["receive_lsn"] = row[0]
                observation["replay_lsn"] = row[1]

                cursor.execute("""
                    SELECT
                        status,
                        received_tli,
                        sender_host,
                        sender_port
                    FROM pg_stat_wal_receiver
                """)

                rows = cursor.fetchall()

                if len(rows) == 1:
                    observation["receiver_status"] = rows[0][0]
                    observation["receiver_timeline"] = rows[0][1]
                    observation["receiver_sender_host"] = rows[0][2]
                    observation["receiver_sender_port"] = rows[0][3]

                elif len(rows) > 1:
                    raise RuntimeError(
                        "Ambiguous WAL receiver"
                    )

            else:

                cursor.execute("""
                    SELECT
                        current_lsn::text,
                        pg_walfile_name(current_lsn)
                    FROM (
                        SELECT pg_current_wal_lsn()
                            AS current_lsn
                    ) AS wal_state
                """)

                row = cursor.fetchone()

                if row is None or not row[0]:
                    raise RuntimeError(
                        "Primary WAL state unavailable"
                    )

                observation["primary_lsn"] = row[0]

                wal_file = row[1]

                if (
                    not isinstance(wal_file, str)
                    or len(wal_file) != 24
                    or any(
                        char not in "0123456789ABCDEF"
                        for char in wal_file
                    )
                ):
                    raise RuntimeError(
                        "Primary WAL timeline unavailable"
                    )

                observation["current_wal_timeline"] = int(
                    wal_file[:8], 16
                )

                cursor.execute("""
                    SELECT
                        application_name,
                        client_addr::text,
                        state,
                        sync_state,
                        sent_lsn::text,
                        write_lsn::text,
                        flush_lsn::text,
                        replay_lsn::text
                    FROM pg_stat_replication
                    WHERE application_name = %s
                """, ("example-db-onprem",))

                replicas = cursor.fetchall()

                if len(replicas) > 1:
                    raise RuntimeError(
                        "Ambiguous cross-site replication target"
                    )

                observation["cross_site_replica"] = None

                if len(replicas) == 1:
                    observation["cross_site_replica"] = dict(
                        zip(
                            (
                                "application_name",
                                "client_address",
                                "state",
                                "sync_state",
                                "sent_lsn",
                                "write_lsn",
                                "flush_lsn",
                                "replay_lsn",
                            ),
                            replicas[0],
                        )
                    )

        checked_at = datetime.now(timezone.utc)
        elapsed = time.monotonic() - started_monotonic

        if not (
            0 <= elapsed <= 30
            and started_at <= checked_at
        ):
            raise RuntimeError(
                "PostgreSQL observation expired"
            )

        observation["started_at"] = started_at.isoformat()
        observation["checked_at"] = checked_at.isoformat()

        return observation

    finally:
        try:
            connection.rollback()
        finally:
            connection.close()


def wal_lsn_to_integer(value):
    """Convert PostgreSQL WAL LSN into an integer."""

    import re

    if type(value) is not str:
        raise ValueError("Invalid WAL LSN")

    if not re.fullmatch(
        r"[0-9A-Fa-f]{1,8}/[0-9A-Fa-f]{1,8}",
        value,
    ):
        raise ValueError("Invalid WAL LSN format")

    high, low = value.split("/")

    return (int(high, 16) << 32) + int(low, 16)
