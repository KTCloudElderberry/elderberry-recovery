"""Read-only PostgreSQL write-contract inspection."""

import os

from app.services.postgres_verifier import (
    connect_live_postgres,
)


def main():
    if os.environ.get(
        "ELDERBERRY_AUTO_EXECUTION_ENABLED"
    ) != "false":
        raise RuntimeError("Automatic execution must be disabled")

    required = (
        "ELDERBERRY_POSTGRES_MONITOR_USER",
        "ELDERBERRY_POSTGRES_MONITOR_PASSWORD",
        "ELDERBERRY_POSTGRES_WRITER_USER",
        "ELDERBERRY_POSTGRES_WRITER_PASSWORD",
    )

    print("=== Credential Presence ===")

    for key in required:
        print(
            key + ":",
            "PRESENT" if os.environ.get(key) else "MISSING",
        )

    if not all(os.environ.get(k) for k in required[:2]):
        print("BLOCKED: Monitoring credentials unavailable")
        return 2

    connection = connect_live_postgres("onprem")

    try:
        with connection.cursor() as cursor:
            cursor.execute("SET TRANSACTION READ ONLY")

            cursor.execute("""
                SELECT current_database(),
                       pg_is_in_recovery(),
                       current_setting('transaction_read_only')
            """)

            database, standby, readonly = cursor.fetchone()

            assert database == "coupon"
            assert readonly == "on"

            print("Database:", database)
            print("Standby:", standby)
            print("Read-only inspection:", readonly)

            cursor.execute("""
                SELECT to_regclass(
                    'recovery_check.write_probe'
                ) IS NOT NULL
            """)

            exists = cursor.fetchone()[0]

            print("Probe table exists:", exists)

            if not exists:
                print("BLOCKED: Probe table unavailable")
                return 3

            print("=== Probe Table Columns ===")

            cursor.execute("""
                SELECT column_name,
                       data_type,
                       is_nullable,
                       column_default IS NOT NULL,
                       is_identity
                FROM information_schema.columns
                WHERE table_schema = %s
                  AND table_name = %s
                ORDER BY ordinal_position
            """, ("recovery_check", "write_probe"))

            for row in cursor.fetchall():
                print(tuple(row))

            print("=== Probe Table Constraints ===")

            cursor.execute("""
                SELECT c.contype,
                       pg_get_constraintdef(c.oid)
                FROM pg_constraint c
                JOIN pg_class t
                  ON t.oid = c.conrelid
                JOIN pg_namespace n
                  ON n.oid = t.relnamespace
                WHERE n.nspname = %s
                  AND t.relname = %s
                ORDER BY c.contype
            """, ("recovery_check", "write_probe"))

            for row in cursor.fetchall():
                print(tuple(row))

            writer = os.environ.get(
                "ELDERBERRY_POSTGRES_WRITER_USER"
            )

            if not writer:
                print("BLOCKED: Writer identity unavailable")
                return 4

            cursor.execute("""
                SELECT EXISTS (
                    SELECT 1
                    FROM pg_roles
                    WHERE rolname = %s
                )
            """, (writer,))

            if not cursor.fetchone()[0]:
                print("BLOCKED: Writer role missing")
                return 5

            cursor.execute("""
                SELECT
                    has_database_privilege(
                        %s, 'coupon', 'CONNECT'
                    ),
                    has_schema_privilege(
                        %s, 'recovery_check', 'USAGE'
                    ),
                    has_table_privilege(
                        %s,
                        'recovery_check.write_probe',
                        'SELECT'
                    ),
                    has_table_privilege(
                        %s,
                        'recovery_check.write_probe',
                        'INSERT'
                    ),
                    has_table_privilege(
                        %s,
                        'recovery_check.write_probe',
                        'UPDATE'
                    ),
                    has_table_privilege(
                        %s,
                        'recovery_check.write_probe',
                        'DELETE'
                    )
            """, (writer,) * 6)

            permissions = cursor.fetchone()

            print("=== Writer Effective Permissions ===")

            for name, allowed in zip(
                (
                    "CONNECT",
                    "USAGE",
                    "SELECT",
                    "INSERT",
                    "UPDATE",
                    "DELETE",
                ),
                permissions,
            ):
                print(name + ":", allowed)

            if tuple(permissions) != (
                True, True, True, True, False, False
            ):
                print("BLOCKED: Unexpected writer permissions")
                return 6

            print("PASS: Read-only permission inspection")
            return 0

    finally:
        connection.rollback()
        connection.close()


if __name__ == "__main__":
    raise SystemExit(main())
