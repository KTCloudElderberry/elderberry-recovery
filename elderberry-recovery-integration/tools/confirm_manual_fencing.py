import argparse
from app.services.manual_fencing_mode_binding import (
    bind_fencing_mode,
    current_fencing_mode,
)
import sqlite3
from pathlib import Path
from datetime import datetime, timezone

parser = argparse.ArgumentParser()
parser.add_argument("--event-id", required=True)
parser.add_argument("--confirm-fenced", action="store_true", required=True)
parser.add_argument(
    "--confirm-persistent-write-block",
    action="store_true",
    required=True,
    help=(
        "Confirm actual AWS primary write isolation, "
        "replacement prevention, alternative compute "
        "isolation and continued fencing after recovery."
    ),
)
parser.add_argument(
    "--fencing-mode",
    choices=("AWS_COMPUTE", "CNPG_DATABASE"),
    default="AWS_COMPUTE",
)
args = parser.parse_args()

if args.fencing_mode != current_fencing_mode():
    raise SystemExit("Fencing mode mismatch")

if args.fencing_mode == "CNPG_DATABASE":
    from app.services.aws_manual_fencing_observer import (
        observe_manual_fencing,
    )
    from app.services.manual_fencing_mode_binding import (
        fencing_checks_complete,
    )

    observation = observe_manual_fencing()
    status, reason = observation[:2]

    if not fencing_checks_complete(status, reason):
        raise SystemExit(
            "CNPG fencing checks incomplete: " + str(reason)
        )

    print("PASS: CNPG fencing observations complete")
    print("Authority: ADMINISTRATOR_ATTESTATION")
    print("Independent verification: NONE")


db = Path.cwd() / "runtime/integration-recovery.db"

if not db.is_file() or db.resolve() != db:
    raise SystemExit("Integration database unavailable")

connection = sqlite3.connect(
    db.as_uri() + "?mode=rw",
    uri=True,
    timeout=10,
)

try:
    connection.execute("PRAGMA foreign_keys=ON")
    connection.execute("BEGIN IMMEDIATE")

    rows = connection.execute("""
        SELECT e.event_id, e.incident_id,
               l.acquired_at, b.baseline_id
        FROM recovery_events AS e
        JOIN recovery_execution_locks AS l
          ON l.event_id = e.event_id
        JOIN manual_fencing_baseline_bindings AS b
          ON b.event_id = e.event_id
         AND b.incident_id = e.incident_id
         AND b.lock_acquired_at = l.acquired_at
        WHERE e.event_id = ?
          AND e.incident_status = 'OPEN'
          AND e.failure_type = 'SITE_OUTAGE'
          AND e.status = 'HOLD'
          AND l.lock_name = 'GLOBAL_RECOVERY'
    """, (args.event_id,)).fetchall()

    if len(rows) != 1:
        raise RuntimeError("Unique active recovery context required")

    connection.execute("""
        CREATE TABLE IF NOT EXISTS
        administrator_fencing_confirmations (
            event_id TEXT NOT NULL,
            incident_id TEXT NOT NULL,
            lock_acquired_at TEXT NOT NULL,
            baseline_id TEXT NOT NULL,
            fencing_mode TEXT NOT NULL CHECK(
                fencing_mode IN ('AWS_COMPUTE', 'CNPG_DATABASE')
            ),
            confirmed_at TEXT NOT NULL,
            authority TEXT NOT NULL
                CHECK(authority = 'ADMINISTRATOR_ATTESTATION'),
            PRIMARY KEY (
                event_id, incident_id,
                lock_acquired_at, baseline_id
            ),
            FOREIGN KEY(event_id)
                REFERENCES recovery_events(event_id)
        )
    """)

    for action in ("UPDATE", "DELETE"):
        connection.execute(f"""
            CREATE TRIGGER IF NOT EXISTS
            administrator_fencing_no_{action.lower()}
            BEFORE {action}
            ON administrator_fencing_confirmations
            BEGIN
                SELECT RAISE(ABORT, 'Immutable confirmation');
            END
        """)

    connection.execute("""
        CREATE TABLE IF NOT EXISTS
        administrator_persistent_fencing_attestations (
            event_id TEXT NOT NULL,
            incident_id TEXT NOT NULL,
            lock_acquired_at TEXT NOT NULL,
            baseline_id TEXT NOT NULL,
            fencing_mode TEXT NOT NULL CHECK(
                fencing_mode IN ('AWS_COMPUTE', 'CNPG_DATABASE')
            ),
            confirmed_at TEXT NOT NULL,
            authority TEXT NOT NULL
                CHECK(authority = 'ADMINISTRATOR_ATTESTATION'),
            write_block_confirmed INTEGER NOT NULL
                CHECK(write_block_confirmed = 1),
            replacement_prevention_confirmed INTEGER NOT NULL
                CHECK(replacement_prevention_confirmed = 1),
            alternative_compute_isolated INTEGER NOT NULL
                CHECK(alternative_compute_isolated = 1),
            continued_fencing_confirmed INTEGER NOT NULL
                CHECK(continued_fencing_confirmed = 1),
            independently_verified INTEGER NOT NULL
                CHECK(independently_verified = 0),
            PRIMARY KEY (
                event_id, incident_id,
                lock_acquired_at, baseline_id
            ),
            FOREIGN KEY (
                event_id, incident_id,
                lock_acquired_at, baseline_id
            )
            REFERENCES administrator_fencing_confirmations (
                event_id, incident_id,
                lock_acquired_at, baseline_id
            )
        )
    """)

    for action in ("UPDATE", "DELETE"):
        connection.execute(f"""
            CREATE TRIGGER IF NOT EXISTS
            administrator_persistent_fencing_no_{action.lower()}
            BEFORE {action}
            ON administrator_persistent_fencing_attestations
            BEGIN
                SELECT RAISE(ABORT, 'Immutable attestation');
            END
        """)

    mode = bind_fencing_mode(
        connection=connection,
        event_id=rows[0][0],
        incident_id=rows[0][1],
        lock_acquired_at=rows[0][2],
        baseline_id=rows[0][3],
    )

    confirmed_at = datetime.now(timezone.utc).isoformat()

    connection.execute("""
        INSERT INTO administrator_fencing_confirmations (
            event_id, incident_id, lock_acquired_at,
            baseline_id, fencing_mode, confirmed_at, authority
        )
        VALUES (?, ?, ?, ?, ?, ?, ?)
    """, (
        *rows[0], mode, confirmed_at,
        "ADMINISTRATOR_ATTESTATION",
    ))

    connection.execute("""
        INSERT INTO administrator_persistent_fencing_attestations (
            event_id, incident_id, lock_acquired_at,
            baseline_id, fencing_mode, confirmed_at, authority,
            write_block_confirmed, replacement_prevention_confirmed,
            alternative_compute_isolated, continued_fencing_confirmed,
            independently_verified
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    """, (
        *rows[0], mode, confirmed_at,
        "ADMINISTRATOR_ATTESTATION",
        1, 1, 1, 1, 0,
    ))

    connection.commit()
    print("PASS: Administrator fencing confirmation recorded")

finally:
    connection.close()
