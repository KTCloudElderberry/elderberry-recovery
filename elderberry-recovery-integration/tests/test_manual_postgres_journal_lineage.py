"""Manual fencing journal and durable lineage integration."""

import sqlite3
from dataclasses import replace
from datetime import datetime, timezone, timedelta

import pytest

from test_manual_fencing_journal import payload

from test_manual_fencing_journal_repository import (
    context,
)

from test_atomic_manual_fencing_record import (
    atomic_context,
)

from test_atomic_manual_recovery_reentry import (
    reentry_context,
)

from test_manual_postgres_lineage_trust import (
    durable_lineage_context,
    observations,
)

from app.db.postgres_lineage_repository import (
    PostgresLineageRepository,
    PostgresLineageRepositoryError,
)

from app.db.manual_fencing_journal_repository import (
    ManualFencingJournalRepository,
)

from app.db.recovery_execution_journal_repository import (
    RecoveryExecutionJournalRepository,
)

from app.services.recovery_predecessor_status import (
    load_completed_predecessor,
)

from app.services.recovery_execution_journal import (
    JournalStatus,
    restore_journal_request,
)


@pytest.fixture
def journal_lineage_context(
    reentry_context,
    durable_lineage_context,
    monkeypatch,
):
    source = reentry_context
    target = durable_lineage_context

    source["resume"]()

    source_db = source["connection"]
    db = target["connection"]
    lock = target["lock"]

    baseline = target["baseline"]

    assert not source_db.in_transaction
    assert not db.in_transaction

    lock.assert_owned()

    # Both connections belong to isolated pytest fixtures.
    # Preserve the real lineage schema and immutable triggers
    # before copying the synthetic recovery journal.

    lineage_schema = [
        row[0]
        for row in db.execute("""
            SELECT sql
            FROM sqlite_master
            WHERE tbl_name =
                'recovery_postgres_lineage_baselines'
              AND sql IS NOT NULL
            ORDER BY CASE type
                WHEN 'table' THEN 0
                WHEN 'index' THEN 1
                WHEN 'trigger' THEN 2
                ELSE 3
            END
        """).fetchall()
    ]

    assert lineage_schema

    source_db.backup(db)

    assert db.execute(
        "PRAGMA foreign_keys"
    ).fetchone() == (1,)

    journal = RecoveryExecutionJournalRepository(
        connection=db,
    )

    entries = journal.list_locked_operations()

    assert len(entries) == 2

    fencing, promotion = entries

    assert fencing.status is JournalStatus.MANUAL_ATTESTED
    assert promotion.status is JournalStatus.INTENT_RECORDED

    manual_repository = ManualFencingJournalRepository(
        connection=db,
        process_lock=lock,
    )

    manual = manual_repository.load(
        operation_id=fencing.operation.operation_id,
    )

    stored_operation, stored_json = (
        journal.load_durable_request(
            operation_id=promotion.operation.operation_id,
        )
    )

    promotion_request = restore_journal_request(
        operation=stored_operation,
        request_json=stored_json,
    )

    # Construct a historical synthetic baseline bound to
    # the exact journal identity. This is test data only.

    historical = (
        manual.confirmed_at - timedelta(seconds=2)
    ).isoformat()

    bound_baseline = replace(
        baseline,
        baseline_id=manual.baseline_id,
        fencing_target_id=source["request"].target_id,
        cluster_uid=promotion_request.cluster_uid,
        database_target_id="synthetic-postgres",
        aws_checked_at=historical,
        onprem_checked_at=historical,
        validated_at=historical,
        recorded_at=historical,
    )

    # Replace only the simplified test fixture table.
    # Never perform this operation on an operational DB.

    db.execute("BEGIN IMMEDIATE")

    try:
        db.execute("""
            DROP TABLE recovery_postgres_lineage_baselines
        """)

        for statement in lineage_schema:
            db.execute(statement)

        db.execute("""
            INSERT INTO recovery_postgres_lineage_baselines
            VALUES (?, ?, ?, ?, ?, ?)
        """, (
            bound_baseline.baseline_id,
            bound_baseline.fencing_target_id,
            bound_baseline.cluster_uid,
            bound_baseline.database_target_id,
            bound_baseline.canonical_json(),
            bound_baseline.digest(),
        ))

        assert db.execute(
            "PRAGMA foreign_key_check"
        ).fetchall() == []

        db.commit()

    except Exception:
        db.rollback()
        raise

    repository = PostgresLineageRepository(
        connection=db,
        process_lock=lock,
    )

    yield {
        "connection": db,
        "lock": lock,
        "journal": journal,
        "manual_repository": manual_repository,
        "lineage_repository": repository,
        "manual": manual,
        "baseline": bound_baseline,
        "fencing": fencing,
        "promotion": promotion,
        "promotion_request": promotion_request,
        "path": target["path"],
    }


def load_bound_lineage(c, **changes):
    baseline = c["baseline"]

    arguments = {
        "baseline_id": c["manual"].baseline_id,
        "fencing_target_id": baseline.fencing_target_id,
        "cluster_uid": c["promotion_request"].cluster_uid,
        "database_target_id": baseline.database_target_id,
    }

    arguments.update(changes)

    return c["lineage_repository"].load(**arguments)


def test_manual_journal_lineage_binding(
    journal_lineage_context,
):
    c = journal_lineage_context

    load_completed_predecessor(
        connection=c["connection"],
        process_lock=c["lock"],
        entry=c["fencing"],
    )

    manual = c["manual_repository"].load(
        operation_id=c["fencing"].operation.operation_id,
    )

    baseline = load_bound_lineage(c)

    assert manual == c["manual"]
    assert baseline == c["baseline"]
    assert baseline.baseline_id == manual.baseline_id

    assert manual.authority == "ADMINISTRATOR_ATTESTATION"
    assert manual.independently_verified is False
    assert manual.aws_checks_complete is True
    assert manual.historical_wal_satisfied is True

    assert (
        datetime.fromisoformat(baseline.recorded_at)
        <= manual.confirmed_at
    )

    assert baseline.primary_wal_lsn == "0/300"
    assert baseline.standby_receive_lsn == "0/300"
    assert baseline.standby_replay_lsn == "0/300"
    assert baseline.wal_timeline == 1

    assert not c["connection"].in_transaction


@pytest.mark.parametrize(
    "field",
    [
        "baseline_id",
        "fencing_target_id",
        "cluster_uid",
        "database_target_id",
    ],
)
def test_wrong_lineage_binding(
    journal_lineage_context,
    field,
):
    with pytest.raises(PostgresLineageRepositoryError):
        load_bound_lineage(
            journal_lineage_context,
            **{field: "incorrect-binding"},
        )


def test_manual_journal_lineage_read_only(
    journal_lineage_context,
):
    c = journal_lineage_context

    before = tuple(c["connection"].iterdump())

    for _ in range(2):
        load_completed_predecessor(
            connection=c["connection"],
            process_lock=c["lock"],
            entry=c["fencing"],
        )

        assert load_bound_lineage(c) == c["baseline"]

    assert tuple(c["connection"].iterdump()) == before
    assert not c["connection"].in_transaction


def test_manual_authority_not_independent(
    journal_lineage_context,
):
    manual = journal_lineage_context["manual"]

    assert manual.independently_verified is False
    assert manual.execution_authorized is False
    assert manual.promotion_authorized is False
