"""Offline polling outcome persistence tests."""

from dataclasses import replace
from uuid import uuid4
import sqlite3

import pytest

from app.db.aws_polling_repository import (
    AWSPollingRepository,
    AWSPollingRecordError,
)
from app.services.aws_fencing_polling import (
    AWSFencingPollingDecision,
)
from app.services.aws_polling_completion import (
    PollingCompletion,
)


@pytest.fixture
def runtime(tmp_path):

    path = tmp_path / "polling.sqlite3"

    conn = sqlite3.connect(path)

    conn.execute("PRAGMA foreign_keys=ON")

    operation_id = str(uuid4())
    update_id = str(uuid4())

    conn.execute("""
        CREATE TABLE aws_fencing_records (
            operation_id TEXT PRIMARY KEY,
            update_id TEXT UNIQUE,
            state TEXT NOT NULL
        )
    """)

    conn.execute("""
        INSERT INTO aws_fencing_records
        VALUES (?, ?, ?)
    """, (
        operation_id,
        update_id,
        "RECEIPT_RECORDED",
    ))

    conn.commit()

    repo = AWSPollingRepository(conn)

    conn.execute("BEGIN IMMEDIATE")
    repo.install_schema()
    conn.commit()

    try:
        yield conn, repo, path, operation_id, update_id
    finally:
        conn.close()


def make_decision(runtime, successful=False):

    return AWSFencingPollingDecision(
        reason=(
            "INDEPENDENT_FENCING_VERIFICATION_REQUIRED"
            if successful else "POLLING_TIMEOUT"
        ),
        update_id=runtime[4],
        update_status=(
            "Successful" if successful else "InProgress"
        ),
        attempts=3,
        reconcile_required=not successful,
        verification_candidate=successful,
    )


def save(runtime, decision):

    conn, repo, _, operation_id, _ = runtime

    conn.execute("BEGIN IMMEDIATE")

    try:
        repo.save(
            operation_id=operation_id,
            decision=decision,
        )
        conn.commit()

    except BaseException:
        conn.rollback()
        raise


@pytest.mark.parametrize(
    "successful", [True, False]
)
def test_persistence(runtime, successful):

    decision = make_decision(runtime, successful)

    save(runtime, decision)

    assert runtime[1].load(
        operation_id=runtime[3]
    ) == decision


def test_reopen(runtime):

    decision = make_decision(runtime)
    save(runtime, decision)

    reopened = sqlite3.connect(runtime[2])

    try:
        repo = AWSPollingRepository(reopened)

        assert repo.load(
            operation_id=runtime[3]
        ) == decision

    finally:
        reopened.close()


def test_idempotent_save(runtime):

    decision = make_decision(runtime)

    save(runtime, decision)
    save(runtime, decision)

    assert runtime[0].execute("""
        SELECT COUNT(*)
        FROM aws_fencing_polling_outcomes
    """).fetchone()[0] == 1


def test_conflicting_outcome(runtime):

    save(runtime, make_decision(runtime))

    with pytest.raises(AWSPollingRecordError):
        save(runtime, make_decision(runtime, True))


def test_wrong_update_identity(runtime):

    decision = replace(
        make_decision(runtime),
        update_id=str(uuid4()),
    )

    with pytest.raises(AWSPollingRecordError):
        save(runtime, decision)


def test_transaction_required(runtime):

    with pytest.raises(AWSPollingRecordError):

        runtime[1].save(
            operation_id=runtime[3],
            decision=make_decision(runtime),
        )


def test_rollback(runtime):

    conn, repo, _, operation_id, _ = runtime

    conn.execute("BEGIN IMMEDIATE")

    repo.save(
        operation_id=operation_id,
        decision=make_decision(runtime),
    )

    conn.rollback()

    assert repo.load(
        operation_id=operation_id
    ) is None


def test_corrupted_payload(runtime):

    save(runtime, make_decision(runtime))

    runtime[0].execute("""
        UPDATE aws_fencing_polling_outcomes
        SET outcome_json = '{}'
    """)

    runtime[0].commit()

    with pytest.raises(AWSPollingRecordError):

        runtime[1].load(
            operation_id=runtime[3]
        )


@pytest.mark.parametrize(
    "changes",
    [
        {"attempts": -1},
        {"attempts": 61},
        {"attempts": True},
        {"reason": ""},
        {"update_id": None},
        {"verification_candidate": True},
        {"reconcile_required": False},
    ],
)
def test_invalid_outcomes(runtime, changes):

    decision = replace(
        make_decision(runtime),
        **changes,
    )

    with pytest.raises(AWSPollingRecordError):
        save(runtime, decision)


def test_success_requires_successful_status(runtime):

    decision = replace(
        make_decision(runtime, True),
        update_status="InProgress",
    )

    with pytest.raises(AWSPollingRecordError):
        save(runtime, decision)


def test_integrity(runtime):

    save(runtime, make_decision(runtime))

    assert runtime[0].execute(
        "PRAGMA integrity_check"
    ).fetchone() == ("ok",)

    assert runtime[0].execute(
        "PRAGMA foreign_key_check"
    ).fetchall() == []


def test_completion_never_grants_authority():

    decision = PollingCompletion(
        reason="Synthetic completion",
        outcome_persisted=True,
        verification_candidate=True,
    )

    assert decision.promotion_authorized is False
    assert decision.retry_authorized is False
    assert decision.lock_release_authorized is False
