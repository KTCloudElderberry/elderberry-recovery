import sqlite3
from types import SimpleNamespace

import pytest

from app.models.recovery_execution_journal import (
    JournalStatus,
)

from app.db.recovery_stage_evidence_repository import (
    RecoveryStageEvidenceRepository,
)


@pytest.mark.parametrize(
    "fault, expected",
    [
        ("missing", "Durable evidence missing"),
        ("revision", "Evidence revision mismatch"),
        ("checksum", "Evidence checksum mismatch"),
    ],
)
def test_historical_evidence_corruption(
    monkeypatch, fault, expected
):
    connection = sqlite3.connect(":memory:")

    try:
        connection.execute("PRAGMA foreign_keys = ON")

        connection.execute("""
            CREATE TABLE recovery_stage_evidence (
                operation_id TEXT PRIMARY KEY,
                journal_revision INTEGER NOT NULL,
                payload_json TEXT NOT NULL,
                payload_sha256 TEXT NOT NULL
            )
        """)

        if fault != "missing":
            connection.execute("""
                INSERT INTO recovery_stage_evidence
                VALUES (?, ?, ?, ?)
            """, (
                "test-operation",
                2 if fault == "revision" else 3,
                "{}",
                "invalid-checksum",
            ))

        connection.commit()
        connection.execute("BEGIN IMMEDIATE")

        reader = object.__new__(
            RecoveryStageEvidenceRepository
        )
        reader._connection = connection

        monkeypatch.setattr(
            reader,
            "_latest",
            lambda operation_id: SimpleNamespace(
                revision=3,
                status=JournalStatus.VERIFIED,
            ),
        )

        def check_context():
            assert connection.in_transaction

        with pytest.raises(
            RuntimeError, match=expected
        ):
            reader._load_evidence(
                "test-operation",
                check_context=check_context,
            )

        assert connection.in_transaction

    finally:
        connection.rollback()
        connection.close()
