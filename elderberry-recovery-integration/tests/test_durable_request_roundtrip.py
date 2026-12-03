import json
import sqlite3
from datetime import datetime, timezone

import pytest

from app.db.recovery_request_store import (
    insert_request,
    load_request_json,
)
from app.services.recovery_execution_journal import (
    build_journal_operation,
    restore_journal_request,
    JournalRequestError,
)


def assert_durable_roundtrip(
    *,
    request,
    operation,
    tmp_path,
):
    database = tmp_path / "durable-request.sqlite3"

    original = request.model_dump_json()

    conn = sqlite3.connect(database)

    try:
        conn.execute("PRAGMA foreign_keys = ON")

        conn.execute("""
            CREATE TABLE recovery_execution_operations (
                operation_id TEXT PRIMARY KEY
            )
        """)

        conn.commit()
        conn.execute("BEGIN IMMEDIATE")

        conn.execute("""
            INSERT INTO recovery_execution_operations
            VALUES (?)
        """, (operation.operation_id,))

        insert_request(
            conn,
            operation_id=operation.operation_id,
            request_json=original,
        )

        conn.commit()
    finally:
        conn.close()

    conn = sqlite3.connect(database)

    try:
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute("BEGIN")

        stored = load_request_json(
            conn,
            operation_id=operation.operation_id,
        )

        restored = restore_journal_request(
            operation=operation,
            request_json=stored,
        )

        assert type(restored) is type(request)
        assert restored == request

        rebuilt = build_journal_operation(
            request=restored,
            attempt_id=operation.attempt_id,
            lock_acquired_at=operation.lock_acquired_at,
        )

        assert rebuilt == operation

        payload = json.loads(stored)

        invalid_payloads = [
            "",
            "{}",
            "[]",
            "null",
            stored[:-1],
        ]

        modified = dict(payload)
        modified["unexpected_field"] = True
        invalid_payloads.append(json.dumps(modified))

        modified = dict(payload)
        modified.pop("operation_id")
        invalid_payloads.append(json.dumps(modified))

        modified = dict(payload)
        modified["operation_id"] = (
            "00000000-0000-4000-8000-000000000001"
        )

        assert modified["operation_id"] != (
            payload["operation_id"]
        )

        invalid_payloads.append(json.dumps(modified))

        duplicate = (
            '{"operation_id":'
            + json.dumps(payload["operation_id"])
            + ","
            + stored[1:]
        )

        invalid_payloads.append(duplicate)

        for invalid in invalid_payloads:
            with pytest.raises(JournalRequestError):
                restore_journal_request(
                    operation=operation,
                    request_json=invalid,
                )

        conn.rollback()
    finally:
        conn.close()
