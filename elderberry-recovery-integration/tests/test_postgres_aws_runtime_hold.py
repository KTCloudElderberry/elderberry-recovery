from pathlib import Path
import sqlite3

import pytest

from botocore.stub import Stubber

from app.db import database

from app.models.recovery_execution_journal import (
    JournalStatus,
)

from app.services.automatic_recovery_worker import (
    AutomaticRecoveryWorker,
)

from tools.run_recovery_worker import (
    run_runtime_cycle,
)

from test_postgres_aws_sdk_durable_integration import (
    sdk_context,
    submission_context,
    save_trust,
    submit,
    latest,
    aws_record,
    guard_record,
    assert_lock,
    assert_no_authority,
    deny_transport,
)

from test_postgres_aws_receipt_failure import (
    install_receipt_failure,
    remove_receipt_failure,
    execute_stubbed_submission,
    assert_submission_uncertain,
)


def snapshot(data):
    connection = data["connection"]

    event = connection.execute("""
        SELECT status, reason
        FROM main.recovery_events
        WHERE event_id = ?
    """, (
        data["request"].event_id,
    )).fetchone()

    return (
        tuple(event),
        aws_record(data),
        guard_record(data),
        data["repository"].get_history(
            data["operation_id"]
        ),
        data["trust"].load(
            fencing_operation_id=data["operation_id"],
        ),
    )


def prepare_worker(data):
    connection = data["connection"]

    path = Path(
        next(
            row[2]
            for row in connection.execute(
                "PRAGMA database_list"
            )
            if row[1] == "main"
        )
    ).resolve()

    assert path.is_relative_to(Path("/tmp"))

    assert any(
        part.startswith("pytest-")
        for part in path.parts
    )

    monkeypatch = data["monkeypatch"]

    monkeypatch.setattr(
        database,
        "DB_PATH",
        path,
    )

    monkeypatch.setenv(
        "ELDERBERRY_DB_PATH",
        str(path),
    )

    return AutomaticRecoveryWorker(
        connection=connection,
        process_lock=data["lock"],
    )


def assert_runtime_hold(data):
    event = data["connection"].execute("""
        SELECT status, reason
        FROM main.recovery_events
        WHERE event_id = ?
    """, (
        data["request"].event_id,
    )).fetchone()

    assert event is not None
    assert event[0] == "HOLD"
    assert isinstance(event[1], str)
    assert event[1].strip()

    history = data["repository"].get_history(
        data["operation_id"]
    )

    assert history[-1].status is JournalStatus.HOLD

    statuses = tuple(
        entry.status for entry in history
    )

    assert statuses[0] is JournalStatus.INTENT_RECORDED
    assert JournalStatus.DISPATCHING in statuses
    assert JournalStatus.RECONCILE_REQUIRED in statuses
    assert JournalStatus.VERIFIED not in statuses

    assert [
        entry.revision for entry in history
    ] == list(range(len(history)))

    assert len({
        entry.operation.operation_id
        for entry in history
    }) == 1

    assert data["trust"].load(
        fencing_operation_id=data["operation_id"],
    ) == data["evidence"]

    assert_no_authority(data)
    assert_lock(data)


def receipt_failure(data):
    save_trust(data)

    install_receipt_failure(data)

    try:
        execute_stubbed_submission(data)
    finally:
        remove_receipt_failure(data)

    assert_submission_uncertain(data)


def sdk_failure(data):
    save_trust(data)

    with Stubber(data["transport"]._eks) as stub:
        stub.add_client_error(
            "update_nodegroup_config",
            service_error_code="ServerException",
            service_message="Isolated SDK failure",
            http_status_code=500,
            expected_params=data["plan"].parameters,
        )

        try:
            submit(data)
        except Exception:
            pass

        stub.assert_no_pending_responses()

    assert guard_record(data)["state"] == (
        "RECONCILE_REQUIRED"
    )

    assert latest(data).status is not (
        JournalStatus.VERIFIED
    )


def test_receipt_failure_runtime_hold(sdk_context):
    data = sdk_context

    receipt_failure(data)

    worker = prepare_worker(data)
    calls = deny_transport(data)

    run_runtime_cycle(worker)

    assert calls == []

    assert_runtime_hold(data)


def test_sdk_failure_runtime_hold(sdk_context):
    data = sdk_context

    sdk_failure(data)

    worker = prepare_worker(data)
    calls = deny_transport(data)

    run_runtime_cycle(worker)

    assert calls == []

    assert_runtime_hold(data)


def test_runtime_hold_second_cycle_no_retry(
    sdk_context,
):
    data = sdk_context

    receipt_failure(data)

    worker = prepare_worker(data)
    calls = deny_transport(data)

    run_runtime_cycle(worker)

    assert_runtime_hold(data)

    before = snapshot(data)

    run_runtime_cycle(worker)

    assert calls == []
    assert snapshot(data) == before

    assert_runtime_hold(data)


def test_runtime_hold_worker_recreation(
    sdk_context,
):
    data = sdk_context

    sdk_failure(data)

    worker = prepare_worker(data)
    calls = deny_transport(data)

    run_runtime_cycle(worker)

    assert_runtime_hold(data)

    before = snapshot(data)

    recreated = prepare_worker(data)

    assert recreated is not worker

    run_runtime_cycle(recreated)

    assert calls == []
    assert snapshot(data) == before

    assert_runtime_hold(data)


def test_runtime_hold_preserves_submission_evidence(
    sdk_context,
):
    data = sdk_context

    receipt_failure(data)

    before_guard = guard_record(data)
    before_record = aws_record(data)

    worker = prepare_worker(data)
    calls = deny_transport(data)

    run_runtime_cycle(worker)

    assert calls == []

    assert_runtime_hold(data)

    after_guard = guard_record(data)
    after_record = aws_record(data)

    assert after_guard is not None
    assert after_record is not None

    assert after_guard["retry_authorized"] is False
    assert after_record["retry_authorized"] is False

    if before_guard["update_id"] is not None:
        assert after_guard["update_id"] == (
            before_guard["update_id"]
        )

    if before_record["update_id"] is not None:
        assert after_record["update_id"] == (
            before_record["update_id"]
        )

    assert_no_authority(data)
