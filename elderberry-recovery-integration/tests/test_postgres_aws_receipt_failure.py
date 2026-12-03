import sqlite3

import pytest

from botocore.stub import Stubber

from app.models.recovery_execution_journal import (
    JournalStatus,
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


def install_receipt_failure(data):
    connection = data["connection"]

    tables = connection.execute("""
        SELECT name, sql
        FROM main.sqlite_master
        WHERE type = 'table'
    """).fetchall()

    candidates = []

    for name, sql in tables:
        if not sql:
            continue

        if "aws" not in name.lower():
            continue

        if "RECEIPT_RECORDED" not in sql:
            continue

        quoted = '"' + name.replace('"', '""') + '"'

        columns = {
            row[1]
            for row in connection.execute(
                f"PRAGMA main.table_info({quoted})"
            )
        }

        if {"operation_id", "state"} <= columns:
            candidates.append(quoted)

    assert len(candidates) == 1, candidates

    table = candidates[0]

    connection.execute(f"""
        CREATE TRIGGER main.injected_receipt_failure
        BEFORE UPDATE ON {table}
        WHEN NEW.state = 'RECEIPT_RECORDED'
        BEGIN
            SELECT RAISE(
                ABORT,
                'Injected durable receipt failure'
            );
        END
    """)

    connection.commit()

    assert not connection.in_transaction


def remove_receipt_failure(data):
    connection = data["connection"]

    connection.execute("""
        DROP TRIGGER main.injected_receipt_failure
    """)

    connection.commit()


def execute_stubbed_submission(data):
    with Stubber(data["transport"]._eks) as stub:
        stub.add_response(
            "update_nodegroup_config",
            data["response"],
            data["plan"].parameters,
        )

        error = None

        try:
            submit(data)
        except Exception as exc:
            error = exc

        # Proves the SDK response was consumed.
        # A failure before submission must fail this test.
        stub.assert_no_pending_responses()

    return error


def assert_submission_uncertain(data):
    guard = guard_record(data)

    assert guard is not None

    assert guard["state"] in {
        "SUBMISSION_STARTED",
        "RECONCILE_REQUIRED",
        "RECEIPT_CONFIRMED",
    }

    assert aws_record(data)["state"] != (
        "RECEIPT_RECORDED"
    )

    assert latest(data).status is not (
        JournalStatus.VERIFIED
    )

    assert_no_authority(data)


def interrupt_stage(data):
    data["stage"].interrupt_stage(
        request=data["request"],
        reason="AWS_RECEIPT_PERSISTENCE_REVIEW_REQUIRED",
    )


def assert_event_hold(data):
    connection = data["connection"]

    row = connection.execute("""
        SELECT status, reason
        FROM main.recovery_events
        WHERE event_id = ?
    """, (
        data["request"].event_id,
    )).fetchone()

    assert row is not None
    assert row[0] == "HOLD"

    assert row[1] == (
        "AWS_RECEIPT_PERSISTENCE_REVIEW_REQUIRED"
    )

    assert latest(data).status is JournalStatus.HOLD

    history = data["repository"].get_history(
        data["operation_id"]
    )

    statuses = [
        entry.status for entry in history
    ]

    assert JournalStatus.DISPATCHING in statuses
    assert JournalStatus.RECONCILE_REQUIRED in statuses
    assert JournalStatus.VERIFIED not in statuses
    assert statuses[-1] is JournalStatus.HOLD

    assert_lock(data)


def assert_no_resubmission(data):
    before_guard = guard_record(data)
    before_record = aws_record(data)

    before_history = data["repository"].get_history(
        data["operation_id"]
    )

    calls = deny_transport(data)

    with pytest.raises(Exception):
        submit(data)

    assert calls == []

    assert guard_record(data) == before_guard
    assert aws_record(data) == before_record

    assert data["repository"].get_history(
        data["operation_id"]
    ) == before_history

    assert_no_authority(data)


def test_receipt_storage_failure(sdk_context):
    data = sdk_context

    save_trust(data)

    install_receipt_failure(data)

    try:
        execute_stubbed_submission(data)
    finally:
        remove_receipt_failure(data)

    assert_submission_uncertain(data)


def test_receipt_failure_cannot_retry(sdk_context):
    data = sdk_context

    save_trust(data)

    install_receipt_failure(data)

    try:
        execute_stubbed_submission(data)
    finally:
        remove_receipt_failure(data)

    assert_submission_uncertain(data)
    assert_no_resubmission(data)


def test_receipt_failure_stage_hold(sdk_context):
    data = sdk_context

    save_trust(data)

    install_receipt_failure(data)

    try:
        execute_stubbed_submission(data)
    finally:
        remove_receipt_failure(data)

    assert_submission_uncertain(data)

    interrupt_stage(data)

    assert_event_hold(data)


def test_receipt_failure_hold_cannot_retry(sdk_context):
    data = sdk_context

    save_trust(data)

    install_receipt_failure(data)

    try:
        execute_stubbed_submission(data)
    finally:
        remove_receipt_failure(data)

    assert_submission_uncertain(data)

    interrupt_stage(data)

    assert_event_hold(data)
    assert_no_resubmission(data)


def test_sdk_error_stage_hold(sdk_context):
    data = sdk_context

    save_trust(data)

    with Stubber(data["transport"]._eks) as stub:
        stub.add_client_error(
            "update_nodegroup_config",
            service_error_code="ServerException",
            service_message="Isolated server failure",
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

    interrupt_stage(data)

    assert_event_hold(data)
    assert_no_resubmission(data)
