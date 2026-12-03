from dataclasses import replace
from datetime import timedelta

import pytest

from botocore.stub import Stubber

from app.db.aws_submission_guard import (
    AWSSubmissionGuard,
)

from app.db.aws_fencing_record_repository import (
    AWSFencingRecordRepository,
)

from app.models.recovery_execution_journal import (
    JournalStatus,
)

from app.services.postgres_fencing_dispatch_trust import (
    FencingDispatchTrustValidator,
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
    assert_pre_submission_block,
    deny_transport,
)


def attempt_submission(data):
    try:
        return submit(data)
    except Exception as exc:
        return exc


def assert_reconciliation(data):
    guard = guard_record(data)

    assert guard is not None
    assert guard["state"] == "RECONCILE_REQUIRED"
    assert guard["update_id"] is None

    record = aws_record(data)

    assert record["state"] in {
        "PREPARED",
        "RECONCILE_REQUIRED",
    }

    assert record["update_id"] is None

    entry = latest(data)

    assert entry.status in {
        JournalStatus.DISPATCHING,
        JournalStatus.RESULT_RECORDED,
        JournalStatus.RECONCILE_REQUIRED,
        JournalStatus.HOLD,
    }

    assert entry.status is not JournalStatus.VERIFIED

    assert data["trust"].load(
        fencing_operation_id=data["operation_id"],
    ) == data["evidence"]

    assert_no_authority(data)


def assert_retry_blocked(data):
    before_guard = guard_record(data)
    before_record = aws_record(data)

    before_history = data["repository"].get_history(
        data["operation_id"]
    )

    calls = deny_transport(data)

    attempt_submission(data)

    assert calls == []

    assert guard_record(data) == before_guard
    assert aws_record(data) == before_record

    assert data["repository"].get_history(
        data["operation_id"]
    ) == before_history

    assert_no_authority(data)


def inject_final_validation_failure(
    data,
    *,
    mode,
):
    original = FencingDispatchTrustValidator.validate

    states = []

    def validate(self, **kwargs):
        guard = guard_record(data)

        state = (
            None if guard is None
            else guard["state"]
        )

        states.append(state)

        evidence = original(self, **kwargs)

        if state == "SUBMISSION_STARTED":
            if mode == "exception":
                raise PermissionError(
                    "Injected final trust rejection"
                )

            if mode == "changed":
                return replace(
                    evidence,
                    system_identifier="123456789",
                )

            raise AssertionError(
                "Unexpected failure mode"
            )

        return evidence

    data["monkeypatch"].setattr(
        FencingDispatchTrustValidator,
        "validate",
        validate,
    )

    return states


@pytest.mark.parametrize(
    "mode",
    ["exception", "changed"],
)
def test_final_trust_failure_reconciles(
    sdk_context,
    mode,
):
    data = sdk_context

    save_trust(data)

    states = inject_final_validation_failure(
        data,
        mode=mode,
    )

    calls = deny_transport(data)

    attempt_submission(data)

    assert states == [
        None,
        "SUBMISSION_STARTED",
    ]

    assert calls == []

    assert_reconciliation(data)


def test_sdk_access_denied_reconciles(
    sdk_context,
):
    data = sdk_context

    save_trust(data)

    with Stubber(data["transport"]._eks) as stub:
        stub.add_client_error(
            "update_nodegroup_config",
            service_error_code="AccessDeniedException",
            service_message="Isolated test rejection",
            http_status_code=403,
            expected_params=data["plan"].parameters,
        )

        attempt_submission(data)

        stub.assert_no_pending_responses()

    assert_reconciliation(data)


def test_sdk_server_error_reconciles(
    sdk_context,
):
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

        attempt_submission(data)

        stub.assert_no_pending_responses()

    assert_reconciliation(data)


def test_sdk_failure_cannot_be_retried(
    sdk_context,
):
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

        attempt_submission(data)

        stub.assert_no_pending_responses()

    assert_reconciliation(data)
    assert_retry_blocked(data)


def test_reconciliation_survives_repository_recreation(
    sdk_context,
):
    data = sdk_context

    save_trust(data)

    inject_final_validation_failure(
        data,
        mode="exception",
    )

    calls = deny_transport(data)

    attempt_submission(data)

    assert calls == []

    assert_reconciliation(data)

    expected_guard = guard_record(data)
    expected_record = aws_record(data)

    data["guard"] = AWSSubmissionGuard(
        connection=data["connection"],
        process_lock=data["lock"],
    )

    data["aws"] = AWSFencingRecordRepository(
        data["connection"]
    )

    assert guard_record(data) == expected_guard
    assert aws_record(data) == expected_record

    assert_retry_blocked(data)


def test_policy_disabled_after_guard_creation(
    sdk_context,
):
    data = sdk_context

    save_trust(data)

    original = FencingDispatchTrustValidator.validate

    states = []

    def validate(self, **kwargs):
        guard = guard_record(data)

        state = (
            None if guard is None
            else guard["state"]
        )

        states.append(state)

        if state == "SUBMISSION_STARTED":
            data["monkeypatch"].setenv(
                "ELDERBERRY_AUTO_EXECUTION_ENABLED",
                "false",
            )

        return original(self, **kwargs)

    data["monkeypatch"].setattr(
        FencingDispatchTrustValidator,
        "validate",
        validate,
    )

    calls = deny_transport(data)

    attempt_submission(data)

    assert states == [
        None,
        "SUBMISSION_STARTED",
    ]

    assert calls == []

    assert_reconciliation(data)


def test_stale_trust_before_submission(
    sdk_context,
):
    data = sdk_context

    save_trust(data)

    original = FencingDispatchTrustValidator._assert_fresh

    def reject_stale(*args, **kwargs):
        original(*args, **kwargs)

        raise PermissionError(
            "Injected stale trust rejection"
        )

    data["monkeypatch"].setattr(
        FencingDispatchTrustValidator,
        "_assert_fresh",
        reject_stale,
    )

    calls = deny_transport(data)

    with pytest.raises(
        (PermissionError, RuntimeError, ValueError)
    ):
        submit(data)

    assert calls == []

    assert_pre_submission_block(data)
