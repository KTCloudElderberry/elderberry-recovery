import pytest

from test_cloudflare_dns_executor import updated
from test_cloudflare_dns_verifier import observation

from test_cloudflare_durable_journal_integration import (
    context,
    scenario,
    durable_dns,
    persist_result,
    snapshot,
    assert_boundary,
)

from test_recovery_runtime_verifier_factory import (
    trusted_runtime_config,
    service_scenario,
    service_target,
)

from app.services.recovery_runtime_verifier_factory import (
    RuntimeVerificationProvider,
    CloudflareDNSVerifier,
)

from app.models.cloudflare_dns import (
    CloudflareDNSExecutionResult,
    CloudflareDNSExecutionStatus,
)

from app.models.recovery_execution_journal import (
    JournalStatus,
    STAGE_ORDER,
)


@pytest.fixture
def verification_context(
    durable_dns,
    trusted_runtime_config,
):

    data = durable_dns

    def unexpected_postgres(**kwargs):
        pytest.fail(
            "DNS verification must not collect PostgreSQL identity"
        )

    provider = RuntimeVerificationProvider(
        runtime_config=trusted_runtime_config,
        postgres_identity_provider=unexpected_postgres,
        dns_execution_provider=data["provider"],
    )

    data["verification_provider"] = provider
    data["runtime_config"] = trusted_runtime_config

    return data


def arguments(data, submitted):

    return {
        "successor": data["intent"],
        "submitted": submitted,
        "dispatch_result": {
            "operation_id":
                submitted.operation.operation_id,
            "stage": STAGE_ORDER[3].value,
            "processed_action": "PREPARE_STAGE",
            "automatic_retry_authorized": False,
        },
    }


def assert_result(data, submitted, result):

    assert set(result) == {
        "verifier",
        "execution",
        "expected_system_identifier",
    }

    assert type(result["verifier"]) is (
        CloudflareDNSVerifier
    )

    assert result["expected_system_identifier"] is None

    execution = result["execution"]

    assert type(execution) is (
        CloudflareDNSExecutionResult
    )

    assert execution.status is (
        CloudflareDNSExecutionStatus.UPDATED
    )

    assert execution.request == data["request"]

    assert execution.executor == "live:cloudflare-dns"

    assert execution.completed_at == (
        submitted.execution_completed_at
    )

    assert execution.api_success_confirmed is True
    assert execution.update_confirmed is True

    assert execution.reason == (
        "DNS_UPDATE_ACCEPTED_NOT_VERIFIED"
    )

    assert_boundary(data, submitted)

    assert submitted.status is (
        JournalStatus.RESULT_RECORDED
    )


def test_durable_verifier_construction(
    verification_context,
):

    data = verification_context
    submitted = persist_result(data)

    before = snapshot(data)

    result = data["verification_provider"](
        **arguments(data, submitted)
    )

    assert_result(data, submitted, result)

    assert snapshot(data) == before


@pytest.mark.parametrize(
    "mode",
    [
        "missing",
        "started",
        "wrong_operation",
        "unconfirmed_update",
        "wrong_reference",
    ],
)
def test_invalid_receipt_blocks_verifier(
    verification_context,
    mode,
):

    data = verification_context
    submitted = persist_result(data, mode)

    before = snapshot(data)

    with pytest.raises(PermissionError):
        data["verification_provider"](
            **arguments(data, submitted)
        )

    assert snapshot(data) == before
    assert_boundary(data, submitted)


@pytest.mark.parametrize(
    "field,value",
    [
        ("operation_id", "wrong-operation"),
        ("stage", "INVALID_STAGE"),
        ("processed_action", "RETRY"),
        ("automatic_retry_authorized", True),
    ],
)
def test_invalid_dispatch_blocks_verifier(
    verification_context,
    field,
    value,
):

    data = verification_context
    submitted = persist_result(data)

    kwargs = arguments(data, submitted)
    kwargs["dispatch_result"][field] = value

    before = snapshot(data)

    with pytest.raises((PermissionError, ValueError)):
        data["verification_provider"](**kwargs)

    assert snapshot(data) == before
    assert_boundary(data, submitted)


def test_stale_submission_blocks_verifier(
    verification_context,
):

    data = verification_context
    submitted = persist_result(data)

    kwargs = arguments(data, submitted)
    kwargs["submitted"] = data["dispatch"]

    before = snapshot(data)

    with pytest.raises((PermissionError, ValueError)):
        data["verification_provider"](**kwargs)

    assert snapshot(data) == before
    assert_boundary(data, submitted)


def test_process_lock_loss_blocks_verifier(
    verification_context,
):

    data = verification_context
    submitted = persist_result(data)

    lock = data["context"]["lock"]

    before = snapshot(data)

    lock.release()

    try:
        with pytest.raises((PermissionError, RuntimeError)):
            data["verification_provider"](
                **arguments(data, submitted)
            )
    finally:
        lock.acquire()

    assert snapshot(data) == before
    assert_boundary(data, submitted)


def test_repeated_verifier_construction_is_read_only(
    verification_context,
):

    data = verification_context
    submitted = persist_result(data)

    before = snapshot(data)

    first = data["verification_provider"](
        **arguments(data, submitted)
    )

    second = data["verification_provider"](
        **arguments(data, submitted)
    )

    assert_result(data, submitted, first)
    assert_result(data, submitted, second)

    assert first["execution"] == second["execution"]

    assert snapshot(data) == before
