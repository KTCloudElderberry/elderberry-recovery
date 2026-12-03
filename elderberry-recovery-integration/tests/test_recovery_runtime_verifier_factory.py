import pytest

from app.models.recovery_execution_journal import STAGE_ORDER

from app.services.recovery_runtime_verifier_factory import (
    RuntimeVerificationProvider,
    build_runtime_verifier,
)

from app.services.recovery_runtime_config import (
    RecoveryRuntimeConfig,
)

from app.services.cnpg_promotion_verifier import (
    CNPGPromotionVerifier,
)

from app.services.postgres_write_verifier import (
    PostgresWriteVerifier,
)

from app.services.cloudflare_dns_verifier import (
    CloudflareDNSVerifier,
)


@pytest.mark.parametrize(
    "invalid",
    [None, {}, object()],
)
def test_invalid_runtime_configuration(invalid):
    with pytest.raises(TypeError):
        build_runtime_verifier(
            runtime_config=invalid,
            stage=STAGE_ORDER[1],
        )


@pytest.mark.parametrize(
    "invalid",
    [None, {}, object()],
)
def test_invalid_provider_configuration(invalid):
    with pytest.raises(TypeError):
        RuntimeVerificationProvider(
            runtime_config=invalid,
            postgres_identity_provider=lambda **kwargs: None,
            dns_execution_provider=lambda **kwargs: None,
        )


@pytest.mark.parametrize(
    "field",
    [
        "postgres_identity_provider",
        "dns_execution_provider",
    ],
)
def test_missing_evidence_provider(field):
    config = object.__new__(RecoveryRuntimeConfig)

    kwargs = {
        "runtime_config": config,
        "postgres_identity_provider":
            lambda **kwargs: None,
        "dns_execution_provider":
            lambda **kwargs: None,
    }

    kwargs[field] = None

    with pytest.raises(TypeError):
        RuntimeVerificationProvider(**kwargs)


from app.services.recovery_runtime_config import (
    build_runtime_config,
)

from test_cloudflare_dns_verifier import observation
from test_cloudflare_dns_safety import scenario
from test_external_service_safety import service_scenario
from test_external_service_verification_model import service_target
from test_cloudflare_dns_executor import updated


@pytest.fixture
def trusted_runtime_config(service_scenario):
    return build_runtime_config(
        external_safety_config=service_scenario["config"],
        primary_instance="synthetic-primary-1",
    )


@pytest.mark.parametrize(
    "stage, expected_type",
    [
        (STAGE_ORDER[1], CNPGPromotionVerifier),
        (STAGE_ORDER[2], PostgresWriteVerifier),
        (STAGE_ORDER[3], CloudflareDNSVerifier),
    ],
)
def test_actual_verifier_construction(
    trusted_runtime_config,
    stage,
    expected_type,
):
    verifier = build_runtime_verifier(
        runtime_config=trusted_runtime_config,
        stage=stage,
    )

    assert type(verifier) is expected_type


@pytest.mark.parametrize(
    "stage",
    [
        None,
        "invalid",
        STAGE_ORDER[0],
        STAGE_ORDER[4],
    ],
)
def test_unsupported_verification_stage(
    trusted_runtime_config,
    stage,
):
    with pytest.raises(PermissionError):
        build_runtime_verifier(
            runtime_config=trusted_runtime_config,
            stage=stage,
        )


def test_provider_construction_does_not_collect_evidence(
    trusted_runtime_config,
):
    def unexpected(**kwargs):
        pytest.fail(
            "Evidence provider called during construction"
        )

    provider = RuntimeVerificationProvider(
        runtime_config=trusted_runtime_config,
        postgres_identity_provider=unexpected,
        dns_execution_provider=unexpected,
    )

    assert provider.runtime_config is trusted_runtime_config
    assert provider.postgres_identity_provider is unexpected
    assert provider.dns_execution_provider is unexpected


from datetime import datetime, timezone
from types import SimpleNamespace

from app.models.recovery_execution_journal import (
    JournalStatus,
    SUCCESS_OUTCOMES,
    JournalExecutionOutcome,
)


@pytest.fixture
def provider_context(trusted_runtime_config):
    calls = []

    def postgres_identity(**kwargs):
        calls.append(("postgres", kwargs))
        return "123456789"

    def dns_execution(**kwargs):
        calls.append(("dns", kwargs))
        return None

    provider = RuntimeVerificationProvider(
        runtime_config=trusted_runtime_config,
        postgres_identity_provider=postgres_identity,
        dns_execution_provider=dns_execution,
    )

    def context(stage):
        operation = SimpleNamespace(
            operation_id="synthetic-operation",
            event_id="synthetic-event",
            incident_id="synthetic-incident",
            stage=stage,
        )

        executor = {
            STAGE_ORDER[1]: "live:cnpg-sdk",
            STAGE_ORDER[2]: "live:postgres-writer",
            STAGE_ORDER[3]: "live:cloudflare-dns",
        }[stage]

        successor = SimpleNamespace(
            operation=operation,
            status=JournalStatus.INTENT_RECORDED,
            revision=0,
        )

        submitted = SimpleNamespace(
            operation=operation,
            status=JournalStatus.RESULT_RECORDED,
            revision=2,
            outcome=SUCCESS_OUTCOMES[stage],
            executor=executor,
            execution_completed_at=datetime.now(
                timezone.utc
            ),
            execution_evidence_reference=(
                "synthetic:execution:evidence"
            ),
        )

        dispatch_result = {
            "operation_id": operation.operation_id,
            "stage": stage.value,
            "processed_action": "PREPARE_STAGE",
            "automatic_retry_authorized": False,
        }

        return {
            "successor": successor,
            "submitted": submitted,
            "dispatch_result": dispatch_result,
        }

    return provider, context, calls


@pytest.mark.parametrize(
    "stage, verifier_type, identity",
    [
        (
            STAGE_ORDER[1],
            CNPGPromotionVerifier,
            None,
        ),
        (
            STAGE_ORDER[2],
            PostgresWriteVerifier,
            "123456789",
        ),
    ],
)
def test_provider_successful_execution(
    provider_context,
    stage,
    verifier_type,
    identity,
):
    provider, context, calls = provider_context

    kwargs = context(stage)
    result = provider(**kwargs)

    assert set(result) == {
        "verifier",
        "execution",
        "expected_system_identifier",
    }

    assert type(result["verifier"]) is verifier_type
    assert result["execution"] is None
    assert result["expected_system_identifier"] == identity

    if stage is STAGE_ORDER[1]:
        assert calls == []
    else:
        assert calls == [
            (
                "postgres",
                {
                    "operation":
                        kwargs["successor"].operation,
                    "submitted":
                        kwargs["submitted"],
                },
            )
        ]


@pytest.mark.parametrize(
    "stage",
    STAGE_ORDER[1:4],
)
@pytest.mark.parametrize(
    "field, invalid",
    [
        ("outcome", JournalExecutionOutcome.FAILED),
        ("outcome", JournalExecutionOutcome.UNKNOWN),
        ("executor", "internal:fallback"),
        ("execution_completed_at", None),
        ("execution_evidence_reference", None),
        ("execution_evidence_reference", ""),
    ],
)
def test_unsuccessful_execution_blocks_verification(
    provider_context,
    stage,
    field,
    invalid,
):
    provider, context, calls = provider_context

    kwargs = context(stage)
    setattr(kwargs["submitted"], field, invalid)

    with pytest.raises(
        PermissionError,
        match="Successful durable execution evidence required",
    ):
        provider(**kwargs)

    assert calls == []


@pytest.mark.parametrize(
    "field, invalid",
    [
        ("operation_id", "different-operation"),
        ("stage", "different-stage"),
        ("processed_action", "UNEXPECTED"),
        ("automatic_retry_authorized", True),
    ],
)
def test_invalid_dispatch_result_blocks_verification(
    provider_context,
    field,
    invalid,
):
    provider, context, calls = provider_context

    kwargs = context(STAGE_ORDER[2])
    kwargs["dispatch_result"][field] = invalid

    with pytest.raises(
        PermissionError,
        match="Invalid dispatch result context",
    ):
        provider(**kwargs)

    assert calls == []


@pytest.mark.parametrize(
    "invalid",
    [
        None,
        "",
        "0",
        "１２３",
        123,
        "18446744073709551616",
    ],
)
def test_provider_invalid_postgres_identity(
    provider_context,
    invalid,
):
    from dataclasses import replace

    provider, context, calls = provider_context

    provider = replace(
        provider,
        postgres_identity_provider=lambda **kwargs: invalid,
    )

    with pytest.raises(
        PermissionError,
        match="Trusted PostgreSQL identity unavailable",
    ):
        provider(**context(STAGE_ORDER[2]))

    assert calls == []


def test_provider_missing_dns_execution(
    provider_context,
):
    provider, context, calls = provider_context

    with pytest.raises(
        PermissionError,
        match="Durable DNS execution evidence mismatch",
    ):
        provider(**context(STAGE_ORDER[3]))

    assert len(calls) == 1
    assert calls[0][0] == "dns"
