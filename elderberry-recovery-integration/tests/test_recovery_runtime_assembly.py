from dataclasses import replace
from inspect import signature

import pytest

from app.services.recovery_runtime_assembly import (
    RecoveryRuntimeAssembly,
    build_runtime_assembly,
)
from app.services.recovery_runtime_config import (
    RecoveryRuntimeConfig,
)
from app.services.recovery_runtime_safety_provider import (
    RuntimeSafetyProvider,
)
from app.services.recovery_runtime_verifier_factory import (
    RuntimeVerificationProvider,
)
from tools.run_recovery_worker import main


def unavailable_evidence(**kwargs):
    raise PermissionError("Test evidence unavailable")


@pytest.fixture
def config():
    # Composition-only fixture.
    # No infrastructure identity or execution evidence is fabricated.
    return object.__new__(RecoveryRuntimeConfig)


@pytest.fixture
def dependencies(config):
    return {
        "runtime_config": config,
        "configured_fencing_target_id": "isolated-test",
        "provider": object(),
        "promotion_gate": object(),
        "write_gate": object(),
        "dns_gate": object(),
        "write_evidence_provider": unavailable_evidence,
        "dns_evidence_provider": unavailable_evidence,
        "external_gate": object(),
        "external_evidence_provider": unavailable_evidence,
        "probe": object(),
        "postgres_identity_provider": unavailable_evidence,
        "dns_execution_provider": unavailable_evidence,
    }


def test_runtime_assembly_composition(dependencies):
    assembly = build_runtime_assembly(**dependencies)

    assert type(assembly) is RecoveryRuntimeAssembly

    safety = assembly.dispatch_provider
    verification = safety.verification_provider

    assert type(safety) is RuntimeSafetyProvider
    assert type(verification) is RuntimeVerificationProvider

    assert assembly.runtime_config is dependencies["runtime_config"]
    assert verification.runtime_config is assembly.runtime_config

    assert verification.postgres_identity_provider is (
        dependencies["postgres_identity_provider"]
    )

    assert verification.dns_execution_provider is (
        dependencies["dns_execution_provider"]
    )


def test_runtime_entrypoint_interface(dependencies):
    assembly = build_runtime_assembly(**dependencies)

    kwargs = assembly.main_kwargs()

    assert set(kwargs) == {
        "runtime_config",
        "dispatch_provider",
    }

    bound = signature(main).bind(**kwargs)

    assert bound.arguments["runtime_config"] is (
        assembly.runtime_config
    )

    assert bound.arguments["dispatch_provider"] is (
        assembly.dispatch_provider
    )


@pytest.mark.parametrize(
    "name",
    [
        "provider",
        "promotion_gate",
        "write_gate",
        "dns_gate",
        "external_gate",
        "probe",
    ],
)
def test_missing_runtime_dependency_blocked(
    dependencies, name,
):
    dependencies[name] = None

    with pytest.raises(ValueError):
        build_runtime_assembly(**dependencies)


@pytest.mark.parametrize(
    "name",
    [
        "write_evidence_provider",
        "dns_evidence_provider",
        "external_evidence_provider",
        "postgres_identity_provider",
        "dns_execution_provider",
    ],
)
@pytest.mark.parametrize("invalid", [None, False, object()])
def test_invalid_evidence_provider_blocked(
    dependencies, name, invalid,
):
    dependencies[name] = invalid

    with pytest.raises(TypeError):
        build_runtime_assembly(**dependencies)


def test_invalid_runtime_config_blocked(dependencies):
    dependencies["runtime_config"] = object()

    with pytest.raises(TypeError):
        build_runtime_assembly(**dependencies)


def test_missing_verification_provider_blocked(dependencies):
    assembly = build_runtime_assembly(**dependencies)

    safety = replace(
        assembly.dispatch_provider,
        verification_provider=None,
    )

    with pytest.raises(TypeError):
        RecoveryRuntimeAssembly(
            runtime_config=assembly.runtime_config,
            dispatch_provider=safety,
        )


def test_config_identity_mismatch_blocked(dependencies):
    assembly = build_runtime_assembly(**dependencies)

    another_config = object.__new__(RecoveryRuntimeConfig)

    with pytest.raises(PermissionError):
        RecoveryRuntimeAssembly(
            runtime_config=another_config,
            dispatch_provider=assembly.dispatch_provider,
        )


def test_invalid_fencing_target_blocked(dependencies):
    dependencies["configured_fencing_target_id"] = ""

    with pytest.raises(ValueError):
        build_runtime_assembly(**dependencies)


def test_assembly_does_not_collect_evidence(dependencies):
    calls = []

    def forbidden(**kwargs):
        calls.append(kwargs)
        raise AssertionError("Unexpected evidence collection")

    for name in (
        "write_evidence_provider",
        "dns_evidence_provider",
        "external_evidence_provider",
        "postgres_identity_provider",
        "dns_execution_provider",
    ):
        dependencies[name] = forbidden

    assembly = build_runtime_assembly(**dependencies)
    assembly.main_kwargs()

    assert calls == []
