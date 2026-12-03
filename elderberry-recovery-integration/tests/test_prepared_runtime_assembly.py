from inspect import signature

import pytest

from test_recovery_runtime_assembly import (
    config,
    dependencies,
)

from app.services.recovery_runtime_assembly import (
    RecoveryRuntimeAssembly,
)

from tools.prepare_live_runtime import (
    prepare_runtime,
    main,
)

from tools.run_recovery_worker import (
    main as worker_main,
)


def assemble(dependencies):
    values = dict(dependencies)
    runtime_config = values.pop("runtime_config")

    return prepare_runtime(
        runtime_config=runtime_config,
        dependencies=values,
    )


def test_prepared_assembly(dependencies):
    result = assemble(dependencies)

    assert type(result) is RecoveryRuntimeAssembly

    assert result.runtime_config is (
        dependencies["runtime_config"]
    )

    verifier = (
        result.dispatch_provider.verification_provider
    )

    assert verifier.runtime_config is result.runtime_config

    assert verifier.postgres_identity_provider is (
        dependencies["postgres_identity_provider"]
    )

    assert verifier.dns_execution_provider is (
        dependencies["dns_execution_provider"]
    )


def test_worker_interface(dependencies):
    result = assemble(dependencies)

    bound = signature(worker_main).bind(
        **result.main_kwargs()
    )

    assert bound.arguments["runtime_config"] is (
        result.runtime_config
    )

    assert bound.arguments["dispatch_provider"] is (
        result.dispatch_provider
    )


@pytest.mark.parametrize(
    "name",
    [
        "configured_fencing_target_id",
        "provider",
        "promotion_gate",
        "write_gate",
        "dns_gate",
        "write_evidence_provider",
        "dns_evidence_provider",
        "external_gate",
        "external_evidence_provider",
        "probe",
        "postgres_identity_provider",
        "dns_execution_provider",
    ],
)
def test_missing_dependency(dependencies, name):
    dependencies.pop(name)

    with pytest.raises(ValueError):
        assemble(dependencies)


def test_unknown_dependency(dependencies):
    dependencies["unexpected"] = object()

    with pytest.raises(ValueError):
        assemble(dependencies)


def test_no_evidence_collection(dependencies):
    calls = []

    def forbidden(**kwargs):
        calls.append(kwargs)
        raise AssertionError("Unexpected evidence access")

    for name in (
        "write_evidence_provider",
        "dns_evidence_provider",
        "external_evidence_provider",
        "postgres_identity_provider",
        "dns_execution_provider",
    ):
        dependencies[name] = forbidden

    assemble(dependencies).main_kwargs()

    assert calls == []


def test_unapproved_startup_blocked():
    with pytest.raises(SystemExit, match="BLOCKED:"):
        main()
