from dataclasses import replace

import pytest

from app.services import recovery_runtime_safety_provider
from app.services.recovery_runtime_safety_provider import (
    RuntimeSafetyProvider,
)
from app.services.recovery_stage_safety import (
    RecoveryStageSafetyService,
)

from test_multistage_atomic_advancement import (
    scenario,
    dns_updated,
    multistage,
    advance,
)
from test_durable_stage_evidence_atomicity import context


@pytest.fixture
def dependencies():
    return {
        "configured_fencing_target_id":
            "synthetic-fencing-target",
        "provider": object(),
        "promotion_gate": object(),
        "write_gate": object(),
        "dns_gate": object(),
        "write_evidence_provider": lambda **kwargs: None,
        "dns_evidence_provider": lambda **kwargs: None,
        "external_gate": object(),
        "external_evidence_provider": lambda **kwargs: None,
        "probe": object(),
    }


@pytest.mark.parametrize(
    "field",
    [
        "write_evidence_provider",
        "dns_evidence_provider",
        "external_evidence_provider",
    ],
)
def test_missing_evidence_provider(dependencies, field):
    dependencies[field] = None

    with pytest.raises(TypeError):
        RuntimeSafetyProvider(**dependencies)


@pytest.mark.parametrize(
    "field",
    ["external_gate", "probe"],
)
def test_missing_external_dependency(dependencies, field):
    dependencies[field] = None

    with pytest.raises(ValueError):
        RuntimeSafetyProvider(**dependencies)


@pytest.mark.parametrize(
    "mode",
    ["connected", "verified", "invalid_dependencies"],
)
def test_runtime_safety_provider(
    multistage,
    monkeypatch,
    dependencies,
    mode,
):
    data = multistage
    ctx = data["context"]

    connection = ctx["connection"]
    lock = ctx["lock"]
    journal = ctx["journal"]

    if mode == "verified":
        entry = journal.get_latest(
            data["request"].operation_id
        )

    else:
        with monkeypatch.context() as fixture_patch:
            fixture_patch.setattr(
                data["worker"],
                "_assert_external_service_live_interlock",
                lambda **kwargs: None,
            )

            advance(data)

        entry = journal.get_latest(
            data["successor"].operation_id
        )

    provider = RuntimeSafetyProvider(**dependencies)

    calls = []
    synthetic_service = object()

    def synthetic_constructor(**kwargs):
        calls.append(kwargs)
        return synthetic_service

    if mode != "invalid_dependencies":
        monkeypatch.setattr(
            recovery_runtime_safety_provider,
            "RecoveryStageSafetyService",
            synthetic_constructor,
        )

    before = "\n".join(connection.iterdump())

    kwargs = {
        "successor": entry,
        "connection": connection,
        "process_lock": lock,
    }

    if mode == "verified":
        with pytest.raises(PermissionError):
            provider(**kwargs)

        assert calls == []

    elif mode == "invalid_dependencies":
        from app.services.recovery_stage_safety import (
            StageSafetyError,
        )

        with pytest.raises(StageSafetyError):
            provider(**kwargs)

    else:
        result = provider(**kwargs)

        assert result == {
            "safety_service": synthetic_service,
            "probe": dependencies["probe"],
        }

        assert len(calls) == 1

        expected = {
            key: value
            for key, value in dependencies.items()
            if key != "probe"
        }

        expected.update({
            "connection": connection,
            "process_lock": lock,
            "lock_acquired_at":
                entry.operation.lock_acquired_at,
        })

        assert calls[0] == expected

    assert "\n".join(connection.iterdump()) == before
    assert not connection.in_transaction

    lock.assert_owned()


@pytest.mark.parametrize("invalid", [False, 123, object()])
def test_invalid_verification_provider(dependencies, invalid):
    dependencies["verification_provider"] = invalid

    with pytest.raises(
        TypeError,
        match="Invalid verification provider",
    ):
        RuntimeSafetyProvider(**dependencies)


def test_configured_verification_provider(dependencies):
    def verify(**kwargs):
        raise AssertionError(
            "Provider must not run during construction"
        )

    dependencies["verification_provider"] = verify

    provider = RuntimeSafetyProvider(**dependencies)

    assert provider.verification_provider is verify
