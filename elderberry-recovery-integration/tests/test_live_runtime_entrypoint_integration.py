from unittest.mock import Mock

import pytest

from test_recovery_live_env import (
    config,
    sections,
    environment,
    observation,
    scenario,
    service_scenario,
    service_target,
    updated,
)

from app.services.recovery_live_env import (
    load_live_runtime_config,
)
from app.services.recovery_live_evidence_provider import (
    build_live_evidence_providers,
)
from app.services.recovery_bound_runtime import (
    BoundRuntimeProvider,
)
from tools import run_bound_recovery_worker as entry


def prepare(sections, environment):
    return load_live_runtime_config(
        previous_record=sections["dns"]["previous_record"],
        desired_record=sections["dns"]["desired_record"],
        external_target=sections["external"]["target"],
        environ=environment,
    )


def test_configuration_to_worker(
    monkeypatch, sections, environment
):
    runtime_config = prepare(
        sections, environment
    )

    collectors = [Mock() for _ in range(3)]

    providers = build_live_evidence_providers(
        runtime_config=runtime_config,
        write_collector=collectors[0],
        dns_collector=collectors[1],
        external_collector=collectors[2],
    )

    worker = Mock()

    monkeypatch.setattr(
        entry, "worker_main", worker
    )

    result = entry.run_bound_worker(
        runtime_config=runtime_config,
        provider=Mock(),
        probe=Mock(),
        approved=True,
        **providers,
    )

    assert result is worker.return_value

    worker.assert_called_once()

    kwargs = worker.call_args.kwargs

    assert kwargs["runtime_config"] is runtime_config

    assert type(
        kwargs["dispatch_provider"]
    ) is BoundRuntimeProvider

    for collector in collectors:
        collector.assert_not_called()


def test_missing_config_prevents_worker(
    monkeypatch, sections, environment
):
    worker = Mock()

    monkeypatch.setattr(
        entry, "worker_main", worker
    )

    environment.pop(next(iter(environment)))

    with pytest.raises(ValueError):
        prepare(sections, environment)

    worker.assert_not_called()


def test_missing_evidence_prevents_acceptance(
    sections, environment
):
    runtime_config = prepare(
        sections, environment
    )

    providers = build_live_evidence_providers(
        runtime_config=runtime_config,
        write_collector=lambda request: None,
        dns_collector=lambda request: None,
        external_collector=lambda request: None,
    )

    for provider in providers.values():
        with pytest.raises(
            PermissionError,
            match="LIVE_EVIDENCE_UNAVAILABLE",
        ):
            provider(object())
