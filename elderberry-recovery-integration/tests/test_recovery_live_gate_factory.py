import pytest

from test_recovery_runtime_assembly import (
    dependencies,
)

from test_recovery_runtime_verifier_factory import (
    observation,
    scenario,
    service_scenario,
    service_target,
    updated,
)

from app.services.recovery_runtime_config import (
    build_runtime_config,
)


@pytest.fixture
def config(service_scenario):
    return build_runtime_config(
        external_safety_config=service_scenario["config"],
    )


from app.services.recovery_live_gate_factory import (
    build_live_gate_dependencies,
    build_bound_live_runtime,
)
from app.services.recovery_bound_runtime import (
    BoundRuntimeProvider,
)


def test_actual_gate_construction(config):
    gates = build_live_gate_dependencies(
        runtime_config=config,
    )

    external = config.external_safety_config
    dns = external.dns_config
    write = dns.write_config
    promotion = write.promotion_config

    assert gates["promotion_gate"]._config is promotion
    assert gates["write_gate"]._config is write
    assert gates["dns_gate"]._config is dns
    assert gates["external_gate"]._config is external

    assert (
        gates["configured_fencing_target_id"]
        == promotion.primary_target_id
    )


def test_bound_runtime_construction(dependencies):
    names = (
        "runtime_config",
        "provider",
        "write_evidence_provider",
        "dns_evidence_provider",
        "external_evidence_provider",
        "probe",
    )

    values = {
        name: dependencies[name]
        for name in names
    }

    runtime = build_bound_live_runtime(**values)

    assert type(runtime) is BoundRuntimeProvider
    assert (
        runtime.main_kwargs()["runtime_config"]
        is values["runtime_config"]
    )


def test_invalid_configuration():
    with pytest.raises(TypeError):
        build_live_gate_dependencies(
            runtime_config=None,
        )
