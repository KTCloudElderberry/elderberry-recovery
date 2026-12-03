import pytest

from app.services.recovery_runtime_config import (
    build_runtime_config,
)

from app.models.recovery_execution_journal import (
    STAGE_ORDER,
)

from test_cloudflare_dns_verifier import observation
from test_cloudflare_dns_safety import scenario
from test_external_service_safety import service_scenario
from test_external_service_verification_model import service_target
from test_cloudflare_dns_executor import updated


def test_build_trusted_runtime_config(service_scenario):
    external = service_scenario["config"]

    config = build_runtime_config(
        external_safety_config=external,
        primary_instance="synthetic-primary-1",
    )

    targets = config.cycle_kwargs()["successor_targets"]

    promotion = external.dns_config.write_config.promotion_config
    write = external.dns_config.write_config
    dns = external.dns_config

    assert set(targets) == {
        stage.value for stage in STAGE_ORDER[1:]
    }

    p = targets[STAGE_ORDER[1].value]
    w = targets[STAGE_ORDER[2].value]
    d = targets[STAGE_ORDER[3].value]
    e = targets[STAGE_ORDER[4].value]

    assert p == {
        "kubernetes_cluster_id":
            promotion.kubernetes_cluster_id,
        "namespace": promotion.namespace,
        "cluster_name": promotion.cluster_name,
        "cluster_uid": promotion.cluster_uid,
    }

    assert all(w[key] == value for key, value in p.items())

    assert w["primary_instance"] == "synthetic-primary-1"
    assert w["database_target_id"] == write.database_target_id
    assert w["database_name"] == write.database_name
    assert w["probe_schema"] == write.probe_schema
    assert w["probe_table"] == write.probe_table

    assert d["zone_name"] == dns.zone_name
    assert d["previous_record"] == dns.previous_record
    assert d["desired_record"] == dns.desired_record

    assert e["target"] == external.target

    assert (
        config.cycle_kwargs()["external_safety_config"]
        is external
    )

    w["database_name"] = "unexpected"

    assert (
        config.cycle_kwargs()["successor_targets"]
        [STAGE_ORDER[2].value]["database_name"]
        == write.database_name
    )


@pytest.mark.parametrize(
    "value",
    [None, {}, True, "invalid"],
)
def test_invalid_trust_config(value):
    with pytest.raises(TypeError):
        build_runtime_config(
            external_safety_config=value,
            primary_instance="synthetic-primary-1",
        )


@pytest.mark.parametrize(
    "value",
    [None, "", True, " invalid", "a\nb", "a" * 254],
)
def test_invalid_primary_instance(
    service_scenario,
    value,
):
    with pytest.raises(ValueError):
        build_runtime_config(
            external_safety_config=service_scenario["config"],
            primary_instance=value,
        )


def test_runtime_targets_cannot_be_replaced(service_scenario):
    config = build_runtime_config(
        external_safety_config=service_scenario["config"],
        primary_instance="synthetic-primary-1",
    )

    with pytest.raises(TypeError):
        config.successor_targets[STAGE_ORDER[1].value] = {}


def test_runtime_target_fields_cannot_be_replaced(service_scenario):
    config = build_runtime_config(
        external_safety_config=service_scenario["config"],
        primary_instance="synthetic-primary-1",
    )

    with pytest.raises(TypeError):
        config.successor_targets[
            STAGE_ORDER[2].value
        ]["primary_instance"] = "unexpected"


def test_stage_target_is_independent_copy(service_scenario):
    config = build_runtime_config(
        external_safety_config=service_scenario["config"],
        primary_instance="synthetic-primary-1",
    )

    fields = config.target_for_stage(STAGE_ORDER[2])
    fields["primary_instance"] = "unexpected"

    assert config.target_for_stage(
        STAGE_ORDER[2]
    )["primary_instance"] == "synthetic-primary-1"


@pytest.mark.parametrize(
    "stage",
    [None, True, "invalid", STAGE_ORDER[0]],
)
def test_invalid_successor_stage_rejected(
    service_scenario,
    stage,
):
    config = build_runtime_config(
        external_safety_config=service_scenario["config"],
        primary_instance="synthetic-primary-1",
    )

    with pytest.raises(ValueError):
        config.target_for_stage(stage)
