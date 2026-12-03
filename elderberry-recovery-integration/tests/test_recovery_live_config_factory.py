from dataclasses import fields

import pytest

from test_recovery_live_gate_factory import config
from test_recovery_runtime_verifier_factory import (
    observation,
    scenario,
    service_scenario,
    service_target,
    updated,
)

from app.services.recovery_live_config_factory import (
    build_live_runtime_config,
)


def values(instance, exclude=()):
    return {
        field.name: getattr(instance, field.name)
        for field in fields(instance)
        if field.name not in exclude
    }


@pytest.fixture
def sections(config):
    external = config.external_safety_config
    dns = external.dns_config
    write = dns.write_config
    promotion = write.promotion_config

    return {
        "promotion": values(promotion),
        "write": values(
            write, ("promotion_config",)
        ),
        "dns": values(
            dns, ("write_config",)
        ),
        "external": values(
            external, ("dns_config",)
        ),
    }


def test_actual_configuration_assembly(
    config, sections
):
    result = build_live_runtime_config(
        **sections
    )

    assert type(result) is type(config)

    assert (
        result.external_safety_config
        == config.external_safety_config
    )

    assert (
        result.successor_targets
        == config.successor_targets
    )


@pytest.mark.parametrize("section", [
    "promotion", "write", "dns", "external",
])
@pytest.mark.parametrize("invalid", [
    None, {}, "invalid",
])
def test_invalid_section_blocked(
    sections, section, invalid
):
    sections[section] = invalid

    with pytest.raises((TypeError, ValueError)):
        build_live_runtime_config(**sections)


@pytest.mark.parametrize("section", [
    "promotion", "write", "dns", "external",
])
def test_missing_field_blocked(
    sections, section
):
    key = next(iter(sections[section]))
    sections[section].pop(key)

    with pytest.raises((TypeError, ValueError)):
        build_live_runtime_config(**sections)


@pytest.mark.parametrize("section", [
    "promotion", "write", "dns", "external",
])
def test_unknown_field_blocked(
    sections, section
):
    sections[section]["unexpected"] = True

    with pytest.raises(TypeError):
        build_live_runtime_config(**sections)
