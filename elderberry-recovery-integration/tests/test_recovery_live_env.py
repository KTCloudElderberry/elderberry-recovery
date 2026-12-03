import pytest

from test_recovery_live_config_factory import (
    config,
    sections,
    observation,
    scenario,
    service_scenario,
    service_target,
    updated,
)

from app.services.recovery_live_env import (
    FIELDS,
    INTEGER_FIELDS,
    environment_key,
    load_runtime_sections,
    load_live_runtime_config,
)


@pytest.fixture
def environment(sections):
    return {
        environment_key(section, field):
            str(sections[section][field])
        for section, fields in FIELDS.items()
        for field in fields
    }


def test_actual_config_loading(
    config, sections, environment
):
    result = load_live_runtime_config(
        previous_record=sections["dns"]["previous_record"],
        desired_record=sections["dns"]["desired_record"],
        external_target=sections["external"]["target"],
        environ=environment,
    )

    assert (
        result.external_safety_config
        == config.external_safety_config
    )

    assert (
        result.successor_targets
        == config.successor_targets
    )


@pytest.mark.parametrize(
    "section,field",
    [
        (section, field)
        for section, fields in FIELDS.items()
        for field in fields
    ],
)
def test_missing_configuration_blocked(
    environment, section, field
):
    key = environment_key(section, field)
    environment.pop(key)

    with pytest.raises(ValueError, match=key):
        load_runtime_sections(
            environ=environment
        )


@pytest.mark.parametrize(
    "field", sorted(INTEGER_FIELDS)
)
@pytest.mark.parametrize(
    "value", ["0", "-1", "1.5", "invalid", " 2"]
)
def test_invalid_integer_blocked(
    environment, field, value
):
    key = environment_key("external", field)
    environment[key] = value

    with pytest.raises(ValueError, match=key):
        load_runtime_sections(
            environ=environment
        )


def test_environment_not_modified(environment):
    original = dict(environment)

    load_runtime_sections(
        environ=environment
    )

    assert environment == original
