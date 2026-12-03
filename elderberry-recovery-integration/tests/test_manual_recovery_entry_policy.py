import pytest

from app.services.manual_recovery_entry_policy import (
    assess_manual_recovery_entry,
)


FIELDS = (
    "administrator_confirmed",
    "historical_wal_satisfied",
    "recovery_site_ready",
    "replication_ready",
    "standby_ready",
    "persistent_fencing_verified",
    "automatic_recovery_enabled",
    "automatic_execution_enabled",
)


def test_all_conditions_satisfied():
    result = assess_manual_recovery_entry(
        **dict.fromkeys(FIELDS, True)
    )
    assert result.ready is True


@pytest.mark.parametrize("field", FIELDS)
@pytest.mark.parametrize(
    "value", [False, None, 0, 1, "true", "false"]
)
def test_invalid_condition_blocks(field, value):
    values = dict.fromkeys(FIELDS, True)
    values[field] = value

    result = assess_manual_recovery_entry(**values)

    assert result.ready is False


def test_administrator_confirmation_alone_blocks():
    values = dict.fromkeys(FIELDS, False)
    values["administrator_confirmed"] = True

    result = assess_manual_recovery_entry(**values)

    assert result.ready is False


def test_missing_condition_blocks():
    values = dict.fromkeys(FIELDS, True)
    del values["persistent_fencing_verified"]

    with pytest.raises(TypeError):
        assess_manual_recovery_entry(**values)
