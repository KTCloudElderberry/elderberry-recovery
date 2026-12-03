from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from app.services import manual_downstream_authority as module


@pytest.fixture
def context(monkeypatch):
    assessment = SimpleNamespace(
        accepted=True,
        independently_verified=False,
        execution_authorized=False,
        checked_at=datetime.now(timezone.utc),
    )

    validator = Mock(return_value=assessment)

    monkeypatch.setattr(
        module,
        "validate_downstream_manual_fencing",
        validator,
    )

    lock = Mock(spec_set=["assert_owned"])

    values = dict(
        connection=object(),
        process_lock=lock,
        request=object(),
        manual_evidence=object(),
        lock_acquired_at=datetime.now(timezone.utc),
        expected_target_id="synthetic-target",
        independently_confirmed=False,
    )

    def invoke(**overrides):
        return module.validate_downstream_authority(
            **{**values, **overrides}
        )

    return invoke, validator, assessment, lock


def test_manual_authority(context):
    invoke, validator, assessment, lock = context

    assert invoke() is assessment

    validator.assert_called_once()
    lock.assert_owned.assert_called_once()

    assert assessment.independently_verified is False
    assert assessment.execution_authorized is False


@pytest.mark.parametrize("value", [True, None, 0, 1, "false"])
def test_conflicting_manual_authority(context, value):
    invoke, validator, _, _ = context

    with pytest.raises(PermissionError):
        invoke(independently_confirmed=value)

    validator.assert_not_called()


@pytest.mark.parametrize("field,value", [
    ("accepted", False),
    ("accepted", 1),
    ("independently_verified", True),
    ("independently_verified", None),
    ("execution_authorized", True),
    ("execution_authorized", None),
])
def test_invalid_manual_assessment(context, field, value):
    invoke, _, assessment, _ = context

    setattr(assessment, field, value)

    with pytest.raises(PermissionError):
        invoke()


def test_automatic_authority(context):
    invoke, validator, _, _ = context

    assert invoke(
        manual_evidence=None,
        independently_confirmed=True,
    ) is None

    validator.assert_not_called()


@pytest.mark.parametrize("value", [False, None, 1, "true"])
def test_automatic_authority_rejected(context, value):
    invoke, validator, _, _ = context

    with pytest.raises(PermissionError):
        invoke(
            manual_evidence=None,
            independently_confirmed=value,
        )

    validator.assert_not_called()


def test_live_validation_failure(context):
    invoke, validator, _, _ = context

    validator.side_effect = PermissionError(
        "Synthetic fencing failure"
    )

    with pytest.raises(PermissionError):
        invoke()
