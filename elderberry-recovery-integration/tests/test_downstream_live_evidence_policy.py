from datetime import datetime, timezone, timedelta

import pytest

from app.services.downstream_live_evidence_policy import (
    validate_bound_observation,
)


@pytest.fixture
def context():
    now = datetime.now(timezone.utc)

    observation = {
        "event_id": "synthetic-event",
        "incident_id": "synthetic-incident",
        "operation_id": "synthetic-operation",
        "identity_confirmed": True,
        "execution_authorized": False,
        "checked_at": now,
    }

    def invoke(**changes):
        return validate_bound_observation(
            observation={**observation, **changes},
            expected_identity={
                "event_id": "synthetic-event",
                "incident_id": "synthetic-incident",
                "operation_id": "synthetic-operation",
            },
            required_true=("identity_confirmed",),
            required_false=("execution_authorized",),
            started_at=now - timedelta(seconds=1),
        )

    return invoke


def test_valid_observation(context):
    assert isinstance(context(), datetime)


@pytest.mark.parametrize("field,value", [
    ("event_id", "different-event"),
    ("incident_id", "different-incident"),
    ("operation_id", "different-operation"),
    ("identity_confirmed", False),
    ("identity_confirmed", 1),
    ("identity_confirmed", None),
    ("execution_authorized", True),
    ("execution_authorized", 0),
    ("execution_authorized", None),
    ("checked_at", None),
    ("checked_at", datetime.now()),
    ("checked_at", datetime.now(timezone.utc)
        - timedelta(seconds=60)),
    ("checked_at", datetime.now(timezone.utc)
        + timedelta(seconds=60)),
])
def test_invalid_observation(context, field, value):
    with pytest.raises(PermissionError):
        context(**{field: value})
