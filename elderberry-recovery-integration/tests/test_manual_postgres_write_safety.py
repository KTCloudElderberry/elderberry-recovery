from dataclasses import replace
from datetime import datetime, timezone, timedelta
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from test_postgres_write_safety import (
    scenario,
    assess,
    assert_blocked,
    PostgresWriteSafetyStatus,
)

from app.services import manual_downstream_fencing


@pytest.fixture
def manual_context(scenario, monkeypatch):
    original = scenario["fencing_execution"].request

    evidence = SimpleNamespace(
        operation=SimpleNamespace(
            requested_at=original.requested_at,
        ),
        recorded_at=(
            original.requested_at
            + timedelta(seconds=2)
        ),
    )

    def accepted():
        return SimpleNamespace(
            accepted=True,
            independently_verified=False,
            execution_authorized=False,
            checked_at=datetime.now(timezone.utc),
        )

    validator = Mock(
        side_effect=lambda **kwargs: accepted()
    )

    monkeypatch.setattr(
        manual_downstream_fencing,
        "validate_downstream_manual_fencing",
        validator,
    )

    connection = object()
    lock = object()

    def provider(request):
        return replace(
            scenario["evidence_provider"](request),
            persistent_fencing_confirmed=False,
        )

    def execute(**overrides):
        arguments = {
            "manual_fencing_evidence": evidence,
            "connection": connection,
            "process_lock": lock,
            "fencing_execution": None,
            "fencing_observation": None,
            "evidence_provider": provider,
        }

        arguments.update(overrides)

        return assess(scenario, **arguments)

    return {
        "scenario": scenario,
        "evidence": evidence,
        "validator": validator,
        "accepted": accepted,
        "provider": provider,
        "execute": execute,
        "connection": connection,
        "lock": lock,
    }


def test_manual_fencing_safety_passes(manual_context):
    c = manual_context

    result = c["execute"]()

    assert result.status is PostgresWriteSafetyStatus.PASSED
    assert c["validator"].call_count == 2

    for invocation in c["validator"].call_args_list:
        values = invocation.kwargs

        assert values["connection"] is c["connection"]
        assert values["process_lock"] is c["lock"]
        assert values["evidence"] is c["evidence"]

        assert values["request"] == c["scenario"]["request"]

        assert values["expected_target_id"] == (
            c["scenario"]["config"]
            .promotion_config.primary_target_id
        )

        assert values["lock_acquired_at"] == (
            c["scenario"]["context"].lock_acquired_at
        )


def test_false_independent_claim_blocked(manual_context):
    c = manual_context

    assert_blocked(
        c["execute"](
            evidence_provider=(
                c["scenario"]["evidence_provider"]
            ),
        )
    )


@pytest.mark.parametrize(
    "field,value",
    [
        ("accepted", False),
        ("independently_verified", True),
        ("execution_authorized", True),
        ("accepted", None),
        ("independently_verified", None),
        ("execution_authorized", None),
    ],
)
@pytest.mark.parametrize("phase", [0, 1])
def test_invalid_manual_authority(
    manual_context,
    field,
    value,
    phase,
):
    c = manual_context

    observations = [
        c["accepted"](),
        c["accepted"](),
    ]

    setattr(observations[phase], field, value)

    c["validator"].side_effect = observations

    assert_blocked(c["execute"]())


def test_initial_validation_failure(manual_context):
    c = manual_context

    c["validator"].side_effect = PermissionError(
        "Synthetic fencing failure"
    )

    assert_blocked(c["execute"]())


def test_fencing_changed_after_collection(manual_context):
    c = manual_context

    c["validator"].side_effect = [
        c["accepted"](),
        PermissionError("Synthetic fencing change"),
    ]

    assert_blocked(c["execute"]())

    assert c["validator"].call_count == 2


@pytest.mark.parametrize(
    "field",
    [
        "recovery_site_ready",
        "primary_role_confirmed",
        "operator_state_confirmed",
        "database_identity_confirmed",
        "probe_target_confirmed",
    ],
)
@pytest.mark.parametrize("value", [False, None, 1])
def test_remaining_checks_required(
    manual_context,
    field,
    value,
):
    c = manual_context

    def provider(request):
        return replace(
            c["provider"](request),
            **{field: value},
        )

    assert_blocked(
        c["execute"](evidence_provider=provider)
    )


@pytest.mark.parametrize(
    "field",
    [
        "fencing_execution",
        "fencing_observation",
    ],
)
def test_conflicting_authority_blocked(
    manual_context,
    field,
):
    c = manual_context

    assert_blocked(
        c["execute"](
            **{field: c["scenario"][field]}
        )
    )

    c["validator"].assert_not_called()


@pytest.mark.parametrize("seconds", [-60, 60])
def test_stale_manual_revalidation(
    manual_context,
    seconds,
):
    c = manual_context

    stale = c["accepted"]()
    stale.checked_at += timedelta(seconds=seconds)

    c["validator"].side_effect = [
        c["accepted"](),
        stale,
    ]

    assert_blocked(c["execute"]())
