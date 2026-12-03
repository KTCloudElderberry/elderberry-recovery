from unittest.mock import Mock

import pytest

from test_manual_live_interlock_integration import (
    live_context,
    reentry_context,
    atomic_context,
    context,
    payload,
)

from app.db.manual_fencing_journal_repository import (
    ManualFencingJournalRepository,
)

from app.services.manual_fencing_stage_safety import (
    validate_manual_stage_safety,
)


@pytest.fixture
def stage_context(live_context):
    c = live_context

    connection = c["connection"]
    lock = c["runtime"]._process_lock

    repository = ManualFencingJournalRepository(
        connection=connection,
        process_lock=lock,
    )

    evidence = repository.load(
        c["entries"][0].operation.operation_id
    )

    values = {
        "connection": connection,
        "process_lock": lock,
        "request": c["request"],
        "evidence": evidence,
    }

    return c, values


def test_valid_manual_stage(stage_context):
    c, values = stage_context

    assessment = validate_manual_stage_safety(
        **values
    )

    assert assessment.accepted is True
    assert assessment.independently_verified is False
    assert assessment.execution_authorized is False

    c["observer"].assert_called_once()


@pytest.mark.parametrize("status,reason", [
    ("FAIL", "AWS active"),
    ("UNKNOWN", "AWS unavailable"),
    ("PASS", "Invalid authority"),
])
def test_aws_failure_blocks_stage(
    stage_context, status, reason
):
    c, values = stage_context

    c["observer"].return_value = (
        status,
        reason,
    )

    with pytest.raises(PermissionError):
        validate_manual_stage_safety(**values)


def test_invalid_evidence_blocks(stage_context):
    c, values = stage_context

    values["evidence"] = object()

    with pytest.raises(PermissionError):
        validate_manual_stage_safety(**values)

    c["observer"].assert_not_called()


def test_mismatched_evidence_blocks(stage_context):
    c, values = stage_context

    values["evidence"] = (
        values["evidence"].model_copy(
            update={"evidence_id": "unbound-evidence"}
        )
    )

    with pytest.raises(PermissionError):
        validate_manual_stage_safety(**values)

    c["observer"].assert_not_called()
