from datetime import datetime, timezone
from uuid import uuid4

import pytest

from test_durable_stage_evidence_atomicity import (
    context,
)

from test_aws_fencing_journal_freshness import (
    journal_context,
)

from test_aws_durable_fencing_integration import (
    durable_context,
)

from app.models.primary_fencing import (
    FencingRequest,
    FencingExecutionResult,
    FencingVerificationResult,
)

from app.services.aws_combined_fencing_evidence import (
    assess_combined_fencing_evidence,
)


@pytest.fixture
def combined(durable_context):

    ctx = durable_context

    latest = ctx["journal_repository"].get_latest(
        ctx["operation_id"]
    )

    operation = latest.operation

    request = FencingRequest(
        event_id=operation.event_id,
        incident_id=operation.incident_id,
        operation_id=operation.operation_id,
        target_id="synthetic-nodegroup",
        requested_at=operation.requested_at,
    )

    execution = FencingExecutionResult(
        request=request,
        status="REQUESTED",
        executor=latest.executor,
        completed_at=latest.execution_completed_at,
        reason="AWS_UPDATE_ACCEPTED_NOT_VERIFIED",
    )

    observation = FencingVerificationResult(
        request=request,
        status="VERIFIED",
        verifier="test:independent-fencing",
        checked_at=datetime.now(timezone.utc),
        reason="Synthetic independent observation",
        evidence_reference="test:combined-evidence",
        write_block_confirmed=True,
        persistent_fence_confirmed=True,
    )

    return {
        "request": request,
        "execution": execution,
        "observation": observation,
        "configured_target_id": request.target_id,
        "expected_verifier": observation.verifier,
        "execution_evidence_reference": (
            latest.execution_evidence_reference
        ),
        "journal_repository": ctx["journal_repository"],
        "process_lock": ctx["lock"],
        "context_guard": lambda: True,
    }


def assert_no_authority(result):

    for name in (
        "promotion_authorized",
        "retry_authorized",
        "lock_release_authorized",
        "persistent_fence_confirmed",
        "write_block_confirmed",
    ):
        assert getattr(result, name) is False


def test_valid_combined_evidence(
    combined,
    durable_context,
):
    connection = durable_context["connection"]

    before = tuple(connection.iterdump())
    changes = connection.total_changes

    result = assess_combined_fencing_evidence(
        **combined
    )

    assert result.valid is True, result.reason

    assert result.reason == (
        "AWS_COMBINED_EVIDENCE_VALID"
    )

    assert result.update_id == (
        durable_context["update_id"]
    )

    assert_no_authority(result)

    assert tuple(connection.iterdump()) == before
    assert connection.total_changes == changes
    assert not connection.in_transaction


@pytest.mark.parametrize(
    "field,value",
    [
        ("configured_target_id", "wrong-target"),
        ("expected_verifier", "wrong-verifier"),
        ("execution_evidence_reference", "wrong-ref"),
        ("observation", None),
        ("execution", None),
    ],
)
def test_invalid_metadata(
    combined,
    field,
    value,
):
    combined[field] = value

    result = assess_combined_fencing_evidence(
        **combined
    )

    assert result.valid is False
    assert_no_authority(result)


@pytest.mark.parametrize(
    "table",
    [
        "aws_submission_guards",
        "aws_fencing_polling_outcomes",
    ],
)
def test_missing_durable_evidence(
    combined,
    durable_context,
    table,
):
    connection = durable_context["connection"]

    connection.execute(
        f"DELETE FROM main.{table} "
        "WHERE operation_id = ?",
        (durable_context["operation_id"],),
    )

    connection.commit()

    result = assess_combined_fencing_evidence(
        **combined
    )

    assert result.valid is False
    assert_no_authority(result)


def test_update_identity_mismatch(
    combined,
    durable_context,
):
    connection = durable_context["connection"]

    connection.execute("""
        UPDATE main.aws_submission_guards
        SET update_id = ?
        WHERE operation_id = ?
    """, (
        str(uuid4()),
        durable_context["operation_id"],
    ))

    connection.commit()

    result = assess_combined_fencing_evidence(
        **combined
    )

    assert result.valid is False
    assert_no_authority(result)


def test_context_guard_rejected(combined):

    combined["context_guard"] = lambda: False

    with pytest.raises(
        RuntimeError,
        match="Recovery context changed",
    ):
        assess_combined_fencing_evidence(
            **combined
        )


def test_foreign_keys_disabled(
    combined,
    durable_context,
):
    connection = durable_context["connection"]

    connection.execute("PRAGMA foreign_keys=OFF")

    try:
        with pytest.raises(
            RuntimeError,
            match="Foreign keys required",
        ):
            assess_combined_fencing_evidence(
                **combined
            )
    finally:
        connection.execute(
            "PRAGMA foreign_keys=ON"
        )


def test_active_transaction(
    combined,
    durable_context,
):
    connection = durable_context["connection"]

    connection.execute("BEGIN")

    try:
        with pytest.raises(
            RuntimeError,
            match="Unexpected transaction",
        ):
            assess_combined_fencing_evidence(
                **combined
            )
    finally:
        connection.rollback()


def test_database_integrity(
    combined,
    durable_context,
):
    connection = durable_context["connection"]

    result = assess_combined_fencing_evidence(
        **combined
    )

    assert result.valid is True, result.reason

    assert connection.execute(
        "PRAGMA integrity_check"
    ).fetchone()[0] == "ok"

    assert connection.execute(
        "PRAGMA foreign_key_check"
    ).fetchall() == []

    assert not connection.in_transaction
    assert_no_authority(result)


@pytest.mark.parametrize(
    "validator,expected_reason",
    [
        (
            "assess_async_fencing_metadata",
            "METADATA_VALIDATION_CHANGED",
        ),
        (
            "assess_durable_fencing_evidence",
            "DURABLE_VALIDATION_CHANGED",
        ),
    ],
)
def test_repeated_validation_changed(
    combined,
    durable_context,
    monkeypatch,
    validator,
    expected_reason,
):
    from dataclasses import replace
    from app.services import (
        aws_combined_fencing_evidence as module,
    )

    original = getattr(module, validator)
    calls = []

    def changed(**kwargs):
        result = original(**kwargs)

        calls.append(result)

        assert result.valid is True, result.reason

        if len(calls) == 2:
            return replace(
                result,
                valid=False,
                reason="SYNTHETIC_CONTEXT_CHANGE",
            )

        return result

    monkeypatch.setattr(
        module,
        validator,
        changed,
    )

    connection = durable_context["connection"]

    before = tuple(connection.iterdump())
    changes = connection.total_changes

    result = module.assess_combined_fencing_evidence(
        **combined
    )

    assert len(calls) == 2
    assert result.valid is False
    assert result.reason == expected_reason

    assert_no_authority(result)

    assert tuple(connection.iterdump()) == before
    assert connection.total_changes == changes
    assert not connection.in_transaction


@pytest.mark.parametrize(
    "validator,expected_reason",
    [
        (
            "assess_async_fencing_metadata",
            "UNEXPECTED_METADATA_AUTHORITY",
        ),
        (
            "assess_durable_fencing_evidence",
            "UNEXPECTED_DURABLE_AUTHORITY",
        ),
    ],
)
@pytest.mark.parametrize(
    "authority",
    [
        "promotion_authorized",
        "retry_authorized",
        "lock_release_authorized",
        "persistent_fence_confirmed",
        "write_block_confirmed",
    ],
)
def test_unexpected_validator_authority(
    combined,
    monkeypatch,
    validator,
    expected_reason,
    authority,
):
    from types import SimpleNamespace
    from app.services import (
        aws_combined_fencing_evidence as module,
    )

    original = getattr(module, validator)

    def unexpected(**kwargs):
        result = original(**kwargs)

        assert result.valid is True, result.reason

        values = {
            "valid": True,
            "reason": result.reason,
            "update_id": getattr(
                result, "update_id", None
            ),
        }

        for name in (
            "promotion_authorized",
            "retry_authorized",
            "lock_release_authorized",
            "persistent_fence_confirmed",
            "write_block_confirmed",
        ):
            values[name] = getattr(result, name)

        values[authority] = True

        return SimpleNamespace(**values)

    monkeypatch.setattr(
        module,
        validator,
        unexpected,
    )

    result = module.assess_combined_fencing_evidence(
        **combined
    )

    assert result.valid is False
    assert result.reason == expected_reason

    assert_no_authority(result)


def test_combined_update_identity_boundary(
    combined,
    monkeypatch,
):
    from dataclasses import replace
    from app.services import (
        aws_combined_fencing_evidence as module,
    )

    original = module.assess_durable_fencing_evidence

    def wrong_update(**kwargs):
        result = original(**kwargs)

        assert result.valid is True, result.reason

        return replace(
            result,
            update_id=str(uuid4()),
        )

    monkeypatch.setattr(
        module,
        "assess_durable_fencing_evidence",
        wrong_update,
    )

    result = module.assess_combined_fencing_evidence(
        **combined
    )

    assert result.valid is False

    assert result.reason == (
        "COMBINED_UPDATE_ID_MISMATCH"
    )

    assert_no_authority(result)


def test_final_context_guard_rejected(
    combined,
    durable_context,
    monkeypatch,
):
    from app.services import (
        aws_combined_fencing_evidence as module,
    )

    original = module.assess_durable_fencing_evidence

    calls = []
    state = {"valid": True}

    combined["context_guard"] = (
        lambda: state["valid"]
    )

    def invalidate_context(**kwargs):
        result = original(**kwargs)

        assert result.valid is True, result.reason

        calls.append(result)

        if len(calls) == 2:
            state["valid"] = False

        return result

    monkeypatch.setattr(
        module,
        "assess_durable_fencing_evidence",
        invalidate_context,
    )

    connection = durable_context["connection"]

    before = tuple(connection.iterdump())
    changes = connection.total_changes

    with pytest.raises(
        RuntimeError,
        match="Recovery context changed",
    ):
        module.assess_combined_fencing_evidence(
            **combined
        )

    assert len(calls) == 2

    assert tuple(connection.iterdump()) == before
    assert connection.total_changes == changes
    assert not connection.in_transaction
