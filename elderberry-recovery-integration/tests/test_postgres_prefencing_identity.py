from uuid import uuid4

import pytest

from test_postgres_atomic_fencing_intent import (
    atomic_context,
    counts,
    snapshot,
)

from test_postgres_lineage_validation import observations

from test_postgres_prefencing_intent import (
    integrated_context,
    submit,
    verify,
)


def test_explicit_execution_identities(
    integrated_context,
):
    data = integrated_context

    operation_id = str(uuid4())
    attempt_id = str(uuid4())

    entry = submit(
        data,
        operation_id=operation_id,
        attempt_id=attempt_id,
    )

    assert entry.operation.operation_id == operation_id
    assert entry.operation.attempt_id == attempt_id

    evidence = data["trust"].load(
        fencing_operation_id=operation_id,
    )

    assert evidence.fencing_operation_id == operation_id
    assert evidence.attempt_id == attempt_id

    verify(data, entry)


def test_existing_automatic_identity_contract(
    integrated_context,
):
    data = integrated_context

    entry = submit(data)

    assert (
        entry.operation.operation_id
        != entry.operation.attempt_id
    )

    verify(data, entry)


@pytest.mark.parametrize("field", [
    "operation_id",
    "attempt_id",
])
def test_partial_identity_blocked(
    integrated_context,
    field,
):
    data = integrated_context

    before = snapshot(data)

    with pytest.raises(ValueError):
        submit(data, **{field: str(uuid4())})

    assert counts(data) == (0, 0, 0, 0)
    assert snapshot(data) == before


@pytest.mark.parametrize("invalid", [
    "",
    "invalid-uuid",
    "00000000-0000-0000-0000-000000000000",
    123,
])
@pytest.mark.parametrize("field", [
    "operation_id",
    "attempt_id",
])
def test_invalid_identity_blocked(
    integrated_context,
    invalid,
    field,
):
    data = integrated_context

    identities = {
        "operation_id": str(uuid4()),
        "attempt_id": str(uuid4()),
    }

    identities[field] = invalid

    before = snapshot(data)

    with pytest.raises(ValueError):
        submit(data, **identities)

    assert counts(data) == (0, 0, 0, 0)
    assert snapshot(data) == before


def test_same_identity_blocked(
    integrated_context,
):
    data = integrated_context

    identity = str(uuid4())

    before = snapshot(data)

    with pytest.raises(ValueError):
        submit(
            data,
            operation_id=identity,
            attempt_id=identity,
        )

    assert counts(data) == (0, 0, 0, 0)
    assert snapshot(data) == before


def test_postcommit_identity_preserved(
    integrated_context,
    monkeypatch,
):
    data = integrated_context

    operation_id = str(uuid4())
    attempt_id = str(uuid4())

    service = data["integrated_service"]

    def fail_readback(**kwargs):
        raise RuntimeError(
            "Injected postcommit identity failure"
        )

    with monkeypatch.context() as patch:
        patch.setattr(
            service._atomic._trust,
            "load",
            fail_readback,
        )

        with pytest.raises(
            RuntimeError,
            match="Injected postcommit identity failure",
        ):
            submit(
                data,
                operation_id=operation_id,
                attempt_id=attempt_id,
            )

    assert counts(data) == (1, 1, 1, 1)

    latest = data["journal"].get_latest(
        operation_id
    )

    assert latest.operation.operation_id == operation_id
    assert latest.operation.attempt_id == attempt_id

    evidence = data["trust"].load(
        fencing_operation_id=operation_id,
    )

    assert evidence.attempt_id == attempt_id

    verify(data, latest)

    before = snapshot(data)

    with pytest.raises(PermissionError):
        submit(
            data,
            operation_id=str(uuid4()),
            attempt_id=str(uuid4()),
        )

    assert snapshot(data) == before


def test_precommit_failure_preserves_empty_state(
    integrated_context,
):
    data = integrated_context

    observation = dict(
        data["arguments"]["onprem"]
    )

    observation["system_identifier"] = "987654321"

    before = snapshot(data)

    with pytest.raises(PermissionError):
        submit(
            data,
            operation_id=str(uuid4()),
            attempt_id=str(uuid4()),
            onprem=observation,
        )

    assert counts(data) == (0, 0, 0, 0)
    assert snapshot(data) == before

    data["lock"].assert_owned()
