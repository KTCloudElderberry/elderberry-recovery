"""Isolated durable promotion-to-write target integration."""

import pytest

from app.models.recovery import RecoveryStatus

from app.models.recovery_execution_journal import (
    STAGE_ORDER,
    JournalStatus,
)

from app.services.recovery_runtime_config import (
    build_runtime_config,
)

from app.services.recovery_request_factory import (
    build_successor_request,
)

from test_recovery_runtime_verifier_factory import (
    observation,
    scenario,
    service_scenario,
    service_target,
    updated,
)

from test_multistage_atomic_advancement import (
    context,
    prepare,
    successor_factory_context,
    record_verified,
    cnpg,
)


@pytest.fixture
def promoted(context):
    repository, values, promotion, fencing_entry = (
        prepare(context)
    )

    service, fencing, verified = (
        successor_factory_context(context)
    )

    assert verified == fencing_entry

    state = repository.transition_owned(**values)

    assert state.status is RecoveryStatus.RECOVERING

    execution = cnpg.execution.__wrapped__(promotion)

    observation = cnpg.observation.__wrapped__(
        promotion,
        execution,
    )

    entry = record_verified(
        context,
        service,
        promotion,
        execution,
        observation,
        "synthetic:promotion-submission",
    )

    durable = context["repository"].load(
        entry.operation.operation_id
    )

    fields = {
        "kubernetes_cluster_id":
            promotion.kubernetes_cluster_id,
        "namespace": promotion.namespace,
        "cluster_name": promotion.cluster_name,
        "cluster_uid": promotion.cluster_uid,
        "database_target_id": "synthetic-postgres",
        "database_name": "coupon",
        "probe_schema": "recovery_check",
        "probe_table": "write_probe",
    }

    return {
        "context": context,
        "service": service,
        "promotion": promotion,
        "entry": entry,
        "fencing": fencing_entry,
        "evidence": durable,
        "fields": fields,
    }


def build(data, fields):
    return build_successor_request(
        stage_service=data["service"],
        current_request=data["promotion"],
        target_fields=fields,
    )


def snapshot(data):
    return tuple(
        data["context"]["connection"].iterdump()
    )


def assert_boundary(data):
    context = data["context"]

    context["lock"].assert_owned()

    assert not context["connection"].in_transaction

    assert context["journal"].list_locked_operations() == (
        data["fencing"],
        data["entry"],
    )

    assert context["journal"].get_latest(
        data["entry"].operation.operation_id
    ) == data["entry"]

    assert context["repository"].load(
        data["entry"].operation.operation_id
    ) == data["evidence"]

    assert context["connection"].execute(
        "PRAGMA integrity_check"
    ).fetchone()[0] == "ok"

    assert context["connection"].execute(
        "PRAGMA foreign_key_check"
    ).fetchall() == []


def test_runtime_config_without_primary(service_scenario):
    config = build_runtime_config(
        external_safety_config=service_scenario["config"],
    )

    fields = config.target_for_stage(STAGE_ORDER[2])

    assert "primary_instance" not in fields

    assert "primary_instance" not in (
        config.cycle_kwargs()["successor_targets"][
            STAGE_ORDER[2].value
        ]
    )


def test_explicit_none_remains_invalid(service_scenario):
    with pytest.raises(ValueError):
        build_runtime_config(
            external_safety_config=service_scenario["config"],
            primary_instance=None,
        )


def test_dynamic_primary_from_durable_evidence(promoted):
    data = promoted
    before = snapshot(data)

    fields = dict(data["fields"])

    request = build(data, fields)

    assert request.primary_instance == (
        data["evidence"].observation.observed_primary_instance
    )

    assert request.promotion_operation_id == (
        data["entry"].operation.operation_id
    )

    assert request.fencing_operation_id == (
        data["fencing"].operation.operation_id
    )

    assert request.event_id == data["promotion"].event_id
    assert request.incident_id == data["promotion"].incident_id

    assert "primary_instance" not in fields
    assert fields == data["fields"]

    assert snapshot(data) == before

    assert_boundary(data)


def test_matching_explicit_primary_preserved(promoted):
    data = promoted

    primary = (
        data["evidence"].observation.observed_primary_instance
    )

    before = snapshot(data)

    request = build(
        data,
        {
            **data["fields"],
            "primary_instance": primary,
        },
    )

    assert request.primary_instance == primary

    assert snapshot(data) == before

    assert_boundary(data)


@pytest.mark.parametrize(
    "value",
    [None, "", "untrusted-primary-instance"],
)
def test_conflicting_explicit_primary_blocked(
    promoted, value
):
    data = promoted
    before = snapshot(data)

    with pytest.raises(
        PermissionError,
        match="DURABLE_PRIMARY_IDENTITY_MISMATCH",
    ):
        build(
            data,
            {
                **data["fields"],
                "primary_instance": value,
            },
        )

    assert snapshot(data) == before

    assert_boundary(data)


@pytest.mark.parametrize(
    "field",
    [
        "kubernetes_cluster_id",
        "namespace",
        "cluster_name",
        "cluster_uid",
    ],
)
def test_conflicting_promotion_target_blocked(
    promoted, field
):
    data = promoted
    before = snapshot(data)

    with pytest.raises(
        PermissionError,
        match="DURABLE_PROMOTION_TARGET_MISMATCH",
    ):
        build(
            data,
            {
                **data["fields"],
                field: "untrusted-target",
            },
        )

    assert snapshot(data) == before

    assert_boundary(data)


def test_missing_durable_promotion_evidence_blocked(
    promoted
):
    data = promoted
    connection = data["context"]["connection"]

    operation_id = data["entry"].operation.operation_id

    connection.execute(
        """
        DELETE FROM recovery_stage_evidence
        WHERE operation_id = ?
        """,
        (operation_id,),
    )

    connection.commit()

    before = snapshot(data)

    with pytest.raises(
        (RuntimeError, PermissionError, ValueError)
    ):
        build(data, dict(data["fields"]))

    assert snapshot(data) == before

    data["context"]["lock"].assert_owned()

    assert data["context"]["journal"].get_latest(
        operation_id
    ).status is JournalStatus.VERIFIED

    assert len(
        data["context"]["journal"].list_locked_operations()
    ) == 2

    assert not connection.in_transaction


def test_dynamic_request_persists_exact_primary(promoted):
    data = promoted

    request = build(data, dict(data["fields"]))

    entry = data["service"].record_intent(
        request=request,
    )

    assert entry.status is JournalStatus.INTENT_RECORDED
    assert entry.revision == 0

    from app.services.recovery_execution_journal import (
        restore_journal_request,
    )

    operation, raw = (
        data["context"]["journal"].load_durable_request(
            operation_id=request.operation_id,
        )
    )

    restored = restore_journal_request(
        operation=operation,
        request_json=raw,
    )

    assert restored == request

    assert restored.primary_instance == (
        data["evidence"].observation.observed_primary_instance
    )

    assert operation.attempt_id == (
        data["entry"].operation.attempt_id
    )

    assert operation.lock_acquired_at == (
        data["entry"].operation.lock_acquired_at
    )

    assert operation.predecessor_operation_ids == (
        data["fencing"].operation.operation_id,
        data["entry"].operation.operation_id,
    )

    data["context"]["lock"].assert_owned()

    assert len(
        data["context"]["journal"].list_locked_operations()
    ) == 3
