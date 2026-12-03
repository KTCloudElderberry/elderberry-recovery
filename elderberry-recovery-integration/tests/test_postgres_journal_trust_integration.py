from datetime import datetime, timedelta, timezone

import pytest

import test_cnpg_promotion_verifier as cnpg
import test_postgres_write_verifier as postgres

from test_atomic_successor_transition import (
    context,
    prepare,
    successor_factory_context,
)

from test_multistage_atomic_advancement import (
    record_verified,
)

from app.models.recovery import RecoveryStatus

from app.models.recovery_execution_journal import (
    JournalEntry,
    JournalStatus,
    JournalExecutionOutcome,
)

from app.models.postgres_trust_evidence import (
    PostgresTrustEvidence,
)

from app.db.postgres_trust_repository import (
    PostgresTrustRepository,
)

from app.services.recovery_request_factory import (
    build_successor_request,
)

from app.services.postgres_journal_trust_provider import (
    JournalPostgresTrustProvider,
)


IDENTITY = "123456789"


def now():
    return datetime.now(timezone.utc)


@pytest.fixture
def trust_context(context):
    repository, values, promotion, fencing_entry = (
        prepare(context)
    )

    service, fencing, verified = (
        successor_factory_context(context)
    )

    assert verified == fencing_entry

    # Complete the legacy synthetic fixture with the exact
    # original fencing request. Never use this fixture
    # repair procedure for operational recovery records.
    from app.db.recovery_request_store import (
        insert_request,
    )

    from app.services.recovery_execution_journal import (
        build_journal_operation,
        restore_journal_request,
    )

    connection = context["connection"]
    journal = context["journal"]
    lock = context["lock"]

    operation = fencing_entry.operation

    assert build_journal_operation(
        request=fencing,
        attempt_id=operation.attempt_id,
        lock_acquired_at=operation.lock_acquired_at,
    ) == operation

    request_json = fencing.model_dump_json()

    assert restore_journal_request(
        operation=operation,
        request_json=request_json,
    ) == fencing

    lock.assert_owned()
    assert not connection.in_transaction

    history_before = journal.get_history(
        operation.operation_id
    )

    connection.execute("BEGIN IMMEDIATE")

    try:
        insert_request(
            connection,
            operation_id=operation.operation_id,
            request_json=request_json,
        )

        connection.commit()

    except Exception:
        connection.rollback()
        raise

    stored_operation, stored_json = (
        journal.load_durable_request(
            operation_id=operation.operation_id,
        )
    )

    assert stored_operation == operation

    assert restore_journal_request(
        operation=stored_operation,
        request_json=stored_json,
    ) == fencing

    assert journal.get_history(
        operation.operation_id
    ) == history_before

    assert not connection.in_transaction
    lock.assert_owned()

    state = repository.transition_owned(**values)

    assert state.status is RecoveryStatus.RECOVERING

    execution = cnpg.execution.__wrapped__(
        promotion
    )

    observation = cnpg.observation.__wrapped__(
        promotion,
        execution,
    )

    promotion_entry = record_verified(
        context,
        service,
        promotion,
        execution,
        observation,
        "synthetic:promotion-submission",
    )

    write = build_successor_request(
        stage_service=service,
        current_request=promotion,
        target_fields={
            "kubernetes_cluster_id":
                promotion.kubernetes_cluster_id,
            "namespace": promotion.namespace,
            "cluster_name": promotion.cluster_name,
            "cluster_uid": promotion.cluster_uid,
            "primary_instance":
                observation.observed_primary_instance,
            "database_target_id":
                "synthetic-postgres",
            "database_name": "coupon",
            "probe_schema": "recovery_check",
            "probe_table": "write_probe",
        },
    )

    service.record_intent(request=write)

    operation = service._operation(write)

    journal = context["journal"]

    trust = PostgresTrustRepository(
        connection=context["connection"],
        process_lock=context["lock"],
    )

    trust.install_schema()

    provider = JournalPostgresTrustProvider(
        connection=context["connection"],
        process_lock=context["lock"],
    )

    return {
        "context": context,
        "service": service,
        "fencing": fencing_entry,
        "promotion": promotion_entry,
        "write": write,
        "operation": operation,
        "journal": journal,
        "trust": trust,
        "provider": provider,
    }


def save_trust(data, *, identity=IDENTITY,
               cluster_uid=None,
               database_target_id=None):

    operation = data["fencing"].operation
    write = data["write"]

    # Synthetic historical observation for isolated example-test-credential-not-for-production.
    # This does not represent an actual infrastructure read.
    observed = operation.requested_at - timedelta(
        microseconds=2
    )

    recorded = operation.requested_at - timedelta(
        microseconds=1
    )

    assert operation.lock_acquired_at <= observed

    evidence = PostgresTrustEvidence(
        event_id=operation.event_id,
        incident_id=operation.incident_id,
        attempt_id=operation.attempt_id,
        fencing_operation_id=operation.operation_id,
        lock_acquired_at=operation.lock_acquired_at,
        cluster_uid=cluster_uid or write.cluster_uid,
        database_target_id=(
            database_target_id
            or write.database_target_id
        ),
        system_identifier=identity,
        observed_at=observed,
        recorded_at=recorded,
        evidence_reference="test:postgres-trust",
    )

    data["trust"].record(evidence=evidence)

    return evidence


def dispatch(data):
    entry = JournalEntry(
        operation=data["operation"],
        status=JournalStatus.DISPATCHING,
        revision=1,
        recorded_at=now(),
        reason="Synthetic isolated dispatch",
    )

    data["journal"].append_entry(
        entry,
        expected_revision=0,
    )

    return entry


def submit_result(data):
    execution = postgres.committed.__wrapped__(
        data["write"]
    )

    execution = execution.model_copy(
        update={
            "request": data["write"],
            "completed_at": now(),
        }
    )

    execution = type(execution).model_validate(
        execution.model_dump()
    )

    entry = JournalEntry(
        operation=data["operation"],
        status=JournalStatus.RESULT_RECORDED,
        revision=2,
        recorded_at=now(),
        outcome=JournalExecutionOutcome(
            execution.status.value
        ),
        executor=execution.executor,
        execution_completed_at=execution.completed_at,
        execution_evidence_reference=(
            execution.evidence_reference
        ),
        reason="Synthetic isolated result",
    )

    data["journal"].append_entry(
        entry,
        expected_revision=1,
    )

    return entry


def snapshot(data):
    connection = data["context"]["connection"]

    return tuple(connection.iterdump())


def test_dispatching_resolves_durable_identity(
    trust_context,
):
    data = trust_context

    save_trust(data)
    dispatch(data)

    before = snapshot(data)

    assert data["provider"].resolve(
        request=data["write"],
    ) == IDENTITY

    assert snapshot(data) == before

    assert not data["context"][
        "connection"
    ].in_transaction

    data["context"]["lock"].assert_owned()


def test_result_resolves_same_durable_identity(
    trust_context,
):
    data = trust_context

    save_trust(data)
    dispatch(data)

    assert data["provider"].resolve(
        request=data["write"],
    ) == IDENTITY

    submitted = submit_result(data)

    before = snapshot(data)

    assert data["provider"].resolve(
        request=data["write"],
    ) == IDENTITY

    assert data["provider"](
        operation=data["operation"],
        submitted=submitted,
    ) == IDENTITY

    assert snapshot(data) == before


def test_missing_trust_blocks_dispatch(
    trust_context,
):
    data = trust_context

    dispatch(data)

    before = snapshot(data)

    with pytest.raises(PermissionError):
        data["provider"].resolve(
            request=data["write"],
        )

    assert snapshot(data) == before


def test_intent_only_blocks_trust(
    trust_context,
):
    data = trust_context

    save_trust(data)

    with pytest.raises(PermissionError):
        data["provider"].resolve(
            request=data["write"],
        )


def test_wrong_cluster_blocks_trust(
    trust_context,
):
    data = trust_context

    save_trust(
        data,
        cluster_uid="different-cluster",
    )

    dispatch(data)

    with pytest.raises(PermissionError):
        data["provider"].resolve(
            request=data["write"],
        )


def test_wrong_database_blocks_trust(
    trust_context,
):
    data = trust_context

    save_trust(
        data,
        database_target_id="different-postgres",
    )

    dispatch(data)

    with pytest.raises(PermissionError):
        data["provider"].resolve(
            request=data["write"],
        )


def test_modified_request_blocks_trust(
    trust_context,
):
    data = trust_context

    save_trust(data)
    dispatch(data)

    modified = data["write"].model_copy(
        update={
            "probe_token": (
                "b" * 64
                if data["write"].probe_token != "b" * 64
                else "c" * 64
            ),
        }
    )

    with pytest.raises(PermissionError):
        data["provider"].resolve(
            request=modified,
        )


def test_provider_reconstruction_preserves_identity(
    trust_context,
):
    data = trust_context

    save_trust(data)
    dispatch(data)

    replacement = JournalPostgresTrustProvider(
        connection=data["context"]["connection"],
        process_lock=data["context"]["lock"],
    )

    assert replacement.resolve(
        request=data["write"],
    ) == IDENTITY



def test_safety_intent_resolves_identity(trust_context):
    data = trust_context
    save_trust(data)

    before = snapshot(data)

    assert data["provider"].resolve_for_safety(
        request=data["write"],
    ) == IDENTITY

    assert snapshot(data) == before

    with pytest.raises(PermissionError):
        data["provider"].resolve(
            request=data["write"],
        )

    assert snapshot(data) == before
    assert not data["context"]["connection"].in_transaction


def test_safety_missing_trust_blocked(trust_context):
    data = trust_context
    before = snapshot(data)

    with pytest.raises(PermissionError):
        data["provider"].resolve_for_safety(
            request=data["write"],
        )

    assert snapshot(data) == before


def test_safety_wrong_cluster_blocked(trust_context):
    data = trust_context

    save_trust(
        data,
        cluster_uid="different-cluster",
    )

    before = snapshot(data)

    with pytest.raises(PermissionError):
        data["provider"].resolve_for_safety(
            request=data["write"],
        )

    assert snapshot(data) == before


def test_safety_wrong_database_blocked(trust_context):
    data = trust_context

    save_trust(
        data,
        database_target_id="different-postgres",
    )

    before = snapshot(data)

    with pytest.raises(PermissionError):
        data["provider"].resolve_for_safety(
            request=data["write"],
        )

    assert snapshot(data) == before


def test_safety_modified_request_blocked(trust_context):
    data = trust_context
    save_trust(data)

    request = data["write"]

    modified = request.model_copy(
        update={
            "probe_token": (
                "b" * 64
                if request.probe_token != "b" * 64
                else "c" * 64
            ),
        }
    )

    before = snapshot(data)

    with pytest.raises(PermissionError):
        data["provider"].resolve_for_safety(
            request=modified,
        )

    assert snapshot(data) == before


def test_safety_dispatching_blocked(trust_context):
    data = trust_context
    save_trust(data)
    dispatch(data)

    before = snapshot(data)

    with pytest.raises(PermissionError):
        data["provider"].resolve_for_safety(
            request=data["write"],
        )

    assert data["provider"].resolve(
        request=data["write"],
    ) == IDENTITY

    assert snapshot(data) == before


def test_safety_result_recorded_blocked(trust_context):
    data = trust_context
    save_trust(data)
    dispatch(data)
    submit_result(data)

    before = snapshot(data)

    with pytest.raises(PermissionError):
        data["provider"].resolve_for_safety(
            request=data["write"],
        )

    assert data["provider"].resolve(
        request=data["write"],
    ) == IDENTITY

    assert snapshot(data) == before
