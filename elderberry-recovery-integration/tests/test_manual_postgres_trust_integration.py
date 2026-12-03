"""Durable manual fencing PostgreSQL trust integration."""

from datetime import datetime, timezone

import pytest

from test_manual_postgres_journal_lineage import (
    journal_lineage_context,
    reentry_context,
    atomic_context,
    context,
    payload,
    durable_lineage_context,
    observations,
)

from test_postgres_journal_trust_integration import (
    cnpg,
    record_verified,
    build_successor_request,
    dispatch,
)

from app.db.postgres_trust_repository import (
    PostgresTrustRepository,
)

from app.services.postgres_journal_trust_provider import (
    JournalPostgresTrustProvider,
)

from app.services.recovery_execution_journal import (
    JournalStatus,
)

@pytest.fixture
def manual_trust_context(
    journal_lineage_context,
    monkeypatch,
):
    c = journal_lineage_context

    db = c["connection"]
    lock = c["lock"]
    journal = c["journal"]

    monkeypatch.setenv(
        "ELDERBERRY_OPERATIONAL_TRUST_ENABLED",
        "true",
    )

    monkeypatch.setenv(
        "ELDERBERRY_OPERATIONAL_TRUST_DB_PATH",
        str(c["path"].resolve()),
    )

    trust = PostgresTrustRepository(
        connection=db,
        process_lock=lock,
    )

    trust.install_schema()

    from app.services.recovery_stage_execution import (
        RecoveryStageExecutionService,
    )

    from app.db.recovery_stage_evidence_repository import (
        RecoveryStageEvidenceRepository,
    )

    repository = RecoveryStageEvidenceRepository(
        connection=db,
        process_lock=lock,
    )

    assert not db.in_transaction

    repository.install_schema()

    if db.in_transaction:
        db.commit()

    assert db.execute(
        "SELECT name FROM main.sqlite_master "
        "WHERE type = 'table' "
        "AND name = 'recovery_stage_evidence'"
    ).fetchone() == ("recovery_stage_evidence",)

    assert db.execute(
        "PRAGMA foreign_key_check"
    ).fetchall() == []

    assert not db.in_transaction

    service = RecoveryStageExecutionService(
        connection=db,
        process_lock=lock,
        attempt_id=c["fencing"].operation.attempt_id,
        lock_acquired_at=(
            c["fencing"].operation.lock_acquired_at
        ),
    )

    promotion = c["promotion_request"]

    execution = cnpg.execution.__wrapped__(
        promotion
    )

    observation = cnpg.observation.__wrapped__(
        promotion,
        execution,
    )

    promotion_entry = record_verified(
        {
            "connection": db,
            "journal": journal,
            "repository": repository,
            "lock": lock,
        },
        service,
        promotion,
        execution,
        observation,
        "synthetic:manual-promotion-submission",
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
                c["baseline"].database_target_id,
            "database_name": "coupon",
            "probe_schema": "recovery_check",
            "probe_table": "write_probe",
        },
    )

    service.record_intent(request=write)

    operation = service._operation(write)

    provider = JournalPostgresTrustProvider(
        connection=db,
        process_lock=lock,
    )

    entries = journal.list_locked_operations()

    assert len(entries) == 3
    assert entries[0].status is JournalStatus.MANUAL_ATTESTED
    assert entries[1].status is JournalStatus.VERIFIED
    assert entries[2].status is JournalStatus.INTENT_RECORDED

    yield {
        **c,
        "service": service,
        "repository": repository,
        "trust": trust,
        "provider": provider,
        "promotion_entry": promotion_entry,
        "write": write,
        "operation": operation,
    }


def test_manual_safety_trust_resolution(
    manual_trust_context,
):
    c = manual_trust_context

    before = tuple(c["connection"].iterdump())

    identity = c["provider"].resolve_for_safety(
        request=c["write"],
    )

    assert identity == c["baseline"].system_identifier

    assert tuple(c["connection"].iterdump()) == before
    assert not c["connection"].in_transaction

    assert c["manual"].independently_verified is False
    assert c["manual"].execution_authorized is False


def test_manual_safety_intent_not_execution_authority(
    manual_trust_context,
):
    c = manual_trust_context

    with pytest.raises(PermissionError):
        c["provider"].resolve(
            request=c["write"],
        )


@pytest.mark.parametrize(
    "field,value",
    [
        ("database_target_id", "different-postgres"),
        ("primary_instance", "different-primary"),
        ("database_name", "different_database"),
        ("probe_schema", "different_schema"),
        ("probe_table", "different_table"),
    ],
)
def test_manual_trust_modified_request(
    manual_trust_context,
    field,
    value,
):
    c = manual_trust_context

    request = c["write"].model_copy(
        update={field: value}
    )

    with pytest.raises(PermissionError):
        c["provider"].resolve_for_safety(
            request=request,
        )


def test_manual_execution_trust_after_dispatch(
    manual_trust_context,
):
    c = manual_trust_context

    dispatch(c)

    assert c["provider"].resolve(
        request=c["write"],
    ) == c["baseline"].system_identifier

    with pytest.raises(PermissionError):
        c["provider"].resolve_for_safety(
            request=c["write"],
        )


def test_manual_trust_repeatable_read(
    manual_trust_context,
):
    c = manual_trust_context

    before = tuple(c["connection"].iterdump())

    first = c["provider"].resolve_for_safety(
        request=c["write"],
    )

    second = c["provider"].resolve_for_safety(
        request=c["write"],
    )

    assert first == second
    assert first == c["baseline"].system_identifier

    assert tuple(c["connection"].iterdump()) == before


def test_manual_trust_active_transaction(
    manual_trust_context,
):
    c = manual_trust_context

    c["connection"].execute("BEGIN")

    try:
        with pytest.raises(
            (PermissionError, RuntimeError),
        ):
            c["provider"].resolve_for_safety(
                request=c["write"],
            )
    finally:
        c["connection"].rollback()


def test_manual_trust_lock_loss(
    manual_trust_context,
):
    c = manual_trust_context

    c["lock"].release()

    try:
        with pytest.raises(
            (PermissionError, RuntimeError),
        ):
            c["provider"].resolve_for_safety(
                request=c["write"],
            )
    finally:
        c["lock"].acquire()


@pytest.mark.parametrize(
    "field,value",
    [
        ("database_name", "different-database"),
        ("probe_schema", "different-schema"),
        ("probe_table", "different-table"),
    ],
)
def test_manual_trust_invalid_identifier(
    manual_trust_context,
    field,
    value,
):
    from app.services.recovery_execution_journal import (
        JournalRequestError,
    )

    c = manual_trust_context

    before = tuple(c["connection"].iterdump())

    request = c["write"].model_copy(
        update={field: value}
    )

    with pytest.raises(JournalRequestError):
        c["provider"].resolve_for_safety(
            request=request,
        )

    assert tuple(c["connection"].iterdump()) == before
    assert not c["connection"].in_transaction


def test_real_collector_manual_context(
    manual_trust_context,
):
    from app.services.postgres_live_evidence_collector import (
        PostgresLiveEvidenceCollector,
    )

    c = manual_trust_context

    collector = PostgresLiveEvidenceCollector(
        connection=c["connection"],
        process_lock=c["lock"],
        provider_id="synthetic:postgres-safety",
    )

    before = tuple(c["connection"].iterdump())

    manual = collector._manual_context(
        c["write"]
    )

    assert manual == c["manual"]
    assert manual.independently_verified is False
    assert manual.execution_authorized is False

    assert tuple(c["connection"].iterdump()) == before
    assert not c["connection"].in_transaction


def test_real_collector_rejects_modified_context(
    manual_trust_context,
):
    from app.services.postgres_live_evidence_collector import (
        PostgresLiveEvidenceCollector,
    )

    c = manual_trust_context

    collector = PostgresLiveEvidenceCollector(
        connection=c["connection"],
        process_lock=c["lock"],
        provider_id="synthetic:postgres-safety",
    )

    request = c["write"].model_copy(
        update={"operation_id": c["manual"].operation.operation_id}
    )

    with pytest.raises(PermissionError):
        collector._manual_context(request)


def test_real_collector_rejects_dispatched_context(
    manual_trust_context,
):
    from app.services.postgres_live_evidence_collector import (
        PostgresLiveEvidenceCollector,
    )

    c = manual_trust_context

    collector = PostgresLiveEvidenceCollector(
        connection=c["connection"],
        process_lock=c["lock"],
        provider_id="synthetic:postgres-safety",
    )

    dispatch(c)

    with pytest.raises(PermissionError):
        collector._manual_context(c["write"])
