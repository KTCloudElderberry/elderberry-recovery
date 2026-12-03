from datetime import datetime, timezone
from unittest.mock import patch
from uuid import uuid4
import sqlite3

import pytest

import test_cnpg_promotion_verifier as cnpg
import test_postgres_write_verifier as postgres
import test_cloudflare_dns_verifier as dns

from test_cloudflare_dns_safety import (
    scenario,
)
from test_cloudflare_dns_executor import (
    updated as dns_updated,
)
from test_atomic_successor_transition import (
    context,
    prepare,
    dump,
    assert_integrity,
    successor_factory_context,
)

from app.models.recovery import RecoveryStatus

from app.models.recovery_execution_journal import (
    JournalEntry,
    JournalStatus,
    JournalExecutionOutcome,
)

from app.models.external_service_verification import (
    ExternalServiceTarget,
)

from app.services.recovery_execution_journal import (
    restore_journal_request,
)

from app.services.recovery_request_factory import (
    build_successor_request,
)

from app.services.automatic_recovery_worker import (
    AutomaticRecoveryWorker,
)

from app.db.recovery_execution_journal_repository import (
    RecoveryExecutionJournalRepository,
)


def now():
    return datetime.now(timezone.utc)


def record_verified(
    context,
    service,
    request,
    execution,
    observation,
    reference,
):

    journal = context["journal"]

    operation = service._operation(request)

    intent = journal.get_latest(
        operation.operation_id
    )

    assert intent.status is JournalStatus.INTENT_RECORDED
    assert intent.revision == 0

    journal.append_entry(
        JournalEntry(
            operation=operation,
            status=JournalStatus.DISPATCHING,
            revision=1,
            recorded_at=now(),
            reason="Synthetic dispatch",
        ),
        expected_revision=0,
    )

    execution = execution.model_copy(
        update={
            "request": request,
            "completed_at": now(),
        }
    )

    execution = type(execution).model_validate(
        execution.model_dump()
    )

    journal.append_entry(
        JournalEntry(
            operation=operation,
            status=JournalStatus.RESULT_RECORDED,
            revision=2,
            recorded_at=now(),
            outcome=JournalExecutionOutcome(
                execution.status.value
            ),
            executor=execution.executor,
            execution_completed_at=execution.completed_at,
            execution_evidence_reference=reference,
            reason="Synthetic execution result",
        ),
        expected_revision=1,
    )

    observation = observation.model_copy(
        update={
            "request": request,
            "checked_at": now(),
        }
    )

    observation = type(observation).model_validate(
        observation.model_dump()
    )

    entry = JournalEntry(
        operation=operation,
        status=JournalStatus.VERIFIED,
        revision=3,
        recorded_at=now(),
        outcome=JournalExecutionOutcome(
            execution.status.value
        ),
        executor=execution.executor,
        execution_completed_at=execution.completed_at,
        execution_evidence_reference=reference,
        verifier=observation.verifier,
        verified_at=observation.checked_at,
        verification_evidence_reference=(
            observation.evidence_reference
        ),
        reason="Synthetic independent evidence",
    )

    from app.services.recovery_predecessor_evidence import (
        PredecessorEvidence,
    )

    evidence = PredecessorEvidence(
        request=request,
        execution=execution,
        observation=observation,
        execution_evidence_reference=reference,
    )

    persisted = journal.append_entry(
        entry,
        expected_revision=2,
        stage_evidence_repository=context["repository"],
        stage_evidence=evidence,
    )

    assert journal.get_latest(
        operation.operation_id
    ) == entry

    assert context["repository"].load(
        operation.operation_id
    ) == evidence

    return entry


@pytest.fixture
def multistage(context, monkeypatch, request):

    repository, values, promotion, fencing_entry = (
        prepare(context)
    )

    service, fencing, verified = (
        successor_factory_context(context)
    )

    assert verified == fencing_entry

    state = repository.transition_owned(**values)

    assert state.status is RecoveryStatus.RECOVERING

    promotion_execution = (
        cnpg.execution.__wrapped__(promotion)
    )

    promotion_observation = (
        cnpg.observation.__wrapped__(
            promotion,
            promotion_execution,
        )
    )

    promotion_entry = record_verified(
        context,
        service,
        promotion,
        promotion_execution,
        promotion_observation,
        "synthetic:promotion-submission",
    )

    write = build_successor_request(
        stage_service=service,
        current_request=promotion,
        target_fields={
            "kubernetes_cluster_id": (
                promotion.kubernetes_cluster_id
            ),
            "namespace": promotion.namespace,
            "cluster_name": promotion.cluster_name,
            "cluster_uid": promotion.cluster_uid,
            "primary_instance": (
                promotion_observation.observed_primary_instance
            ),
            "database_target_id": "synthetic-postgres",
            "database_name": "coupon",
            "probe_schema": "recovery_check",
            "probe_table": "write_probe",
        },
    )

    service.record_intent(request=write)

    write_execution = (
        postgres.committed.__wrapped__(write)
    )

    write_observation = (
        postgres.observation.__wrapped__(
            write,
            write_execution,
        )
    )

    write_entry = record_verified(
        context,
        service,
        write,
        write_execution,
        write_observation,
        write_execution.evidence_reference,
    )

    # Reuse the existing synthetic DNS fixtures.
    scenario = request.getfixturevalue("scenario")
    template = scenario["request"]

    dns_request = build_successor_request(
        stage_service=service,
        current_request=write,
        target_fields={
            "zone_name": template.zone_name,
            "previous_record": template.previous_record,
            "desired_record": template.desired_record,
        },
    )

    service.record_intent(request=dns_request)

    dns_execution = request.getfixturevalue(
        "dns_updated"
    )

    dns_execution = dns_execution.model_copy(
        update={"request": dns_request}
    )

    dns_observation = dns.observation.__wrapped__(
        {"request": dns_request},
        dns_execution,
    )

    dns_entry = record_verified(
        context,
        service,
        dns_request,
        dns_execution,
        dns_observation,
        dns_execution.evidence_reference,
    )

    external = build_successor_request(
        stage_service=service,
        current_request=dns_request,
        target_fields={
            "target": ExternalServiceTarget(
                service_id="synthetic-service",
                hostname="service.example.test",
                health_path="/health",
                expected_recovery_site_id="onprem-test",
                expected_origin_id="origin-test",
                expected_http_status=200,
                cloudflare_proxied=False,
            ),
            "required_consecutive_successes": 2,
            "minimum_probe_interval_seconds": 2,
            "verification_window_seconds": 60,
        },
    )

    worker = object.__new__(
        AutomaticRecoveryWorker
    )

    worker._connection = context["connection"]
    worker._process_lock = context["lock"]

    monkeypatch.setenv(
        "ELDERBERRY_AUTO_RECOVERY_ENABLED",
        "true",
    )

    monkeypatch.setenv(
        "ELDERBERRY_AUTO_EXECUTION_ENABLED",
        "true",
    )

    history = (
        fencing_entry,
        promotion_entry,
        write_entry,
        dns_entry,
    )

    connection = context["connection"]

    connection.execute("BEGIN IMMEDIATE")

    try:
        evidence = (
            context["repository"]
            ._assert_durable_chain_in_transaction(
                predecessors=history,
            )
        )

        assert len(evidence) == 4

    finally:
        connection.rollback()

    return {
        "worker": worker,
        "service": service,
        "request": dns_request,
        "successor": external,
        "history": history,
        "context": context,
    }


def advance(data):

    return data["worker"].advance_verified_live_stage(
        request=data["request"],
        stage_service=data["service"],
        next_request=data["successor"],
    )


def assert_history(data):

    context = data["context"]

    for entry in data["history"]:

        assert context["journal"].get_latest(
            entry.operation.operation_id
        ) == entry

        assert context["repository"].load(
            entry.operation.operation_id
        ) is not None

    assert_integrity(context["connection"])
    context["lock"].assert_owned()


def assert_rollback(data, before):

    context = data["context"]
    connection = context["connection"]

    assert not connection.in_transaction
    assert dump(connection) == before

    with sqlite3.connect(context["path"]) as reader:
        assert dump(reader) == before

    assert_history(data)


def test_dns_atomic_successor_commit(multistage):

    data = multistage
    context = data["context"]
    service = data["service"]
    successor = data["successor"]

    with (
        patch.object(
            data["worker"],
            "_assert_external_service_live_interlock",
            return_value=None,
        ),
        patch.object(
            service,
            "record_intent",
            side_effect=AssertionError(
                "Separate intent insert forbidden"
            ),
        ) as separate,
    ):
        result = advance(data)

    separate.assert_not_called()

    assert result["state"].status is (
        RecoveryStatus.VERIFYING
    )

    entry = result["next_intent"]

    assert entry.status is JournalStatus.INTENT_RECORDED
    assert entry.revision == 0
    assert not result["completed"]
    assert not result["retry_authorized"]

    operation, raw = (
        context["journal"].load_durable_request(
            operation_id=successor.operation_id,
        )
    )

    assert restore_journal_request(
        operation=operation,
        request_json=raw,
    ) == successor

    with sqlite3.connect(context["path"]) as reader:

        status = reader.execute(
            """
            SELECT status
            FROM recovery_events
            WHERE event_id = ?
            """,
            (successor.event_id,),
        ).fetchone()[0]

        assert status == "VERIFYING"

    assert_history(data)


@pytest.mark.parametrize(
    "phase",
    ["before_intent", "after_intent", "lock_loss"],
)
def test_dns_atomic_successor_rollback(
    multistage, phase
):

    data = multistage
    context = data["context"]
    connection = context["connection"]
    lock = context["lock"]

    before = dump(connection)

    original = (
        RecoveryExecutionJournalRepository
        ._record_intent_in_transaction
    )

    reached = []

    def injected(repository, *args, **kwargs):

        assert connection.in_transaction

        status = connection.execute(
            """
            SELECT status
            FROM recovery_events
            WHERE event_id = ?
            """,
            (data["successor"].event_id,),
        ).fetchone()[0]

        assert status == "VERIFYING"

        reached.append(phase)

        if phase != "before_intent":
            original(repository, *args, **kwargs)

        if phase == "lock_loss":
            lock.release()
            return args[0] if args else kwargs["entry"]

        raise RuntimeError(
            "Injected DNS transition failure"
        )

    try:
        with (
            patch.object(
                data["worker"],
                "_assert_external_service_live_interlock",
                return_value=None,
            ),
            patch.object(
                RecoveryExecutionJournalRepository,
                "_record_intent_in_transaction",
                new=injected,
            ),
        ):
            with pytest.raises(RuntimeError):
                advance(data)

    finally:
        if phase == "lock_loss" and reached:
            lock.acquire()

    assert reached == [phase]

    assert_rollback(data, before)


def test_dns_real_fencing_interlock(multistage):

    data = multistage

    before = dump(
        data["context"]["connection"]
    )

    with pytest.raises(
        PermissionError,
        match="EXTERNAL_SERVICE_PERSISTENT_FENCING_REQUIRED",
    ):
        advance(data)

    assert_rollback(data, before)


@pytest.mark.parametrize("index", range(4))
def test_multistage_missing_evidence(
    multistage, index
):

    data = multistage
    context = data["context"]
    connection = context["connection"]

    before = dump(connection)

    connection.execute("BEGIN IMMEDIATE")

    try:
        connection.execute(
            """
            DELETE FROM recovery_stage_evidence
            WHERE operation_id = ?
            """,
            (
                data["history"][index]
                .operation.operation_id,
            ),
        )

        with pytest.raises(
            RuntimeError,
            match="Durable evidence missing",
        ):
            context["repository"]._assert_durable_chain_in_transaction(
                predecessors=data["history"],
            )

        assert connection.in_transaction

    finally:
        connection.rollback()

    assert_rollback(data, before)
