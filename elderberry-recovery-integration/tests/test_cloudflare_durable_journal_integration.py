
import json
import socket

import pytest

from test_multistage_atomic_advancement import (
    context,
    prepare,
    successor_factory_context,
    record_verified,
    scenario,
    cnpg,
    postgres,
    now,
    build_successor_request,
    RecoveryStatus,
)

from app.db.cloudflare_submission_store import (
    CloudflareSubmissionStore,
)

from app.models.recovery_execution_journal import (
    JournalEntry,
    JournalStatus,
    STAGE_ORDER,
    SUCCESS_OUTCOMES,
)

from app.models.cloudflare_dns import (
    CloudflareDNSExecutionResult,
    CloudflareDNSExecutionStatus,
)

from app.services.recovery_runtime_context import (
    restore_runtime_context,
)

from app.services.recovery_runtime_dns_evidence import (
    RuntimeDNSEvidenceProvider,
)


@pytest.fixture
def durable_dns(context, monkeypatch, request):

    def deny_network(*args, **kwargs):
        raise AssertionError("Network access forbidden")

    monkeypatch.setattr(
        socket.socket, "connect", deny_network
    )
    monkeypatch.setattr(
        socket.socket, "connect_ex", deny_network
    )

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


    connection = context["connection"]
    lock = context["lock"]
    journal = context["journal"]

    path = connection.execute(
        "PRAGMA database_list"
    ).fetchone()[2]

    assert path.startswith("/tmp/")
    assert "pytest-" in path

    lock.assert_owned()
    assert not connection.in_transaction

    intent = journal.get_latest(
        dns_request.operation_id
    )

    assert intent.status is JournalStatus.INTENT_RECORDED
    assert intent.revision == 0

    dispatch = JournalEntry(
        operation=intent.operation,
        status=JournalStatus.DISPATCHING,
        revision=1,
        recorded_at=now(),
        reason="Isolated DNS dispatch fixture",
    )

    journal.append_entry(
        dispatch,
        expected_revision=0,
    )

    store = CloudflareSubmissionStore(
        connection=connection,
    )
    store.install_schema()

    provider = RuntimeDNSEvidenceProvider(
        connection=connection,
        process_lock=lock,
    )

    return {
        "context": context,
        "request": dns_request,
        "intent": intent,
        "dispatch": dispatch,
        "store": store,
        "provider": provider,
        "predecessors": (
            fencing_entry,
            promotion_entry,
            write_entry,
        ),
    }


def persist_result(data, mode="confirmed"):

    request = data["request"]
    store = data["store"]
    journal = data["context"]["journal"]

    if mode != "missing":
        store.record_started(request=request)

    completed = now()

    reference = (
        "live:cloudflare:receipt:"
        + request.operation_id
    )

    receipt = {
        "completed_at": completed.isoformat(),
        "operation_id": request.operation_id,
        "observed_record":
            request.desired_record.model_dump(mode="json"),
        "api_success_confirmed": True,
        "update_confirmed": True,
        "independent_verification_required": True,
    }

    if mode == "wrong_operation":
        receipt["operation_id"] = "wrong-operation"

    if mode == "unconfirmed_update":
        receipt["update_confirmed"] = False

    if mode not in {"missing", "started"}:
        store.record_outcome(
            request=request,
            receipt_json=json.dumps(receipt),
        )

    submitted = JournalEntry(
        operation=data["intent"].operation,
        status=JournalStatus.RESULT_RECORDED,
        revision=2,
        recorded_at=now(),
        outcome=SUCCESS_OUTCOMES[STAGE_ORDER[3]],
        executor="live:cloudflare-dns",
        execution_completed_at=completed,
        execution_evidence_reference=(
            "incorrect-reference"
            if mode == "wrong_reference"
            else reference
        ),
        reason="Isolated durable DNS result",
    )

    journal.append_entry(
        submitted,
        expected_revision=1,
    )

    saved = journal.get_latest(
        request.operation_id
    )

    assert saved == submitted

    return saved


def snapshot(data):
    connection = data["context"]["connection"]
    assert not connection.in_transaction
    return tuple(connection.iterdump())


def assert_boundary(data, submitted):

    ctx = data["context"]
    journal = ctx["journal"]
    request = data["request"]

    assert journal.get_history(
        request.operation_id
    ) == (
        data["intent"],
        data["dispatch"],
        submitted,
    )

    for predecessor in data["predecessors"]:
        operation_id = predecessor.operation.operation_id

        assert journal.get_latest(
            operation_id
        ) == predecessor

        assert ctx["repository"].load(
            operation_id
        ) is not None

    ctx["lock"].assert_owned()

    connection = ctx["connection"]

    assert not connection.in_transaction

    assert connection.execute(
        "PRAGMA integrity_check"
    ).fetchone()[0] == "ok"

    assert not connection.execute(
        "PRAGMA foreign_key_check"
    ).fetchall()

    assert connection.execute(
        """
        SELECT event_id
        FROM recovery_execution_locks
        WHERE lock_name = 'GLOBAL_RECOVERY'
        """
    ).fetchone()[0] == request.event_id


def test_actual_durable_receipt(durable_dns):

    data = durable_dns
    submitted = persist_result(data)
    ctx = data["context"]

    restored = restore_runtime_context(
        connection=ctx["connection"],
        process_lock=ctx["lock"],
        entry=submitted,
    )

    assert restored.request == data["request"]
    assert restored.entry == submitted

    before = snapshot(data)

    execution = data["provider"](
        operation=submitted.operation,
        submitted=submitted,
    )

    assert type(execution) is CloudflareDNSExecutionResult

    assert execution.status is (
        CloudflareDNSExecutionStatus.UPDATED
    )

    assert execution.request == data["request"]
    assert execution.executor == submitted.executor

    assert execution.completed_at == (
        submitted.execution_completed_at
    )

    assert execution.api_success_confirmed is True
    assert execution.update_confirmed is True

    assert execution.reason == (
        "DNS_UPDATE_ACCEPTED_NOT_VERIFIED"
    )

    assert snapshot(data) == before

    assert_boundary(data, submitted)


@pytest.mark.parametrize(
    "mode",
    [
        "missing",
        "started",
        "wrong_operation",
        "unconfirmed_update",
        "wrong_reference",
    ],
)
def test_invalid_durable_receipt(durable_dns, mode):

    data = durable_dns
    submitted = persist_result(data, mode)

    before = snapshot(data)

    with pytest.raises(PermissionError):
        data["provider"](
            operation=submitted.operation,
            submitted=submitted,
        )

    assert snapshot(data) == before
    assert_boundary(data, submitted)


def test_stale_journal_entry(durable_dns):

    data = durable_dns
    submitted = persist_result(data)

    before = snapshot(data)

    with pytest.raises((PermissionError, ValueError)):
        data["provider"](
            operation=submitted.operation,
            submitted=data["dispatch"],
        )

    assert snapshot(data) == before
    assert_boundary(data, submitted)


def test_repeated_receipt_read_only(durable_dns):

    data = durable_dns
    submitted = persist_result(data)

    before = snapshot(data)

    first = data["provider"](
        operation=submitted.operation,
        submitted=submitted,
    )

    second_provider = RuntimeDNSEvidenceProvider(
        connection=data["context"]["connection"],
        process_lock=data["context"]["lock"],
    )

    second = second_provider(
        operation=submitted.operation,
        submitted=submitted,
    )

    assert first == second
    assert snapshot(data) == before

    assert_boundary(data, submitted)
