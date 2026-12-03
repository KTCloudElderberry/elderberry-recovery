import json
import pytest

from datetime import datetime, timezone
from types import SimpleNamespace

from app.services.recovery_runtime_dns_evidence import (
    RuntimeDNSEvidenceProvider,
)

from app.models.cloudflare_dns import (
    CloudflareDNSExecutionResult,
    CloudflareDNSExecutionStatus,
)

from test_multistage_atomic_advancement import (
    scenario,
    dns_updated,
    multistage,
)

from test_durable_stage_evidence_atomicity import context


@pytest.fixture
def receipt_context(multistage):
    request = multistage["request"]

    completed = datetime.now(timezone.utc)

    reference = (
        "live:cloudflare:receipt:"
        + request.operation_id
    )

    submitted = SimpleNamespace(
        recorded_at=completed,
        execution_completed_at=completed,
        execution_evidence_reference=reference,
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

    row = [
        request.event_id,
        request.incident_id,
        request.model_dump_json(),
        request.requested_at.isoformat(),
        "RECEIPT_RECORDED",
        json.dumps(receipt),
    ]

    return request, submitted, receipt, row


def restore(data):
    request, submitted, receipt, row = data

    return RuntimeDNSEvidenceProvider._restore_receipt(
        request=request,
        submitted=submitted,
        row=tuple(row),
    )


def test_restore_confirmed_receipt(receipt_context):
    result = restore(receipt_context)

    assert type(result) is CloudflareDNSExecutionResult

    assert (
        result.status
        is CloudflareDNSExecutionStatus.UPDATED
    )

    assert result.api_success_confirmed is True
    assert result.update_confirmed is True

    assert result.reason == (
        "DNS_UPDATE_ACCEPTED_NOT_VERIFIED"
    )


@pytest.mark.parametrize(
    "index, invalid",
    [
        (0, "wrong-event"),
        (1, "wrong-incident"),
        (2, "{}"),
        (4, "SUBMISSION_STARTED"),
        (4, "RECONCILE_REQUIRED"),
        (5, None),
    ],
)
def test_receipt_context_mismatch(
    receipt_context,
    index,
    invalid,
):
    receipt_context[3][index] = invalid

    with pytest.raises(PermissionError):
        restore(receipt_context)


@pytest.mark.parametrize(
    "field, invalid",
    [
        ("operation_id", "wrong-operation"),
        ("observed_record", {}),
        ("api_success_confirmed", False),
        ("api_success_confirmed", 1),
        ("update_confirmed", False),
        ("independent_verification_required", False),
    ],
)
def test_invalid_receipt_payload(
    receipt_context,
    field,
    invalid,
):
    receipt_context[2][field] = invalid

    receipt_context[3][5] = json.dumps(
        receipt_context[2]
    )

    with pytest.raises(PermissionError):
        restore(receipt_context)


def test_receipt_reference_mismatch(receipt_context):
    receipt_context[1].execution_evidence_reference = (
        "wrong-reference"
    )

    with pytest.raises(PermissionError):
        restore(receipt_context)


def test_receipt_completion_mismatch(receipt_context):
    from datetime import timedelta

    receipt_context[1].execution_completed_at += (
        timedelta(seconds=1)
    )

    with pytest.raises(PermissionError):
        restore(receipt_context)


def test_duplicate_receipt_field(receipt_context):
    payload = receipt_context[3][5]

    receipt_context[3][5] = (
        '{"update_confirmed":true,' + payload[1:]
    )

    with pytest.raises(ValueError):
        restore(receipt_context)


from app.db.cloudflare_submission_store import (
    CloudflareSubmissionStore,
)

from app.models.recovery_execution_journal import (
    JournalEntry,
    JournalStatus,
    STAGE_ORDER,
    SUCCESS_OUTCOMES,
)


@pytest.mark.parametrize(
    "mode",
    [
        "confirmed",
        "missing",
        "unconfirmed",
        "changed",
        "wrong_journal",
    ],
)
def test_sqlite_receipt_readback(
    multistage,
    monkeypatch,
    mode,
):
    ctx = multistage["context"]

    connection = ctx["connection"]
    lock = ctx["lock"]
    repository = ctx["journal"]

    request = multistage["request"]

    latest = repository.get_latest(
        request.operation_id
    )

    assert type(latest) is JournalEntry
    assert latest.operation.stage is STAGE_ORDER[3]

    store = CloudflareSubmissionStore(
        connection=connection,
    )

    store.install_schema()

    assert store.read(
        operation_id=request.operation_id
    ) is None

    if mode != "missing":
        store.record_started(request=request)

    completed = datetime.now(timezone.utc)

    reference = (
        "live:cloudflare:receipt:"
        + request.operation_id
    )

    receipt = {
        "completed_at": completed.isoformat(),
        "operation_id": request.operation_id,
        "observed_record":
            request.desired_record.model_dump(
                mode="json"
            ),
        "api_success_confirmed": True,
        "update_confirmed": True,
        "independent_verification_required": True,
    }

    if mode in {
        "confirmed",
        "changed",
        "wrong_journal",
    }:
        store.record_outcome(
            request=request,
            receipt_json=json.dumps(receipt),
        )

    submitted = latest.model_copy(
        update={
            "status": JournalStatus.RESULT_RECORDED,
            "revision": 2,
            "outcome": SUCCESS_OUTCOMES[
                STAGE_ORDER[3]
            ],
            "executor": "live:cloudflare-dns",
            "execution_completed_at": completed,
            "execution_evidence_reference": reference,
            "recorded_at": completed,
        }
    )

    calls = []

    def restore_context(**kwargs):
        assert kwargs["connection"] is connection
        assert kwargs["process_lock"] is lock
        assert kwargs["entry"] == submitted

        calls.append(kwargs)

        if mode == "changed" and len(calls) == 2:
            return SimpleNamespace(
                request=request,
                entry=latest,
            )

        return SimpleNamespace(
            request=request,
            entry=submitted,
        )

    monkeypatch.setattr(
        "app.services.recovery_runtime_dns_evidence."
        "restore_runtime_context",
        restore_context,
    )

    provider = RuntimeDNSEvidenceProvider(
        connection=connection,
        process_lock=lock,
    )

    before = "\n".join(connection.iterdump())

    if mode == "confirmed":
        result = provider(
            operation=submitted.operation,
            submitted=submitted,
        )

        assert type(result) is (
            CloudflareDNSExecutionResult
        )
        assert result.request == request
        assert result.completed_at == completed
        assert result.evidence_reference == reference
        assert len(calls) == 2

    elif mode == "changed":
        with pytest.raises(
            RuntimeError,
            match="Durable DNS evidence changed",
        ):
            provider(
                operation=submitted.operation,
                submitted=submitted,
            )

    elif mode == "wrong_journal":
        with pytest.raises(
            PermissionError,
            match="Invalid DNS evidence context",
        ):
            provider(
                operation=latest.operation,
                submitted=latest,
            )

        assert calls == []

    else:
        with pytest.raises(PermissionError):
            provider(
                operation=submitted.operation,
                submitted=submitted,
            )

    assert "\n".join(
        connection.iterdump()
    ) == before

    assert not connection.in_transaction

    lock.assert_owned()

    assert repository.get_latest(
        request.operation_id
    ) == latest

    assert tuple(
        connection.execute(
            "PRAGMA integrity_check"
        ).fetchone()
    ) == ("ok",)

    assert connection.execute(
        "PRAGMA foreign_key_check"
    ).fetchall() == []
