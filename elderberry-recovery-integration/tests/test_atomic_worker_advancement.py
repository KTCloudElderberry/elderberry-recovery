from unittest.mock import patch

import pytest

from test_atomic_successor_transition import (
    context,
    prepare,
    dump,
    assert_integrity,
    assert_unchanged,
    successor_factory_context,
)

from app.models.recovery import RecoveryStatus

from app.models.recovery_execution_journal import (
    JournalStatus,
)

from app.services.automatic_recovery_worker import (
    AutomaticRecoveryWorker,
)

from app.db.recovery_execution_journal_repository import (
    RecoveryExecutionJournalRepository,
)

from app.services.recovery_execution_journal import (
    restore_journal_request,
)


def worker_context(context, monkeypatch):

    repository, values, successor, verified = (
        prepare(context)
    )

    service, request, entry = (
        successor_factory_context(context)
    )

    assert entry == verified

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

    return worker, service, request, successor, verified


def test_worker_atomic_successor_commit(
    context, monkeypatch
):

    worker, service, request, successor, verified = (
        worker_context(context, monkeypatch)
    )

    connection = context["connection"]

    # Synthetic test only: no infrastructure execution.
    with patch.object(
        worker,
        "_assert_external_service_live_interlock",
        return_value=None,
    ) as interlock:

        with patch.object(
            service,
            "record_intent",
            side_effect=AssertionError(
                "Separate successor insert forbidden"
            ),
        ) as separate:

            result = worker.advance_verified_live_stage(
                request=request,
                stage_service=service,
                next_request=successor,
            )

    interlock.assert_called_once_with(
        request=request,
    )

    separate.assert_not_called()

    assert result["state"].status is (
        RecoveryStatus.RECOVERING
    )

    entry = result["next_intent"]

    assert entry.status is JournalStatus.INTENT_RECORDED
    assert entry.revision == 0
    assert not result["completed"]
    assert not result["retry_authorized"]

    assert service._repository.get_latest(
        successor.operation_id
    ) == entry

    operation, raw = (
        service._repository.load_durable_request(
            operation_id=successor.operation_id,
        )
    )

    assert restore_journal_request(
        operation=operation,
        request_json=raw,
    ) == successor

    assert context["journal"].get_latest(
        context["operation_id"]
    ) == verified

    assert_integrity(connection)

    context["lock"].assert_owned()


@pytest.mark.parametrize(
    "phase",
    ["before_intent", "after_intent"],
)
def test_worker_atomic_successor_rollback(
    context, monkeypatch, phase
):

    worker, service, request, successor, verified = (
        worker_context(context, monkeypatch)
    )

    connection = context["connection"]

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
            (successor.event_id,),
        ).fetchone()[0]

        assert status == "RECOVERING"

        reached.append(phase)

        if phase == "after_intent":
            original(repository, *args, **kwargs)

        raise RuntimeError(
            "Injected worker atomic failure"
        )

    with patch.object(
        worker,
        "_assert_external_service_live_interlock",
        return_value=None,
    ):

        with patch.object(
            RecoveryExecutionJournalRepository,
            "_record_intent_in_transaction",
            new=injected,
        ):

            with pytest.raises(
                RuntimeError,
                match="Injected worker atomic failure",
            ):

                worker.advance_verified_live_stage(
                    request=request,
                    stage_service=service,
                    next_request=successor,
                )

    assert reached == [phase]

    assert_unchanged(
        context, before, verified
    )


def test_worker_real_fencing_boundary_preserved(
    context, monkeypatch
):

    worker, service, request, successor, verified = (
        worker_context(context, monkeypatch)
    )

    before = dump(context["connection"])

    # Real interlock: no mock or bypass.
    with pytest.raises(
        PermissionError,
        match="EXTERNAL_SERVICE_PERSISTENT_FENCING_REQUIRED",
    ):

        worker.advance_verified_live_stage(
            request=request,
            stage_service=service,
            next_request=successor,
        )

    assert_unchanged(
        context, before, verified
    )


@pytest.mark.parametrize(
    "flag",
    [
        "ELDERBERRY_AUTO_RECOVERY_ENABLED",
        "ELDERBERRY_AUTO_EXECUTION_ENABLED",
    ],
)
def test_worker_disabled_execution_preserved(
    context, monkeypatch, flag
):

    worker, service, request, successor, verified = (
        worker_context(context, monkeypatch)
    )

    monkeypatch.setenv(flag, "false")

    before = dump(context["connection"])

    with pytest.raises(
        PermissionError,
        match="LIVE_RECOVERY_EXECUTION_DISABLED",
    ):

        worker.advance_verified_live_stage(
            request=request,
            stage_service=service,
            next_request=successor,
        )

    assert_unchanged(
        context, before, verified
    )
