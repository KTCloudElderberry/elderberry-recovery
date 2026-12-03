from datetime import datetime, timezone
from time import sleep

import pytest

from app.db.external_service_probe_journal_repository import (
    ExternalServiceProbeJournalRepository,
)
from app.models.external_service_probe_journal import (
    ExternalServiceProbeJournalEntry,
    calculate_probe_entry_sha256,
)
from app.models.recovery_execution_journal import (
    JournalEntry,
    JournalStatus,
)
from app.models.recovery import RecoveryStatus

from test_multistage_atomic_advancement import (
    context,
    scenario,
    dns_updated,
    multistage,
    advance,
    dump,
    assert_rollback,
    assert_integrity,
)
from test_external_service_verification_model import make_probe


PROVIDER = "service-probe-test"
VERIFIER = "service-verifier-test"


def now():
    return datetime.now(timezone.utc)


@pytest.fixture
def persisted_probes(multistage, monkeypatch):
    data = multistage
    context = data["context"]

    monkeypatch.setattr(
        data["worker"],
        "_assert_external_service_live_interlock",
        lambda *args, **kwargs: None,
    )

    result = advance(data)

    assert result["state"].status is RecoveryStatus.VERIFYING

    request = data["successor"]
    journal = context["journal"]
    connection = context["connection"]

    intent = journal.get_latest(request.operation_id)

    assert intent.status is JournalStatus.INTENT_RECORDED

    operation = intent.operation

    dispatch = JournalEntry(
        operation=operation,
        status=JournalStatus.DISPATCHING,
        revision=1,
        recorded_at=now(),
        reason="Synthetic integration dispatch",
    )

    journal.append_entry(
        dispatch,
        expected_revision=0,
    )

    repository = ExternalServiceProbeJournalRepository(
        connection=connection,
        process_lock=context["lock"],
        attempt_id=operation.attempt_id,
        lock_acquired_at=operation.lock_acquired_at,
        expected_provider=PROVIDER,
    )

    from app.db.external_service_probe_journal_schema import (
        REQUIRED_OBJECTS,
        install_external_service_probe_journal_schema,
    )

    context["lock"].assert_owned()

    assert not connection.in_transaction
    assert connection.execute(
        "PRAGMA foreign_keys"
    ).fetchone()[0] == 1

    connection.execute("BEGIN IMMEDIATE")

    try:
        install_external_service_probe_journal_schema(
            connection
        )

        for name, expected_type in REQUIRED_OBJECTS.items():
            row = connection.execute(
                "SELECT type FROM main.sqlite_master WHERE name = ?",
                (name,),
            ).fetchone()

            assert row is not None
            assert row[0] == expected_type

        context["lock"].assert_owned()
        connection.commit()

    except BaseException:
        connection.rollback()
        raise

    assert not connection.in_transaction

    history = []

    for index in range(2):
        if index:
            sleep(request.minimum_probe_interval_seconds + 0.1)

        started_at = now()

        probe = make_probe(
            request,
            index,
            provider=PROVIDER,
            started_at=started_at,
            checked_at=now(),
        )

        assert probe.successful is True

        entry = ExternalServiceProbeJournalEntry(
            operation=operation,
            sequence=index + 1,
            dispatch_recorded_at=dispatch.recorded_at,
            safety_checked_at=started_at,
            recorded_at=now(),
            probe=probe,
            previous_entry_sha256=(
                calculate_probe_entry_sha256(history[-1])
                if history else None
            ),
        )

        stored = repository.append_entry(
            entry,
            expected_sequence=index + 1,
        )

        assert stored == entry
        history.append(entry)

    assert repository.get_aggregate_history(
        request=request,
        expected_status=JournalStatus.DISPATCHING,
    ) == tuple(history)

    assert_integrity(connection)

    return {
        "data": data,
        "context": context,
        "request": request,
        "operation": operation,
        "dispatch": dispatch,
        "repository": repository,
        "history": tuple(history),
    }


def test_real_probe_persistence(persisted_probes):
    values = persisted_probes
    history = values["history"]
    connection = values["context"]["connection"]

    assert len(history) == 2
    assert all(entry.probe.successful for entry in history)

    count = connection.execute(
        """
        SELECT COUNT(*)
        FROM main.recovery_external_service_probes
        WHERE operation_id = ?
        """,
        (values["request"].operation_id,),
    ).fetchone()[0]

    assert count == 2

    assert not connection.in_transaction
    assert_integrity(connection)


def test_duplicate_probe_rollback(persisted_probes):
    values = persisted_probes
    connection = values["context"]["connection"]
    before = dump(connection)

    from app.db.external_service_probe_journal_repository import (
        ProbeJournalRepositoryError,
    )

    with pytest.raises(ProbeJournalRepositoryError):
        values["repository"].append_entry(
            values["history"][-1],
            expected_sequence=2,
        )

    assert_rollback(values["data"], before)


def test_incomplete_external_stage_cannot_complete(
    persisted_probes,
):
    values = persisted_probes
    context = values["context"]
    connection = context["connection"]
    operation = values["operation"]

    from app.db.recovery_orchestration_repository import (
        RecoveryOrchestrationRepository,
        OrchestrationStateError,
    )

    repository = RecoveryOrchestrationRepository(
        connection=connection,
        process_lock=context["lock"],
    )

    before = dump(connection)

    with pytest.raises(
        OrchestrationStateError,
        match="Independent verification is incomplete",
    ):
        repository.transition_owned(
            event_id=operation.event_id,
            incident_id=operation.incident_id,
            attempt_id=operation.attempt_id,
            lock_acquired_at=operation.lock_acquired_at,
            expected_status=RecoveryStatus.VERIFYING,
            new_status=RecoveryStatus.COMPLETED,
            reason="Synthetic completion",
            expected_external_provider=PROVIDER,
            expected_external_verifier=VERIFIER,
        )

    assert_rollback(values["data"], before)

    assert connection.execute(
        """
        SELECT COUNT(*)
        FROM main.recovery_execution_locks
        WHERE lock_name = 'GLOBAL_RECOVERY'
          AND event_id = ?
        """,
        (operation.event_id,),
    ).fetchone()[0] == 1


from dataclasses import replace
from threading import Lock
from types import SimpleNamespace
import os

from app.core.external_service_probe_authorization import (
    ExternalServiceProbeAuthorization,
)
from app.services.external_service_safety import (
    ExternalServiceSafetyResult,
    ExternalServiceSafetyStatus,
    ExternalServiceSafetyGate,
)
from app.db.recovery_orchestration_repository import (
    RecoveryOrchestrationRepository,
    OrchestrationStateError,
)
from test_external_service_safety import service_scenario
from test_external_service_verification_model import service_target
from test_cloudflare_dns_executor import updated
from test_cloudflare_dns_verifier import observation


@pytest.fixture
def verified_external(persisted_probes, service_scenario):
    values = persisted_probes
    data = values["data"]
    context = values["context"]
    request = values["request"]
    service = data["service"]
    repository = values["repository"]

    config = replace(
        service_scenario["config"],
        target=request.target,
        probe_provider=PROVIDER,
        service_verifier=VERIFIER,
        required_consecutive_successes=(
            request.required_consecutive_successes
        ),
        minimum_probe_interval_seconds=(
            request.minimum_probe_interval_seconds
        ),
        verification_window_seconds=(
            request.verification_window_seconds
        ),
    )

    gate = ExternalServiceSafetyGate(config=config)

    # Synthetic safety/session setup only.
    # Aggregate policy, verifier and journal writes are real.
    session = object.__new__(
        ExternalServiceProbeAuthorization
    )

    session._service = service
    session._safety = SimpleNamespace(
        _connection=context["connection"],
        _process_lock=context["lock"],
        _lock_acquired_at=values["operation"].lock_acquired_at,
        _external_gate=gate,
    )

    session._repository = repository
    session._request = request
    session._evidence = ()
    session._operation = values["operation"]
    session._pid = os.getpid()
    session._mutex = Lock()
    session._closed = False
    session._dispatch = values["dispatch"]
    session._initial_safety = ExternalServiceSafetyResult(
        status=ExternalServiceSafetyStatus.PASSED,
        request=request,
        checked_at=values["dispatch"].recorded_at,
        reason="Synthetic integration safety assessment",
    )

    session._pending = None
    session._pending_safety = None
    session._consumed_at = None
    session._history = values["history"]
    session._aggregate_authorization = None

    verified = session.record_aggregate_verification(
        evidence_reference="synthetic:finalization-aggregate"
    )

    assert verified.status is JournalStatus.VERIFIED
    assert verified.revision == 3
    assert verified.executor == PROVIDER
    assert verified.verifier == VERIFIER

    assert context["journal"].get_latest(
        request.operation_id
    ) == verified

    assert session._closed is True
    assert_integrity(context["connection"])

    values["verified"] = verified

    values["config"] = config
    return values


def complete_external(values, **changes):
    context = values["context"]
    operation = values["operation"]

    repository = RecoveryOrchestrationRepository(
        connection=context["connection"],
        process_lock=context["lock"],
    )

    arguments = {
        "event_id": operation.event_id,
        "incident_id": operation.incident_id,
        "attempt_id": operation.attempt_id,
        "lock_acquired_at": operation.lock_acquired_at,
        "expected_status": RecoveryStatus.VERIFYING,
        "new_status": RecoveryStatus.COMPLETED,
        "reason": "Synthetic verified completion",
        "expected_external_provider": PROVIDER,
        "expected_external_verifier": VERIFIER,
    }

    arguments.update(changes)

    return repository.transition_owned(**arguments)


def test_verified_external_completes(verified_external):
    values = verified_external
    connection = values["context"]["connection"]
    operation = values["operation"]

    state = complete_external(values)

    assert state.status is RecoveryStatus.COMPLETED

    assert connection.execute(
        """
        SELECT status
        FROM main.recovery_events
        WHERE event_id = ?
        """,
        (operation.event_id,),
    ).fetchone()[0] == "COMPLETED"

    assert connection.execute(
        """
        SELECT COUNT(*)
        FROM main.recovery_execution_locks
        WHERE lock_name = 'GLOBAL_RECOVERY'
          AND event_id = ?
        """,
        (operation.event_id,),
    ).fetchone()[0] == 0

    assert connection.execute(
        """
        SELECT COUNT(*)
        FROM main.recovery_audit_logs
        WHERE event_id = ?
          AND from_status = 'VERIFYING'
          AND to_status = 'COMPLETED'
        """,
        (operation.event_id,),
    ).fetchone()[0] == 1

    assert_integrity(connection)


@pytest.mark.parametrize(
    "changes",
    [
        {"expected_external_provider": None},
        {"expected_external_verifier": None},
        {"expected_external_provider": "wrong-provider"},
        {"expected_external_verifier": "wrong-verifier"},
        {"expected_external_verifier": PROVIDER},
    ],
)
def test_finalization_identity_rejected(
    verified_external,
    changes,
):
    values = verified_external
    connection = values["context"]["connection"]
    before = dump(connection)

    with pytest.raises(
        OrchestrationStateError,
        match="Trusted external finalization identity required",
    ):
        complete_external(values, **changes)

    assert_rollback(values["data"], before)


def test_finalization_notification_failure_rolls_back(
    verified_external,
    monkeypatch,
):
    import app.db.recovery_orchestration_repository as module

    values = verified_external
    connection = values["context"]["connection"]
    before = dump(connection)

    original = module.insert_recovery_alert

    def fail_after_notification(*args, **kwargs):
        original(*args, **kwargs)
        assert connection.in_transaction
        raise RuntimeError("Synthetic notification failure")

    monkeypatch.setattr(
        module,
        "insert_recovery_alert",
        fail_after_notification,
    )

    with pytest.raises(
        RuntimeError,
        match="Synthetic notification failure",
    ):
        complete_external(values)

    assert_rollback(values["data"], before)


@pytest.mark.parametrize(
    "fault",
    [
        "missing_probe",
        "invalid_probe_digest",
        "missing_predecessor_evidence",
        "invalid_predecessor_digest",
        "expired_finalization",
    ],
)
def test_finalization_evidence_fault_rolls_back(
    verified_external,
    monkeypatch,
    fault,
):
    from datetime import timedelta

    import app.db.external_service_probe_journal_repository as probe_module

    values = verified_external
    connection = values["context"]["connection"]
    operation = values["operation"]

    before = dump(connection)

    if fault == "expired_finalization":
        monkeypatch.setattr(
            probe_module,
            "_now",
            lambda: now() + timedelta(seconds=120),
        )

        with pytest.raises(
            probe_module.ProbeJournalRepositoryError,
            match="Finalization evidence expired",
        ):
            complete_external(values)

    else:
        repository_class = (
            probe_module.ExternalServiceProbeJournalRepository
        )

        original = (
            repository_class
            ._assert_finalization_evidence_in_transaction
        )

        def inject_fault(self, *, candidate):
            assert connection.in_transaction

            if fault == "missing_probe":
                cursor = connection.execute(
                    """
                    DELETE FROM main.recovery_external_service_probes
                    WHERE operation_id = ?
                      AND sequence = 2
                    """,
                    (operation.operation_id,),
                )

            elif fault == "invalid_probe_digest":
                cursor = connection.execute(
                    """
                    UPDATE main.recovery_external_service_probes
                    SET entry_sha256 = ?
                    WHERE operation_id = ?
                      AND sequence = 2
                    """,
                    ("0" * 64, operation.operation_id),
                )

            else:
                raise AssertionError("Unexpected fault")

            assert cursor.rowcount == 1

            return original(self, candidate=candidate)

        if fault in {
            "missing_probe",
            "invalid_probe_digest",
        }:
            monkeypatch.setattr(
                repository_class,
                "_assert_finalization_evidence_in_transaction",
                inject_fault,
            )

        else:
            from app.db.recovery_stage_evidence_repository import (
                RecoveryStageEvidenceRepository,
            )

            original_chain = (
                RecoveryStageEvidenceRepository
                ._assert_durable_chain_in_transaction
            )

            def inject_predecessor_fault(
                self, *, predecessors
            ):
                assert connection.in_transaction

                predecessor_id = (
                    predecessors[-1].operation.operation_id
                )

                if fault == "missing_predecessor_evidence":
                    cursor = connection.execute(
                        """
                        DELETE FROM main.recovery_stage_evidence
                        WHERE operation_id = ?
                        """,
                        (predecessor_id,),
                    )
                else:
                    cursor = connection.execute(
                        """
                        UPDATE main.recovery_stage_evidence
                        SET payload_sha256 = ?
                        WHERE operation_id = ?
                        """,
                        ("0" * 64, predecessor_id),
                    )

                assert cursor.rowcount == 1

                return original_chain(
                    self,
                    predecessors=predecessors,
                )

            monkeypatch.setattr(
                RecoveryStageEvidenceRepository,
                "_assert_durable_chain_in_transaction",
                inject_predecessor_fault,
            )

        import sqlite3

        if fault in {
            "missing_probe",
            "invalid_probe_digest",
        }:
            with pytest.raises(
                sqlite3.IntegrityError,
                match=(
                    "^External service probe cannot be deleted$"
                    if fault == "missing_probe"
                    else "^External service probe journal is append-only$"
                ),
            ):
                complete_external(values)
        else:
            with pytest.raises((RuntimeError, ValueError)):
                complete_external(values)

    assert_rollback(values["data"], before)

    assert connection.execute(
        """
        SELECT status
        FROM main.recovery_events
        WHERE event_id = ?
        """,
        (operation.event_id,),
    ).fetchone()[0] == "VERIFYING"

    assert connection.execute(
        """
        SELECT COUNT(*)
        FROM main.recovery_execution_locks
        WHERE lock_name = 'GLOBAL_RECOVERY'
          AND event_id = ?
        """,
        (operation.event_id,),
    ).fetchone()[0] == 1

    assert_integrity(connection)



def test_finalization_missing_probe_readback_rejected(
    verified_external,
    monkeypatch,
):
    import app.db.external_service_probe_journal_repository as module

    values = verified_external
    connection = values["context"]["connection"]

    before = dump(connection)

    repository_class = (
        module.ExternalServiceProbeJournalRepository
    )

    original = repository_class._load_history

    def incomplete_history(self, *, request, dispatch):
        history = original(
            self,
            request=request,
            dispatch=dispatch,
        )

        assert connection.in_transaction
        assert len(history) == 2

        return history[:-1]

    monkeypatch.setattr(
        repository_class,
        "_load_history",
        incomplete_history,
    )

    with pytest.raises(
        module.ProbeJournalRepositoryError,
        match="Insufficient successful finalization probes",
    ):
        complete_external(values)

    assert_rollback(values["data"], before)
    assert_integrity(connection)


def worker_finalization_config(values, service_scenario):
    request = values["request"]

    return replace(
        service_scenario["config"],
        target=request.target,
        probe_provider=PROVIDER,
        service_verifier=VERIFIER,
        required_consecutive_successes=(
            request.required_consecutive_successes
        ),
        minimum_probe_interval_seconds=(
            request.minimum_probe_interval_seconds
        ),
        verification_window_seconds=(
            request.verification_window_seconds
        ),
    )


def test_worker_completes_verified_external(
    verified_external,
    service_scenario,
):
    values = verified_external
    data = values["data"]
    context = values["context"]
    connection = context["connection"]
    operation = values["operation"]

    config = worker_finalization_config(
        values,
        service_scenario,
    )

    result = data["worker"].advance_verified_live_stage(
        request=values["request"],
        stage_service=data["service"],
        external_safety_config=config,
    )

    assert result["state"].status is RecoveryStatus.COMPLETED

    assert connection.execute(
        """
        SELECT status
        FROM main.recovery_events
        WHERE event_id = ?
        """,
        (operation.event_id,),
    ).fetchone()[0] == "COMPLETED"

    assert connection.execute(
        """
        SELECT COUNT(*)
        FROM main.recovery_execution_locks
        WHERE lock_name = 'GLOBAL_RECOVERY'
          AND event_id = ?
        """,
        (operation.event_id,),
    ).fetchone()[0] == 0

    assert_integrity(connection)


def test_worker_missing_finalization_config(
    verified_external,
):
    values = verified_external
    data = values["data"]
    connection = values["context"]["connection"]

    before = dump(connection)

    with pytest.raises(
        PermissionError,
        match="LIVE_FINALIZATION_TRUST_CONFIG_REQUIRED",
    ):
        data["worker"].advance_verified_live_stage(
            request=values["request"],
            stage_service=data["service"],
        )

    assert_rollback(data, before)


def test_worker_wrong_finalization_identity(
    verified_external,
    service_scenario,
):
    values = verified_external
    data = values["data"]
    connection = values["context"]["connection"]

    config = replace(
        worker_finalization_config(
            values,
            service_scenario,
        ),
        probe_provider="synthetic:wrong-provider",
    )

    before = dump(connection)

    with pytest.raises(
        OrchestrationStateError,
        match="Trusted external finalization identity required",
    ):
        data["worker"].advance_verified_live_stage(
            request=values["request"],
            stage_service=data["service"],
            external_safety_config=config,
        )

    assert_rollback(data, before)


def test_worker_finalization_persistent_fencing_required(
    verified_external,
    service_scenario,
    monkeypatch,
):
    values = verified_external
    data = values["data"]
    worker = data["worker"]
    connection = values["context"]["connection"]

    monkeypatch.delattr(
        worker,
        "_assert_external_service_live_interlock",
    )

    config = worker_finalization_config(
        values,
        service_scenario,
    )

    before = dump(connection)

    with pytest.raises(
        PermissionError,
        match="EXTERNAL_SERVICE_PERSISTENT_FENCING_REQUIRED",
    ):
        worker.advance_verified_live_stage(
            request=values["request"],
            stage_service=data["service"],
            external_safety_config=config,
        )

    assert_rollback(data, before)


def test_successor_cycle_completes_external(
    verified_external,
    service_scenario,
):
    values = verified_external
    data = values["data"]
    context = values["context"]
    connection = context["connection"]
    operation = values["operation"]

    config = worker_finalization_config(
        values,
        service_scenario,
    )

    data["worker"].run_verified_successor_cycle(
        request=values["request"],
        stage_service=data["service"],
        external_safety_config=config,
    )

    assert connection.execute(
        """
        SELECT status
        FROM main.recovery_events
        WHERE event_id = ?
        """,
        (operation.event_id,),
    ).fetchone()[0] == "COMPLETED"

    assert connection.execute(
        """
        SELECT COUNT(*)
        FROM main.recovery_execution_locks
        WHERE lock_name = 'GLOBAL_RECOVERY'
          AND event_id = ?
        """,
        (operation.event_id,),
    ).fetchone()[0] == 0

    assert connection.execute(
        """
        SELECT COUNT(*)
        FROM main.recovery_audit_logs
        WHERE event_id = ?
          AND from_status = 'VERIFYING'
          AND to_status = 'COMPLETED'
        """,
        (operation.event_id,),
    ).fetchone()[0] == 1

    assert_integrity(connection)


def test_successor_cycle_requires_trust_config(
    verified_external,
):
    values = verified_external
    data = values["data"]
    connection = values["context"]["connection"]

    before = dump(connection)

    with pytest.raises(
        PermissionError,
        match="LIVE_FINALIZATION_TRUST_CONFIG_REQUIRED",
    ):
        data["worker"].run_verified_successor_cycle(
            request=values["request"],
            stage_service=data["service"],
        )

    assert_rollback(data, before)


def test_successor_cycle_requires_persistent_fencing(
    verified_external,
    service_scenario,
    monkeypatch,
):
    values = verified_external
    data = values["data"]
    worker = data["worker"]
    connection = values["context"]["connection"]

    monkeypatch.delattr(
        worker,
        "_assert_external_service_live_interlock",
    )

    config = worker_finalization_config(
        values,
        service_scenario,
    )

    before = dump(connection)

    with pytest.raises(
        PermissionError,
        match="EXTERNAL_SERVICE_PERSISTENT_FENCING_REQUIRED",
    ):
        worker.run_verified_successor_cycle(
            request=values["request"],
            stage_service=data["service"],
            external_safety_config=config,
        )

    assert_rollback(data, before)


@pytest.mark.parametrize(
    "mode",
    [
        "disabled",
        "fencing_blocked",
        "missing_config",
        "completed",
    ],
)
def test_runtime_verified_finalization(
    verified_external,
    monkeypatch,
    mode,
):
    from dataclasses import replace

    from tools.run_recovery_worker import run_runtime_cycle

    from app.services.automatic_recovery_worker import (
        AutomaticRecoveryWorker,
    )

    from app.services.external_service_safety import (
        ExternalServiceSafetyConfig,
    )

    from app.services.persistent_fencing_interlock import (
        require_persistent_fencing,
    )

    values = verified_external
    context = values["context"]
    connection = context["connection"]
    lock = context["lock"]
    request = values["request"]

    worker = AutomaticRecoveryWorker(
        connection=connection,
        process_lock=lock,
    )

    # Reuse the independently configured synthetic fixture
    # rather than deriving identities from journal entries.
    config = values.get("config")

    if type(config) is not ExternalServiceSafetyConfig:
        pytest.fail(
            "Fixture must expose its independent safety config"
        )

    monkeypatch.setenv(
        "ELDERBERRY_AUTO_RECOVERY_ENABLED",
        "true",
    )

    monkeypatch.setenv(
        "ELDERBERRY_AUTO_EXECUTION_ENABLED",
        "false" if mode == "disabled" else "true",
    )

    if mode == "fencing_blocked":
        def blocked(*, request):
            require_persistent_fencing(
                reason=(
                    "EXTERNAL_SERVICE_"
                    "PERSISTENT_FENCING_REQUIRED"
                ),
            )

        monkeypatch.setattr(
            worker,
            "_assert_external_service_live_interlock",
            blocked,
        )

    else:
        # Isolated integration test only.
        monkeypatch.setattr(
            worker,
            "_assert_external_service_live_interlock",
            lambda **kwargs: None,
        )

    before = "\n".join(connection.iterdump())

    result = run_runtime_cycle(
        worker,
        external_safety_config=(
            None if mode == "missing_config" else config
        ),
    )

    for name in (
        "dispatch_authorized",
        "promotion_authorized",
        "lock_release_authorized",
    ):
        assert result[name] is False

    if mode != "completed":
        expected = {
            "disabled":
                "VERIFIED_STAGE_ADVANCEMENT_REQUIRED",
            "fencing_blocked":
                "VERIFIED_STAGE_PERSISTENT_FENCING_REQUIRED",
            "missing_config":
                "VERIFIED_STAGE_TARGET_CONTEXT_REQUIRED",
        }

        assert result["reason"] == expected[mode]
        assert result["state_transition"] is None
        assert "\n".join(connection.iterdump()) == before

    else:
        assert result["reason"] == (
            "VERIFIED_RECOVERY_COMPLETED"
        )
        assert result["state_transition"] == "COMPLETED"
        assert result["completed"] is True

        saved = connection.execute("""
            SELECT status
            FROM main.recovery_events
            WHERE event_id = ?
        """, (request.event_id,)).fetchone()

        assert saved is not None
        assert tuple(saved) == ("COMPLETED",)

        assert connection.execute("""
            SELECT COUNT(*)
            FROM main.recovery_execution_locks
            WHERE lock_name = 'GLOBAL_RECOVERY'
        """).fetchone()[0] == 0

    assert not connection.in_transaction

    integrity = connection.execute(
        "PRAGMA integrity_check"
    ).fetchone()

    assert integrity is not None
    assert tuple(integrity) == ("ok",)

    assert connection.execute(
        "PRAGMA foreign_key_check"
    ).fetchall() == []

    lock.assert_owned()


def test_historical_probe_reader_rejects_idle_connection():
    import sqlite3

    from app.db.external_service_probe_journal_repository import (
        ExternalServiceProbeJournalRepository,
    )

    connection = sqlite3.connect(":memory:")

    try:
        connection.execute("PRAGMA foreign_keys = ON")

        with pytest.raises(Exception):
            ExternalServiceProbeJournalRepository.read_completed_probe_history(
                connection=connection,
                candidate=None,
            )
    finally:
        connection.close()


def test_historical_probe_completed_success(verified_external):

    import sqlite3
    from app.db.external_service_probe_journal_repository import (
        ExternalServiceProbeJournalRepository,
    )
    from app.db.recovery_execution_journal_repository import (
        RecoveryExecutionJournalRepository,
    )
    from app.models.recovery_execution_journal import (
        RecoveryExecutionStage,
    )

    values = verified_external
    connection = values["context"]["connection"]
    operation = values["operation"]

    state = complete_external(values)

    assert state.status is RecoveryStatus.COMPLETED

    assert connection.execute(
        """
        SELECT status
        FROM main.recovery_events
        WHERE event_id = ?
        """,
        (operation.event_id,),
    ).fetchone()[0] == "COMPLETED"

    assert connection.execute(
        """
        SELECT COUNT(*)
        FROM main.recovery_execution_locks
        WHERE lock_name = 'GLOBAL_RECOVERY'
          AND event_id = ?
        """,
        (operation.event_id,),
    ).fetchone()[0] == 0

    assert connection.execute(
        """
        SELECT COUNT(*)
        FROM main.recovery_audit_logs
        WHERE event_id = ?
          AND from_status = 'VERIFYING'
          AND to_status = 'COMPLETED'
        """,
        (operation.event_id,),
    ).fetchone()[0] == 1

    assert_integrity(connection)

    from pathlib import Path
    import os

    def fixture_connections(value, depth=0):
        if depth > 4:
            return

        if isinstance(value, sqlite3.Connection):
            yield value
        elif isinstance(value, dict):
            for item in value.values():
                yield from fixture_connections(
                    item, depth + 1
                )
        elif isinstance(value, (tuple, list)):
            for item in value:
                yield from fixture_connections(
                    item, depth + 1
                )

    connections = {
        id(conn): conn
        for conn in fixture_connections(verified_external)
    }

    assert len(connections) == 1, (
        "Expected one fixture SQLite connection"
    )

    fixture_connection = next(iter(connections.values()))

    db = Path(
        fixture_connection.execute(
            "PRAGMA database_list"
        ).fetchone()[2]
    ).resolve()

    assert db.is_file()
    assert str(db).startswith("/tmp/pytest-")

    connection = sqlite3.connect(db)

    try:
        connection.execute("PRAGMA foreign_keys = ON")
        connection.execute("BEGIN IMMEDIATE")

        rows = connection.execute("""
            SELECT operation_id
            FROM main.recovery_execution_operations
        """).fetchall()

        candidates = []

        for row in rows:
            history = (
                RecoveryExecutionJournalRepository
                .read_completed_history(
                    connection=connection,
                    operation_id=row[0],
                )
            )

            if (
                history[-1].operation.stage
                is RecoveryExecutionStage.EXTERNAL_SERVICE
            ):
                candidates.append(history[-1])

        assert len(candidates) == 1

        probes = (
            ExternalServiceProbeJournalRepository
            .read_completed_probe_history(
                connection=connection,
                candidate=candidates[0],
            )
        )

        assert probes

    finally:
        connection.rollback()
        connection.close()



@pytest.mark.parametrize(
    "fault",
    ["none", "missing", "checksum", "revision"],
)
def test_completed_incident_close_integration(verified_external, monkeypatch, fault):

    import sqlite3
    from app.db.external_service_probe_journal_repository import (
        ExternalServiceProbeJournalRepository,
    )
    from app.db.recovery_execution_journal_repository import (
        RecoveryExecutionJournalRepository,
    )
    from app.models.recovery_execution_journal import (
        RecoveryExecutionStage,
    )

    values = verified_external
    connection = values["context"]["connection"]
    operation = values["operation"]

    state = complete_external(values)

    assert state.status is RecoveryStatus.COMPLETED

    assert connection.execute(
        """
        SELECT status
        FROM main.recovery_events
        WHERE event_id = ?
        """,
        (operation.event_id,),
    ).fetchone()[0] == "COMPLETED"

    assert connection.execute(
        """
        SELECT COUNT(*)
        FROM main.recovery_execution_locks
        WHERE lock_name = 'GLOBAL_RECOVERY'
          AND event_id = ?
        """,
        (operation.event_id,),
    ).fetchone()[0] == 0

    assert connection.execute(
        """
        SELECT COUNT(*)
        FROM main.recovery_audit_logs
        WHERE event_id = ?
          AND from_status = 'VERIFYING'
          AND to_status = 'COMPLETED'
        """,
        (operation.event_id,),
    ).fetchone()[0] == 1

    assert_integrity(connection)

    from pathlib import Path
    import os

    def fixture_connections(value, depth=0):
        if depth > 4:
            return

        if isinstance(value, sqlite3.Connection):
            yield value
        elif isinstance(value, dict):
            for item in value.values():
                yield from fixture_connections(
                    item, depth + 1
                )
        elif isinstance(value, (tuple, list)):
            for item in value:
                yield from fixture_connections(
                    item, depth + 1
                )

    connections = {
        id(conn): conn
        for conn in fixture_connections(verified_external)
    }

    assert len(connections) == 1, (
        "Expected one fixture SQLite connection"
    )

    fixture_connection = next(iter(connections.values()))

    db = Path(
        fixture_connection.execute(
            "PRAGMA database_list"
        ).fetchone()[2]
    ).resolve()

    assert db.is_file()
    assert str(db).startswith("/tmp/pytest-")

    connection = sqlite3.connect(db)

    try:
        connection.execute("PRAGMA foreign_keys = ON")
        connection.execute("BEGIN IMMEDIATE")

        rows = connection.execute("""
            SELECT operation_id
            FROM main.recovery_execution_operations
        """).fetchall()

        candidates = []

        for row in rows:
            history = (
                RecoveryExecutionJournalRepository
                .read_completed_history(
                    connection=connection,
                    operation_id=row[0],
                )
            )

            if (
                history[-1].operation.stage
                is RecoveryExecutionStage.EXTERNAL_SERVICE
            ):
                candidates.append(history[-1])

        assert len(candidates) == 1

        probes = (
            ExternalServiceProbeJournalRepository
            .read_completed_probe_history(
                connection=connection,
                candidate=candidates[0],
            )
        )

        assert probes

    finally:
        connection.rollback()
        connection.close()

    from contextlib import contextmanager
    from app.db import incident_repository as repository

    request_type = (
        repository.IncidentCloseRequest
    )

    connection = sqlite3.connect(db)
    connection.row_factory = sqlite3.Row

    try:
        connection.execute("PRAGMA foreign_keys = ON")

        event = connection.execute("""
            SELECT event_id, incident_id,
                   incident_status, status
            FROM recovery_events
            WHERE status = 'COMPLETED'
        """).fetchone()

        assert event is not None
        assert event["incident_status"] == "OPEN"

        event_id = event["event_id"]
        incident_id = event["incident_id"]

        if fault == "missing":
            cursor = connection.execute("""
                DELETE FROM recovery_stage_evidence
                WHERE operation_id = (
                    SELECT operation_id
                    FROM recovery_stage_evidence
                    LIMIT 1
                )
            """)
            assert cursor.rowcount == 1

        elif fault == "checksum":
            cursor = connection.execute("""
                UPDATE recovery_stage_evidence
                SET payload_sha256 = ?
            """, ("0" * 64,))
            assert cursor.rowcount > 0

        elif fault == "revision":
            cursor = connection.execute("""
                UPDATE recovery_stage_evidence
                SET journal_revision = 2
            """)
            assert cursor.rowcount > 0

        connection.commit()

        @contextmanager
        def isolated_connection():
            with connection:
                yield connection

        monkeypatch.setattr(
            repository,
            "get_connection",
            isolated_connection,
        )

        request = request_type(
            actor="integration-admin",
            reason="Completed recovery review",
        )

        if fault == "none":
            result = repository.close_incident_guarded(
                incident_id, request
            )

            assert result["incident_status"] == "CLOSED"
            assert result["recovery_status"] == "COMPLETED"

        else:
            with pytest.raises(
                repository.IncidentLifecycleConflict,
                match="Incident has durable execution history",
            ):
                repository.close_incident_guarded(
                    incident_id, request
                )

        current = connection.execute("""
            SELECT incident_status, status
            FROM recovery_events
            WHERE event_id = ?
        """, (event_id,)).fetchone()

        assert current["status"] == "COMPLETED"

        assert current["incident_status"] == (
            "CLOSED" if fault == "none" else "OPEN"
        )

        audit_count = connection.execute("""
            SELECT COUNT(*)
            FROM incident_lifecycle_audit_logs
            WHERE event_id = ?
              AND to_status = 'CLOSED'
        """, (event_id,)).fetchone()[0]

        assert audit_count == (
            1 if fault == "none" else 0
        )

    finally:
        connection.close()


@pytest.mark.parametrize("fault", ["missing", "checksum"])
def test_completed_incident_probe_integrity(verified_external, monkeypatch, fault):

    import sqlite3
    from app.db.external_service_probe_journal_repository import (
        ExternalServiceProbeJournalRepository,
    )
    from app.db.recovery_execution_journal_repository import (
        RecoveryExecutionJournalRepository,
    )
    from app.models.recovery_execution_journal import (
        RecoveryExecutionStage,
    )

    values = verified_external
    connection = values["context"]["connection"]
    operation = values["operation"]

    state = complete_external(values)

    assert state.status is RecoveryStatus.COMPLETED

    assert connection.execute(
        """
        SELECT status
        FROM main.recovery_events
        WHERE event_id = ?
        """,
        (operation.event_id,),
    ).fetchone()[0] == "COMPLETED"

    assert connection.execute(
        """
        SELECT COUNT(*)
        FROM main.recovery_execution_locks
        WHERE lock_name = 'GLOBAL_RECOVERY'
          AND event_id = ?
        """,
        (operation.event_id,),
    ).fetchone()[0] == 0

    assert connection.execute(
        """
        SELECT COUNT(*)
        FROM main.recovery_audit_logs
        WHERE event_id = ?
          AND from_status = 'VERIFYING'
          AND to_status = 'COMPLETED'
        """,
        (operation.event_id,),
    ).fetchone()[0] == 1

    assert_integrity(connection)

    from pathlib import Path
    import os

    def fixture_connections(value, depth=0):
        if depth > 4:
            return

        if isinstance(value, sqlite3.Connection):
            yield value
        elif isinstance(value, dict):
            for item in value.values():
                yield from fixture_connections(
                    item, depth + 1
                )
        elif isinstance(value, (tuple, list)):
            for item in value:
                yield from fixture_connections(
                    item, depth + 1
                )

    connections = {
        id(conn): conn
        for conn in fixture_connections(verified_external)
    }

    assert len(connections) == 1, (
        "Expected one fixture SQLite connection"
    )

    fixture_connection = next(iter(connections.values()))

    db = Path(
        fixture_connection.execute(
            "PRAGMA database_list"
        ).fetchone()[2]
    ).resolve()

    assert db.is_file()
    assert str(db).startswith("/tmp/pytest-")

    connection = sqlite3.connect(db)

    try:
        connection.execute("PRAGMA foreign_keys = ON")
        connection.execute("BEGIN IMMEDIATE")

        rows = connection.execute("""
            SELECT operation_id
            FROM main.recovery_execution_operations
        """).fetchall()

        candidates = []

        for row in rows:
            history = (
                RecoveryExecutionJournalRepository
                .read_completed_history(
                    connection=connection,
                    operation_id=row[0],
                )
            )

            if (
                history[-1].operation.stage
                is RecoveryExecutionStage.EXTERNAL_SERVICE
            ):
                candidates.append(history[-1])

        assert len(candidates) == 1

        probes = (
            ExternalServiceProbeJournalRepository
            .read_completed_probe_history(
                connection=connection,
                candidate=candidates[0],
            )
        )

        assert probes

    finally:
        connection.rollback()
        connection.close()

    from contextlib import contextmanager
    from app.db import incident_repository as repository

    request_type = (
        repository.IncidentCloseRequest
    )

    connection = sqlite3.connect(db)
    connection.row_factory = sqlite3.Row

    try:
        connection.execute("PRAGMA foreign_keys = ON")

        event = connection.execute("""
            SELECT event_id, incident_id,
                   incident_status, status
            FROM recovery_events
            WHERE status = 'COMPLETED'
        """).fetchone()

        assert event is not None
        assert event["incident_status"] == "OPEN"

        event_id = event["event_id"]
        incident_id = event["incident_id"]

        tables = [
            row[0]
            for row in connection.execute("""
                SELECT name
                FROM main.sqlite_master
                WHERE type = 'table'
                  AND name LIKE '%external%probe%'
            """)
        ]

        populated = []

        for table in tables:
            assert table.isidentifier()

            count = connection.execute(
                f'SELECT COUNT(*) FROM "{table}"'
            ).fetchone()[0]

            if count:
                populated.append(table)

        assert populated, "No durable probe records"

        # Fault injection: isolated pytest database only.
        assert db.is_file()
        assert str(db.resolve()).startswith("/tmp/pytest-")

        triggers = connection.execute("""
            SELECT name, tbl_name, sql
            FROM main.sqlite_master
            WHERE type = 'trigger'
        """).fetchall()

        selected = [
            row for row in triggers
            if row[1] in populated
        ]

        assert selected, "Probe protection triggers absent"

        for trigger in selected:
            name = trigger[0]
            assert name.isidentifier()

            connection.execute(
                f'DROP TRIGGER main."{name}"'
            )

        print(
            "Isolated fault injection triggers:",
            len(selected),
        )


        if fault == "missing":
            removed = 0

            for table in populated:
                cursor = connection.execute(
                    f'DELETE FROM "{table}"'
                )
                removed += cursor.rowcount

            assert removed > 0

        elif fault == "checksum":
            import secrets

            table = "recovery_external_service_probes"
            assert table in populated

            row = connection.execute("""
                SELECT rowid, entry_sha256
                FROM recovery_external_service_probes
                LIMIT 1
            """).fetchone()

            assert row is not None

            digest = secrets.token_hex(32)

            assert digest != row[1]

            assert connection.execute("""
                SELECT COUNT(*)
                FROM recovery_external_service_probes
                WHERE entry_sha256 = ?
            """, (digest,)).fetchone()[0] == 0

            cursor = connection.execute("""
                UPDATE recovery_external_service_probes
                SET entry_sha256 = ?
                WHERE rowid = ?
            """, (digest, row[0]))

            assert cursor.rowcount == 1

            print("PASS: Single probe checksum corrupted")

        elif fault == "revision":
            raise AssertionError("Unsupported probe fault")

        # Restore protection before example-test-credential-not-for-production close policy.
        for trigger in selected:
            assert trigger[2]
            connection.execute(trigger[2])

        restored = {
            row[0]
            for row in connection.execute("""
                SELECT name
                FROM main.sqlite_master
                WHERE type = 'trigger'
            """)
        }

        assert all(
            trigger[0] in restored
            for trigger in selected
        )

        connection.commit()

        @contextmanager
        def isolated_connection():
            with connection:
                yield connection

        monkeypatch.setattr(
            repository,
            "get_connection",
            isolated_connection,
        )

        request = request_type(
            actor="integration-admin",
            reason="Completed recovery review",
        )

        if fault == "none":
            result = repository.close_incident_guarded(
                incident_id, request
            )

            assert result["incident_status"] == "CLOSED"
            assert result["recovery_status"] == "COMPLETED"

        else:
            with pytest.raises(
                repository.IncidentLifecycleConflict,
                match="Incident has durable execution history",
            ):
                repository.close_incident_guarded(
                    incident_id, request
                )

        current = connection.execute("""
            SELECT incident_status, status
            FROM recovery_events
            WHERE event_id = ?
        """, (event_id,)).fetchone()

        assert current["status"] == "COMPLETED"

        assert current["incident_status"] == (
            "CLOSED" if fault == "none" else "OPEN"
        )

        audit_count = connection.execute("""
            SELECT COUNT(*)
            FROM incident_lifecycle_audit_logs
            WHERE event_id = ?
              AND to_status = 'CLOSED'
        """, (event_id,)).fetchone()[0]

        assert audit_count == (
            1 if fault == "none" else 0
        )

    finally:
        connection.close()
