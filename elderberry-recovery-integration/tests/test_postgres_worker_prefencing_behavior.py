from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace
import socket
import sqlite3

import pytest

from app.db import database

from app.models.recovery_execution_journal import (
    JournalStatus,
)

from app.services.automatic_recovery_worker import (
    AutomaticRecoveryCandidate,
    AutomaticRecoveryWorker,
)

from app.services.recovery_stage_safety import (
    RecoveryStageSafetyService,
)

from app.services.postgres_prefencing_intent import (
    PreFencingIntentService,
)

from app.services.postgres_atomic_fencing_intent import (
    AtomicFencingIntentService,
)

from app.db.postgres_trust_repository import (
    PostgresTrustRepository,
)

from app.services.recovery_execution_journal import (
    restore_journal_request,
)

from test_postgres_atomic_fencing_intent import (
    atomic_context,
    counts,
    snapshot,
)

from test_postgres_lineage_validation import (
    observations,
)

from test_postgres_prefencing_intent import (
    integrated_context,
)


REVIEW = "POSTGRES_PREFENCING_TRUST_REVIEW_REQUIRED"



@pytest.fixture
def tmp_path():
    from tempfile import TemporaryDirectory

    with TemporaryDirectory(
        prefix="pytest-elderberry-worker-prefencing-",
        dir="/tmp",
    ) as directory:
        path = Path(directory).resolve()

        assert path.parent == Path("/tmp")
        assert path.name.startswith(
            "pytest-elderberry-"
        )

        path.chmod(0o700)

        yield path


@pytest.fixture
def worker_context(
    integrated_context,
    monkeypatch,
):
    data = integrated_context

    connection = data["connection"]
    lock = data["lock"]

    path = Path(
        connection.execute(
            "PRAGMA database_list"
        ).fetchone()[2]
    ).resolve()

    assert path.is_relative_to(Path("/tmp"))
    assert any(
        part.startswith("pytest-")
        for part in path.parts
    )

    assert path.name == "recovery.sqlite3"

    monkeypatch.setattr(
        database,
        "DB_PATH",
        path,
    )

    monkeypatch.setenv(
        "ELDERBERRY_DB_PATH",
        str(path),
    )

    monkeypatch.setenv(
        "ELDERBERRY_AUTO_RECOVERY_ENABLED",
        "true",
    )

    monkeypatch.setenv(
        "ELDERBERRY_AUTO_EXECUTION_ENABLED",
        "true",
    )

    monkeypatch.setenv(
        "ELDERBERRY_ADMIN_MUTATIONS_ENABLED",
        "false",
    )

    def deny_network(*args, **kwargs):
        raise AssertionError(
            "Network access forbidden in isolated test"
        )

    monkeypatch.setattr(
        socket.socket,
        "connect",
        deny_network,
    )

    monkeypatch.setattr(
        socket.socket,
        "connect_ex",
        deny_network,
    )

    monkeypatch.setattr(
        socket,
        "create_connection",
        deny_network,
    )

    monkeypatch.setattr(
        socket,
        "getaddrinfo",
        deny_network,
    )

    worker = AutomaticRecoveryWorker(
        connection=connection,
        process_lock=lock,
    )

    values = data["arguments"]

    candidate = AutomaticRecoveryCandidate(
        event_id=values["event_id"],
        incident_id=values["incident_id"],
        lock_acquired_at=values["lock_acquired_at"],
    )

    # Synthetic reservation history for the isolated DB.
    # Do not replace or bypass Worker.select().

    from datetime import datetime, timezone
    from hashlib import sha256
    from uuid import uuid4

    now = datetime.now(timezone.utc).isoformat()

    def insert_fixture_row(table, values):
        allowed = {
            "recovery_audit_logs",
            "diagnosis_event_history",
        }

        assert table in allowed

        columns = connection.execute(
            f"PRAGMA main.table_info({table})"
        ).fetchall()

        assert columns, table

        names = []
        parameters = []

        for column in columns:
            _, name, kind, required, default, pk = column

            if name in values:
                names.append(name)
                parameters.append(values[name])
                continue

            if pk and kind.upper() == "INTEGER":
                continue

            if required and default is None:
                raise AssertionError(
                    f"Unmapped required fixture field: "
                    f"{table}.{name}"
                )

        assert names

        quoted = ", ".join(
            f'"{name}"' for name in names
        )

        placeholders = ", ".join(
            "?" for _ in names
        )

        connection.execute(
            f"INSERT INTO main.{table} "
            f"({quoted}) VALUES ({placeholders})",
            parameters,
        )

    lock.assert_owned()
    assert not connection.in_transaction

    assert connection.execute(
        """
        SELECT COUNT(*)
        FROM main.recovery_audit_logs
        WHERE event_id = ?
        """,
        (candidate.event_id,),
    ).fetchone()[0] == 0

    assert connection.execute(
        """
        SELECT COUNT(*)
        FROM main.diagnosis_event_history
        WHERE recovery_event_id = ?
        """,
        (candidate.event_id,),
    ).fetchone()[0] == 0

    connection.execute("BEGIN IMMEDIATE")

    try:
        for previous, current in (
            (None, "DETECTED"),
            ("DETECTED", "VALIDATING"),
        ):
            insert_fixture_row(
                "recovery_audit_logs",
                {
                    "event_id": candidate.event_id,
                    "incident_id": candidate.incident_id,
                    "from_status": previous,
                    "to_status": current,
                    "reason": "ISOLATED_TEST_RESERVATION",
                    "actor": "isolated-test",
                    "source": "isolated-test",
                    "created_at": now,
                    "recorded_at": now,
                    "changed_at": now,
                    "timestamp": now,
                },
            )

        external_id = str(uuid4())

        payload = (
            "isolated-test:" + external_id
        ).encode()

        insert_fixture_row(
            "diagnosis_event_history",
            {
                "external_event_id": external_id,
                "incident_id": candidate.incident_id,
                "recovery_event_id": candidate.event_id,
                "failure_type": "SITE_OUTAGE",
                "source": "isolated-test",
                "detected_at": now,
                "received_at": now,
                "status": "firing",
                "payload_sha256": sha256(
                    payload
                ).hexdigest(),
            },
        )

        lock.assert_owned()
        connection.commit()

    except BaseException:
        connection.rollback()
        raise

    selection = worker.select()

    assert selection.candidate == candidate, (
        f"Fixture selection failed: {selection!r}"
    )

    assert not connection.in_transaction

    lock.assert_owned()

    # The actual infrastructure safety dependencies
    # are intentionally not constructed here.
    # Only the external observation boundary is
    # replaced. Persistence remains real.

    safety = object.__new__(
        RecoveryStageSafetyService
    )

    safety._process_lock = lock
    safety._connection = connection
    safety._lock_acquired_at = (
        candidate.lock_acquired_at
    )
    safety._fencing_target = (
        values["fencing_target_id"]
    )

    from app.services.pre_execution_revalidation import (
        RevalidationStatus,
    )

    gate = SimpleNamespace(
        status=RevalidationStatus.PASSED,
        reason="ISOLATED_TEST_OBSERVATION",
    )

    monkeypatch.setattr(
        worker,
        "revalidate_fencing_candidate",
        lambda **kwargs: gate,
    )

    def deny_dispatch(*args, **kwargs):
        raise AssertionError(
            "Dispatch must not be invoked"
        )

    monkeypatch.setattr(
        worker,
        "prepare_fencing_dispatch",
        deny_dispatch,
    )

    arguments = {
        "candidate": candidate,
        "configured_target_id":
            values["fencing_target_id"],
        "safety_service": safety,
        "baseline_id": values["baseline_id"],
        "cluster_uid": values["cluster_uid"],
        "database_target_id":
            values["database_target_id"],
        "onprem": values["onprem"],
        "max_baseline_age_seconds": 60,
    }

    data.update(
        worker=worker,
        worker_arguments=arguments,
        candidate=candidate,
        gate=gate,
    )

    return data


def run_worker(data, **changes):
    arguments = dict(data["worker_arguments"])
    arguments.update(changes)

    return data["worker"].prepare_fencing_stage(
        **arguments
    )


def assert_no_authority(result):
    for key in (
        "dispatch_authorized",
        "promotion_authorized",
        "lock_release_authorized",
    ):
        assert result[key] is False

    assert result["dispatch"] is None


def assert_lock(data):
    connection = data["connection"]
    candidate = data["candidate"]

    row = connection.execute("""
        SELECT event_id, acquired_at
        FROM main.recovery_execution_locks
        WHERE lock_name = 'GLOBAL_RECOVERY'
    """).fetchone()

    assert row is not None
    assert row[0] == candidate.event_id

    from datetime import datetime

    assert (
        datetime.fromisoformat(row[1])
        == candidate.lock_acquired_at
    )

    assert not connection.in_transaction

    data["lock"].assert_owned()


def assert_event(data, expected):
    row = data["connection"].execute("""
        SELECT status, reason
        FROM main.recovery_events
        WHERE event_id = ?
    """, (
        data["candidate"].event_id,
    )).fetchone()

    assert row[0] == expected

    if expected == "HOLD":
        assert row[1] == REVIEW

    assert_lock(data)


def assert_intent(data, result):
    assert result["reason"] == (
        "FENCING_ATOMIC_INTENT_PREPARED_NO_DISPATCH"
    )

    assert_no_authority(result)

    intent = result["intent"]
    request = result["request"]

    assert intent.status is JournalStatus.INTENT_RECORDED
    assert intent.revision == 0
    assert intent.executor is None
    assert intent.verifier is None

    operation = intent.operation

    assert (
        data["journal"].get_history(
            operation.operation_id
        )
        == (intent,)
    )

    stored, payload = (
        data["journal"].load_durable_request(
            operation_id=operation.operation_id,
        )
    )

    assert stored == operation

    assert restore_journal_request(
        operation=stored,
        request_json=payload,
    ) == request

    evidence = data["trust"].load(
        fencing_operation_id=operation.operation_id,
    )

    assert evidence.attempt_id == operation.attempt_id
    assert evidence.event_id == operation.event_id
    assert evidence.incident_id == operation.incident_id

    assert (
        evidence.lock_acquired_at
        == operation.lock_acquired_at
    )

    assert (
        evidence.recorded_at
        <= operation.requested_at
    )

    assert counts(data) == (1, 1, 1, 1)

    assert_event(data, "VALIDATING")


def assert_precommit_hold(data, result):
    assert result["reason"] == REVIEW
    assert_no_authority(result)

    assert counts(data) == (0, 0, 0, 0)

    assert_event(data, "HOLD")


def test_worker_atomic_intent(worker_context):
    data = worker_context

    result = run_worker(data)

    assert_intent(data, result)


def test_missing_baseline(worker_context):
    data = worker_context

    result = run_worker(
        data,
        baseline_id=None,
    )

    assert_precommit_hold(data, result)


def test_wrong_system_identifier(worker_context):
    data = worker_context

    observation = dict(
        data["worker_arguments"]["onprem"]
    )

    observation["system_identifier"] = "987654321"

    result = run_worker(
        data,
        onprem=observation,
    )

    assert_precommit_hold(data, result)


def test_missing_observation(worker_context):
    data = worker_context

    result = run_worker(
        data,
        onprem=None,
    )

    assert_precommit_hold(data, result)


def test_invalid_baseline_age(worker_context):
    data = worker_context

    result = run_worker(
        data,
        max_baseline_age_seconds=0,
    )

    assert_precommit_hold(data, result)


def test_execution_disabled(
    worker_context,
    monkeypatch,
):
    data = worker_context

    monkeypatch.setenv(
        "ELDERBERRY_AUTO_EXECUTION_ENABLED",
        "false",
    )

    result = run_worker(data)

    assert_precommit_hold(data, result)


def test_precommit_failure(
    worker_context,
    monkeypatch,
):
    data = worker_context

    def fail_before_commit(*args, **kwargs):
        raise sqlite3.OperationalError(
            "Injected precommit failure"
        )

    monkeypatch.setattr(
        PostgresTrustRepository,
        "_record_in_transaction",
        fail_before_commit,
    )

    result = run_worker(data)

    assert_precommit_hold(data, result)


def test_postcommit_readback_failure(
    worker_context,
    monkeypatch,
):
    data = worker_context

    original = PostgresTrustRepository.load

    calls = []

    def fail_once(self, **kwargs):
        calls.append(kwargs)

        if len(calls) == 1:
            raise RuntimeError(
                "Injected postcommit readback failure"
            )

        return original(self, **kwargs)

    monkeypatch.setattr(
        PostgresTrustRepository,
        "load",
        fail_once,
    )

    result = run_worker(data)

    assert calls

    assert result["reason"] == REVIEW

    assert_no_authority(result)

    operations = (
        data["journal"].list_locked_operations()
    )

    assert len(operations) == 1

    latest = operations[0]

    assert latest.status is JournalStatus.HOLD

    history = data["journal"].get_history(
        latest.operation.operation_id
    )

    assert len(history) == 2

    assert (
        history[0].status
        is JournalStatus.INTENT_RECORDED
    )

    assert history[1] == latest

    evidence = data["trust"].load(
        fencing_operation_id=(
            latest.operation.operation_id
        ),
    )

    assert (
        evidence.attempt_id
        == latest.operation.attempt_id
    )

    assert counts(data) == (1, 1, 1, 2)

    assert_event(data, "HOLD")


def test_existing_intent_not_repeated(
    worker_context,
):
    data = worker_context

    first = run_worker(data)

    assert_intent(data, first)

    before = snapshot(data)

    try:
        second = run_worker(data)
    except (PermissionError, RuntimeError):
        pass
    else:
        assert_no_authority(second)
        assert second["intent"] is None

    assert snapshot(data) == before

    assert_lock(data)


def test_worker_restart_not_repeated(
    worker_context,
):
    data = worker_context

    first = run_worker(data)

    assert_intent(data, first)

    before = snapshot(data)

    replacement = AutomaticRecoveryWorker(
        connection=data["connection"],
        process_lock=data["lock"],
    )

    data["worker"] = replacement

    # Existing durable execution must block
    # before any new infrastructure observation.

    try:
        result = run_worker(data)
    except (PermissionError, RuntimeError):
        pass
    else:
        assert_no_authority(result)
        assert result["intent"] is None

    assert snapshot(data) == before

    assert_lock(data)


def test_lock_generation_mismatch(
    worker_context,
):
    data = worker_context

    candidate = data["candidate"]

    invalid = AutomaticRecoveryCandidate(
        event_id=candidate.event_id,
        incident_id=candidate.incident_id,
        lock_acquired_at=(
            candidate.lock_acquired_at
            - timedelta(seconds=1)
        ),
    )

    before = snapshot(data)

    try:
        result = run_worker(
            data,
            candidate=invalid,
        )
    except (PermissionError, RuntimeError):
        pass
    else:
        assert_no_authority(result)
        assert result["intent"] is None

    assert snapshot(data) == before

    assert_lock(data)


def test_safety_gate_blocks_intent(
    worker_context,
):
    data = worker_context

    from app.services.pre_execution_revalidation import (
        RevalidationStatus,
    )

    data["gate"].status = next(
        status for status in RevalidationStatus
        if status is not RevalidationStatus.PASSED
    )

    before = snapshot(data)

    result = run_worker(data)

    assert result["reason"] == (
        "FENCING_STAGE_SAFETY_BLOCKED"
    )

    assert_no_authority(result)

    assert result["intent"] is None

    assert snapshot(data) == before

    assert_lock(data)


def test_auto_selection_70e1(
    worker_context, monkeypatch
):
    from datetime import datetime, timezone
    from unittest.mock import Mock
    import app.services.postgres_lineage_selection as selector

    data = worker_context
    connection = data["connection"]
    candidate = data["candidate"]

    detected = candidate.lock_acquired_at - timedelta(
        seconds=1
    )

    connection.execute(
        "UPDATE main.recovery_events "
        "SET detected_at=? WHERE event_id=?",
        (
            detected.isoformat(),
            candidate.event_id,
        ),
    )

    connection.execute(
        "UPDATE main.diagnosis_event_history "
        "SET detected_at=?, received_at=? "
        "WHERE recovery_event_id=?",
        (
            detected.isoformat(),
            candidate.lock_acquired_at.isoformat(),
            candidate.event_id,
        ),
    )

    connection.commit()

    choose = Mock(
        return_value=SimpleNamespace(
            baseline_id=data["worker_arguments"]["baseline_id"]
        )
    )

    monkeypatch.setattr(
        selector, "select_lineage_baseline", choose
    )

    result = run_worker(data, baseline_id=None)

    choose.assert_called_once()

    arguments = choose.call_args.kwargs

    assert arguments["connection"] is connection
    assert arguments["process_lock"] is data["lock"]
    assert arguments["detected_at"] == detected
    assert arguments["lock_acquired_at"] == (
        candidate.lock_acquired_at
    )

    assert_intent(data, result)


def test_auto_selection_failure_70e1(
    worker_context, monkeypatch
):
    from unittest.mock import Mock
    import app.services.postgres_lineage_selection as selector

    data = worker_context
    connection = data["connection"]
    candidate = data["candidate"]

    detected = candidate.lock_acquired_at - timedelta(
        seconds=1
    )

    connection.execute(
        "UPDATE main.recovery_events "
        "SET detected_at=? WHERE event_id=?",
        (detected.isoformat(), candidate.event_id),
    )

    connection.execute(
        "UPDATE main.diagnosis_event_history "
        "SET detected_at=?, received_at=? "
        "WHERE recovery_event_id=?",
        (
            detected.isoformat(),
            candidate.lock_acquired_at.isoformat(),
            candidate.event_id,
        ),
    )

    connection.commit()

    choose = Mock(
        side_effect=PermissionError(
            "ELIGIBLE_LINEAGE_BASELINE_UNAVAILABLE"
        )
    )

    monkeypatch.setattr(
        selector, "select_lineage_baseline", choose
    )

    result = run_worker(data, baseline_id=None)

    choose.assert_called_once()

    assert_precommit_hold(data, result)
