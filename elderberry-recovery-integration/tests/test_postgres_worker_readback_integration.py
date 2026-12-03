"""Isolated PostgreSQL worker verification integration.

Actual durable journal, trust, receipt and evidence storage.
External infrastructure observations are synthetic.
"""

import pytest

from test_postgres_durable_receipt_integration import (
    context,
    trust_context,
    runtime_context,
    durable_receipt,
    persist_commit,
    persist_result,
    database_snapshot,
    IDENTITY,
    now,
)

from app.models.recovery_execution_journal import (
    JournalStatus,
)

from app.services.automatic_recovery_worker import (
    AutomaticRecoveryWorker,
)

from app.services.postgres_write_runtime import (
    PostgresWriteRuntime,
)

from app.services.postgres_write_verifier import (
    PostgresWriteVerifier,
)

from app.services.recovery_runtime_context import (
    restore_runtime_context,
)

from app.db.recovery_stage_evidence_repository import (
    RecoveryStageEvidenceRepository,
)

from app.services import postgres_live_readback


@pytest.fixture
def readback_context(durable_receipt, monkeypatch):
    data = durable_receipt

    execution = persist_commit(data)
    submitted = persist_result(data, execution)

    connection = data["connection"]
    lock = data["lock"]

    restored = restore_runtime_context(
        connection=connection,
        process_lock=lock,
        entry=submitted,
    )

    assert restored.request == data["request"]

    worker = object.__new__(
        AutomaticRecoveryWorker
    )

    worker._connection = connection
    worker._process_lock = lock

    calls = []

    def fencing_boundary(self, *, request):
        assert request == data["request"]
        assert self._connection is connection

        lock.assert_owned()

        calls.append("fencing")

    monkeypatch.setattr(
        PostgresWriteRuntime,
        "_assert_live_interlock",
        fencing_boundary,
    )

    from app.services.cnpg_promotion_safety import (
        CNPGPromotionSafetyConfig,
    )
    from app.services.postgres_write_safety import (
        PostgresWriteSafetyConfig,
    )

    request = data["request"]

    promotion_config = CNPGPromotionSafetyConfig(
        primary_target_id="synthetic-primary",
        kubernetes_cluster_id=request.kubernetes_cluster_id,
        namespace=request.namespace,
        cluster_name=request.cluster_name,
        cluster_uid=request.cluster_uid,
        fencing_executor=data["data"]["fencing"].executor,
        fencing_verifier=data["data"]["fencing"].verifier,
    )

    config = PostgresWriteSafetyConfig(
        promotion_config=promotion_config,
        promotion_executor=data["data"]["promotion"].executor,
        promotion_verifier=data["data"]["promotion"].verifier,
        database_target_id=request.database_target_id,
        database_name=request.database_name,
        probe_schema=request.probe_schema,
        probe_table=request.probe_table,
        observation_provider="live:postgres-readback",
    )

    verifier = PostgresWriteVerifier(
        config=config,
        expected_executor="live:postgres-writer",
        expected_verifier="live:postgres-readback",
    )

    evidence_repository = (
        RecoveryStageEvidenceRepository(
            connection=connection,
            process_lock=lock,
        )
    )

    data.update({
        "execution": execution,
        "submitted": submitted,
        "restored": restored,
        "worker": worker,
        "verifier": verifier,
        "evidence_repository": evidence_repository,
        "calls": calls,
    })

    return data


def install_readback(data, monkeypatch):
    request = data["request"]

    def observe(
        *,
        request,
        expected_system_identifier,
    ):
        assert request == data["request"]

        assert expected_system_identifier == IDENTITY

        data["lock"].assert_owned()

        assert "fencing" in data["calls"]

        data["calls"].append("readback")

        return {
            "event_id": request.event_id,
            "incident_id": request.incident_id,
            "operation_id": request.operation_id,
            "promotion_operation_id": (
                request.promotion_operation_id
            ),
            "fencing_operation_id": (
                request.fencing_operation_id
            ),
            "cluster_uid": request.cluster_uid,
            "primary_instance": request.primary_instance,
            "database_target_id": (
                request.database_target_id
            ),
            "system_identifier": IDENTITY,
            "observed_operation_id": (
                request.operation_id
            ),
            "observed_probe_token": (
                request.probe_token
            ),
            "probe_record_confirmed": True,
            "server_identity_confirmed": True,
            "primary_role_confirmed": True,
            "read_only_transaction_confirmed": True,
            "journal_verified": False,
            "next_stage_authorized": False,
            "checked_at": now().isoformat(),
        }

    monkeypatch.setattr(
        postgres_live_readback,
        "observe_live_write_readback",
        observe,
    )


def verify(data):
    return data["worker"].verify_postgres_stage(
        request=data["request"],
        stage_service=data["restored"].stage_service,
        verifier=data["verifier"],
        expected_system_identifier=IDENTITY,
    )


def assert_verified_boundary(data):
    request = data["request"]
    journal = data["journal"]
    connection = data["connection"]

    latest = journal.get_latest(
        request.operation_id
    )

    assert latest.operation == (
        data["submitted"].operation
    )

    assert latest.status is JournalStatus.VERIFIED
    assert latest.revision == 3

    assert latest.verifier == "live:postgres-readback"

    assert latest.verifier != (
        data["submitted"].executor
    )

    assert latest.verified_at >= (
        data["submitted"].recorded_at
    )

    assert latest.verification_evidence_reference == (
        "live:postgres-readback:"
        + request.operation_id
    )

    history = journal.get_history(
        request.operation_id
    )

    assert len(history) == 4

    assert [item.revision for item in history] == [
        0, 1, 2, 3
    ]

    assert history[2] == data["submitted"]
    assert history[3] == latest

    locked = journal.list_locked_operations()

    assert locked == (
        data["data"]["fencing"],
        data["data"]["promotion"],
        latest,
    )

    evidence = data["evidence_repository"].load(
        request.operation_id
    )

    assert evidence is not None

    assert data["repository"].load(
        request=request,
    ) == (
        "COMMIT_RECORDED",
        data["execution"],
    )

    row = connection.execute(
        """
        SELECT status
        FROM recovery_events
        WHERE event_id = ?
        """,
        (request.event_id,),
    ).fetchone()

    assert row is not None
    assert row[0] == "RECOVERING"

    assert data["calls"].count("readback") == 1

    data["lock"].assert_owned()

    assert not connection.in_transaction

    assert connection.execute(
        "PRAGMA integrity_check"
    ).fetchone()[0] == "ok"

    assert connection.execute(
        "PRAGMA foreign_key_check"
    ).fetchall() == []

    return latest


def test_worker_independent_readback(
    readback_context,
    monkeypatch,
):
    data = readback_context

    install_readback(data, monkeypatch)

    result = verify(data)

    assert result == {
        "reason": "POSTGRES_VERIFICATION_RECORDED",
        "operation_id": data["request"].operation_id,
        "journal_verified": True,
        "write_verified": True,
        "next_stage_authorized": False,
        "retry_authorized": False,
        "lock_release_authorized": False,
    }

    assert_verified_boundary(data)


def test_duplicate_worker_verification_blocked(
    readback_context,
    monkeypatch,
):
    data = readback_context

    install_readback(data, monkeypatch)

    verify(data)

    latest = assert_verified_boundary(data)

    before = database_snapshot(data)

    with pytest.raises(PermissionError):
        verify(data)

    assert database_snapshot(data) == before

    assert assert_verified_boundary(data) == latest


def test_verified_evidence_reopen(
    readback_context,
    monkeypatch,
):
    import sqlite3

    from app.db.recovery_execution_journal_repository import (
        RecoveryExecutionJournalRepository,
    )

    data = readback_context

    install_readback(data, monkeypatch)

    verify(data)

    latest = assert_verified_boundary(data)

    before = database_snapshot(data)

    connection = sqlite3.connect(data["path"])

    try:
        connection.execute(
            "PRAGMA foreign_keys=ON"
        )

        journal = RecoveryExecutionJournalRepository(
            connection=connection,
        )

        repository = RecoveryStageEvidenceRepository(
            connection=connection,
            process_lock=data["lock"],
        )

        assert journal.get_latest(
            data["request"].operation_id
        ) == latest

        assert repository.load(
            data["request"].operation_id
        ) == data["evidence_repository"].load(
            data["request"].operation_id
        )

        assert not connection.in_transaction

    finally:
        connection.close()

    assert database_snapshot(data) == before

    assert_verified_boundary(data)
