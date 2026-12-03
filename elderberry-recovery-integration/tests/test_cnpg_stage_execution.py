from datetime import datetime, timezone
from uuid import uuid4
from types import SimpleNamespace
import sqlite3

import pytest

from app.models.cnpg_promotion import CNPGPromotionRequest

from app.services.cnpg_promotion_patch import CLUSTER_ID

from app.services.cnpg_promotion_sdk import (
    IsolatedCNPGSDK,
    install_schema,
)

from app.services.recovery_stage_execution import (
    RecoveryStageExecutionService,
)

from app.services.recovery_stage_safety import (
    RecoveryStageSafetyService,
)

from app.core.recovery_execution_authorization import (
    RecoveryExecutionAuthorization,
)

from app.services.cnpg_stage_execution import (
    CNPGStageDecision,
    execute_isolated_cnpg_stage,
)


@pytest.fixture
def runtime(tmp_path, monkeypatch):
    connection = sqlite3.connect(
        tmp_path / "stage.sqlite3"
    )

    connection.execute("PRAGMA foreign_keys=ON")

    monkeypatch.setenv(
        "ELDERBERRY_AUTO_RECOVERY_ENABLED",
        "true",
    )

    request = CNPGPromotionRequest(
        event_id="test-event",
        incident_id="test-incident",
        operation_id=str(uuid4()),
        fencing_operation_id=str(uuid4()),
        kubernetes_cluster_id=CLUSTER_ID,
        namespace="database",
        cluster_name="example-db-onprem",
        cluster_uid="test-cluster-uid",
        requested_at=datetime.now(timezone.utc),
    )

    calls = []

    lock = SimpleNamespace(
        assert_owned=lambda: calls.append("LOCK")
    )

    stage = object.__new__(
        RecoveryStageExecutionService
    )

    safety = object.__new__(
        RecoveryStageSafetyService
    )

    authorization = object.__new__(
        RecoveryExecutionAuthorization
    )

    stage._connection = connection
    stage._process_lock = lock

    safety._connection = connection
    safety._process_lock = lock

    authorization._process_lock = lock

    sdk = IsolatedCNPGSDK()

    values = {
        "connection": connection,
        "request": request,
        "cluster": {},
        "sdk": sdk,
        "stage_service": stage,
        "safety_service": safety,
        "authorization": authorization,
        "evidence": (),
    }

    try:
        yield values, calls
    finally:
        connection.close()


def test_disabled_recovery(runtime, monkeypatch):
    values, _ = runtime

    monkeypatch.setenv(
        "ELDERBERRY_AUTO_RECOVERY_ENABLED",
        "false",
    )

    with pytest.raises(
        RuntimeError,
        match="Automatic recovery disabled",
    ):
        execute_isolated_cnpg_stage(**values)

    assert values["sdk"].calls == []


def test_missing_fencing_evidence(runtime):
    values, _ = runtime

    with pytest.raises(
        ValueError,
        match="Fencing evidence required",
    ):
        execute_isolated_cnpg_stage(**values)

    assert values["sdk"].calls == []


def test_invalid_sdk(runtime):
    values, _ = runtime

    values["sdk"] = object()

    with pytest.raises(
        ValueError,
        match="Invalid stage dependency",
    ):
        execute_isolated_cnpg_stage(**values)


def test_stage_database_mismatch(runtime):
    values, _ = runtime

    values["stage_service"]._connection = None

    with pytest.raises(
        RuntimeError,
        match="Stage database mismatch",
    ):
        execute_isolated_cnpg_stage(**values)

    assert values["sdk"].calls == []


def test_safety_database_mismatch(runtime):
    values, _ = runtime

    values["safety_service"]._connection = None

    with pytest.raises(
        RuntimeError,
        match="Safety database mismatch",
    ):
        execute_isolated_cnpg_stage(**values)

    assert values["sdk"].calls == []


def test_process_lock_rejected(runtime):
    values, _ = runtime

    def reject():
        raise RuntimeError("Lock not owned")

    values[
        "stage_service"
    ]._process_lock.assert_owned = reject

    with pytest.raises(
        RuntimeError,
        match="Lock not owned",
    ):
        execute_isolated_cnpg_stage(**values)

    assert values["sdk"].calls == []


def test_lock_context_mismatch(runtime):
    values, _ = runtime

    values["authorization"]._process_lock = object()

    with pytest.raises(
        RuntimeError,
        match="Process lock context mismatch",
    ):
        execute_isolated_cnpg_stage(**values)

    assert values["sdk"].calls == []


def test_existing_submission_blocks_dispatch(
    runtime,
    monkeypatch,
):
    values, _ = runtime

    connection = values["connection"]
    request = values["request"]

    install_schema(connection)

    connection.execute("""
        INSERT INTO main.cnpg_sdk_submissions (
            operation_id,
            request_json,
            patch_json,
            state
        ) VALUES (?, ?, '{}', 'SUBMISSION_STARTED')
    """, (
        request.operation_id,
        request.model_dump_json(),
    ))

    connection.commit()

    values["evidence"] = (object(),)

    def forbidden(*args, **kwargs):
        pytest.fail("Duplicate dispatch attempted")

    monkeypatch.setattr(
        RecoveryStageExecutionService,
        "prepare_mutation_dispatch",
        forbidden,
    )

    result = execute_isolated_cnpg_stage(**values)

    assert result.reconcile_required
    assert not result.retry_authorized
    assert not result.next_stage_authorized
    assert values["sdk"].calls == []


def test_safety_rejection_blocks_sdk(
    runtime,
    monkeypatch,
):
    values, _ = runtime

    values["evidence"] = (object(),)

    def reject(*args, **kwargs):
        raise RuntimeError("Predecessor rejected")

    monkeypatch.setattr(
        RecoveryStageExecutionService,
        "prepare_mutation_dispatch",
        reject,
    )

    with pytest.raises(
        RuntimeError,
        match="Predecessor rejected",
    ):
        execute_isolated_cnpg_stage(**values)

    assert values["sdk"].calls == []

    assert values["connection"].execute("""
        SELECT COUNT(*)
        FROM main.cnpg_sdk_submissions
    """).fetchone() == (0,)


def test_decision_never_grants_authority():
    decision = CNPGStageDecision(
        reason="CNPG_INDEPENDENT_VERIFICATION_REQUIRED",
        receipt_persisted=True,
        journal_result_persisted=True,
        verification_candidate=True,
    )

    assert not decision.retry_authorized
    assert not decision.promotion_authorized
    assert not decision.next_stage_authorized
    assert not decision.lock_release_authorized
