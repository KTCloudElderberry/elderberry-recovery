from datetime import datetime, timezone
from unittest.mock import Mock
from uuid import uuid4

import pytest

from app.models.postgres_write_verification import (
    PostgresWriteRequest,
    PostgresWriteExecutionStatus,
)

from app.services.postgres_write_runtime import (
    PostgresWriteRuntime,
)


@pytest.fixture
def flow(monkeypatch):
    request = PostgresWriteRequest(
        event_id=str(uuid4()),
        incident_id=str(uuid4()),
        operation_id=str(uuid4()),
        promotion_operation_id=str(uuid4()),
        fencing_operation_id=str(uuid4()),
        kubernetes_cluster_id="onprem",
        namespace="database",
        cluster_name="example-db-onprem",
        cluster_uid="test-cluster",
        primary_instance="example-db-onprem-1",
        database_target_id="onprem-postgres",
        database_name="coupon",
        probe_schema="recovery_check",
        probe_table="write_probe",
        probe_token="a" * 64,
        requested_at=datetime.now(timezone.utc),
    )

    runtime = object.__new__(PostgresWriteRuntime)

    runtime._repository = Mock()
    runtime._process_lock = Mock(spec_set=["assert_owned"])
    runtime._assert_runtime = Mock()
    runtime._assert_live_interlock = Mock()

    runtime._assert_live_stage_context = Mock(
        return_value=request,
    )

    runtime._trusted_system_identifier = Mock(
        return_value="123456789",
    )

    runtime._repository.load.return_value = (
        "SUBMISSION_STARTED",
        None,
    )

    timeline = []

    def reserve(**kwargs):
        timeline.append("reserve")

    runtime._repository.reserve.side_effect = reserve

    def record_commit(**kwargs):
        timeline.append("record_commit")

    runtime._repository.record_commit.side_effect = (
        record_commit
    )

    def record_journal(**kwargs):
        timeline.append("journal")

        return {
            "operation_id": request.operation_id,
            "journal_result_persisted": True,
            "independent_verification_required": True,
            "write_verified": False,
            "next_stage_authorized": False,
            "retry_authorized": False,
            "lock_release_authorized": False,
        }

    runtime.record_committed_journal = Mock(
        side_effect=record_journal,
    )

    primary = Mock(return_value={
        "cluster_uid": request.cluster_uid,
        "primary_instance": request.primary_instance,
    })

    connection = Mock()

    def connect(**kwargs):
        timeline.append("connect")
        assert kwargs == {"read_only": True}
        return connection

    writer = Mock(side_effect=connect)

    def execute(**kwargs):
        timeline.append("transaction")

        assert kwargs["connection"] is connection
        assert kwargs["expected_system_identifier"] == "123456789"

        kwargs["assert_interlock"]()

        return {
            "operation_id": request.operation_id,
            "observed_operation_id": request.operation_id,
            "observed_probe_token": request.probe_token,
            "completed_at": datetime.now(
                timezone.utc
            ).isoformat(),
            "transaction_commit_returned": True,
            "independent_verification_required": True,
            "journal_result_persisted": False,
            "write_verified": False,
            "next_stage_authorized": False,
            "retry_authorized": False,
            "lock_release_authorized": False,
        }

    transaction = Mock(side_effect=execute)

    monkeypatch.setattr(
        "app.services.postgres_live_writer.connect_writer",
        writer,
    )

    monkeypatch.setattr(
        "app.services.postgres_live_identity.observe_live_primary_identity",
        primary,
    )

    monkeypatch.setattr(
        "app.services.postgres_live_write_execution._execute_writer_transaction",
        transaction,
    )

    monkeypatch.setenv(
        "ELDERBERRY_POSTGRES_WRITER_USER",
        "isolated-writer",
    )

    monkeypatch.setenv(
        "ELDERBERRY_POSTGRES_MONITOR_USER",
        "isolated-monitor",
    )

    def submit():
        return runtime.submit_live(
            request=request,
            stage_service=object(),
            dispatch=object(),
        )

    return {
        "request": request,
        "runtime": runtime,
        "writer": writer,
        "primary": primary,
        "transaction": transaction,
        "timeline": timeline,
        "submit": submit,
    }


def test_commit_flow(flow):
    result = flow["submit"]()

    assert flow["timeline"] == [
        "reserve",
        "connect",
        "transaction",
        "record_commit",
        "journal",
    ]

    runtime = flow["runtime"]

    receipt = (
        runtime._repository.record_commit
        .call_args.kwargs["result"]
    )

    assert receipt.request == flow["request"]
    assert receipt.status is (
        PostgresWriteExecutionStatus.COMMITTED
    )

    assert receipt.commit_confirmed is True
    assert result["journal_result_persisted"] is True
    assert result["independent_verification_required"] is True
    assert result["write_verified"] is False
    assert result["next_stage_authorized"] is False
    assert result["retry_authorized"] is False
    assert result["lock_release_authorized"] is False

    runtime._repository.mark_reconcile_required.assert_not_called()


def test_commit_uncertainty(flow):
    flow["transaction"].side_effect = RuntimeError(
        "Synthetic commit uncertainty"
    )

    with pytest.raises(
        RuntimeError,
        match="Synthetic commit uncertainty",
    ):
        flow["submit"]()

    runtime = flow["runtime"]

    runtime._repository.record_commit.assert_not_called()
    runtime.record_committed_journal.assert_not_called()

    runtime._repository.mark_reconcile_required.assert_called_once_with(
        request=flow["request"],
    )

    assert flow["transaction"].call_count == 1


def test_commit_receipt_failure(flow):
    runtime = flow["runtime"]

    runtime._repository.record_commit.side_effect = (
        RuntimeError("Synthetic receipt failure")
    )

    with pytest.raises(
        RuntimeError,
        match="Synthetic receipt failure",
    ):
        flow["submit"]()

    runtime.record_committed_journal.assert_not_called()

    runtime._repository.mark_reconcile_required.assert_called_once_with(
        request=flow["request"],
    )

    assert flow["transaction"].call_count == 1


def test_journal_failure(flow):
    runtime = flow["runtime"]

    runtime.record_committed_journal.side_effect = (
        RuntimeError("Synthetic journal failure")
    )

    with pytest.raises(
        RuntimeError,
        match="Synthetic journal failure",
    ):
        flow["submit"]()

    runtime._repository.record_commit.assert_called_once()

    runtime._repository.mark_reconcile_required.assert_called_once_with(
        request=flow["request"],
    )

    assert flow["transaction"].call_count == 1


def test_primary_identity_mismatch(flow):
    flow["primary"].return_value = {
        "cluster_uid": "wrong-cluster",
        "primary_instance": "wrong-primary",
    }

    with pytest.raises(
        PermissionError,
        match="primary identity mismatch",
    ):
        flow["submit"]()

    flow["writer"].assert_not_called()
    flow["transaction"].assert_not_called()

    flow["runtime"]._repository.mark_reconcile_required.assert_called_once()


def test_trusted_identity_changed(flow):
    flow["runtime"]._trusted_system_identifier.side_effect = [
        "123456789",
        "987654321",
    ]

    with pytest.raises(
        PermissionError,
        match="Trusted system identity changed",
    ):
        flow["submit"]()

    flow["writer"].assert_not_called()
    flow["transaction"].assert_not_called()

    flow["runtime"]._repository.mark_reconcile_required.assert_called_once()


def test_reservation_failure(flow):
    runtime = flow["runtime"]

    runtime._repository.reserve.side_effect = (
        RuntimeError("Synthetic reservation failure")
    )

    with pytest.raises(
        RuntimeError,
        match="Synthetic reservation failure",
    ):
        flow["submit"]()

    flow["writer"].assert_not_called()
    flow["transaction"].assert_not_called()

    runtime._repository.record_commit.assert_not_called()


def test_invalid_trusted_identity(flow):
    runtime = flow["runtime"]

    runtime._trusted_system_identifier.return_value = "0"

    with pytest.raises(
        PermissionError,
        match="Invalid trusted PostgreSQL system identifier",
    ):
        flow["submit"]()

    runtime._repository.reserve.assert_not_called()
    flow["writer"].assert_not_called()
    flow["transaction"].assert_not_called()


def test_writer_connection_failure(flow):
    flow["writer"].side_effect = RuntimeError(
        "Synthetic connection failure"
    )

    with pytest.raises(
        RuntimeError,
        match="Synthetic connection failure",
    ):
        flow["submit"]()

    flow["transaction"].assert_not_called()

    flow["runtime"]._repository.mark_reconcile_required.assert_called_once()


def test_lock_ownership_lost(flow):
    runtime = flow["runtime"]

    runtime._process_lock.assert_owned.side_effect = (
        PermissionError("Synthetic lock ownership lost")
    )

    with pytest.raises(
        PermissionError,
        match="Synthetic lock ownership lost",
    ):
        flow["submit"]()

    flow["writer"].assert_not_called()
    flow["transaction"].assert_not_called()

    runtime._repository.record_commit.assert_not_called()
    runtime.record_committed_journal.assert_not_called()

    runtime._repository.mark_reconcile_required.assert_called_once_with(
        request=flow["request"],
    )
