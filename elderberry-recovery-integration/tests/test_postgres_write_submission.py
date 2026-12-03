import sqlite3

from datetime import datetime, timedelta, timezone
from uuid import uuid4

import pytest

from app.models.postgres_write_verification import (
    PostgresWriteRequest,
    PostgresWriteExecutionResult,
    PostgresWriteExecutionStatus,
)

from app.services.postgres_write_submission import (
    PostgresWriteSubmissionRepository,
)


class SyntheticLock:
    def assert_owned(self):
        pass


@pytest.fixture
def repository(tmp_path, monkeypatch):
    connection = sqlite3.connect(
        tmp_path / "recovery.sqlite3"
    )

    connection.execute("PRAGMA foreign_keys = ON")

    repo = PostgresWriteSubmissionRepository(
        connection=connection,
        process_lock=SyntheticLock(),
    )

    # Isolated repository behavior tests only.
    # The actual runtime guard is not bypassed in source.
    monkeypatch.setattr(
        repo,
        "_guard",
        lambda: None,
    )

    repo.install_schema()

    yield repo

    connection.close()


@pytest.fixture
def request_data():
    return PostgresWriteRequest(
        event_id=str(uuid4()),
        incident_id=str(uuid4()),
        operation_id=str(uuid4()),
        promotion_operation_id=str(uuid4()),
        fencing_operation_id=str(uuid4()),
        kubernetes_cluster_id="synthetic-onprem",
        namespace="database",
        cluster_name="example-db-onprem",
        cluster_uid=str(uuid4()),
        primary_instance="example-db-onprem-1",
        database_target_id="synthetic-postgres",
        database_name="coupon",
        probe_schema="recovery_check",
        probe_table="write_probe",
        probe_token="a" * 64,
        requested_at=datetime.now(timezone.utc),
    )


def committed(request):
    return PostgresWriteExecutionResult(
        request=request,
        status=PostgresWriteExecutionStatus.COMMITTED,
        executor="live:postgres-writer",
        completed_at=datetime.now(timezone.utc),
        reason="Synthetic commit receipt",
        observed_database_target_id=request.database_target_id,
        observed_primary_instance=request.primary_instance,
        primary_role_confirmed=True,
        writable_transaction_confirmed=True,
        insert_confirmed=True,
        commit_confirmed=True,
        evidence_reference=(
            "live:postgres-write:" + request.operation_id
        ),
    )


def test_reservation_is_durable(repository, request_data):
    repository.reserve(request=request_data)

    assert repository.load(
        request=request_data
    ) == ("SUBMISSION_STARTED", None)

    assert not repository._connection.in_transaction


def test_duplicate_reservation_blocked(
    repository, request_data
):
    repository.reserve(request=request_data)

    with pytest.raises(PermissionError):
        repository.reserve(request=request_data)


def test_commit_receipt_persisted(
    repository, request_data
):
    repository.reserve(request=request_data)

    result = committed(request_data)

    repository.record_commit(
        request=request_data,
        result=result,
    )

    assert repository.load(
        request=request_data
    ) == ("COMMIT_RECORDED", result)


def test_duplicate_commit_blocked(
    repository, request_data
):
    repository.reserve(request=request_data)

    result = committed(request_data)

    repository.record_commit(
        request=request_data,
        result=result,
    )

    with pytest.raises(RuntimeError):
        repository.record_commit(
            request=request_data,
            result=result,
        )


def test_uncertain_submission_blocks_retry(
    repository, request_data
):
    repository.reserve(request=request_data)

    repository.mark_reconcile_required(
        request=request_data
    )

    assert repository.load(
        request=request_data
    ) == ("RECONCILE_REQUIRED", None)

    with pytest.raises(PermissionError):
        repository.reserve(request=request_data)


def test_uncertain_submission_cannot_record_commit(
    repository, request_data
):
    repository.reserve(request=request_data)

    repository.mark_reconcile_required(
        request=request_data
    )

    with pytest.raises(RuntimeError):
        repository.record_commit(
            request=request_data,
            result=committed(request_data),
        )


def test_commit_evidence_retained_on_reconcile(
    repository, request_data
):
    repository.reserve(request=request_data)

    result = committed(request_data)

    repository.record_commit(
        request=request_data,
        result=result,
    )

    repository.mark_reconcile_required(
        request=request_data
    )

    assert repository.load(
        request=request_data
    ) == ("RECONCILE_REQUIRED", result)


def test_stale_request_blocked(
    repository, request_data
):
    request = request_data.model_copy(
        update={
            "requested_at": (
                datetime.now(timezone.utc)
                - timedelta(seconds=31)
            )
        }
    )

    with pytest.raises(PermissionError):
        repository.reserve(request=request)


def test_invalid_operation_identity_blocked(
    repository, request_data
):
    request = request_data.model_copy(
        update={"operation_id": "invalid"}
    )

    with pytest.raises(ValueError):
        repository.reserve(request=request)


def test_mismatched_request_blocked(
    repository, request_data
):
    repository.reserve(request=request_data)

    changed = request_data.model_copy(
        update={"probe_token": "b" * 64}
    )

    with pytest.raises(RuntimeError):
        repository.load(request=changed)


def test_commit_without_reservation_blocked(
    repository, request_data
):
    with pytest.raises(RuntimeError):
        repository.record_commit(
            request=request_data,
            result=committed(request_data),
        )


def test_duplicate_token_blocked_after_commit(
    repository, request_data
):
    repository.reserve(request=request_data)

    repository.record_commit(
        request=request_data,
        result=committed(request_data),
    )

    changed = request_data.model_copy(
        update={
            "event_id": str(uuid4()),
            "incident_id": str(uuid4()),
            "operation_id": str(uuid4()),
            "promotion_operation_id": str(uuid4()),
            "fencing_operation_id": str(uuid4()),
        }
    )

    with pytest.raises(sqlite3.IntegrityError):
        repository.reserve(request=changed)


def test_runtime_memory_database_blocked():
    connection = sqlite3.connect(":memory:")

    try:
        connection.execute("PRAGMA foreign_keys = ON")

        repo = PostgresWriteSubmissionRepository(
            connection=connection,
            process_lock=SyntheticLock(),
        )

        with pytest.raises(
            (PermissionError, RuntimeError, TypeError, ValueError)
        ):
            repo.install_schema()

    finally:
        connection.close()
