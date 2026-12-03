import sqlite3

from datetime import datetime, timezone
from uuid import uuid4

import pytest

from app.models.postgres_write_verification import (
    PostgresWriteRequest,
)

from app.services.postgres_write_runtime import (
    PostgresWriteRuntime,
)

from app.services.postgres_write_transaction import (
    INSERT_SQL,
    IsolatedProbeConnection,
)


class SyntheticLock:
    def assert_owned(self):
        pass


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


@pytest.fixture
def runtime(tmp_path, monkeypatch):
    path = tmp_path / "recovery.sqlite3"

    connection = sqlite3.connect(path)

    connection.execute(
        "PRAGMA foreign_keys = ON"
    )

    monkeypatch.setenv(
        "ELDERBERRY_AUTO_RECOVERY_ENABLED",
        "true",
    )

    monkeypatch.setenv(
        "ELDERBERRY_AUTO_EXECUTION_ENABLED",
        "true",
    )

    runtime = PostgresWriteRuntime(
        connection=connection,
        process_lock=SyntheticLock(),
    )

    # Repository integration test only.
    # Actual runtime guard remains unchanged.
    monkeypatch.setattr(
        runtime._repository,
        "_guard",
        lambda: None,
    )

    yield runtime, path

    connection.close()


def probe_for(request, fail_at=None):
    return IsolatedProbeConnection(
        identity=(
            "coupon",
            False,
            "off",
            "192.0.2.10",
            5432,
        ),
        rows=[
            (
                request.operation_id,
                request.probe_token,
            )
        ],
        fail_at=fail_at,
    )


def execute(runtime, request, probe):
    return runtime.execute_isolated(
        request=request,
        probe_connection=probe,
        expected_server_address="192.0.2.10",
        expected_server_port=5432,
    )


def test_reservation_persisted_before_insert(
    runtime,
    request_data,
    monkeypatch,
):
    engine, path = runtime

    probe = probe_for(request_data)

    original = probe.execute

    def checked(statement, parameters=None):
        if statement == INSERT_SQL:
            with sqlite3.connect(path) as reader:
                row = reader.execute("""
                    SELECT state
                    FROM postgres_write_submissions
                    WHERE operation_id = ?
                """, (
                    request_data.operation_id,
                )).fetchone()

            assert row == (
                "SUBMISSION_STARTED",
            )

        return original(
            statement,
            parameters,
        )

    monkeypatch.setattr(
        probe,
        "execute",
        checked,
    )

    result = execute(
        engine,
        request_data,
        probe,
    )

    assert result[
        "synthetic_commit_confirmed"
    ] is True

    assert result[
        "live_commit_recorded"
    ] is False

    assert engine._repository.load(
        request=request_data
    ) == ("RECONCILE_REQUIRED", None)


@pytest.mark.parametrize(
    "failure",
    ["insert", "commit"],
)
def test_failure_persists_reconcile(
    runtime,
    request_data,
    failure,
):
    engine, path = runtime

    probe = probe_for(
        request_data,
        fail_at=failure,
    )

    with pytest.raises(RuntimeError):
        execute(
            engine,
            request_data,
            probe,
        )

    with sqlite3.connect(path) as reader:
        row = reader.execute("""
            SELECT state, result_json
            FROM postgres_write_submissions
            WHERE operation_id = ?
        """, (
            request_data.operation_id,
        )).fetchone()

    assert row == (
        "RECONCILE_REQUIRED",
        None,
    )


def test_uncertain_commit_cannot_retry(
    runtime,
    request_data,
):
    engine, path = runtime

    with pytest.raises(RuntimeError):
        execute(
            engine,
            request_data,
            probe_for(
                request_data,
                fail_at="commit",
            ),
        )

    retry = probe_for(request_data)

    with pytest.raises(PermissionError):
        execute(
            engine,
            request_data,
            retry,
        )

    assert retry.calls == []


def test_reconcile_survives_reopen(
    runtime,
    request_data,
):
    engine, path = runtime

    with pytest.raises(RuntimeError):
        execute(
            engine,
            request_data,
            probe_for(
                request_data,
                fail_at="commit",
            ),
        )

    with sqlite3.connect(path) as reopened:
        row = reopened.execute("""
            SELECT state
            FROM postgres_write_submissions
            WHERE operation_id = ?
        """, (
            request_data.operation_id,
        )).fetchone()

    assert row == ("RECONCILE_REQUIRED",)


def test_live_submission_blocked(
    runtime,
    request_data,
):
    engine, path = runtime

    with pytest.raises(
        PermissionError,
        match="POSTGRES_LIVE_INTERLOCK_REQUIRED",
    ):
        engine.submit_live(
            request=request_data,
        )


def test_foreign_connection_blocked(
    runtime,
    request_data,
):
    engine, path = runtime

    with pytest.raises(
        PermissionError,
        match="Live PostgreSQL connection prohibited",
    ):
        execute(
            engine,
            request_data,
            object(),
        )


@pytest.mark.parametrize(
    "key",
    [
        "ELDERBERRY_AUTO_RECOVERY_ENABLED",
        "ELDERBERRY_AUTO_EXECUTION_ENABLED",
    ],
)
def test_disabled_policy_blocks(
    runtime,
    request_data,
    monkeypatch,
    key,
):
    engine, path = runtime

    monkeypatch.setenv(
        key,
        "false",
    )

    probe = probe_for(request_data)

    with pytest.raises(PermissionError):
        execute(
            engine,
            request_data,
            probe,
        )

    assert probe.calls == []
