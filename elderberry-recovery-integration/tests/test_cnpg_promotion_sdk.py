from copy import deepcopy
from datetime import datetime, timezone
from uuid import uuid4
import json
import sqlite3

import pytest

from app.models.cnpg_promotion import CNPGPromotionRequest
from app.services.cnpg_promotion_patch import CLUSTER_ID
from app.services.cnpg_promotion_sdk import (
    IsolatedCNPGSDK,
    install_schema,
    submit_isolated_promotion,
)


@pytest.fixture
def runtime(tmp_path):
    path = tmp_path / "cnpg.sqlite3"

    connection = sqlite3.connect(path)
    connection.execute("PRAGMA foreign_keys=ON")

    install_schema(connection)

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

    assert (
        request.operation_id
        != request.fencing_operation_id
    )

    cluster = {
        "apiVersion": "postgresql.cnpg.io/v1",
        "kind": "Cluster",
        "metadata": {
            "namespace": "database",
            "name": "example-db-onprem",
            "uid": "test-cluster-uid",
            "resourceVersion": "100",
        },
        "spec": {
            "instances": 1,
            "replica": {"enabled": True},
        },
        "status": {
            "readyInstances": 1,
            "phase": "Cluster in healthy state",
            "conditions": [
                {"type": "Ready", "status": "True"},
            ],
        },
    }

    response = deepcopy(cluster)
    response["metadata"]["resourceVersion"] = "101"
    response["spec"]["replica"]["enabled"] = False

    try:
        yield path, connection, request, cluster, response
    finally:
        connection.close()


def submit(runtime, sdk, connection=None):
    _, original, request, cluster, _ = runtime

    return submit_isolated_promotion(
        connection=(
            original if connection is None else connection
        ),
        request=request,
        cluster=cluster,
        sdk=sdk,
    )


def state(connection):
    row = connection.execute("""
        SELECT state FROM main.cnpg_sdk_submissions
    """).fetchone()

    return None if row is None else row[0]


def test_sdk_patch_contract(runtime):
    _, connection, request, _, response = runtime

    sdk = IsolatedCNPGSDK(response=response)

    receipt = submit(runtime, sdk)

    assert receipt.accepted
    assert not receipt.promotion_authorized
    assert not receipt.next_stage_authorized
    assert not receipt.retry_authorized
    assert not receipt.lock_release_authorized

    assert state(connection) == "RECEIPT_RECORDED"
    assert not connection.in_transaction

    assert len(sdk.calls) == 1

    call = sdk.calls[0]

    assert call["method"] == "PATCH"
    assert call["url"] == (
        "https://cnpg.invalid"
        "/apis/postgresql.cnpg.io/v1"
        "/namespaces/database/clusters/example-db-onprem"
    )

    headers = {
        key.lower(): value
        for key, value in call["headers"].items()
    }

    assert headers["content-type"] == (
        "application/json-patch+json"
    )

    assert call["body"] == [
        {
            "op": "test",
            "path": "/metadata/uid",
            "value": "test-cluster-uid",
        },
        {
            "op": "test",
            "path": "/metadata/resourceVersion",
            "value": "100",
        },
        {
            "op": "test",
            "path": "/spec/replica/enabled",
            "value": True,
        },
        {
            "op": "replace",
            "path": "/spec/replica/enabled",
            "value": False,
        },
    ]

    assert call["timeout"] == (5, 10)

    stored = connection.execute("""
        SELECT request_json, receipt_json
        FROM main.cnpg_sdk_submissions
        WHERE operation_id = ?
    """, (request.operation_id,)).fetchone()

    assert json.loads(stored[0])[
        "fencing_operation_id"
    ] == request.fencing_operation_id

    assert json.loads(stored[1])["accepted"] is True

    assert connection.execute(
        "PRAGMA integrity_check"
    ).fetchone() == ("ok",)


def test_duplicate_after_reopen(runtime):
    path, _, _, _, response = runtime

    first = IsolatedCNPGSDK(response=response)
    submit(runtime, first)

    reopened = sqlite3.connect(path)
    reopened.execute("PRAGMA foreign_keys=ON")

    try:
        second = IsolatedCNPGSDK(response=response)

        with pytest.raises(sqlite3.IntegrityError):
            submit(runtime, second, reopened)

        assert len(second.calls) == 0
        assert state(reopened) == "RECEIPT_RECORDED"
        assert not reopened.in_transaction

    finally:
        reopened.close()


def test_sdk_error_requires_reconciliation(runtime):
    _, connection, _, _, _ = runtime

    sdk = IsolatedCNPGSDK(
        error=TimeoutError("Synthetic timeout")
    )

    with pytest.raises(TimeoutError):
        submit(runtime, sdk)

    assert len(sdk.calls) == 1
    assert state(connection) == "RECONCILE_REQUIRED"

    second = IsolatedCNPGSDK()

    with pytest.raises(sqlite3.IntegrityError):
        submit(runtime, second)

    assert len(second.calls) == 0


def test_invalid_response(runtime):
    _, connection, _, _, response = runtime

    response["metadata"]["uid"] = "wrong-uid"

    sdk = IsolatedCNPGSDK(response=response)

    receipt = submit(runtime, sdk)

    assert not receipt.accepted
    assert receipt.reconcile_required
    assert state(connection) == "RECONCILE_REQUIRED"
    assert len(sdk.calls) == 1


def test_readiness_rejected_before_submission(runtime):
    _, connection, _, cluster, response = runtime

    cluster["status"]["conditions"] = []

    sdk = IsolatedCNPGSDK(response=response)

    with pytest.raises(ValueError):
        submit(runtime, sdk)

    assert state(connection) is None
    assert len(sdk.calls) == 0


def test_interrupted_submission_blocks_retry(runtime):
    path, connection, _, _, response = runtime

    class Interrupted(BaseException):
        pass

    sdk = IsolatedCNPGSDK(error=Interrupted())

    with pytest.raises(Interrupted):
        submit(runtime, sdk)

    assert state(connection) == "SUBMISSION_STARTED"
    assert len(sdk.calls) == 1

    reopened = sqlite3.connect(path)
    reopened.execute("PRAGMA foreign_keys=ON")

    try:
        second = IsolatedCNPGSDK(response=response)

        with pytest.raises(sqlite3.IntegrityError):
            submit(runtime, second, reopened)

        assert len(second.calls) == 0
        assert state(reopened) == "SUBMISSION_STARTED"

    finally:
        reopened.close()


def test_nonisolated_database_rejected():
    connection = sqlite3.connect(":memory:")
    connection.execute("PRAGMA foreign_keys=ON")

    try:
        with pytest.raises(RuntimeError):
            install_schema(connection)
    finally:
        connection.close()


def test_submission_marker_committed_before_sdk(
    runtime,
    monkeypatch,
):
    path, connection, request, _, response = runtime

    original_submit = IsolatedCNPGSDK.submit

    def checked_submit(self, parameters):
        assert not connection.in_transaction

        reader = sqlite3.connect(
            path.as_uri() + "?mode=ro",
            uri=True,
        )

        try:
            row = reader.execute("""
                SELECT state, request_json
                FROM main.cnpg_sdk_submissions
                WHERE operation_id = ?
            """, (request.operation_id,)).fetchone()

            assert row is not None
            assert row[0] == "SUBMISSION_STARTED"

            assert json.loads(row[1])[
                "fencing_operation_id"
            ] == request.fencing_operation_id

        finally:
            reader.close()

        return original_submit(self, parameters)

    monkeypatch.setattr(
        IsolatedCNPGSDK,
        "submit",
        checked_submit,
    )

    sdk = IsolatedCNPGSDK(response=response)

    receipt = submit(runtime, sdk)

    assert receipt.accepted
    assert len(sdk.calls) == 1
    assert state(connection) == "RECEIPT_RECORDED"
