from unittest.mock import Mock

import pytest

from app.models.verification import VerificationStatus
from app.services.recovery_verification_service import (
    verify_recovery_from_collectors,
)


@pytest.fixture
def infrastructure():
    core_api = Mock()
    custom_api = Mock()
    connection = Mock()
    cursor = Mock()

    core_api.list_node.return_value.items = [
        Mock(
            status=Mock(
                conditions=[
                    Mock(type="Ready", status="True")
                ]
            )
        )
    ]

    custom_api.get_namespaced_custom_object.return_value = {
        "spec": {"instances": 2},
        "status": {
            "readyInstances": 2,
            "phase": "Cluster in healthy state",
        },
    }

    connection.cursor.return_value = cursor
    cursor.fetchone.return_value = (1,)

    return core_api, custom_api, connection


def run_verification(infrastructure):
    core_api, custom_api, connection = infrastructure

    return verify_recovery_from_collectors(
        core_v1_api=core_api,
        custom_objects_api=custom_api,
        connection_factory=lambda: connection,
        namespace="postgres",
        cluster_name="standby-cluster",
    )


def test_all_recovery_checks_pass(infrastructure):
    result = run_verification(infrastructure)

    assert result.status == VerificationStatus.VERIFIED
    assert result.verified is True

    infrastructure[2].cursor.return_value.execute.assert_called_once_with(
        "SELECT 1"
    )


def test_k3s_not_ready_returns_failed(infrastructure):
    infrastructure[0].list_node.return_value.items[0].status.conditions[0].status = "False"

    result = run_verification(infrastructure)

    assert result.status == VerificationStatus.FAILED
    assert result.verified is False


def test_cnpg_unhealthy_returns_failed(infrastructure):
    infrastructure[1].get_namespaced_custom_object.return_value["status"]["readyInstances"] = 1

    result = run_verification(infrastructure)

    assert result.status == VerificationStatus.FAILED
    assert result.verified is False


def test_postgres_connection_failure_returns_unknown(infrastructure):
    result = verify_recovery_from_collectors(
        core_v1_api=infrastructure[0],
        custom_objects_api=infrastructure[1],
        connection_factory=Mock(side_effect=OSError("Connection refused")),
        namespace="postgres",
        cluster_name="standby-cluster",
    )

    assert result.status == VerificationStatus.UNKNOWN
    assert result.verified is False


def test_postgres_query_failure_returns_unknown(infrastructure):
    connection = infrastructure[2]
    connection.cursor.return_value.execute.side_effect = RuntimeError(
        "Query failed"
    )

    result = run_verification(infrastructure)

    assert result.status == VerificationStatus.UNKNOWN
    assert result.verified is False


def test_missing_k3s_evidence_returns_unknown(infrastructure):
    infrastructure[0].list_node.side_effect = TimeoutError()

    result = run_verification(infrastructure)

    assert result.status == VerificationStatus.UNKNOWN
    assert result.verified is False
