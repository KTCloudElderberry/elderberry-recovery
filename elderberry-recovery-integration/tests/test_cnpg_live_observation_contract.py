from copy import deepcopy
from unittest.mock import Mock, patch

import pytest

from app.services import cnpg_live_verification as module


def cluster():
    return {
        "metadata": {
            "generation": 2,
            "resourceVersion": "100",
        },
        "spec": {
            "instances": 1,
            "replica": {
                "enabled": False,
            },
        },
        "status": {
            "readyInstances": 1,
            "phase": "Cluster in healthy state",
            "currentPrimary": "synthetic-primary",
            "targetPrimary": "synthetic-primary",
            "conditions": [
                {
                    "type": "Ready",
                    "status": "True",
                },
            ],
        },
    }


@pytest.fixture
def observation_context(monkeypatch):
    class SyntheticRequest:
        kubernetes_cluster_id = "synthetic-endpoint"
        namespace = "database"
        cluster_name = "synthetic-cluster"
        cluster_uid = "synthetic-uid"

        event_id = "synthetic-event"
        incident_id = "synthetic-incident"
        operation_id = "synthetic-operation"
        fencing_operation_id = "synthetic-fencing"

        def model_dump(self):
            return {}

        @classmethod
        def model_validate(cls, value):
            return cls()

    monkeypatch.setattr(
        module,
        "CNPGPromotionRequest",
        SyntheticRequest,
    )

    transport = Mock()

    transport.HOST = "synthetic-endpoint"
    transport.NAMESPACE = "database"
    transport.CLUSTER_NAME = "synthetic-cluster"
    transport.EXPECTED_UID = "synthetic-uid"

    transport.read_cluster.side_effect = [
        cluster(),
        cluster(),
    ]

    monkeypatch.setattr(
        module,
        "CNPGLiveTransport",
        lambda: transport,
    )

    sql = Mock(return_value={
        "in_recovery": False,
        "database": "coupon",
        "system_identifier": "synthetic-system",
    })

    monkeypatch.setattr(
        module,
        "observe_live_replication",
        sql,
    )

    return SyntheticRequest(), transport, sql


def test_valid_observation(observation_context):
    request, transport, sql = observation_context

    result = module.observe_live_promotion(
        request=request,
    )

    assert result["replica_disabled"] is True
    assert result["postgres_primary_observed"] is True

    assert result["write_verified"] is False
    assert result["promotion_authorized"] is False
    assert result["next_stage_authorized"] is False

    assert transport.read_cluster.call_count == 2

    sql.assert_called_once_with("onprem")
    transport.close.assert_called_once()


@pytest.mark.parametrize(
    "field,value",
    [
        ("readyInstances", True),
        ("readyInstances", 0),
        ("phase", "Switchover in progress"),
        ("targetPrimary", "another-primary"),
        ("currentPrimary", ""),
    ],
)
def test_unstable_cnpg_blocks(
    observation_context,
    field,
    value,
):
    request, transport, sql = observation_context

    invalid = cluster()
    invalid["status"][field] = value

    transport.read_cluster.side_effect = [
        invalid,
    ]

    with pytest.raises(RuntimeError):
        module.observe_live_promotion(
            request=request,
        )

    sql.assert_not_called()
    transport.close.assert_called_once()


@pytest.mark.parametrize(
    "value",
    [
        None,
        [],
        {},
        {
            "in_recovery": True,
            "database": "coupon",
            "system_identifier": "synthetic",
        },
        {
            "in_recovery": False,
            "database": "unexpected",
            "system_identifier": "synthetic",
        },
    ],
)
def test_invalid_sql_blocks(
    observation_context,
    value,
):
    request, transport, sql = observation_context

    sql.return_value = value

    with pytest.raises(RuntimeError):
        module.observe_live_promotion(
            request=request,
        )

    transport.close.assert_called_once()


def test_configuration_change_blocks(
    observation_context,
):
    request, transport, sql = observation_context

    before = cluster()
    after = deepcopy(before)

    after["spec"]["synthetic_change"] = True

    transport.read_cluster.side_effect = [
        before,
        after,
    ]

    with pytest.raises(
        RuntimeError,
        match="CNPG configuration changed",
    ):
        module.observe_live_promotion(
            request=request,
        )

    transport.close.assert_called_once()
