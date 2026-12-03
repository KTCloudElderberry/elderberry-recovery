from copy import deepcopy
from uuid import uuid4

import boto3
import pytest

from botocore.stub import Stubber
from botocore.exceptions import ClientError

from app.services.aws_fencing_mutation_client import (
    AWSFencingMutationClient,
)


@pytest.fixture
def transport():
    session = boto3.session.Session(
        aws_access_key_id="example-test-credential-not-for-production",
        aws_secret_access_key="example-test-credential-not-for-production",
        aws_session_token="example-test-credential-not-for-production",
        region_name="ap-northeast-2",
    )

    client = AWSFencingMutationClient(
        session=session,
        nodegroup_name="test-nodegroup",
    )

    try:
        yield client
    finally:
        client.close()


@pytest.fixture
def parameters():
    return {
        "clusterName": "example-eks-cluster",
        "nodegroupName": "test-nodegroup",
        "scalingConfig": {
            "minSize": 0,
            "maxSize": 2,
            "desiredSize": 0,
        },
        "clientRequestToken": str(uuid4()),
    }


def test_real_sdk_request_contract(transport, parameters):
    update_id = str(uuid4())

    with Stubber(transport._eks) as stub:
        stub.add_response(
            "update_nodegroup_config",
            {
                "update": {
                    "id": update_id,
                    "status": "InProgress",
                    "type": "ConfigUpdate",
                }
            },
            parameters,
        )

        result = transport.submit(parameters)

        assert result["update"]["id"] == update_id
        assert result["update"]["status"] == "InProgress"

        stub.assert_no_pending_responses()


def test_aws_error_propagates(transport, parameters):
    with Stubber(transport._eks) as stub:
        stub.add_client_error(
            "update_nodegroup_config",
            service_error_code="AccessDeniedException",
            service_message="Synthetic access denial",
            http_status_code=403,
            expected_params=parameters,
        )

        with pytest.raises(ClientError):
            transport.submit(parameters)

        stub.assert_no_pending_responses()


@pytest.mark.parametrize(
    "field,value",
    [
        ("clusterName", "unexpected-cluster"),
        ("nodegroupName", "unexpected-nodegroup"),
        ("clientRequestToken", ""),
        ("clientRequestToken", "invalid"),
        (
            "clientRequestToken",
            "00000000-0000-0000-0000-000000000000",
        ),
        ("unexpected", True),
    ],
)
def test_invalid_target_or_request(
    transport, parameters, field, value
):
    invalid = deepcopy(parameters)
    invalid[field] = value

    with Stubber(transport._eks):
        with pytest.raises(ValueError):
            transport.submit(invalid)


@pytest.mark.parametrize(
    "field,value",
    [
        ("minSize", 1),
        ("desiredSize", 1),
        ("maxSize", 0),
        ("maxSize", -1),
        ("desiredSize", False),
        ("minSize", "0"),
    ],
)
def test_invalid_scaling(
    transport, parameters, field, value
):
    invalid = deepcopy(parameters)
    invalid["scalingConfig"][field] = value

    with Stubber(transport._eks):
        with pytest.raises(ValueError):
            transport.submit(invalid)


def test_sdk_configuration(transport):
    config = transport._eks.meta.config

    assert config.region_name == "ap-northeast-2"
    assert config.connect_timeout == 5
    assert config.read_timeout == 10
    assert config.retries["total_max_attempts"] == 1
    assert config.proxies == {}


def test_existing_execution_boundary():
    from app.services.aws_fencing_execution import (
        _submit_with_durable_guard,
    )

    import inspect

    parameters = inspect.signature(
        _submit_with_durable_guard
    ).parameters

    assert "submit" in parameters
    assert "connection" in parameters
    assert "process_lock" in parameters
    assert "stage_service" in parameters
    assert "dispatch" in parameters
