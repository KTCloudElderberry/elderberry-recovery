from types import SimpleNamespace

import pytest

from app.services.aws_client_factory import (
    AWSOperationBlocked,
    READ_OPERATIONS,
    create_aws_read_clients,
    enforce_read_only,
)


class MockEvents:

    def __init__(self):
        self.handlers = []

    def register(self, event, handler):
        self.handlers.append(
            (event, handler)
        )


class MockClient:

    def __init__(self):
        self.closed = False

        self.meta = SimpleNamespace(
            events=MockEvents()
        )

    def close(self):
        self.closed = True

    def get_caller_identity(self):
        return {
            "Account": "123456789012"
        }

    def describe_update(self, **kwargs):
        return kwargs


class MockSession:

    def __init__(self, fail_at=None):
        self.clients = {}
        self.parameters = {}
        self.fail_at = fail_at

    def client(self, service, **kwargs):
        if service == self.fail_at:
            raise RuntimeError(
                "Synthetic creation failure"
            )

        client = MockClient()

        self.clients[service] = client
        self.parameters[service] = kwargs

        return client


def model(service, operation):
    return SimpleNamespace(
        service_model=SimpleNamespace(
            service_name=service
        ),
        name=operation,
    )


@pytest.mark.parametrize(
    "service,operation",
    [
        (service, operation)
        for service, operations
        in READ_OPERATIONS.items()
        for operation in sorted(operations)
    ],
)
def test_allowed_read_operations(
    service, operation
):
    enforce_read_only(
        model(service, operation)
    )


@pytest.mark.parametrize(
    "service,operation",
    [
        ("eks", "UpdateNodegroupConfig"),
        ("eks", "DeleteCluster"),
        ("eks", "DeleteNodegroup"),
        ("ec2", "TerminateInstances"),
        ("ec2", "StopInstances"),
        ("autoscaling", "SetDesiredCapacity"),
        ("autoscaling", "UpdateAutoScalingGroup"),
        ("elbv2", "DeleteLoadBalancer"),
        ("unknown", "UnknownOperation"),
    ],
)
def test_mutations_blocked(
    service, operation
):
    with pytest.raises(AWSOperationBlocked):
        enforce_read_only(
            model(service, operation)
        )


def test_factory_configuration():
    session = MockSession()

    with create_aws_read_clients(
        session=session
    ) as clients:

        assert set(session.clients) == set(
            READ_OPERATIONS
        )

        assert not clients.mutation_authorized

        for params in session.parameters.values():
            assert params["verify"] is True

            assert params["region_name"] == (
                "ap-northeast-2"
            )

            config = params["config"]

            assert config.connect_timeout == 5
            assert config.read_timeout == 10

            assert config.retries[
                "total_max_attempts"
            ] == 1

            assert config.proxies == {}

        for client in session.clients.values():
            assert client.meta.events.handlers == [
                (
                    "before-call.*.*",
                    enforce_read_only,
                )
            ]

        assert clients.discovery() is not None

    assert all(
        client.closed
        for client in session.clients.values()
    )


def test_explicit_session_required():
    with pytest.raises(ValueError):
        with create_aws_read_clients(
            session=None
        ):
            pass


def test_partial_creation_cleanup():
    session = MockSession(
        fail_at="ec2"
    )

    with pytest.raises(RuntimeError):
        with create_aws_read_clients(
            session=session
        ):
            pass

    assert session.clients

    assert all(
        client.closed
        for client in session.clients.values()
    )


def test_exception_cleanup():
    session = MockSession()

    with pytest.raises(ValueError):
        with create_aws_read_clients(
            session=session
        ):
            raise ValueError(
                "Synthetic failure"
            )

    assert all(
        client.closed
        for client in session.clients.values()
    )


def test_closed_client_rejected():
    with create_aws_read_clients(
        session=MockSession()
    ) as clients:
        pass

    with pytest.raises(RuntimeError):
        clients.discovery()

    clients.close()


def test_identity():
    with create_aws_read_clients(
        session=MockSession()
    ) as clients:
        assert clients.caller_identity() == {
            "Account": "123456789012"
        }


def test_describe_update():
    with create_aws_read_clients(
        session=MockSession()
    ) as clients:
        result = clients.describe_update(
            nodegroup_name="synthetic-group",
            update_id="synthetic-update",
        )

        assert result == {
            "name": "example-eks-cluster",
            "nodegroupName": "synthetic-group",
            "updateId": "synthetic-update",
        }


@pytest.mark.parametrize(
    "group,update",
    [
        ("", "valid"),
        ("valid", ""),
        (None, "valid"),
        ("valid", None),
        (" ", "valid"),
        ("valid", " "),
    ],
)
def test_invalid_update_identity(group, update):
    with create_aws_read_clients(
        session=MockSession()
    ) as clients:

        with pytest.raises(ValueError):
            clients.describe_update(
                nodegroup_name=group,
                update_id=update,
            )
