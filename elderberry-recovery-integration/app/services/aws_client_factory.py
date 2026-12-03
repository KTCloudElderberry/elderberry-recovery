from contextlib import contextmanager
from types import MappingProxyType

from botocore.config import Config

from app.services.aws_resource_discovery import (
    AWSResourceDiscovery,
)


REGION = "ap-northeast-2"

READ_OPERATIONS = MappingProxyType({
    "sts": frozenset({
        "GetCallerIdentity",
    }),
    "eks": frozenset({
        "DescribeCluster",
        "ListNodegroups",
        "DescribeNodegroup",
        "DescribeUpdate",
        "ListFargateProfiles",
    }),
    "ec2": frozenset({
        "DescribeInstances",
    }),
    "autoscaling": frozenset({
        "DescribeAutoScalingGroups",
        "DescribeWarmPool",
        "DescribeScheduledActions",
        "DescribePolicies",
    }),
    "elbv2": frozenset({
        "DescribeLoadBalancers",
        "DescribeTargetGroups",
        "DescribeTargetHealth",
        "DescribeTags",
    }),
})


class AWSOperationBlocked(RuntimeError):
    pass


def enforce_read_only(model, **kwargs):
    service = model.service_model.service_name
    operation = model.name

    if operation not in READ_OPERATIONS.get(
        service, frozenset()
    ):
        raise AWSOperationBlocked(
            "AWS operation is not authorized"
        )


class AWSReadClients:

    def __init__(self, clients):
        self._clients = dict(clients)
        self._closed = False

    def _get(self, name):
        if self._closed:
            raise RuntimeError(
                "AWS clients already closed"
            )

        return self._clients[name]

    def discovery(self):
        return AWSResourceDiscovery(
            eks=self._get("eks"),
            ec2=self._get("ec2"),
            elbv2=self._get("elbv2"),
            autoscaling=self._get("autoscaling"),
        )

    def caller_identity(self):
        return self._get(
            "sts"
        ).get_caller_identity()

    def describe_update(
        self, *, nodegroup_name, update_id
    ):
        if (
            type(nodegroup_name) is not str
            or not nodegroup_name.strip()
            or type(update_id) is not str
            or not update_id.strip()
        ):
            raise ValueError(
                "Invalid update identity"
            )

        return self._get("eks").describe_update(
            name="example-eks-cluster",
            nodegroupName=nodegroup_name,
            updateId=update_id,
        )

    @property
    def mutation_authorized(self):
        return False

    def close(self):
        if self._closed:
            return

        self._closed = True
        errors = []

        for client in reversed(
            tuple(self._clients.values())
        ):
            try:
                client.close()
            except Exception:
                errors.append(True)

        self._clients.clear()

        if errors:
            raise RuntimeError(
                "AWS client cleanup failed"
            )


@contextmanager
def create_aws_read_clients(*, session):
    if session is None:
        raise ValueError(
            "Explicit AWS session required"
        )

    config = Config(
        region_name=REGION,
        connect_timeout=5,
        read_timeout=10,
        retries={
            "mode": "standard",
            "total_max_attempts": 1,
        },
        proxies={},
    )

    clients = {}

    try:
        for service in READ_OPERATIONS:
            client = session.client(
                service,
                region_name=REGION,
                config=config,
                verify=True,
            )

            clients[service] = client

            client.meta.events.register(
                "before-call.*.*",
                enforce_read_only,
            )

    except BaseException:
        for client in reversed(
            tuple(clients.values())
        ):
            try:
                client.close()
            except Exception:
                pass

        raise

    bundle = AWSReadClients(clients)

    try:
        yield bundle
    finally:
        bundle.close()
