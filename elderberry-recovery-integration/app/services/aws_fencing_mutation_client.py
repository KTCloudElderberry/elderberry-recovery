import re
from uuid import UUID

import boto3
from botocore.config import Config


REGION = "ap-northeast-2"
CLUSTER_NAME = "example-eks-cluster"


class AWSFencingMutationClient:
    """Restricted EKS mutation transport.

    This transport does not establish fencing verification
    or authorize any subsequent recovery stage.
    """

    def __init__(self, *, session, nodegroup_name):
        if not isinstance(session, boto3.session.Session):
            raise TypeError("Explicit AWS session required")

        if (
            type(nodegroup_name) is not str
            or not re.fullmatch(
                r"[A-Za-z0-9][A-Za-z0-9_-]{0,62}",
                nodegroup_name,
            )
        ):
            raise ValueError("Invalid node group name")

        self._nodegroup_name = nodegroup_name

        self._eks = session.client(
            "eks",
            region_name=REGION,
            verify=True,
            config=Config(
                connect_timeout=5,
                read_timeout=10,
                retries={
                    "total_max_attempts": 1,
                    "mode": "standard",
                },
                proxies={},
            ),
        )

    def submit(self, parameters):
        if type(parameters) is not dict:
            raise TypeError("Invalid mutation parameters")

        if set(parameters) != {
            "clusterName",
            "nodegroupName",
            "scalingConfig",
            "clientRequestToken",
        }:
            raise ValueError("Unexpected mutation parameters")

        if parameters["clusterName"] != CLUSTER_NAME:
            raise ValueError("Unexpected EKS cluster")

        if parameters["nodegroupName"] != self._nodegroup_name:
            raise ValueError("Unexpected node group")

        scaling = parameters["scalingConfig"]

        if (
            type(scaling) is not dict
            or set(scaling) != {
                "minSize",
                "maxSize",
                "desiredSize",
            }
        ):
            raise ValueError("Invalid scaling configuration")

        if any(type(value) is not int for value in scaling.values()):
            raise ValueError("Invalid scaling value type")

        if (
            scaling["minSize"] != 0
            or scaling["desiredSize"] != 0
            or scaling["maxSize"] < 1
        ):
            raise ValueError("Only fencing scale-down permitted")

        token = parameters["clientRequestToken"]

        valid_token = False

        if type(token) is str:
            if re.fullmatch(r"[0-9a-f]{64}", token):
                valid_token = token != "0" * 64
            else:
                try:
                    parsed = UUID(token)
                    valid_token = (
                        str(parsed) == token
                        and parsed.int != 0
                    )
                except ValueError:
                    valid_token = False

        if not valid_token:
            raise ValueError("Invalid idempotency token")

        return self._eks.update_nodegroup_config(
            clusterName=CLUSTER_NAME,
            nodegroupName=self._nodegroup_name,
            scalingConfig=dict(scaling),
            clientRequestToken=token,
        )

    def close(self):
        self._eks.close()
