
"""Fail-closed AWS CNPG fencing policy."""

import json
from dataclasses import dataclass

from app.services.aws_cnpg_fencing_observer import (
    CNPG_CLUSTER,
    CNPG_UID,
)


@dataclass(frozen=True)
class CNPGFencingAssessment:
    status: str
    reason: str
    all_instances_requested: bool = False
    persistent_fencing_verified: bool = False
    promotion_authorized: bool = False
    execution_authorized: bool = False


def assess_cnpg_fencing(observation, metrics=None):
    try:
        if (
            observation["cluster"] != CNPG_CLUSTER
            or observation["uid"] != CNPG_UID
        ):
            return CNPGFencingAssessment(
                "UNKNOWN", "CNPG_IDENTITY_MISMATCH"
            )

        annotation = observation.get("fenced_instances")

        if not annotation:
            return CNPGFencingAssessment(
                "FAIL", "CNPG_FENCING_NOT_REQUESTED"
            )

        fenced = json.loads(annotation)

        if (
            type(fenced) is not list
            or any(type(item) is not str for item in fenced)
            or len(fenced) != len(set(fenced))
        ):
            return CNPGFencingAssessment(
                "UNKNOWN", "CNPG_FENCING_ANNOTATION_INVALID"
            )

        if fenced != ["*"]:
            return CNPGFencingAssessment(
                "UNKNOWN", "CNPG_ALL_INSTANCE_FENCING_REQUIRED"
            )

        pods = observation.get("pods")

        if type(pods) is not list or not pods:
            return CNPGFencingAssessment(
                "UNKNOWN",
                "CNPG_POD_INVENTORY_UNAVAILABLE",
                all_instances_requested=True,
            )

        names = set()

        for pod in pods:
            if (
                not pod["name"]
                or pod["name"] in names
                or pod["deleting"]
                or not any(
                    owner["kind"] == "Cluster"
                    and owner["uid"] == CNPG_UID
                    for owner in pod["owners"]
                )
            ):
                return CNPGFencingAssessment(
                    "UNKNOWN",
                    "CNPG_POD_IDENTITY_UNCONFIRMED",
                    all_instances_requested=True,
                )

            names.add(pod["name"])

        expected = observation.get("instance_names")
        count = observation.get("instances")

        def blocked(reason):
            return CNPGFencingAssessment(
                "UNKNOWN", reason,
                all_instances_requested=True,
            )

        if (
            observation.get("operator_commit") != "30cca36d3"
            or observation.get("hibernation") != "off"
            or type(count) is not int
            or count < 1
            or type(expected) is not list
            or len(expected) != count
            or len(names) != count
            or set(expected) != names
            or observation.get("current_primary") not in names
            or observation.get("target_primary") not in names
            or type(observation.get("ready_instances")) is not int
            or observation["ready_instances"] != 0
        ):
            return blocked("CNPG_INSTANCE_STATE_UNCONFIRMED")

        uids = set()

        for pod in pods:
            uid = pod.get("uid")

            if (
                type(uid) is not str
                or not uid
                or uid in uids
                or pod.get("phase") != "Running"
            ):
                return blocked("CNPG_POD_STATE_UNCONFIRMED")

            uids.add(uid)

            postgres = [
                c for c in pod.get("containers", [])
                if c.get("name") == "postgres"
            ]

            if (
                len(postgres) != 1
                or postgres[0].get("ready") is not False
                or postgres[0].get("running") is not True
            ):
                return blocked("CNPG_POSTGRES_STATE_UNCONFIRMED")

        from app.services.aws_cnpg_fencing_metrics import (
            validate_fencing_metrics,
        )

        if not validate_fencing_metrics(pods, metrics):
            return blocked("CNPG_FENCING_METRICS_UNCONFIRMED")

        return CNPGFencingAssessment(
            "UNKNOWN",
            "CNPG_DATABASE_FENCING_CHECKS_COMPLETE;"
            " administrator persistent write isolation required",
            all_instances_requested=True,
        )

    except Exception:
        return CNPGFencingAssessment(
            "UNKNOWN", "CNPG_FENCING_OBSERVATION_INVALID"
        )
