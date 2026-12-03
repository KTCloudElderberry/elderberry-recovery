"""Independent read-only CNPG promotion observation."""

from datetime import datetime, timezone
from time import monotonic

from app.models.cnpg_promotion import CNPGPromotionRequest
from app.services.cnpg_live_transport import CNPGLiveTransport
from app.services.postgres_verifier import observe_live_replication


def observe_live_promotion(*, request):

    if type(request) is not CNPGPromotionRequest:
        raise ValueError("Invalid promotion request")

    request = CNPGPromotionRequest.model_validate(
        request.model_dump()
    )

    started = monotonic()

    transport = CNPGLiveTransport()

    try:
        if (
            request.kubernetes_cluster_id != transport.HOST
            or request.namespace != transport.NAMESPACE
            or request.cluster_name != transport.CLUSTER_NAME
            or request.cluster_uid != transport.EXPECTED_UID
        ):
            raise RuntimeError("Promotion target mismatch")

        before = transport.read_cluster()

        def assert_promoted(cluster):

            spec = cluster["spec"]
            status = cluster.get("status", {})

            if spec.get("replica", {}).get(
                "enabled"
            ) is not False:
                raise RuntimeError(
                    "Replica mode still enabled or unknown"
                )

            if (
                type(spec.get("instances")) is not int
                or spec.get("instances") != 1
                or type(status.get("readyInstances")) is not int
                or status.get("readyInstances") != 1
            ):
                raise RuntimeError("Primary instance not ready")

            if not any(
                condition.get("type") == "Ready"
                and condition.get("status") == "True"
                for condition in status.get("conditions", [])
            ):
                raise RuntimeError("CNPG readiness unconfirmed")

            if status.get("phase") != (
                "Cluster in healthy state"
            ):
                raise RuntimeError(
                    "CNPG cluster health unconfirmed"
                )

            primary = status.get("currentPrimary")

            if not isinstance(primary, str) or not primary:
                raise RuntimeError("Primary instance unknown")

            if status.get("targetPrimary") != primary:
                raise RuntimeError(
                    "CNPG primary transition incomplete"
                )

            return primary

        primary = assert_promoted(before)

        sql = observe_live_replication("onprem")

        if not isinstance(sql, dict):
            raise RuntimeError(
                "Invalid PostgreSQL observation"
            )

        if sql.get("in_recovery") is not False:
            raise RuntimeError("PostgreSQL remains in recovery")

        if sql.get("database") != "coupon":
            raise RuntimeError("Unexpected database")

        if not sql.get("system_identifier"):
            raise RuntimeError("PostgreSQL identity unavailable")

        after = transport.read_cluster()

        if assert_promoted(after) != primary:
            raise RuntimeError("Primary instance changed")

        if before["spec"] != after["spec"]:
            raise RuntimeError(
                "CNPG configuration changed"
            )

        if (
            before["metadata"]["generation"]
            != after["metadata"]["generation"]
        ):
            raise RuntimeError("CNPG generation changed")

        if not 0 <= monotonic() - started <= 30:
            raise RuntimeError("Promotion observation expired")

        return {
            "event_id": request.event_id,
            "incident_id": request.incident_id,
            "operation_id": request.operation_id,
            "fencing_operation_id": request.fencing_operation_id,
            "cluster_uid": request.cluster_uid,
            "primary_instance": primary,
            "system_identifier": sql["system_identifier"],
            "resource_version": after["metadata"]["resourceVersion"],
            "checked_at": datetime.now(timezone.utc).isoformat(),
            "replica_disabled": True,
            "postgres_primary_observed": True,
            "write_verified": False,
            "promotion_authorized": False,
            "next_stage_authorized": False,
        }

    finally:
        transport.close()
