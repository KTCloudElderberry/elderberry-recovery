"""Restricted live CNPG transport."""

from pathlib import Path

from kubernetes import client, config


class CNPGTransportError(RuntimeError):
    pass


class CNPGLiveTransport:

    NAMESPACE = "database"
    CLUSTER_NAME = "example-db-onprem"
    EXPECTED_UID = (
        "00000000-0000-4000-8000-000000000002"
    )

    KUBERNETES_CLUSTER_ID = "onprem"

    HOST = "https://192.0.2.40:6443"

    PATH = (
        "/apis/postgresql.cnpg.io/v1"
        "/namespaces/database"
        "/clusters/example-db-onprem"
    )

    def __init__(self):

        configuration = client.Configuration()

        config.load_kube_config(
            config_file=str(
                Path.home()
                / ".kube/recovery-engine.yaml"
            ),
            client_configuration=configuration,
            persist_config=False,
        )

        if configuration.verify_ssl is not True:
            raise CNPGTransportError(
                "TLS verification required"
            )

        if configuration.host.rstrip("/") != self.HOST:
            raise CNPGTransportError(
                "Unexpected Kubernetes endpoint"
            )

        configuration.retries = 0

        self._api = client.ApiClient(configuration)
        self._custom = client.CustomObjectsApi(self._api)

    def close(self):
        self._api.close()

    def read_cluster(self):

        cluster = (
            self._custom.get_namespaced_custom_object(
                group="postgresql.cnpg.io",
                version="v1",
                namespace=self.NAMESPACE,
                plural="clusters",
                name=self.CLUSTER_NAME,
                _request_timeout=(5, 10),
            )
        )

        metadata = cluster["metadata"]

        if (
            metadata.get("name") != self.CLUSTER_NAME
            or metadata.get("namespace") != self.NAMESPACE
            or metadata.get("uid") != self.EXPECTED_UID
            or not metadata.get("resourceVersion")
            or metadata.get("deletionTimestamp")
        ):
            raise CNPGTransportError(
                "Unexpected CNPG resource identity"
            )

        return cluster

    def prepare_promotion(self, cluster):

        metadata = cluster["metadata"]
        spec = cluster["spec"]
        status = cluster.get("status", {})

        if (
            metadata.get("uid") != self.EXPECTED_UID
            or metadata.get("name") != self.CLUSTER_NAME
            or metadata.get("namespace") != self.NAMESPACE
            or metadata.get("deletionTimestamp")
        ):
            raise CNPGTransportError(
                "Unexpected promotion target"
            )

        version = metadata.get("resourceVersion")

        if not isinstance(version, str) or not version:
            raise CNPGTransportError(
                "Resource version required"
            )

        replica = spec.get("replica", {})

        if replica.get("enabled") is not True:
            raise CNPGTransportError(
                "Expected standby replica"
            )

        if replica.get("source") != "aws-primary":
            raise CNPGTransportError(
                "Unexpected replication source"
            )

        if (
            spec.get("instances") != 1
            or status.get("readyInstances") != 1
        ):
            raise CNPGTransportError(
                "Standby instance not ready"
            )

        if not any(
            item.get("type") == "Ready"
            and item.get("status") == "True"
            for item in status.get("conditions", [])
        ):
            raise CNPGTransportError(
                "Standby readiness not confirmed"
            )

        return [
            {
                "op": "test",
                "path": "/metadata/uid",
                "value": self.EXPECTED_UID,
            },
            {
                "op": "test",
                "path": "/metadata/resourceVersion",
                "value": version,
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

    def dry_run_promotion(self):

        before = self.read_cluster()
        patch = self.prepare_promotion(before)

        try:
            result = self._api.call_api(
                self.PATH,
                "PATCH",
                query_params=[("dryRun", "All")],
                header_params={
                    "Accept": "application/json",
                    "Content-Type":
                        "application/json-patch+json",
                },
                body=patch,
                response_type="object",
                auth_settings=["BearerToken"],
                _return_http_data_only=True,
                _request_timeout=(5, 10),
            )

            if (
                result["metadata"]["uid"]
                != self.EXPECTED_UID
                or result["spec"]["replica"]["enabled"]
                is not False
            ):
                raise CNPGTransportError(
                    "Invalid dry-run response"
                )

        finally:

            after = self.read_cluster()

            if (
                after["spec"] != before["spec"]
                or after["metadata"]["generation"]
                != before["metadata"]["generation"]
            ):
                raise CNPGTransportError(
                    "Actual resource changed; review required"
                )

        return {
            "dry_run_verified": True,
            "resource_unchanged": True,
            "promotion_authorized": False,
            "next_stage_authorized": False,
            "retry_authorized": False,
        }

    def submit(self, *args, **kwargs):

        raise PermissionError(
            "Live promotion execution is not authorized"
        )


    def prepare_promotion_request(self, *, request):
        """Prepare a request-bound patch without submitting it."""

        from datetime import datetime, timezone, timedelta

        from app.models.cnpg_promotion import (
            CNPGPromotionRequest,
        )

        if type(request) is not CNPGPromotionRequest:
            raise CNPGTransportError(
                "Invalid promotion request"
            )

        request = CNPGPromotionRequest.model_validate(
            request.model_dump()
        )

        if (
            request.kubernetes_cluster_id != self.KUBERNETES_CLUSTER_ID
            or request.namespace != self.NAMESPACE
            or request.cluster_name != self.CLUSTER_NAME
            or request.cluster_uid != self.EXPECTED_UID
        ):
            raise CNPGTransportError(
                "Promotion request target mismatch"
            )

        def assert_fresh():
            age = (
                datetime.now(timezone.utc)
                - request.requested_at
            )

            if not (
                timedelta(0)
                <= age
                <= timedelta(seconds=30)
            ):
                raise CNPGTransportError(
                    "Promotion request expired"
                )

        assert_fresh()

        cluster = self.read_cluster()

        patch = self.prepare_promotion(cluster)

        assert_fresh()

        return {
            "operation_id": request.operation_id,
            "fencing_operation_id": (
                request.fencing_operation_id
            ),
            "event_id": request.event_id,
            "incident_id": request.incident_id,
            "cluster_uid": request.cluster_uid,
            "resource_version": (
                cluster["metadata"]["resourceVersion"]
            ),
            "patch": patch,
            "dispatch_authorized": False,
            "promotion_authorized": False,
            "retry_authorized": False,
            "next_stage_authorized": False,
            "lock_release_authorized": False,
        }

