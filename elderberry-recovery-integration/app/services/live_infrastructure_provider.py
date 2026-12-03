
from datetime import datetime, timezone
from pathlib import Path

from kubernetes import client, config

from app.services.trusted_infrastructure_provider import (
    TrustedInfrastructureProvider,
    SafetyCheckEvidence,
)


def evidence(status, provider, reason):
    return SafetyCheckEvidence.model_validate({
        "status": status,
        "provider": provider,
        "checked_at": datetime.now(timezone.utc),
        "reason": reason,
    })


class LiveInfrastructureCollectors:

    def __init__(self, *, aws_session=None):
        self._aws_session = aws_session
        self._kubeconfig = (
            Path.home() / ".kube/recovery-engine.yaml"
        )

    def _observe_onprem(self):
        configuration = client.Configuration()

        config.load_kube_config(
            config_file=str(self._kubeconfig),
            client_configuration=configuration,
            persist_config=False,
        )

        if configuration.verify_ssl is not True:
            raise RuntimeError("TLS verification required")

        if configuration.host.rstrip("/") != (
            "https://192.0.2.40:6443"
        ):
            raise RuntimeError("Unexpected Kubernetes endpoint")

        configuration.retries = 0

        with client.ApiClient(configuration) as api_client:
            api = client.CustomObjectsApi(api_client)

            cluster = api.get_namespaced_custom_object(
                group="postgresql.cnpg.io",
                version="v1",
                namespace="database",
                plural="clusters",
                name="example-db-onprem",
                _request_timeout=(5, 10),
            )

        metadata = cluster["metadata"]

        if (
            metadata.get("name") != "example-db-onprem"
            or metadata.get("namespace") != "database"
            or not metadata.get("uid")
            or not metadata.get("resourceVersion")
            or metadata.get("deletionTimestamp")
        ):
            raise RuntimeError("Invalid CNPG identity")

        return cluster

    def recovery_site(self, incident_id):
        provider = "live:kubernetes:onprem"

        try:
            self._observe_onprem()

            return evidence(
                "PASS",
                provider,
                "Expected Onprem CNPG resource reachable",
            )

        except Exception as exc:
            return evidence(
                "UNKNOWN",
                provider,
                type(exc).__name__,
            )

    def standby_readiness(self, incident_id):
        provider = "live:cnpg:standby"

        try:
            cluster = self._observe_onprem()

            spec = cluster.get("spec", {})
            status = cluster.get("status", {})

            if spec.get("replica", {}).get("enabled") is not True:
                return evidence(
                    "FAIL", provider,
                    "CNPG replica mode not enabled",
                )

            if (
                spec.get("instances") != 1
                or status.get("readyInstances") != 1
            ):
                return evidence(
                    "FAIL", provider,
                    "Expected standby instance not ready",
                )

            ready = any(
                condition.get("type") == "Ready"
                and condition.get("status") == "True"
                for condition in status.get("conditions", [])
            )

            if not ready:
                return evidence(
                    "UNKNOWN", provider,
                    "CNPG Ready condition not confirmed",
                )

            return evidence(
                "PASS", provider,
                "Expected CNPG standby is Ready",
            )

        except Exception as exc:
            return evidence(
                "UNKNOWN", provider,
                type(exc).__name__,
            )

    def _observe_cross_site_replication(self):
        import math
        import time
        import requests

        base = "http://192.0.2.121:9090"

        selector = (
            'env="aws",'
            'namespace="database",'
            'cluster="coupon-db",'
            'job="cnpg"'
        )

        session = requests.Session()
        session.trust_env = False

        try:

            evaluation_time = time.time()

            def query(expression):

                response = session.get(
                    base + "/api/v1/query",
                    params={
                        "query": expression,
                        "time": evaluation_time,
                    },
                    timeout=(3, 5),
                    allow_redirects=False,
                )

                if response.status_code != 200:
                    raise RuntimeError(
                        "Prometheus HTTP failure"
                    )

                payload = response.json()

                if payload.get("status") != "success":
                    raise RuntimeError(
                        "Prometheus query failure"
                    )

                if payload["data"]["resultType"] != "vector":
                    raise RuntimeError(
                        "Unexpected result type"
                    )

                return payload["data"]["result"]

            def identity(row):
                return {
                    key: value
                    for key, value in row["metric"].items()
                    if key != "__name__"
                }

            def observe(expression):

                rows = query(expression)

                timestamps = query(
                    "timestamp(" + expression + ")"
                )

                if len(rows) != 1 or len(timestamps) != 1:
                    raise RuntimeError(
                        "Missing or ambiguous metric"
                    )

                if identity(rows[0]) != identity(timestamps[0]):
                    raise RuntimeError(
                        "Metric identity mismatch"
                    )

                value = float(rows[0]["value"][1])
                timestamp = float(
                    timestamps[0]["value"][1]
                )

                age = time.time() - timestamp

                if not (
                    math.isfinite(value)
                    and math.isfinite(timestamp)
                    and 0 <= age <= 30
                ):
                    raise RuntimeError(
                        "Stale or invalid metric"
                    )

                return value, timestamp, identity(rows[0])

            roles = query(
                "cnpg_pg_replication_in_recovery"
                "{" + selector + "}"
            )

            primary = [
                row for row in roles
                if float(row["value"][1]) == 0
            ]

            if len(primary) != 1:
                raise RuntimeError(
                    "Primary identity ambiguous"
                )

            pod = primary[0]["metric"].get("pod")

            if pod not in ("coupon-db-1", "coupon-db-2"):
                raise RuntimeError(
                    "Unexpected primary pod"
                )

            selected = (
                selector + ',pod="' + pod + '"'
            )

            replica = (
                selected
                + ',application_name="example-db-onprem"'
            )

            up = observe(
                "cnpg_collector_up"
                "{" + selected + "}"
            )

            error = observe(
                "cnpg_collector_last_collection_error"
                "{" + selected + "}"
            )

            role = observe(
                "cnpg_pg_replication_in_recovery"
                "{" + selected + "}"
            )

            lag = observe(
                "cnpg_pg_stat_replication_replay_lag_seconds"
                "{" + replica + "}"
            )

            diff = observe(
                "cnpg_pg_stat_replication_replay_diff_bytes"
                "{" + replica + "}"
            )

            if not (
                up[0] == 1
                and error[0] == 0
                and role[0] == 0
            ):
                raise RuntimeError(
                    "Primary collector unhealthy"
                )

            if not (
                lag[2] == diff[2]
                and lag[2].get("application_name")
                == "example-db-onprem"
            ):
                raise RuntimeError(
                    "Replication identity mismatch"
                )

            for observation in (up, error, role, lag, diff):
                labels = observation[2]

                if (
                    labels.get("pod") != pod
                    or labels.get("cluster") != "coupon-db"
                    or labels.get("env") != "aws"
                    or labels.get("instance")
                    != role[2].get("instance")
                ):
                    raise RuntimeError(
                        "Primary metric identity mismatch"
                    )

            timestamps = [
                item[1]
                for item in (up, error, role, lag, diff)
            ]

            if max(timestamps) - min(timestamps) > 15:
                raise RuntimeError(
                    "Metric timestamp inconsistency"
                )

            age = time.time() - min(timestamps)

            if not 0 <= age <= 30:
                raise RuntimeError(
                    "Replication evidence expired"
                )

            if lag[0] < 0 or diff[0] < 0:
                raise RuntimeError(
                    "Invalid replication values"
                )

            return {
                "primary_pod": pod,
                "application_name": "example-db-onprem",
                "replay_lag_seconds": lag[0],
                "replay_diff_bytes": diff[0],
                "oldest_sample_age_seconds": age,
                "primary_collector_healthy": True,
                "independent_standby_verified": False,
                "replication_authorized": False,
            }

        finally:
            session.close()

    def replication(self, incident_id):

        from app.services.postgres_verifier import (
            observe_live_replication,
            wal_lsn_to_integer,
        )

        provider = "live:postgresql:cross-site"

        try:
            standby = observe_live_replication("onprem")

        except Exception as error:
            return evidence(
                "UNKNOWN",
                provider,
                "Standby SQL observation unavailable: "
                + type(error).__name__,
            )

        if standby["in_recovery"] is not True:
            return evidence(
                "FAIL",
                provider,
                "Expected Onprem standby role not confirmed",
            )

        try:
            received = wal_lsn_to_integer(
                standby["receive_lsn"]
            )

            replayed = wal_lsn_to_integer(
                standby["replay_lsn"]
            )

            if replayed > received:
                return evidence(
                    "UNKNOWN",
                    provider,
                    "Standby WAL observation inconsistent",
                )

        except Exception:
            return evidence(
                "UNKNOWN",
                provider,
                "Standby WAL positions unavailable",
            )

        if standby["receiver_status"] != "streaming":
            return evidence(
                "UNKNOWN",
                provider,
                "Standby WAL receiver is not streaming; "
                "historical WAL and persistent fencing "
                "validation required",
            )

        try:
            primary = observe_live_replication("aws")

        except Exception as error:
            return evidence(
                "UNKNOWN",
                provider,
                "Standby streaming observed; "
                "AWS primary SQL observation unavailable: "
                + type(error).__name__,
            )

        if primary["in_recovery"] is not False:
            return evidence(
                "FAIL",
                provider,
                "Expected AWS primary role not confirmed",
            )

        primary_system = primary.get(
            "system_identifier"
        )

        standby_system = standby.get(
            "system_identifier"
        )

        if not primary_system or not standby_system:
            return evidence(
                "UNKNOWN",
                provider,
                "PostgreSQL system identity unavailable",
            )

        if primary_system != standby_system:
            return evidence(
                "FAIL",
                provider,
                "PostgreSQL system identifier mismatch",
            )

        primary_timeline = primary.get(
            "current_wal_timeline"
        )

        receiver_timeline = standby.get(
            "receiver_timeline"
        )

        if (
            type(primary_timeline) is not int
            or type(receiver_timeline) is not int
            or primary_timeline <= 0
            or receiver_timeline <= 0
        ):
            return evidence(
                "UNKNOWN",
                provider,
                "Replication timeline unavailable",
            )

        if primary_timeline != receiver_timeline:
            return evidence(
                "UNKNOWN",
                provider,
                "Replication timeline requires reconciliation",
            )

        if (
            not standby.get("receiver_sender_host")
            or not standby.get("receiver_sender_port")
        ):
            return evidence(
                "UNKNOWN",
                provider,
                "WAL sender identity unavailable",
            )

        replica = primary.get("cross_site_replica")

        if not isinstance(replica, dict):
            return evidence(
                "UNKNOWN",
                provider,
                "Primary-side replica observation unavailable",
            )

        if (
            replica.get("application_name")
            != "example-db-onprem"
            or replica.get("state") != "streaming"
            or not replica.get("client_address")
        ):
            return evidence(
                "UNKNOWN",
                provider,
                "Primary-side replication identity unconfirmed",
            )

        try:
            sent = wal_lsn_to_integer(
                replica["sent_lsn"]
            )

            written = wal_lsn_to_integer(
                replica["write_lsn"]
            )

            flushed = wal_lsn_to_integer(
                replica["flush_lsn"]
            )

            acknowledged = wal_lsn_to_integer(
                replica["replay_lsn"]
            )

            if not (
                sent >= written >= flushed >= acknowledged
            ):
                raise ValueError(
                    "Primary-side WAL state inconsistent"
                )

        except Exception:
            return evidence(
                "UNKNOWN",
                provider,
                "Primary-side WAL evidence inconsistent",
            )

        try:
            primary_lsn = wal_lsn_to_integer(
                primary["primary_lsn"]
            )

            if primary_lsn < replayed:
                return evidence(
                    "UNKNOWN",
                    provider,
                    "Cross-site WAL positions inconsistent",
                )

            primary_gap = primary_lsn - replayed
            standby_gap = received - replayed

        except Exception:
            return evidence(
                "UNKNOWN",
                provider,
                "Cross-site WAL comparison unavailable",
            )

        return evidence(
            "UNKNOWN",
            provider,
            "Direct SQL replication observed; "
            "primary_replay_gap_bytes="
            + str(primary_gap)
            + "; standby_replay_gap_bytes="
            + str(standby_gap)
            + "; source identity and recovery policy "
              "validation required",
        )

    def primary_fencing(self, incident_id):
        from app.services.aws_manual_fencing_observer import (
            observe_manual_fencing,
        )

        status, reason = observe_manual_fencing(session=self._aws_session)

        return evidence(
            status,
            "live:aws:manual-fencing",
            reason,
        )


def build_live_provider(*, aws_session=None):
    collectors = LiveInfrastructureCollectors(aws_session=aws_session)

    return TrustedInfrastructureProvider(
        recovery_site=collectors.recovery_site,
        primary_fencing=collectors.primary_fencing,
        replication=collectors.replication,
        standby_readiness=collectors.standby_readiness,
    )
