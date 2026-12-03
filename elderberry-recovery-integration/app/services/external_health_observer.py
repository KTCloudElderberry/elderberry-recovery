"""Context-bound external service health observation."""

from datetime import datetime, timezone
from time import monotonic

from app.services.downstream_database_observer import (
    observe_downstream_database,
)
from app.services.recovery_https_observer import (
    observe_recovery_ingress_https,
    observe_recovery_public_https,
)


class ExternalHealthObserver:

    def __call__(self, **kwargs):
        raise PermissionError("Worker context required")

    def observe_with_context(
        self,
        *,
        request,
        connection,
        process_lock,
        postgres_evidence,
    ):
        if not request.target.service_health_only:
            raise PermissionError("Service-health policy required")

        started = monotonic()
        started_at = datetime.now(timezone.utc)

        process_lock.assert_owned()

        if connection.in_transaction:
            raise PermissionError("Idle connection required")

        database = observe_downstream_database(
            request=request,
            connection=connection,
            process_lock=process_lock,
            postgres_evidence=postgres_evidence,
        )

        onprem = observe_recovery_ingress_https(
            request=request,
        )

        public = observe_recovery_public_https(
            request=request,
        )

        checked_at = datetime.now(timezone.utc)

        for evidence in (database, onprem, public):
            for field in (
                "event_id",
                "incident_id",
                "operation_id",
            ):
                if evidence.get(field) != getattr(request, field):
                    raise PermissionError("Evidence identity mismatch")

            if evidence.get("execution_authorized") is not False:
                raise PermissionError("Unexpected execution authority")

            timestamp = evidence.get("checked_at")

            if (
                not isinstance(timestamp, datetime)
                or timestamp.utcoffset() is None
                or not started_at <= timestamp <= checked_at
            ):
                raise PermissionError("Invalid observation timestamp")

        for field in (
            "recovery_site_ready",
            "operator_state_confirmed",
            "database_writable_confirmed",
        ):
            if database.get(field) is not True:
                raise PermissionError("Database evidence rejected")

        for evidence, target, hostname in (
            (onprem, "ONPREM", "onprem.example.invalid"),
            (public, "PUBLIC", "service.example.invalid"),
        ):
            if (
                evidence.get("observed_target") != target
                or evidence.get("observed_hostname") != hostname
            ):
                raise PermissionError("HTTPS target mismatch")

            for field in (
                "tls_verified",
                "https_response_confirmed",
                "cache_bypass_confirmed",
                "reported_primary_confirmed",
            ):
                if evidence.get(field) is not True:
                    raise PermissionError("HTTPS evidence rejected")

            for field in (
                "origin_identity_proven",
                "origin_freshness_proven",
            ):
                if evidence.get(field) is not False:
                    raise PermissionError("Unexpected origin proof")

        process_lock.assert_owned()

        if (
            connection.in_transaction
            or not 0 <= monotonic() - started <= 30
            or not 0 <= (
                checked_at - started_at
            ).total_seconds() <= 30
        ):
            raise PermissionError("Observation boundary rejected")

        return {
            "event_id": request.event_id,
            "incident_id": request.incident_id,
            "operation_id": request.operation_id,
            "checked_at": checked_at,
            "observed_recovery_site_id": "onprem",
            "observed_origin_id": None,
            "recovery_site_ready": True,
            "operator_state_confirmed": True,
            "database_writable_confirmed": True,
            "recovery_ingress_ready": True,
            "service_health_confirmed": True,
            "expected_origin_confirmed": False,
            "origin_identity_proven": False,
            "origin_freshness_proven": False,
            "execution_authorized": False,
            "next_stage_authorized": False,
        }
