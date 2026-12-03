"""Bound recovery ingress observation."""

from datetime import datetime, timezone

from app.services.recovery_https_observer import (
    observe_recovery_ingress_https,
)


class RecoveryIngressObserver:

    def __init__(self, *, database_observer):
        if not callable(database_observer):
            raise TypeError("Database observer required")

        self._database_observer = database_observer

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
        process_lock.assert_owned()

        if connection.in_transaction:
            raise PermissionError("Idle connection required")

        started_at = datetime.now(timezone.utc)

        for field in (
            "event_id",
            "incident_id",
            "operation_id",
        ):
            if postgres_evidence.get(field) != getattr(
                request, field
            ):
                raise PermissionError(
                    "PostgreSQL evidence identity mismatch"
                )

        for field in (
            "primary_role_confirmed",
            "database_identity_confirmed",
            "durable_write_evidence_confirmed",
            "probe_readback_confirmed",
        ):
            if postgres_evidence.get(field) is not True:
                raise PermissionError(
                    "Missing PostgreSQL evidence: " + field
                )

        if (
            postgres_evidence.get("execution_authorized")
                is not False
            or postgres_evidence.get("new_write_performed")
                is not False
        ):
            raise PermissionError("Unexpected write authority")

        database = self._database_observer(
            request=request,
            connection=connection,
            process_lock=process_lock,
            postgres_evidence=postgres_evidence,
        )

        if type(database) is not dict:
            raise PermissionError("Database evidence unavailable")

        for field in (
            "event_id",
            "incident_id",
            "operation_id",
        ):
            if database.get(field) != getattr(request, field):
                raise PermissionError(
                    "Database observation identity mismatch"
                )

        for field in (
            "recovery_site_ready",
            "operator_state_confirmed",
            "database_writable_confirmed",
        ):
            if database.get(field) is not True:
                raise PermissionError(
                    "Missing database evidence: " + field
                )

        if database.get("execution_authorized") is not False:
            raise PermissionError("Unexpected execution authority")

        https = observe_recovery_ingress_https(
            request=request,
        )

        destination = request.desired_record.content

        if (
            https.get("observed_hostname") != destination
            or https.get("observed_target") != "ONPREM"
            or https.get("tls_verified") is not True
            or https.get("https_response_confirmed") is not True
            or https.get("cache_bypass_confirmed") is not True
            or https.get("reported_primary_confirmed") is not True
            or https.get("execution_authorized") is not False
        ):
            raise PermissionError("Ingress observation rejected")

        checked_at = datetime.now(timezone.utc)

        for evidence in (
            postgres_evidence,
            database,
            https,
        ):
            timestamp = evidence.get("checked_at")

            if (
                not isinstance(timestamp, datetime)
                or timestamp.utcoffset() is None
                or not 0 <= (
                    checked_at - timestamp
                ).total_seconds() <= 30
            ):
                raise PermissionError("Stale ingress evidence")

        for evidence in (database, https):
            if evidence["checked_at"] < started_at:
                raise PermissionError("Historical observation")

        process_lock.assert_owned()

        if connection.in_transaction:
            raise PermissionError("Unexpected transaction")

        return {
            "event_id": request.event_id,
            "incident_id": request.incident_id,
            "operation_id": request.operation_id,
            "checked_at": checked_at,
            "observed_destination": https["observed_hostname"],
            "recovery_site_ready": database["recovery_site_ready"],
            "operator_state_confirmed": database["operator_state_confirmed"],
            "database_writable_confirmed": database["database_writable_confirmed"],
            "recovery_ingress_ready": True,
            "desired_destination_confirmed": True,
            "origin_identity_proven": False,
            "origin_freshness_proven": False,
            "execution_authorized": False,
            "next_stage_authorized": False,
        }


def build_recovery_ingress_observer():
    from app.services.downstream_database_observer import (
        observe_downstream_database,
    )

    return RecoveryIngressObserver(
        database_observer=observe_downstream_database,
    )
