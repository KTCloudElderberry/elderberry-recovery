"""Read-only downstream database readiness observation."""

from datetime import datetime, timezone
from time import monotonic

from app.services.downstream_journal_context import (
    load_downstream_journal_context,
)
from app.services.postgres_live_writer import (
    observe_live_writer_identity,
)
from app.services.postgres_live_probe_target import (
    observe_live_probe_target,
)
from app.services.live_infrastructure_provider import (
    LiveInfrastructureCollectors,
)


def observe_downstream_database(
    *,
    request,
    connection,
    process_lock,
    postgres_evidence,
):
    started = monotonic()
    started_at = datetime.now(timezone.utc)

    def guard():
        process_lock.assert_owned()

        if connection.in_transaction:
            raise PermissionError("Idle connection required")

        if connection.execute(
            "PRAGMA foreign_keys"
        ).fetchone()[0] != 1:
            raise PermissionError("Foreign keys required")

    guard()

    for field in (
        "event_id",
        "incident_id",
        "operation_id",
    ):
        if postgres_evidence.get(field) != getattr(request, field):
            raise PermissionError("PostgreSQL context mismatch")

    for field in (
        "primary_role_confirmed",
        "database_identity_confirmed",
        "durable_write_evidence_confirmed",
        "probe_readback_confirmed",
    ):
        if postgres_evidence.get(field) is not True:
            raise PermissionError("Missing evidence: " + field)

    for field in (
        "execution_authorized",
        "new_write_performed",
    ):
        if postgres_evidence.get(field) is not False:
            raise PermissionError("Unexpected write authority")

    context = load_downstream_journal_context(
        connection=connection,
        process_lock=process_lock,
        request=request,
    )

    write = context["postgres_write_evidence"].request

    if (
        write.operation_id != request.write_operation_id
        or write.operation_id
            != postgres_evidence.get("write_operation_id")
    ):
        raise PermissionError("Write predecessor mismatch")

    system_id = postgres_evidence.get("system_identifier")

    if (
        type(system_id) is not str
        or not system_id.isascii()
        or not system_id.isdecimal()
        or int(system_id) <= 0
    ):
        raise PermissionError("Invalid system identity")

    site = LiveInfrastructureCollectors().recovery_site(
        request.incident_id,
    )

    if (
        site.status.value != "PASS"
        or site.provider != "live:kubernetes:onprem"
    ):
        raise PermissionError("Recovery site unavailable")

    writer = observe_live_writer_identity(
        request=write,
        expected_system_identifier=system_id,
    )

    probe = observe_live_probe_target(
        request=write,
        expected_system_identifier=system_id,
    )

    expected = {
        "event_id": write.event_id,
        "incident_id": write.incident_id,
        "operation_id": write.operation_id,
        "cluster_uid": write.cluster_uid,
        "primary_instance": write.primary_instance,
        "database_target_id": write.database_target_id,
        "system_identifier": system_id,
    }

    for observation in (writer, probe):
        if type(observation) is not dict:
            raise PermissionError("Invalid SQL observation")

        for field, value in expected.items():
            if observation.get(field) != value:
                raise PermissionError("SQL identity mismatch: " + field)

        if (
            observation.get("read_only_transaction_confirmed")
                is not True
            or observation.get("write_authorized") is not False
            or observation.get("execution_authorized") is not False
        ):
            raise PermissionError("Invalid SQL observation authority")

    for field in (
        "primary_role_confirmed",
        "writer_identity_confirmed",
        "database_identity_confirmed",
    ):
        if writer.get(field) is not True:
            raise PermissionError("Writer evidence missing: " + field)

    for field in (
        "probe_table_exists",
        "schema_usage_confirmed",
        "select_privilege_confirmed",
        "insert_privilege_confirmed",
    ):
        if probe.get(field) is not True:
            raise PermissionError("Probe evidence missing: " + field)

    if probe.get("actual_write_verified") is not False:
        raise PermissionError("Unexpected write verification")

    if (
        probe.get("probe_schema") != write.probe_schema
        or probe.get("probe_table") != write.probe_table
    ):
        raise PermissionError("Probe target mismatch")

    if (
        type(writer.get("primary_identity")) is not dict
        or writer["primary_identity"] != probe.get("primary_identity")
    ):
        raise PermissionError("Primary identity changed")

    guard()

    latest = load_downstream_journal_context(
        connection=connection,
        process_lock=process_lock,
        request=request,
    )

    if latest != context:
        raise PermissionError("Journal context changed")

    checked_at = datetime.now(timezone.utc)

    for observation in (postgres_evidence, writer, probe):
        timestamp = observation.get("checked_at")

        if (
            not isinstance(timestamp, datetime)
            or timestamp.utcoffset() is None
            or not 0 <= (
                checked_at - timestamp
            ).total_seconds() <= 30
        ):
            raise PermissionError("SQL evidence expired")

    for observation in (writer, probe):
        if observation["checked_at"] < started_at:
            raise PermissionError("Historical SQL observation")

    if not 0 <= monotonic() - started <= 30:
        raise PermissionError("Database observation expired")

    guard()

    return {
        "event_id": request.event_id,
        "incident_id": request.incident_id,
        "operation_id": request.operation_id,
        "checked_at": checked_at,
        "recovery_site_ready": True,
        "operator_state_confirmed": True,
        "database_writable_confirmed": True,
        "durable_write_evidence_confirmed": True,
        "writer_privileges_confirmed": True,
        "new_write_performed": False,
        "actual_new_write_verified": False,
        "execution_authorized": False,
        "next_stage_authorized": False,
    }
