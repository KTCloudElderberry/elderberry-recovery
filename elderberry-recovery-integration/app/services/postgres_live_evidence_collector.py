"""Read-only PostgreSQL evidence collection for manual recovery."""

import sqlite3
from datetime import datetime, timezone
from time import monotonic
from uuid import uuid4

from app.models.postgres_write_verification import (
    PostgresWriteRequest,
)

from app.services.postgres_write_safety import (
    PostgresPostPromotionEvidence,
)

from app.services.postgres_journal_trust_provider import (
    JournalPostgresTrustProvider,
)

from app.services.postgres_live_identity import (
    observe_live_primary_identity,
)

from app.services.postgres_live_monitor_identity import (
    observe_live_monitor_identity,
)

from app.services.postgres_live_writer import (
    observe_live_writer_identity,
)

from app.services.postgres_live_probe_target import (
    observe_live_probe_target,
)

from app.services.postgres_primary_identity import (
    assert_identity_stable,
)


from app.services.live_infrastructure_provider import (
    LiveInfrastructureCollectors,
)

from app.services.manual_fencing_predecessor import (
    load_manual_fencing_predecessor,
)

from app.db.recovery_execution_journal_repository import (
    RecoveryExecutionJournalRepository as RecoveryExecutionJournalRepository,
)


class PostgresLiveEvidenceCollector:

    def __init__(
        self,
        *,
        connection,
        process_lock,
        provider_id,
    ):
        if type(connection) is not sqlite3.Connection:
            raise TypeError("Invalid database connection")

        if (
            type(provider_id) is not str
            or not provider_id.strip()
        ):
            raise ValueError("Invalid provider identity")

        self._connection = connection
        self._process_lock = process_lock
        self._provider_id = provider_id

        self._guard()

        self._trust = JournalPostgresTrustProvider(
            connection=connection,
            process_lock=process_lock,
        )

    def _guard(self):
        self._process_lock.assert_owned()

        if self._connection.in_transaction:
            raise PermissionError("Idle connection required")

        if self._connection.execute(
            "PRAGMA foreign_keys"
        ).fetchone()[0] != 1:
            raise PermissionError("Foreign keys required")

    def _manual_context(self, request):
        self._guard()

        journal = RecoveryExecutionJournalRepository(
            connection=self._connection,
        )

        entries = journal.list_locked_operations()

        if len(entries) != 3:
            raise PermissionError(
                "Manual PostgreSQL journal required"
            )

        operation = entries[-1].operation

        if (
            entries[0].status.value != "MANUAL_ATTESTED"
            or entries[-1].status.value != "INTENT_RECORDED"
            or entries[-1].revision != 0
            or operation.operation_id != request.operation_id
            or operation.event_id != request.event_id
            or operation.incident_id != request.incident_id
        ):
            raise PermissionError(
                "Manual PostgreSQL context mismatch"
            )

        manual = load_manual_fencing_predecessor(
            connection=self._connection,
            process_lock=self._process_lock,
            request=request,
            attempt_id=operation.attempt_id,
            lock_acquired_at=operation.lock_acquired_at,
        )

        if (
            manual.operation != entries[0].operation
            or manual.authority != "ADMINISTRATOR_ATTESTATION"
            or manual.independently_verified is not False
            or manual.execution_authorized is not False
            or manual.aws_checks_complete is not True
            or manual.historical_wal_satisfied is not True
        ):
            raise PermissionError(
                "Manual fencing evidence invalid"
            )

        self._guard()

        return manual

    def _assert_recovery_site(self, request):
        self._guard()

        evidence = LiveInfrastructureCollectors().recovery_site(
            request.incident_id
        )

        if (
            evidence.status.value != "PASS"
            or evidence.provider != "live:kubernetes:onprem"
        ):
            raise PermissionError(
                "Recovery site readiness unconfirmed"
            )

        self._guard()

    def __call__(self, request):
        started_at = datetime.now(timezone.utc)
        started_clock = monotonic()

        self._guard()

        if type(request) is not PostgresWriteRequest:
            raise PermissionError("Invalid PostgreSQL request")

        request = PostgresWriteRequest.model_validate(
            request.model_dump()
        )

        manual = self._manual_context(request)

        self._assert_recovery_site(request)

        system_identifier = self._trust.resolve_for_safety(
            request=request,
        )

        if (
            type(system_identifier) is not str
            or not system_identifier.isascii()
            or not system_identifier.isdecimal()
            or int(system_identifier) <= 0
        ):
            raise PermissionError("Invalid lineage identity")

        self._guard()

        primary = observe_live_primary_identity()

        if (
            primary["cluster_uid"] != request.cluster_uid
            or primary["primary_instance"]
                != request.primary_instance
        ):
            raise PermissionError("Primary target mismatch")

        arguments = {
            "request": request,
            "expected_system_identifier": system_identifier,
        }

        observations = []

        collectors = (
            (
                observe_live_monitor_identity,
                (
                    "primary_role_confirmed",
                    "monitor_identity_confirmed",
                    "database_identity_confirmed",
                    "read_only_transaction_confirmed",
                ),
            ),
            (
                observe_live_writer_identity,
                (
                    "primary_role_confirmed",
                    "writer_identity_confirmed",
                    "database_identity_confirmed",
                    "read_only_transaction_confirmed",
                ),
            ),
            (
                observe_live_probe_target,
                (
                    "probe_table_exists",
                    "schema_usage_confirmed",
                    "select_privilege_confirmed",
                    "insert_privilege_confirmed",
                    "read_only_transaction_confirmed",
                ),
            ),
        )

        for collector, required in collectors:
            self._guard()

            observation = collector(**arguments)

            if type(observation) is not dict:
                raise PermissionError("Invalid observation")

            for field in (
                "event_id",
                "incident_id",
                "operation_id",
                "cluster_uid",
                "primary_instance",
                "database_target_id",
            ):
                if observation.get(field) != getattr(
                    request, field
                ):
                    raise PermissionError(
                        "Observation target mismatch"
                    )

            if observation.get(
                "system_identifier"
            ) != system_identifier:
                raise PermissionError(
                    "Observation lineage mismatch"
                )

            if any(
                observation.get(field) is not True
                for field in required
            ):
                raise PermissionError(
                    "Observation checks incomplete"
                )

            if any(
                observation.get(field) is not False
                for field in (
                    "write_authorized",
                    "execution_authorized",
                )
            ):
                raise PermissionError(
                    "Unexpected observation authority"
                )

            assert_identity_stable(
                before=primary,
                after=observation["primary_identity"],
            )

            checked_at = observation.get("checked_at")

            if (
                type(checked_at) is not datetime
                or checked_at.utcoffset() is None
                or not started_at <= checked_at
                    <= datetime.now(timezone.utc)
            ):
                raise PermissionError(
                    "Invalid observation timestamp"
                )

            observations.append(observation)

        monitor, writer, probe = observations

        for observation in (monitor, writer):
            if (
                observation.get("database")
                    != request.database_name
                or observation.get("server_address")
                    != primary["server_address"]
                or observation.get("server_port")
                    != primary["server_port"]
            ):
                raise PermissionError(
                    "SQL server identity mismatch"
                )

        if (
            probe.get("probe_schema") != request.probe_schema
            or probe.get("probe_table") != request.probe_table
            or probe.get("actual_write_verified") is not False
        ):
            raise PermissionError("Probe evidence mismatch")

        self._guard()

        after = observe_live_primary_identity()

        assert_identity_stable(
            before=primary,
            after=after,
        )

        if self._trust.resolve_for_safety(
            request=request,
        ) != system_identifier:
            raise PermissionError("Durable lineage changed")

        self._guard()

        self._assert_recovery_site(request)

        if self._manual_context(request) != manual:
            raise PermissionError(
                "Manual fencing context changed"
            )

        self._guard()

        checked_at = datetime.now(timezone.utc)

        if (
            not 0 <= (
                checked_at - started_at
            ).total_seconds() <= 30
            or not 0 <= monotonic() - started_clock <= 30
        ):
            raise TimeoutError(
                "PostgreSQL evidence collection expired"
            )

        return PostgresPostPromotionEvidence(
            request=request,
            provider=self._provider_id,
            checked_at=checked_at,
            evidence_reference=(
                f"live:postgres-safety:"
                f"{request.operation_id}:{uuid4()}"
            ),
            recovery_site_ready=True,
            persistent_fencing_confirmed=False,
            primary_role_confirmed=True,
            operator_state_confirmed=True,
            database_identity_confirmed=True,
            probe_target_confirmed=True,
        )
