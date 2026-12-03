"""Shared safety assessment adapter for mutation stages.

This module produces safety metadata only.

It does not record dispatch eligibility, invoke mutation
backends, change recovery state or release recovery locks.

Provider configuration and database context consistency
must be established by the trusted orchestration layer.
"""

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import time
import sqlite3

from app.core.recovery_process_lock import (
    RecoveryProcessLock,
)

from app.models.primary_fencing import (
    FencingRequest,
)

from app.models.cnpg_promotion import (
    CNPGPromotionRequest,
)

from app.models.postgres_write_verification import (
    PostgresWriteRequest,
)

from app.models.cloudflare_dns import (
    CloudflareDNSRequest,
)

from app.services.pre_execution_revalidation import (
    _read_execution_context,
    RevalidationPhase,
    RevalidationResult,
    RevalidationStatus,
    revalidate_before_execution,
)

from app.services.trusted_infrastructure_provider import (
    TrustedInfrastructureProvider,
)

from app.services.cnpg_promotion_safety import (
    CNPGPromotionSafetyGate,
    CNPGPromotionSafetyResult,
    CNPGPromotionSafetyStatus,
)

from app.services.postgres_write_safety import (
    PostgresWriteExecutionContext,
    PostgresWriteSafetyGate,
    PostgresWriteSafetyResult,
    PostgresWriteSafetyStatus,
)

from app.services.cloudflare_dns_safety import (
    CloudflareDNSSafetyGate,
    CloudflareDNSSafetyResult,
    CloudflareDNSSafetyStatus,
)

from app.models.external_service_verification import (
    ExternalServiceVerificationRequest,
)
from app.services.external_service_safety import (
    ExternalServiceSafetyGate,
    ExternalServiceSafetyResult,
    ExternalServiceSafetyStatus,
)
from app.services.recovery_execution_journal import (
    StageRequest,
)


MAX_STAGE_SAFETY_AGE = timedelta(seconds=30)


class StageSafetyError(RuntimeError):
    """A stage safety assessment was rejected."""


@dataclass(frozen=True)
class StageSafetyAssessment:
    request: StageRequest
    checked_at: datetime
    result: (
        RevalidationResult
        | CNPGPromotionSafetyResult
        | PostgresWriteSafetyResult
        | CloudflareDNSSafetyResult
        | ExternalServiceSafetyResult
    )

    @property
    def execution_authorized(self) -> bool:
        return False


class RecoveryStageSafetyService:
    """Collect and validate stage-specific safety metadata."""

    def __init__(
        self,
        *,
        process_lock: RecoveryProcessLock,
        configured_fencing_target_id: str,
        provider: TrustedInfrastructureProvider,
        promotion_gate: CNPGPromotionSafetyGate,
        write_gate: PostgresWriteSafetyGate,
        dns_gate: CloudflareDNSSafetyGate,
        connection: sqlite3.Connection,
        lock_acquired_at: datetime,
        write_evidence_provider,
        dns_evidence_provider,
        external_gate: ExternalServiceSafetyGate | None = None,
        external_evidence_provider=None,
    ):
        if type(process_lock) is not RecoveryProcessLock:
            raise StageSafetyError(
                "Invalid process lock"
            )

        if (
            type(configured_fencing_target_id) is not str
            or not 1 <= len(configured_fencing_target_id) <= 512
            or configured_fencing_target_id.strip()
                != configured_fencing_target_id
            or any(
                ord(char) < 32 or ord(char) == 127
                for char in configured_fencing_target_id
            )
        ):
            raise StageSafetyError(
                "Invalid configured fencing target"
            )

        contracts = (
            (provider, TrustedInfrastructureProvider),
            (promotion_gate, CNPGPromotionSafetyGate),
            (write_gate, PostgresWriteSafetyGate),
            (dns_gate, CloudflareDNSSafetyGate),
        )

        for instance, expected_type in contracts:
            if type(instance) is not expected_type:
                raise StageSafetyError(
                    "Invalid stage safety dependency"
                )

        for callback in (
            write_evidence_provider,
            dns_evidence_provider,
        ):
            if not callable(callback):
                raise StageSafetyError(
                    "Required safety callback is unavailable"
                )

        if (
            (external_gate is None)
            != (external_evidence_provider is None)
        ):
            raise StageSafetyError(
                "Incomplete external safety dependencies"
            )

        if external_gate is not None:
            if (
                type(external_gate) is not ExternalServiceSafetyGate
                or not callable(external_evidence_provider)
            ):
                raise StageSafetyError(
                    "Invalid external safety dependencies"
                )

        process_lock.assert_owned()

        self._process_lock = process_lock
        self._fencing_target = configured_fencing_target_id
        self._provider = provider
        self._promotion_gate = promotion_gate
        self._write_gate = write_gate
        self._dns_gate = dns_gate
        if not isinstance(connection, sqlite3.Connection):
            raise StageSafetyError(
                "Invalid shared database connection"
            )

        if connection.in_transaction:
            raise StageSafetyError(
                "Shared database connection must be idle"
            )

        if (
            not isinstance(lock_acquired_at, datetime)
            or lock_acquired_at.tzinfo is None
            or lock_acquired_at.utcoffset() is None
            or lock_acquired_at > datetime.now(timezone.utc)
        ):
            raise StageSafetyError(
                "Invalid lock generation"
            )

        self._connection = connection
        self._lock_acquired_at = lock_acquired_at
        self._write_evidence_provider = write_evidence_provider
        self._dns_evidence_provider = dns_evidence_provider
        self._external_gate = external_gate
        self._external_evidence_provider = external_evidence_provider

    def _read_context(
        self,
        event_id: str,
    ) -> dict:
        self._process_lock.assert_owned()

        context = _read_execution_context(
            event_id,
            connection=self._connection,
        )

        if type(context) is not dict:
            raise StageSafetyError(
                "Recovery context is unavailable"
            )

        raw_lock_time = context.get("lock_acquired_at")

        if type(raw_lock_time) is not str:
            raise StageSafetyError(
                "Recovery lock generation is unavailable"
            )

        try:
            lock_time = datetime.fromisoformat(
                raw_lock_time
            )
        except ValueError as exc:
            raise StageSafetyError(
                "Invalid recovery lock timestamp"
            ) from exc

        if (
            lock_time.tzinfo is None
            or lock_time.utcoffset() is None
            or lock_time != self._lock_acquired_at
            or lock_time > datetime.now(timezone.utc)
        ):
            raise StageSafetyError(
                "Recovery lock generation changed"
            )

        for field in (
            "event_id",
            "incident_id",
            "failure_type",
            "status",
            "incident_status",
            "lock_owner",
        ):
            value = context.get(field)

            if (
                type(value) is not str
                or not value
                or value.strip() != value
                or any(
                    ord(char) < 32 or ord(char) == 127
                    for char in value
                )
            ):
                raise StageSafetyError(
                    "Invalid recovery context field"
                )

        if (
            context["event_id"] != event_id
            or context["lock_owner"] != event_id
            or context["incident_status"] != "OPEN"
            or context["failure_type"] != "SITE_OUTAGE"
        ):
            raise StageSafetyError(
                "Recovery context changed"
            )

        self._process_lock.assert_owned()

        return context

    def _context_reader(
        self,
        event_id: str,
    ) -> PostgresWriteExecutionContext:
        context = self._read_context(event_id)

        return PostgresWriteExecutionContext(
            event_id=context["event_id"],
            incident_id=context["incident_id"],
            failure_type=context["failure_type"],
            recovery_status=context["status"],
            incident_status=context["incident_status"],
            lock_owner=context["lock_owner"],
            lock_acquired_at=datetime.fromisoformat(
                context["lock_acquired_at"]
            ),
        )


    @staticmethod
    def _assert_fresh(
        timestamp: datetime,
        current: datetime,
    ) -> None:
        if (
            not isinstance(timestamp, datetime)
            or timestamp.tzinfo is None
            or timestamp.utcoffset() is None
            or not (
                timedelta(0)
                <= current - timestamp
                <= MAX_STAGE_SAFETY_AGE
            )
        ):
            raise StageSafetyError(
                "Safety timestamp is invalid or expired"
            )

    def assess(
        self,
        *,
        request: StageRequest,
        fencing_execution=None,
        fencing_observation=None,
        promotion_execution=None,
        promotion_observation=None,
        write_execution=None,
        write_observation=None,
        dns_execution=None,
        dns_observation=None,
        manual_fencing_evidence=None,
    ) -> StageSafetyAssessment:
        self._process_lock.assert_owned()

        request_type = type(request)

        if request_type not in {
            FencingRequest,
            CNPGPromotionRequest,
            PostgresWriteRequest,
            CloudflareDNSRequest,
            ExternalServiceVerificationRequest,
        }:
            raise StageSafetyError(
                "Unsupported recovery stage request"
            )

        request = request_type.model_validate(
            request.model_dump()
        )

        started_at = datetime.now(timezone.utc)
        started_monotonic = time.monotonic()

        self._assert_fresh(
            request.requested_at,
            started_at,
        )

        initial_context = self._read_context(
            request.event_id
        )

        if manual_fencing_evidence is not None:
            from app.models.manual_fencing_journal import (
                ManualFencingJournalEvidence,
            )

            if type(manual_fencing_evidence) is not ManualFencingJournalEvidence:
                raise StageSafetyError(
                    "Invalid manual fencing evidence"
                )

            if request_type is FencingRequest:
                raise StageSafetyError(
                    "Unexpected manual fencing predecessor"
                )

            if (
                fencing_execution is not None
                or fencing_observation is not None
            ):
                raise StageSafetyError(
                    "Conflicting fencing evidence authorities"
                )

            if (
                manual_fencing_evidence.operation.lock_acquired_at
                    != self._lock_acquired_at
            ):
                raise StageSafetyError(
                    "Manual fencing lock generation mismatch"
                )

        if request_type is FencingRequest:
            expected_status = "VALIDATING"
        elif request_type is ExternalServiceVerificationRequest:
            expected_status = "VERIFYING"
        else:
            expected_status = "RECOVERING"

        if (
            initial_context["incident_id"]
                != request.incident_id
            or initial_context["status"]
                != expected_status
            or self._lock_acquired_at
                > request.requested_at
        ):
            raise StageSafetyError(
                "Unexpected active recovery context"
            )

        if manual_fencing_evidence is not None:
            from app.services.manual_fencing_stage_safety import (
                validate_manual_stage_safety,
            )

            try:
                manual_assessment = validate_manual_stage_safety(
                    connection=self._connection,
                    process_lock=self._process_lock,
                    request=request,
                    evidence=manual_fencing_evidence,
                )

                if (
                    manual_assessment.accepted is not True
                    or manual_assessment.independently_verified
                        is not False
                    or manual_assessment.execution_authorized
                        is not False
                ):
                    raise PermissionError(
                        "Manual fencing assessment rejected"
                    )

                self._assert_fresh(
                    manual_assessment.checked_at,
                    datetime.now(timezone.utc),
                )

                if self._read_context(
                    request.event_id
                ) != initial_context:
                    raise PermissionError(
                        "Manual fencing context changed"
                    )

                self._process_lock.assert_owned()

            except Exception as error:
                raise StageSafetyError(
                    "MANUAL_FENCING_STAGE_VALIDATION_FAILED"
                ) from error

        if request_type is FencingRequest:
            if request.target_id != self._fencing_target:
                raise StageSafetyError(
                    "Configured fencing target mismatch"
                )

            result = revalidate_before_execution(
                event_id=request.event_id,
                incident_id=request.incident_id,
                phase=RevalidationPhase.BEFORE_FENCING,
                provider=self._provider,
                connection=self._connection,
                expected_lock_acquired_at=self._lock_acquired_at,
            )

            if (
                type(result) is not RevalidationResult
                or result.status is not RevalidationStatus.PASSED
                or result.event_id != request.event_id
                or result.phase is not RevalidationPhase.BEFORE_FENCING
            ):
                raise StageSafetyError(
                    "Fencing safety revalidation did not pass"
                )

        elif request_type is CNPGPromotionRequest:
            result = self._promotion_gate.assess(
                **(
                    {
                        "manual_fencing_evidence":
                            manual_fencing_evidence,
                        "process_lock": self._process_lock,
                    }
                    if manual_fencing_evidence is not None
                    else {}
                ),
                request=request,
                fencing_execution=fencing_execution,
                fencing_observation=fencing_observation,
                provider=self._provider,
                connection=self._connection,
                expected_lock_acquired_at=self._lock_acquired_at,
            )

            self._validate_result(
                request=request,
                result=result,
                expected_type=CNPGPromotionSafetyResult,
                passed_status=CNPGPromotionSafetyStatus.PASSED,
                started_at=started_at,
            )

        elif request_type is PostgresWriteRequest:
            result = self._write_gate.assess(
                **(
                    {
                        "manual_fencing_evidence":
                            manual_fencing_evidence,
                        "connection": self._connection,
                        "process_lock": self._process_lock,
                    }
                    if manual_fencing_evidence is not None
                    else {}
                ),
                request=request,
                fencing_execution=fencing_execution,
                fencing_observation=fencing_observation,
                promotion_execution=promotion_execution,
                promotion_observation=promotion_observation,
                context_reader=self._context_reader,
                evidence_provider=self._write_evidence_provider,
            )

            self._validate_result(
                request=request,
                result=result,
                expected_type=PostgresWriteSafetyResult,
                passed_status=PostgresWriteSafetyStatus.PASSED,
                started_at=started_at,
            )

        elif request_type is CloudflareDNSRequest:
            result = self._dns_gate.assess(
                **(
                    {
                        "manual_fencing_evidence":
                            manual_fencing_evidence,
                        "connection": self._connection,
                        "process_lock": self._process_lock,
                    }
                    if manual_fencing_evidence is not None
                    else {}
                ),
                request=request,
                fencing_execution=fencing_execution,
                fencing_observation=fencing_observation,
                promotion_execution=promotion_execution,
                promotion_observation=promotion_observation,
                write_execution=write_execution,
                write_observation=write_observation,
                context_reader=self._context_reader,
                evidence_provider=self._dns_evidence_provider,
            )

            self._validate_result(
                request=request,
                result=result,
                expected_type=CloudflareDNSSafetyResult,
                passed_status=CloudflareDNSSafetyStatus.PASSED,
                started_at=started_at,
            )

        elif request_type is ExternalServiceVerificationRequest:
            if (
                type(self._external_gate) is not ExternalServiceSafetyGate
                or not callable(self._external_evidence_provider)
            ):
                raise StageSafetyError(
                    "External safety dependencies are unavailable"
                )

            result = self._external_gate.assess(
                **(
                    {
                        "manual_fencing_evidence":
                            manual_fencing_evidence,
                        "connection": self._connection,
                        "process_lock": self._process_lock,
                    }
                    if manual_fencing_evidence is not None
                    else {}
                ),
                request=request,
                dns_execution=dns_execution,
                dns_observation=dns_observation,
                context_reader=self._context_reader,
                evidence_provider=self._external_evidence_provider,
            )

            self._validate_result(
                request=request,
                result=result,
                expected_type=ExternalServiceSafetyResult,
                passed_status=ExternalServiceSafetyStatus.PASSED,
                started_at=started_at,
            )

            if (
                result.probe_authorized is not False
                or result.finalization_authorized is not False
                or result.lock_release_allowed is not False
            ):
                raise StageSafetyError(
                    "Unexpected external execution authority"
                )

        else:
            raise StageSafetyError(
                "Unsupported recovery stage request"
            )

        latest_context = self._read_context(
            request.event_id
        )

        if latest_context != initial_context:
            raise StageSafetyError(
                "Recovery context changed during assessment"
            )

        current = datetime.now(timezone.utc)

        if current < started_at:
            raise StageSafetyError(
                "Clock moved backwards during assessment"
            )

        elapsed = time.monotonic() - started_monotonic

        if not (
            0 <= elapsed
            <= MAX_STAGE_SAFETY_AGE.total_seconds()
        ):
            raise StageSafetyError(
                "Stage safety assessment exceeded time limit"
            )

        self._assert_fresh(
            request.requested_at,
            current,
        )

        self._assert_fresh(
            started_at,
            current,
        )

        self._process_lock.assert_owned()

        return StageSafetyAssessment(
            request=request,
            checked_at=current,
            result=result,
        )

    def _validate_result(
        self,
        *,
        request: StageRequest,
        result,
        expected_type,
        passed_status,
        started_at: datetime,
    ) -> None:
        if type(result) is not expected_type:
            raise StageSafetyError(
                "Invalid stage safety result type"
            )

        if result.status is not passed_status:
            raise StageSafetyError(
                "Stage safety assessment did not pass"
            )

        if type(result.request) is not type(request):
            raise StageSafetyError(
                "Invalid assessed request type"
            )

        assessed_request = type(request).model_validate(
            result.request.model_dump()
        )

        if assessed_request != request:
            raise StageSafetyError(
                "Safety result request mismatch"
            )

        self._assert_fresh(
            result.checked_at,
            datetime.now(timezone.utc),
        )

        if (
            result.checked_at < started_at
            or result.checked_at < request.requested_at
        ):
            raise StageSafetyError(
                "Safety result predates current assessment"
            )

        if (
            type(result.reason) is not str
            or not 1 <= len(result.reason) <= 1024
            or result.reason.strip() != result.reason
            or any(
                ord(char) < 32 or ord(char) == 127
                for char in result.reason
            )
        ):
            raise StageSafetyError(
                "Invalid safety result reason"
            )
