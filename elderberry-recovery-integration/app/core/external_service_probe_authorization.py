"""Internal external-service probe eligibility.

This module manages one live, non-resumable probe session.

Eligibility is not backend execution authority. The probe
executor remains blocked until a separately reviewed integration
enforces this contract at the actual execution boundary.

No infrastructure mutation, finalization, or lock release is
performed by this module.
"""

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from threading import Lock
from uuid import uuid4
import os

from app.models.recovery_execution_journal import (
    JournalEntry,
    JournalStatus,
)
from app.db.external_service_probe_journal_repository import (
    ExternalServiceProbeJournalRepository,
)
from app.models.external_service_probe_journal import (
    ExternalServiceProbeJournalEntry,
    calculate_probe_entry_sha256,
)
from app.models.external_service_verification import (
    ExternalServiceVerificationRequest,
    ExternalServiceProbeResult,
)
from app.services.recovery_stage_execution import (
    RecoveryStageExecutionService,
)
from app.services.recovery_stage_safety import (
    RecoveryStageSafetyService,
    StageSafetyAssessment,
)
from app.services.recovery_predecessor_evidence import (
    validate_predecessor_evidence,
)
from app.services.external_service_safety import (
    ExternalServiceSafetyResult,
    ExternalServiceSafetyStatus,
)


MAX_PROBES = 64
MAX_AGE = timedelta(seconds=30)


class ProbeAuthorizationError(RuntimeError):
    """Probe eligibility could not be established."""


def _now():
    return datetime.now(timezone.utc)


def _require(condition, reason):
    if not condition:
        raise ProbeAuthorizationError(reason)


@dataclass(frozen=True)
class ProbeEligibility:
    operation_id: str
    probe_id: str
    sequence: int
    issued_at: datetime
    safety_checked_at: datetime

    @property
    def execution_authorized(self):
        return False

    @property
    def finalization_authorized(self):
        return False

    @property
    def lock_release_allowed(self):
        return False


class _AggregateAuthorization:
    """Internal, single-session aggregate journal capability.

    This is a cooperative application boundary, not a security
    boundary against arbitrary Python or direct database access.

    No backend execution or recovery finalization is authorized.
    """

    def __init__(self, *, session, history):
        _require(
            type(session) is ExternalServiceProbeAuthorization,
            "Invalid aggregate authorization session",
        )

        session._assert_dispatch()

        _require(
            session._aggregate_authorization is None
            and session._pending is None
            and session._pending_safety is None
            and session._consumed_at is None,
            "Aggregate authorization is unavailable",
        )

        _require(
            type(history) is tuple
            and bool(history)
            and history == session._history,
            "Aggregate authorization history mismatch",
        )

        required = session._request.required_consecutive_successes

        _require(
            len(history) >= required
            and all(
                entry.probe.successful is True
                for entry in history[-required:]
            ),
            "Aggregate verification candidate not reached",
        )

        self._session = session
        self._history = history
        self._pid = os.getpid()
        self._phase = 0
        self._candidate = None
        self._revoked = False

    def _assert_bound(self):
        session = self._session

        _require(
            not self._revoked
            and not session._closed
            and os.getpid() == self._pid
            and session._aggregate_authorization is self,
            "Inactive aggregate authorization",
        )

        session._assert_live()

        _require(
            session._pending is None
            and session._pending_safety is None
            and session._consumed_at is None
            and session._history == self._history,
            "Aggregate session context changed",
        )

        _require(
            session._initial_safety is not None
            and timedelta(0)
                <= _now() - session._initial_safety.checked_at
                <= MAX_AGE,
            "Initial aggregate safety expired",
        )

        return session

    def _begin(
        self,
        *,
        journal_service,
        request,
        safety,
        probes,
        probe_repository,
        policy,
        verifier,
        expected_provider,
        expected_verifier,
    ):
        session = self._assert_bound()

        _require(
            self._phase == 0
            and self._candidate is None,
            "Aggregate authorization already used",
        )

        session._assert_dispatch()

        config = session._safety._external_gate._config

        _require(
            journal_service is session._service._journal
            and request is session._request
            and safety is session._initial_safety
            and probe_repository is session._repository
            and probes == tuple(
                entry.probe for entry in self._history
            )
            and policy._config is config
            and verifier._config is config
            and expected_provider == config.probe_provider
            and expected_verifier == config.service_verifier,
            "Aggregate authorization service context mismatch",
        )

        self._phase = 1

    def _prepare(
        self,
        *,
        journal_service,
        candidate,
        history,
        verification,
    ):
        from app.models.external_service_verification import (
            ExternalServiceVerificationResult,
            ExternalServiceVerificationStatus,
        )

        session = self._assert_bound()

        _require(
            journal_service is session._service._journal
            and self._phase in (1, 2)
            and self._candidate is None
            and history == self._history,
            "Aggregate candidate authorization mismatch",
        )

        expected_status = (
            JournalStatus.RESULT_RECORDED
            if self._phase == 1
            else JournalStatus.VERIFIED
        )

        _require(
            type(candidate) is JournalEntry
            and candidate.operation == session._operation
            and candidate.status is expected_status
            and candidate.revision == self._phase + 1,
            "Invalid aggregate journal candidate",
        )

        config = session._safety._external_gate._config

        _require(
            type(verification) is ExternalServiceVerificationResult
            and verification.status
                is ExternalServiceVerificationStatus.VERIFIED
            and verification.verified is True
            and verification.request == session._request
            and verification.verifier == config.service_verifier
            and verification.probes == tuple(
                entry.probe for entry in self._history
            )
            and timedelta(0)
                <= _now() - verification.checked_at
                <= MAX_AGE,
            "Aggregate verification evidence mismatch",
        )

        if expected_status is JournalStatus.VERIFIED:
            _require(
                candidate.verifier == verification.verifier
                and candidate.verified_at == verification.checked_at
                and candidate.verification_evidence_reference
                    == verification.evidence_reference,
                "Verified candidate evidence mismatch",
            )

        self._candidate = candidate

    def _consume(
        self,
        *,
        journal_repository,
        request,
        probe_repository,
        history,
        candidate,
    ):
        session = self._assert_bound()

        _require(
            journal_repository
                is session._service._journal._repository
            and journal_repository._connection.in_transaction
            and request is session._request
            and probe_repository is session._repository
            and history == self._history
            and self._phase in (1, 2)
            and self._candidate is not None
            and candidate == self._candidate
            and candidate.revision == self._phase + 1,
            "Aggregate write authorization mismatch",
        )

        self._candidate = None
        self._phase += 1

    def _assert_complete(self):
        self._assert_bound()

        _require(
            self._phase == 3
            and self._candidate is None,
            "Aggregate authorization was not fully consumed",
        )

    def _revoke(self):
        self._revoked = True
        self._candidate = None

    @property
    def execution_authorized(self):
        return False

    @property
    def finalization_authorized(self):
        return False

    @property
    def lock_release_allowed(self):
        return False


class ExternalServiceProbeAuthorization:
    """Single-process, single-operation eligibility session.

    The caller must use a dedicated SQLite connection and retain
    exclusive process ownership for the entire recovery attempt.

    A session cannot attach to an existing dispatch. Any failure
    during session use permanently closes this session.
    """

    def __init__(
        self,
        *,
        execution_service,
        safety_service,
        probe_repository,
        request,
        evidence,
    ):
        _require(
            type(execution_service)
            is RecoveryStageExecutionService,
            "Invalid execution service",
        )
        _require(
            type(safety_service)
            is RecoveryStageSafetyService,
            "Invalid safety service",
        )
        _require(
            type(probe_repository)
            is ExternalServiceProbeJournalRepository,
            "Invalid probe repository",
        )
        _require(
            type(request)
            is ExternalServiceVerificationRequest,
            "Invalid external service request",
        )
        _require(
            type(evidence) is tuple,
            "Immutable predecessor evidence required",
        )

        service = execution_service
        repository = probe_repository

        _require(
            service._connection is repository._connection
            and service._connection is safety_service._connection
            and service._process_lock is repository._process_lock
            and service._process_lock is safety_service._process_lock
            and service._attempt_id == repository._attempt_id
            and service._lock_acquired_at
                == repository._lock_acquired_at
            and service._lock_acquired_at
                == safety_service._lock_acquired_at,
            "Recovery execution context mismatch",
        )

        gate = safety_service._external_gate

        _require(
            gate is not None
            and repository._expected_provider
                == gate._config.probe_provider,
            "External safety or provider configuration mismatch",
        )

        service._process_lock.assert_owned()

        self._service = service
        self._safety = safety_service
        self._repository = repository
        self._request = request
        self._evidence = evidence
        self._operation = service._operation(request)

        self._pid = os.getpid()
        self._mutex = Lock()
        self._closed = False
        self._dispatch = None
        self._initial_safety = None
        self._pending = None
        self._pending_safety = None
        self._consumed_at = None
        self._history = ()
        self._aggregate_authorization = None


    def _assert_live(self):
        _require(
            not self._closed,
            "Probe session is closed",
        )
        _require(
            os.getpid() == self._pid,
            "Probe session process changed",
        )

        self._service._process_lock.assert_owned()

        _require(
            self._service._operation(self._request)
                == self._operation,
            "External request changed",
        )

        self._service._assert_fresh(self._operation)

        current = _now()

        deadline = (
            self._request.requested_at
            + timedelta(
                seconds=self._request.verification_window_seconds
            )
        )

        _require(
            self._request.requested_at <= current <= deadline,
            "External verification window expired",
        )

    def _assert_safety(self, assessment, started_at):
        _require(
            type(assessment) is StageSafetyAssessment,
            "Invalid common safety assessment",
        )
        _require(
            assessment.request == self._request
            and assessment.execution_authorized is False,
            "Safety assessment context mismatch",
        )

        result = assessment.result
        current = _now()

        _require(
            type(result) is ExternalServiceSafetyResult
            and result.status is ExternalServiceSafetyStatus.PASSED
            and result.request == self._request,
            "External safety conditions not satisfied",
        )

        _require(
            started_at
                <= result.checked_at
                <= assessment.checked_at
                <= current,
            "Invalid safety chronology",
        )

        _require(
            timedelta(0) <= current - started_at <= MAX_AGE
            and timedelta(0)
                <= current - result.checked_at <= MAX_AGE,
            "External safety assessment expired",
        )

        self._assert_live()

    def _assert_dispatch(self):
        self._assert_live()

        _require(
            self._dispatch is not None,
            "Probe session has not started",
        )

        self._service.assert_dispatch_context(
            request=self._request,
            dispatch=self._dispatch,
        )

        persisted = self._repository.get_history(
            request=self._request,
        )

        _require(
            persisted == self._history,
            "Persisted probe history changed",
        )

        self._assert_live()

        _require(
            self._initial_safety is not None
            and timedelta(0)
                <= _now() - self._initial_safety.checked_at
                <= MAX_AGE,
            "Initial aggregate safety expired",
        )

    def start(self):
        """Create a new dispatch after actual intent safety checks.

        Never resumes an existing dispatch.
        """
        with self._mutex:
            try:
                self._assert_live()

                _require(
                    self._dispatch is None,
                    "Probe session already started",
                )

                started_at = _now()

                assessment = (
                    self._service.assess_intent_safety(
                        request=self._request,
                        safety_service=self._safety,
                        evidence=self._evidence,
                    )
                )

                self._assert_safety(
                    assessment,
                    started_at,
                )

                self._initial_safety = assessment.result

                service = self._service

                history = service._history(
                    self._operation,
                    include_current=True,
                )

                _require(
                    len(history) == 5,
                    "Invalid external stage sequence",
                )

                intent = history[-1]

                _require(
                    type(intent) is JournalEntry
                    and intent.operation == self._operation
                    and intent.status is JournalStatus.INTENT_RECORDED
                    and intent.revision == 0,
                    "Fresh external intent required",
                )

                _require(
                    history[0].status in (
                        JournalStatus.VERIFIED,
                        JournalStatus.MANUAL_ATTESTED,
                    )
                    and all(
                        item.status is JournalStatus.VERIFIED
                        for item in history[1:-1]
                    ),
                    "External predecessor verification incomplete",
                )

                _require(
                    tuple(
                        item.operation.operation_id
                        for item in history[:-1]
                    ) == self._operation.predecessor_operation_ids,
                    "External predecessor identity mismatch",
                )

                service._assert_active(
                    self._operation,
                    history,
                )

                _require(
                    self._operation.requested_at
                        <= intent.recorded_at
                        <= _now(),
                    "Invalid external intent chronology",
                )

                _require(
                    timedelta(0)
                        <= _now() - intent.recorded_at
                        <= MAX_AGE,
                    "External intent expired",
                )

                self._assert_safety(
                    assessment,
                    started_at,
                )

                _require(
                    self._repository._connection
                        is service._connection
                    and self._safety._connection
                        is service._connection
                    and self._repository._process_lock
                        is service._process_lock
                    and self._safety._process_lock
                        is service._process_lock
                    and self._repository._attempt_id
                        == service._attempt_id
                    and self._repository._lock_acquired_at
                        == service._lock_acquired_at
                    and self._safety._lock_acquired_at
                        == service._lock_acquired_at,
                    "External dispatch context changed",
                )

                service._process_lock.assert_owned()

                # Persist metadata only. Individual probes still
                # require separate single-use eligibility.
                dispatch = service._journal.record_dispatching(
                    request=self._request,
                    attempt_id=service._attempt_id,
                    lock_acquired_at=service._lock_acquired_at,
                )

                _require(
                    type(dispatch) is JournalEntry
                    and dispatch.operation == self._operation
                    and dispatch.status is JournalStatus.DISPATCHING
                    and dispatch.revision == 1
                    and intent.recorded_at <= dispatch.recorded_at,
                    "Unexpected external dispatch marker",
                )

                self._dispatch = dispatch

                confirmed = service._history(
                    self._operation,
                    include_current=True,
                )

                _require(
                    confirmed == (*history[:-1], dispatch),
                    "External dispatch history changed",
                )

                self._assert_safety(
                    assessment,
                    started_at,
                )

                self._assert_dispatch()

                return self._dispatch

            except BaseException:
                self._closed = True
                raise

    def _refresh_safety(self):
        self._assert_dispatch()

        service = self._service

        history = service._history(
            self._operation,
            include_current=True,
        )

        _require(
            len(history) == 5
            and history[-1] == self._dispatch,
            "Invalid external predecessor history",
        )

        service._assert_active(
            self._operation,
            history,
        )

        validated = validate_predecessor_evidence(
            request=self._request,
            attempt_id=service._attempt_id,
            lock_acquired_at=service._lock_acquired_at,
            predecessors=history[:-1],
            evidence=self._evidence,
        )


        from app.db.recovery_stage_evidence_repository import (
            RecoveryStageEvidenceRepository,
        )

        durable_repository = RecoveryStageEvidenceRepository(
            connection=service._connection,
            process_lock=service._process_lock,
        )

        validated = durable_repository.assert_durable_predecessors(
            predecessors=history[:-1],
            evidence=validated,
        )


        _require(
            len(validated) == 4,
            "Four predecessor evidence records required",
        )

        values = {}

        for prefix, item in zip(
            ("fencing", "promotion", "write", "dns"),
            validated,
        ):
            values[prefix + "_execution"] = item.execution
            values[prefix + "_observation"] = item.observation

        started_at = _now()

        assessment = self._safety.assess(
            request=self._request,
            **values,
        )

        self._assert_safety(
            assessment,
            started_at,
        )

        confirmed = service._history(
            self._operation,
            include_current=True,
        )

        _require(
            confirmed == history,
            "Recovery history changed during safety check",
        )

        service._assert_active(
            self._operation,
            confirmed,
        )


        durable_repository.assert_durable_predecessors(
            predecessors=confirmed[:-1],
            evidence=validated,
        )


        self._assert_dispatch()

        return assessment.result

    def issue(self):
        """Issue one eligibility marker after fresh safety checks."""
        with self._mutex:
            try:
                self._assert_dispatch()

                _require(
                    self._pending is None,
                    "Previous probe remains outstanding",
                )

                _require(
                    len(self._history) < MAX_PROBES,
                    "Maximum probe count reached",
                )

                if self._history:
                    previous = self._history[-1]

                    earliest = max(
                        previous.recorded_at,
                        previous.probe.checked_at
                        + timedelta(
                            seconds=(
                                self._request
                                .minimum_probe_interval_seconds
                            )
                        ),
                    )

                    _require(
                        _now() >= earliest,
                        "Minimum probe interval not reached",
                    )

                consecutive = 0

                for entry in reversed(self._history):
                    if not entry.probe.successful:
                        break
                    consecutive += 1

                _require(
                    consecutive
                    < self._request.required_consecutive_successes,
                    "Aggregate verification candidate reached",
                )

                safety = self._refresh_safety()

                issued_at = _now()

                _require(
                    timedelta(0)
                    <= issued_at - safety.checked_at <= MAX_AGE,
                    "Probe safety expired before eligibility",
                )

                self._pending_safety = safety

                self._pending = ProbeEligibility(
                    operation_id=self._request.operation_id,
                    probe_id=uuid4().hex,
                    sequence=len(self._history) + 1,
                    issued_at=issued_at,
                    safety_checked_at=safety.checked_at,
                )

                return self._pending

            except BaseException:
                self._closed = True
                raise

    def consume(self, *, eligibility):
        """Consume a marker once, without invoking a backend."""
        with self._mutex:
            try:
                self._assert_dispatch()

                _require(
                    type(eligibility) is ProbeEligibility
                    and eligibility is self._pending,
                    "Unknown probe eligibility",
                )

                _require(
                    self._consumed_at is None,
                    "Probe eligibility already consumed",
                )

                current = _now()

                _require(
                    timedelta(0)
                    <= current - eligibility.issued_at <= MAX_AGE
                    and timedelta(0)
                    <= current - eligibility.safety_checked_at
                    <= MAX_AGE,
                    "Probe eligibility expired",
                )

                self._consumed_at = current

                return self._pending_safety

            except BaseException:
                self._closed = True
                raise

    def record_result(self, *, eligibility, result):
        """Persist the consumed probe before another can be issued."""
        with self._mutex:
            try:
                self._assert_dispatch()

                _require(
                    type(eligibility) is ProbeEligibility
                    and eligibility is self._pending
                    and self._consumed_at is not None,
                    "Consumed probe eligibility required",
                )

                _require(
                    type(result) is ExternalServiceProbeResult
                    and result.request == self._request
                    and result.probe_id == eligibility.probe_id,
                    "Probe result context mismatch",
                )

                _require(
                    self._consumed_at
                    <= result.started_at
                    <= result.checked_at
                    <= _now(),
                    "Probe result chronology mismatch",
                )

                previous_hash = (
                    calculate_probe_entry_sha256(
                        self._history[-1]
                    )
                    if self._history else None
                )

                entry = ExternalServiceProbeJournalEntry(
                    operation=self._operation,
                    sequence=eligibility.sequence,
                    dispatch_recorded_at=self._dispatch.recorded_at,
                    safety_checked_at=(
                        eligibility.safety_checked_at
                    ),
                    recorded_at=_now(),
                    probe=result,
                    previous_entry_sha256=previous_hash,
                )

                stored = self._repository.append_entry(
                    entry,
                    expected_sequence=eligibility.sequence,
                )

                _require(
                    stored == entry,
                    "Persisted probe result mismatch",
                )

                expected_history = self._history + (entry,)

                _require(
                    self._repository.get_history(
                        request=self._request
                    ) == expected_history,
                    "Probe history readback mismatch",
                )

                self._history = expected_history

                self._pending = None
                self._pending_safety = None
                self._consumed_at = None

                self._assert_dispatch()

                # Conservative initial policy: a non-successful
                # observation stops further probe eligibility.
                # HOLD/reconciliation is handled by orchestration.
                if not entry.probe.successful:
                    self._closed = True

                return entry

            except BaseException:
                self._closed = True
                raise

    def record_aggregate_verification(
        self,
        *,
        evidence_reference,
    ):
        """Record aggregate verification from this live session.

        This operation is terminal for the session, including
        failures. It grants no finalization or lock release authority.
        """
        with self._mutex:
            try:
                self._assert_dispatch()

                _require(
                    self._pending is None
                    and self._pending_safety is None
                    and self._consumed_at is None,
                    "Previous probe remains outstanding",
                )

                _require(
                    1 <= len(self._history) <= MAX_PROBES,
                    "Persisted probe observations required",
                )

                consecutive = 0

                for entry in reversed(self._history):
                    if not entry.probe.successful:
                        break
                    consecutive += 1

                _require(
                    consecutive
                    >= self._request.required_consecutive_successes,
                    "Aggregate verification candidate not reached",
                )

                _require(
                    type(self._initial_safety)
                    is ExternalServiceSafetyResult
                    and self._initial_safety.status
                    is ExternalServiceSafetyStatus.PASSED
                    and self._initial_safety.request
                    == self._request,
                    "Initial aggregate safety mismatch",
                )

                service = self._service
                repository = self._repository
                gate = self._safety._external_gate

                _require(
                    service._connection is repository._connection
                    and service._connection
                        is self._safety._connection
                    and service._process_lock
                        is repository._process_lock
                    and service._process_lock
                        is self._safety._process_lock
                    and service._attempt_id
                        == repository._attempt_id
                    and service._lock_acquired_at
                        == repository._lock_acquired_at
                    and service._lock_acquired_at
                        == self._safety._lock_acquired_at,
                    "Aggregate execution context changed",
                )

                _require(
                    gate is not None,
                    "External safety configuration required",
                )

                config = gate._config

                _require(
                    repository._expected_provider
                        == config.probe_provider
                    and config.probe_provider
                        != config.service_verifier,
                    "Aggregate provider configuration mismatch",
                )

                persisted = repository.get_aggregate_history(
                    request=self._request,
                    expected_status=JournalStatus.DISPATCHING,
                )

                _require(
                    persisted == self._history,
                    "Persisted aggregate history changed",
                )

                from app.services.external_service_policy import (
                    ExternalServicePolicy,
                )
                from app.services.external_service_verifier import (
                    ExternalServiceVerifier,
                )

                policy = ExternalServicePolicy(
                    config=config,
                )

                verifier = ExternalServiceVerifier(
                    config=config,
                )

                self._assert_dispatch()

                authorization = _AggregateAuthorization(
                    session=self,
                    history=persisted,
                )
                self._aggregate_authorization = authorization

                result = (
                    service._journal
                    .record_external_service_verification(
                        request=self._request,
                        attempt_id=service._attempt_id,
                        lock_acquired_at=service._lock_acquired_at,
                        safety=self._initial_safety,
                        probes=tuple(
                            entry.probe
                            for entry in persisted
                        ),
                        probe_repository=repository,
                        aggregate_authorization=authorization,
                        policy=policy,
                        verifier=verifier,
                        expected_provider=config.probe_provider,
                        expected_verifier=config.service_verifier,
                        evidence_reference=evidence_reference,
                    )
                )

                _require(
                    type(result) is JournalEntry
                    and result.operation == self._operation
                    and result.status is JournalStatus.VERIFIED
                    and result.revision == 3
                    and result.verifier == config.service_verifier
                    and result.verification_evidence_reference
                        == evidence_reference,
                    "Unexpected aggregate verification marker",
                )

                confirmed = service._history(
                    self._operation,
                    include_current=True,
                )

                _require(
                    len(confirmed) == 5
                    and confirmed[-1] == result
                    and confirmed[0].status in (
                        JournalStatus.VERIFIED,
                        JournalStatus.MANUAL_ATTESTED,
                    )
                    and all(
                        item.status is JournalStatus.VERIFIED
                        for item in confirmed[1:]
                    ),
                    "Aggregate verification readback mismatch",
                )

                service._assert_active(
                    self._operation,
                    confirmed,
                )

                self._assert_live()

                authorization._assert_complete()
                return result

            finally:
                authorization = self._aggregate_authorization
                if authorization is not None:
                    authorization._revoke()
                self._aggregate_authorization = None
                self._closed = True

    def close(self):
        """Close this session without changing recovery state."""
        with self._mutex:
            self._closed = True

    @property
    def execution_authorized(self):
        return False

    @property
    def finalization_authorized(self):
        return False

    @property
    def lock_release_allowed(self):
        return False
