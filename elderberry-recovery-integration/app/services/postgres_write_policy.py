"""Fail-closed PostgreSQL write outcome policy.

This module classifies supplied operation history and
validated write result metadata.

It does not establish database connections, execute SQL,
reserve operations, persist history, retry writes,
authorize DNS changes, or release recovery locks.
"""

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from enum import Enum

from app.models.postgres_write_verification import (
    PostgresWriteRequest,
    PostgresWriteExecutionResult,
    PostgresWriteExecutionStatus,
    PostgresWriteVerificationResult,
    PostgresWriteVerificationStatus,
)
from app.services.postgres_write_safety import (
    PostgresWriteSafetyConfig,
)
from app.services.postgres_write_executor import (
    validate_postgres_write_execution_result,
)
from app.services.postgres_write_verifier import (
    PostgresWriteVerifier,
)


MAX_POLICY_REQUEST_AGE = timedelta(seconds=30)


class PostgresWriteAction(str, Enum):
    BLOCKED = "BLOCKED"
    AUTHORIZATION_REQUIRED = "AUTHORIZATION_REQUIRED"
    DUPLICATE = "DUPLICATE"
    VERIFY_REQUIRED = "VERIFY_REQUIRED"
    RECONCILE_REQUIRED = "RECONCILE_REQUIRED"
    HOLD = "HOLD"
    NEXT_STAGE_CANDIDATE = "NEXT_STAGE_CANDIDATE"


@dataclass(frozen=True)
class PostgresWritePolicyDecision:
    action: PostgresWriteAction
    reason: str

    @property
    def submission_allowed(self) -> bool:
        return False

    @property
    def retry_allowed(self) -> bool:
        return False

    @property
    def next_stage_authorized(self) -> bool:
        return False

    @property
    def lock_release_allowed(self) -> bool:
        return False


def _decision(action, reason):
    return PostgresWritePolicyDecision(
        action=action,
        reason=reason,
    )


def _target_identity(request):
    return (
        request.kubernetes_cluster_id,
        request.namespace,
        request.cluster_name,
        request.cluster_uid,
        request.database_target_id,
        request.database_name,
        request.probe_schema,
        request.probe_table,
    )


def _logical_target_identity(request):
    return (
        request.kubernetes_cluster_id,
        request.namespace,
        request.cluster_name,
        request.database_name,
        request.probe_schema,
        request.probe_table,
    )


def _operation_identities(request):
    return {
        request.operation_id,
        request.promotion_operation_id,
        request.fencing_operation_id,
    }


class PostgresWritePolicy:
    """Classify write operations without side effects."""

    def __init__(
        self,
        *,
        config: PostgresWriteSafetyConfig,
        expected_executor: str,
        expected_verifier: str,
    ):
        if not isinstance(
            config,
            PostgresWriteSafetyConfig,
        ):
            raise ValueError(
                "Invalid PostgreSQL write configuration"
            )

        self._config = config
        self._expected_executor = expected_executor

        self._verifier = PostgresWriteVerifier(
            config=config,
            expected_executor=expected_executor,
            expected_verifier=expected_verifier,
        )

    def _validate_request(self, request):
        if not isinstance(
            request,
            PostgresWriteRequest,
        ):
            raise ValueError(
                "Invalid PostgreSQL write request"
            )

        request = PostgresWriteRequest.model_validate(
            request.model_dump()
        )

        config = self._config
        promotion_config = config.promotion_config

        configured_target = (
            promotion_config.kubernetes_cluster_id,
            promotion_config.namespace,
            promotion_config.cluster_name,
            promotion_config.cluster_uid,
            config.database_target_id,
            config.database_name,
            config.probe_schema,
            config.probe_table,
        )

        if _target_identity(request) != configured_target:
            raise ValueError(
                "PostgreSQL write target mismatch"
            )

        return request

    def assess_submission(
        self,
        *,
        request: PostgresWriteRequest,
        existing_requests: tuple[
            PostgresWriteRequest, ...
        ] | None,
    ) -> PostgresWritePolicyDecision:
        """Inspect supplied history without reserving writes.

        None means operation history is unavailable.

        An empty tuple does not prove durable history
        completeness and never authorizes submission.

        Until durable operation lifecycle tracking exists,
        supplied history for the same target is treated
        conservatively as potentially unresolved.
        """

        try:
            request = self._validate_request(request)

            now = datetime.now(timezone.utc)

            if not (
                timedelta(0)
                <= now - request.requested_at
                <= MAX_POLICY_REQUEST_AGE
            ):
                return _decision(
                    PostgresWriteAction.BLOCKED,
                    "Write request is stale or future-dated",
                )

            if not isinstance(existing_requests, tuple):
                return _decision(
                    PostgresWriteAction.BLOCKED,
                    "Write operation history is unavailable",
                )

            history = []

            for existing in existing_requests:
                if not isinstance(
                    existing,
                    PostgresWriteRequest,
                ):
                    return _decision(
                        PostgresWriteAction.BLOCKED,
                        "Invalid write operation history",
                    )

                existing = (
                    PostgresWriteRequest.model_validate(
                        existing.model_dump()
                    )
                )

                if existing.requested_at > now:
                    return _decision(
                        PostgresWriteAction.BLOCKED,
                        "Future-dated write operation history",
                    )

                history.append(existing)

            seen_operations = {}
            seen_tokens = {}

            for existing in history:
                previous = seen_operations.get(
                    existing.operation_id
                )

                if (
                    previous is not None
                    and previous != existing
                ):
                    return _decision(
                        PostgresWriteAction.BLOCKED,
                        "Conflicting write operation history",
                    )

                token_owner = seen_tokens.get(
                    existing.probe_token
                )

                if (
                    token_owner is not None
                    and token_owner != existing
                ):
                    return _decision(
                        PostgresWriteAction.BLOCKED,
                        "Conflicting write probe token history",
                    )

                seen_operations[
                    existing.operation_id
                ] = existing

                seen_tokens[
                    existing.probe_token
                ] = existing

            duplicate = False

            for existing in history:
                if (
                    existing.operation_id
                    == request.operation_id
                ):
                    if existing != request:
                        return _decision(
                            PostgresWriteAction.BLOCKED,
                            "Write operation identity conflict",
                        )

                    duplicate = True
                    continue

                if (
                    existing.probe_token
                    == request.probe_token
                ):
                    return _decision(
                        PostgresWriteAction.BLOCKED,
                        "Write probe token reuse is blocked",
                    )

                if (
                    existing.event_id == request.event_id
                    or existing.incident_id
                    == request.incident_id
                ):
                    return _decision(
                        PostgresWriteAction.BLOCKED,
                        "Existing incident write operation",
                    )

                if (
                    _operation_identities(existing)
                    & _operation_identities(request)
                ):
                    return _decision(
                        PostgresWriteAction.BLOCKED,
                        "Related recovery operation identity conflict",
                    )

                if (
                    existing.database_target_id
                    == request.database_target_id
                    or _logical_target_identity(existing)
                    == _logical_target_identity(request)
                ):
                    return _decision(
                        PostgresWriteAction.BLOCKED,
                        "Existing database target operation",
                    )

            if duplicate:
                return _decision(
                    PostgresWriteAction.DUPLICATE,
                    "Identical write operation already exists",
                )

            return _decision(
                PostgresWriteAction.AUTHORIZATION_REQUIRED,
                "No supplied history conflict; "
                "durable reservation and authorization required",
            )

        except Exception:
            return _decision(
                PostgresWriteAction.BLOCKED,
                "Write submission policy validation failed",
            )

    def assess_outcome(
        self,
        *,
        request: PostgresWriteRequest,
        execution: PostgresWriteExecutionResult | None,
        observation: PostgresWriteVerificationResult | None,
    ) -> PostgresWritePolicyDecision:
        """Classify write outcomes without retrying SQL."""

        try:
            request = self._validate_request(request)

            execution = (
                validate_postgres_write_execution_result(
                    request=request,
                    result=execution,
                    expected_executor=self._expected_executor,
                )
            )

            if (
                execution.status
                is PostgresWriteExecutionStatus.UNKNOWN
            ):
                return _decision(
                    PostgresWriteAction.RECONCILE_REQUIRED,
                    "Write commit outcome is unknown; "
                    "existing operation must be reconciled",
                )

            if (
                execution.status
                is PostgresWriteExecutionStatus.FAILED
            ):
                if observation is not None:
                    return _decision(
                        PostgresWriteAction.RECONCILE_REQUIRED,
                        "Failed write has observation metadata",
                    )

                return _decision(
                    PostgresWriteAction.HOLD,
                    "Write execution failed; retry blocked",
                )

            if (
                execution.status
                is not PostgresWriteExecutionStatus.COMMITTED
            ):
                return _decision(
                    PostgresWriteAction.RECONCILE_REQUIRED,
                    "Unexpected write execution status",
                )

            if observation is None:
                return _decision(
                    PostgresWriteAction.VERIFY_REQUIRED,
                    "Independent persisted record observation required",
                )

            verified = self._verifier.verify(
                request=request,
                execution=execution,
                observation=observation,
            )

            if (
                verified.status
                is PostgresWriteVerificationStatus.VERIFIED
            ):
                return _decision(
                    PostgresWriteAction.NEXT_STAGE_CANDIDATE,
                    "Persisted write metadata verified; "
                    "DNS transition authorization is still required",
                )

            if (
                verified.status
                is PostgresWriteVerificationStatus.NOT_VERIFIED
            ):
                return _decision(
                    PostgresWriteAction.RECONCILE_REQUIRED,
                    "Committed write could not be independently verified",
                )

            return _decision(
                PostgresWriteAction.RECONCILE_REQUIRED,
                "Independent write verification outcome is unknown",
            )

        except Exception:
            return _decision(
                PostgresWriteAction.BLOCKED,
                "Write outcome policy validation failed",
            )
