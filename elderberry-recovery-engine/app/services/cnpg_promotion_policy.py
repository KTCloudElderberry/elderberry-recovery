"""Fail-closed CNPG promotion outcome policy.

This module classifies supplied operation history and
validated result metadata.

It does not reserve operations, persist execution history,
submit promotion requests, release recovery locks,
or grant execution authority.
"""

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from enum import Enum

from app.models.cnpg_promotion import (
    CNPGPromotionRequest,
    CNPGPromotionExecutionResult,
    CNPGPromotionExecutionStatus,
    CNPGPromotionVerificationResult,
    CNPGPromotionVerificationStatus,
)
from app.services.cnpg_promotion_safety import (
    CNPGPromotionSafetyConfig,
)
from app.services.cnpg_promotion_executor import (
    validate_cnpg_promotion_execution_result,
)
from app.services.cnpg_promotion_verifier import (
    CNPGPromotionVerifier,
)


MAX_POLICY_REQUEST_AGE = timedelta(seconds=30)


class CNPGPromotionAction(str, Enum):
    BLOCKED = "BLOCKED"
    AUTHORIZATION_REQUIRED = "AUTHORIZATION_REQUIRED"
    DUPLICATE = "DUPLICATE"
    VERIFY_REQUIRED = "VERIFY_REQUIRED"
    RECONCILE_REQUIRED = "RECONCILE_REQUIRED"
    HOLD = "HOLD"
    NEXT_STAGE_CANDIDATE = "NEXT_STAGE_CANDIDATE"


@dataclass(frozen=True)
class CNPGPromotionPolicyDecision:
    action: CNPGPromotionAction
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
    return CNPGPromotionPolicyDecision(
        action=action,
        reason=reason,
    )


def _target_identity(request):
    return (
        request.kubernetes_cluster_id,
        request.namespace,
        request.cluster_name,
        request.cluster_uid,
    )


class CNPGPromotionPolicy:
    """Classify promotion operations without side effects."""

    def __init__(
        self,
        *,
        config: CNPGPromotionSafetyConfig,
        expected_executor: str,
        expected_verifier: str,
    ):
        if not isinstance(
            config,
            CNPGPromotionSafetyConfig,
        ):
            raise ValueError(
                "Invalid CNPG promotion configuration"
            )

        self._config = config
        self._expected_executor = expected_executor

        self._verifier = CNPGPromotionVerifier(
            config=config,
            expected_executor=expected_executor,
            expected_verifier=expected_verifier,
        )

    def _validate_request(self, request):
        if not isinstance(
            request,
            CNPGPromotionRequest,
        ):
            raise ValueError(
                "Invalid CNPG promotion request"
            )

        request = CNPGPromotionRequest.model_validate(
            request.model_dump()
        )

        configured_target = (
            self._config.kubernetes_cluster_id,
            self._config.namespace,
            self._config.cluster_name,
            self._config.cluster_uid,
        )

        if _target_identity(request) != configured_target:
            raise ValueError(
                "CNPG promotion target mismatch"
            )

        return request

    def assess_submission(
        self,
        *,
        request: CNPGPromotionRequest,
        existing_requests: tuple[
            CNPGPromotionRequest, ...
        ] | None,
    ) -> CNPGPromotionPolicyDecision:
        """Inspect supplied history without reserving an operation.

        None means history is unavailable.

        An empty tuple is not proof of durable history
        completeness and never authorizes submission.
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
                    CNPGPromotionAction.BLOCKED,
                    "Promotion request is stale or future-dated",
                )

            if not isinstance(existing_requests, tuple):
                return _decision(
                    CNPGPromotionAction.BLOCKED,
                    "Promotion operation history is unavailable",
                )

            history = []

            for existing in existing_requests:
                if not isinstance(
                    existing,
                    CNPGPromotionRequest,
                ):
                    return _decision(
                        CNPGPromotionAction.BLOCKED,
                        "Invalid promotion operation history",
                    )

                existing = (
                    CNPGPromotionRequest.model_validate(
                        existing.model_dump()
                    )
                )

                if existing.requested_at > now:
                    return _decision(
                        CNPGPromotionAction.BLOCKED,
                        "Future-dated promotion history",
                    )

                history.append(existing)

            seen_operations = {}

            for existing in history:
                previous = seen_operations.get(
                    existing.operation_id
                )

                if (
                    previous is not None
                    and previous != existing
                ):
                    return _decision(
                        CNPGPromotionAction.BLOCKED,
                        "Conflicting promotion operation history",
                    )

                seen_operations[
                    existing.operation_id
                ] = existing

            duplicate = False

            for existing in history:
                if (
                    existing.operation_id
                    == request.operation_id
                ):
                    if existing != request:
                        return _decision(
                            CNPGPromotionAction.BLOCKED,
                            "Promotion operation identity conflict",
                        )

                    duplicate = True
                    continue

                if (
                    existing.event_id == request.event_id
                    or existing.incident_id
                    == request.incident_id
                    or existing.fencing_operation_id
                    == request.fencing_operation_id
                ):
                    return _decision(
                        CNPGPromotionAction.BLOCKED,
                        "Existing promotion operation conflicts",
                    )

                # Compare the logical resource identity as well
                # as UID. A recreated resource must not bypass
                # unresolved operation history.
                if (
                    _target_identity(existing)[:3]
                    == _target_identity(request)[:3]
                ):
                    return _decision(
                        CNPGPromotionAction.BLOCKED,
                        "Existing promotion target operation",
                    )

            if duplicate:
                return _decision(
                    CNPGPromotionAction.DUPLICATE,
                    "Identical promotion operation already exists",
                )

            return _decision(
                CNPGPromotionAction.AUTHORIZATION_REQUIRED,
                "No supplied history conflict; "
                "durable reservation and authorization required",
            )

        except Exception:
            return _decision(
                CNPGPromotionAction.BLOCKED,
                "Promotion submission policy validation failed",
            )

    def assess_outcome(
        self,
        *,
        request: CNPGPromotionRequest,
        execution: CNPGPromotionExecutionResult | None,
        observation: CNPGPromotionVerificationResult | None,
    ) -> CNPGPromotionPolicyDecision:
        """Classify an operation outcome without retrying it."""

        try:
            request = self._validate_request(request)

            execution = (
                validate_cnpg_promotion_execution_result(
                    request=request,
                    result=execution,
                    expected_executor=self._expected_executor,
                )
            )

            if (
                execution.status
                is CNPGPromotionExecutionStatus.UNKNOWN
            ):
                return _decision(
                    CNPGPromotionAction.RECONCILE_REQUIRED,
                    "Promotion submission outcome is unknown",
                )

            if (
                execution.status
                is CNPGPromotionExecutionStatus.FAILED
            ):
                if observation is not None:
                    return _decision(
                        CNPGPromotionAction.RECONCILE_REQUIRED,
                        "Failed submission has observation metadata",
                    )

                return _decision(
                    CNPGPromotionAction.HOLD,
                    "Promotion submission failed; retry blocked",
                )

            if (
                execution.status
                is not CNPGPromotionExecutionStatus.REQUESTED
            ):
                return _decision(
                    CNPGPromotionAction.RECONCILE_REQUIRED,
                    "Unexpected promotion execution status",
                )

            if observation is None:
                return _decision(
                    CNPGPromotionAction.VERIFY_REQUIRED,
                    "Independent promotion observation required",
                )

            verified = self._verifier.verify(
                request=request,
                execution=execution,
                observation=observation,
            )

            if (
                verified.status
                is CNPGPromotionVerificationStatus.VERIFIED
            ):
                return _decision(
                    CNPGPromotionAction.NEXT_STAGE_CANDIDATE,
                    "Promotion metadata verified; "
                    "next-stage authorization is still required",
                )

            if (
                verified.status
                is CNPGPromotionVerificationStatus.NOT_PROMOTED
            ):
                return _decision(
                    CNPGPromotionAction.VERIFY_REQUIRED,
                    "Promotion not observed; "
                    "additional observation required",
                )

            return _decision(
                CNPGPromotionAction.RECONCILE_REQUIRED,
                "Promotion verification outcome is unknown",
            )

        except Exception:
            return _decision(
                CNPGPromotionAction.BLOCKED,
                "Promotion outcome policy validation failed",
            )
