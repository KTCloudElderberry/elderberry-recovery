"""Independent PostgreSQL write observation validation.

This module validates supplied observation metadata.

It does not establish database connections, execute SQL,
authenticate evidence sources, authorize DNS changes,
or release recovery execution locks.
"""

from datetime import datetime, timedelta, timezone
from typing import Protocol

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


MAX_WRITE_VERIFICATION_AGE = timedelta(seconds=30)

INTERNAL_VERIFIER_ID = (
    "internal:postgres-write-verification"
)

INTERNAL_EXECUTOR_ID = (
    "internal:postgres-write-validation"
)


class PostgresWriteVerificationBackend(Protocol):
    """Contract for a future independent read-only observer.

    Implementations must independently confirm the exact
    database target, PostgreSQL primary instance, operation
    identity, probe token and persisted verification record.

    The observer must use a separate database connection
    after the write transaction has committed.

    No implementation is invoked by this module.
    """

    def observe(
        self,
        request: PostgresWriteRequest,
    ) -> PostgresWriteVerificationResult:
        ...


def _valid_identifier(value, limit=128):
    return (
        type(value) is str
        and bool(value)
        and value == value.strip()
        and len(value) <= limit
    )


def _is_fresh(timestamp, current):
    if (
        not isinstance(timestamp, datetime)
        or timestamp.tzinfo is None
        or timestamp.utcoffset() is None
    ):
        return False

    return (
        timedelta(0)
        <= current - timestamp
        <= MAX_WRITE_VERIFICATION_AGE
    )


class PostgresWriteVerifier:
    """Validate independent write observation metadata."""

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

        for identity in (
            expected_executor,
            expected_verifier,
        ):
            if not _valid_identifier(identity):
                raise ValueError(
                    "Invalid PostgreSQL observer identity"
                )

            if identity in (
                INTERNAL_EXECUTOR_ID,
                INTERNAL_VERIFIER_ID,
            ):
                raise ValueError(
                    "Reserved PostgreSQL observer identity"
                )

        if expected_executor == expected_verifier:
            raise ValueError(
                "Write executor and verifier must differ"
            )

        if (
            expected_executor
            == config.observation_provider
        ):
            raise ValueError(
                "Write executor and safety provider must differ"
            )

        self._config = config
        self._expected_executor = expected_executor
        self._expected_verifier = expected_verifier

    @staticmethod
    def _unknown(
        request: PostgresWriteRequest,
        reason: str,
    ) -> PostgresWriteVerificationResult:
        return PostgresWriteVerificationResult(
            request=request,
            status=PostgresWriteVerificationStatus.UNKNOWN,
            verifier=INTERNAL_VERIFIER_ID,
            checked_at=max(
                datetime.now(timezone.utc),
                request.requested_at,
            ),
            reason=reason,
        )

    def verify(
        self,
        *,
        request: PostgresWriteRequest,
        execution: PostgresWriteExecutionResult | None,
        observation: PostgresWriteVerificationResult | None,
    ) -> PostgresWriteVerificationResult:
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

        started_at = datetime.now(timezone.utc)

        if request.requested_at > started_at:
            raise ValueError(
                "Write request timestamp is in the future"
            )

        def unknown(reason):
            return self._unknown(
                request,
                reason,
            )

        try:
            if not _is_fresh(
                request.requested_at,
                started_at,
            ):
                return unknown(
                    "Write request is stale"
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

            requested_target = (
                request.kubernetes_cluster_id,
                request.namespace,
                request.cluster_name,
                request.cluster_uid,
                request.database_target_id,
                request.database_name,
                request.probe_schema,
                request.probe_table,
            )

            if requested_target != configured_target:
                return unknown(
                    "PostgreSQL verification target mismatch"
                )

            execution = (
                validate_postgres_write_execution_result(
                    request=request,
                    result=execution,
                    expected_executor=self._expected_executor,
                )
            )

            if (
                execution.status
                is not PostgresWriteExecutionStatus.COMMITTED
            ):
                return unknown(
                    "PostgreSQL commit is not confirmed"
                )

            if not isinstance(
                observation,
                PostgresWriteVerificationResult,
            ):
                return unknown(
                    "Independent write observation is unavailable"
                )

            if not isinstance(
                observation.status,
                PostgresWriteVerificationStatus,
            ):
                return unknown(
                    "Invalid write observation status"
                )

            raw_flags = (
                observation.primary_role_confirmed,
                observation.independent_connection_confirmed,
                observation.persisted_record_confirmed,
            )

            if any(
                type(value) is not bool
                for value in raw_flags
            ):
                return unknown(
                    "Invalid write observation confirmation types"
                )

            observation = (
                PostgresWriteVerificationResult.model_validate(
                    observation.model_dump()
                )
            )

            if observation.request != request:
                return unknown(
                    "Write observation request mismatch"
                )

            if (
                observation.verifier
                != self._expected_verifier
            ):
                return unknown(
                    "Write verifier identity mismatch"
                )

            if observation.verifier == execution.executor:
                return unknown(
                    "Write observation is not independent"
                )

            if (
                observation.observed_database_target_id
                != request.database_target_id
            ):
                return unknown(
                    "Observed database target is unavailable or mismatched"
                )

            if (
                observation.observed_primary_instance
                != request.primary_instance
            ):
                return unknown(
                    "Observed PostgreSQL primary is unavailable or mismatched"
                )

            current = datetime.now(timezone.utc)

            if current < started_at:
                return unknown(
                    "Clock moved backwards during write verification"
                )

            if (
                observation.checked_at
                < execution.completed_at
            ):
                return unknown(
                    "Write observation predates commit result"
                )

            for timestamp in (
                request.requested_at,
                execution.completed_at,
                observation.checked_at,
            ):
                if not _is_fresh(
                    timestamp,
                    current,
                ):
                    return unknown(
                        "Write evidence is stale or future-dated"
                    )

            if not observation.evidence_reference:
                return unknown(
                    "Independent write evidence is unavailable"
                )

            if (
                observation.evidence_reference
                == execution.evidence_reference
            ):
                return unknown(
                    "Independent evidence reference is required"
                )

            if (
                observation.independent_connection_confirmed
                is not True
            ):
                return unknown(
                    "Independent database connection is not confirmed"
                )

            if (
                observation.status
                is PostgresWriteVerificationStatus.NOT_VERIFIED
            ):
                return observation

            if (
                observation.status
                is not PostgresWriteVerificationStatus.VERIFIED
            ):
                return unknown(
                    "Persisted write verification is unknown"
                )

            if not all(
                value is True
                for value in raw_flags
            ):
                return unknown(
                    "Required write confirmations are missing"
                )

            if (
                observation.observed_operation_id
                != request.operation_id
            ):
                return unknown(
                    "Observed write operation identity mismatch"
                )

            if (
                observation.observed_probe_token
                != request.probe_token
            ):
                return unknown(
                    "Observed write probe token mismatch"
                )

            # Metadata validation only.
            # A VERIFIED result does not authenticate evidence,
            # grant mutation authority, authorize DNS changes,
            # or release the recovery execution lock.

            return observation

        except Exception:
            return unknown(
                "PostgreSQL write observation validation failed"
            )
