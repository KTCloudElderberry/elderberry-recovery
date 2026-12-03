"""Fail-closed PostgreSQL write execution interface.

This module validates execution metadata and configured targets.
It does not connect to PostgreSQL, execute SQL, grant mutation
authority, change DNS, or release recovery locks.
"""

from datetime import datetime, timedelta, timezone
from typing import Protocol

from app.models.postgres_write_verification import (
    PostgresWriteRequest,
    PostgresWriteExecutionResult,
    PostgresWriteExecutionStatus,
)
from app.services.postgres_write_safety import (
    PostgresWriteSafetyConfig,
    PostgresWriteSafetyResult,
    PostgresWriteSafetyStatus,
)


MAX_WRITE_EXECUTION_AGE = timedelta(seconds=30)


class PostgresWriteBackend(Protocol):
    """Future internal database write adapter.

    A concrete implementation must independently enforce
    authorized target identity, primary role, transaction
    writability, operation uniqueness and commit semantics.

    This interface is not invoked by the current executor.
    """

    def execute(
        self,
        request: PostgresWriteRequest,
    ) -> PostgresWriteExecutionResult:
        ...


def _valid_identifier(value, limit=128):
    return (
        type(value) is str
        and bool(value)
        and value == value.strip()
        and len(value) <= limit
    )


def _aware(timestamp):
    return (
        isinstance(timestamp, datetime)
        and timestamp.tzinfo is not None
        and timestamp.utcoffset() is not None
    )


def _is_fresh(timestamp, current):
    return (
        _aware(timestamp)
        and timedelta(0)
        <= current - timestamp
        <= MAX_WRITE_EXECUTION_AGE
    )


def _validate_request(request):
    if not isinstance(request, PostgresWriteRequest):
        raise ValueError("Invalid PostgreSQL write request")

    validated = PostgresWriteRequest.model_validate(
        request.model_dump()
    )

    current = datetime.now(timezone.utc)

    if not _aware(validated.requested_at):
        raise ValueError("Invalid request timestamp")

    if validated.requested_at > current:
        raise ValueError("Future-dated write request")

    return validated


def _failed(request, executor, reason):
    current = datetime.now(timezone.utc)

    if current < request.requested_at:
        raise ValueError("Clock moved backwards")

    return PostgresWriteExecutionResult(
        request=request,
        status=PostgresWriteExecutionStatus.FAILED,
        executor=executor,
        completed_at=current,
        reason=reason,
    )


def _unknown(request, reason):
    current = datetime.now(timezone.utc)

    if current < request.requested_at:
        raise ValueError("Clock moved backwards")

    return PostgresWriteExecutionResult(
        request=request,
        status=PostgresWriteExecutionStatus.UNKNOWN,
        executor="internal:postgres-write-validation",
        completed_at=current,
        reason=reason,
    )


class PostgresWriteExecutor:
    """Prepare write execution without granting authority."""

    def __init__(
        self,
        *,
        config: PostgresWriteSafetyConfig,
        executor_id: str,
        backend: PostgresWriteBackend | None = None,
    ):
        if not isinstance(
            config,
            PostgresWriteSafetyConfig,
        ):
            raise ValueError("Invalid write configuration")

        if not _valid_identifier(executor_id):
            raise ValueError("Invalid write executor identity")

        if executor_id == "internal:postgres-write-validation":
            raise ValueError("Reserved executor identity")

        if executor_id == config.observation_provider:
            raise ValueError(
                "Write executor and safety provider must differ"
            )

        self._config = config
        self._executor_id = executor_id
        self._backend = backend

    def execute(
        self,
        *,
        request: PostgresWriteRequest,
        safety: PostgresWriteSafetyResult | None,
    ) -> PostgresWriteExecutionResult:
        request = _validate_request(request)

        def failed(reason):
            return _failed(
                request,
                self._executor_id,
                reason,
            )

        try:
            current = datetime.now(timezone.utc)

            if not _is_fresh(
                request.requested_at,
                current,
            ):
                return failed("Write request is stale")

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
                return failed(
                    "Write target does not match configuration"
                )

            if not isinstance(
                safety,
                PostgresWriteSafetyResult,
            ):
                return failed(
                    "Write safety assessment is unavailable"
                )

            if (
                safety.status
                is not PostgresWriteSafetyStatus.PASSED
            ):
                return failed(
                    "Write safety assessment did not pass"
                )

            if not isinstance(
                safety.request,
                PostgresWriteRequest,
            ):
                return failed(
                    "Invalid safety assessment request"
                )

            safety_request = (
                PostgresWriteRequest.model_validate(
                    safety.request.model_dump()
                )
            )

            if safety_request != request:
                return failed(
                    "Safety assessment request mismatch"
                )

            if not _is_fresh(
                safety.checked_at,
                current,
            ):
                return failed(
                    "Write safety assessment expired"
                )

            if safety.checked_at < request.requested_at:
                return failed(
                    "Safety assessment predates write request"
                )

            if not _valid_identifier(
                safety.reason,
                limit=1024,
            ):
                return failed(
                    "Invalid safety assessment reason"
                )

            if self._backend is None:
                return failed(
                    "Internal write backend is unavailable"
                )

            # A PASSED safety result is metadata only.
            # No database mutation is permitted here.
            # The backend must remain uncalled until trusted
            # authorization and durable reservation are integrated.

            return failed(
                "Trusted PostgreSQL write authorization "
                "is not implemented"
            )

        except Exception:
            return failed(
                "PostgreSQL write preparation failed"
            )


def validate_postgres_write_execution_result(
    *,
    request: PostgresWriteRequest,
    result: PostgresWriteExecutionResult | None,
    expected_executor: str,
) -> PostgresWriteExecutionResult:
    """Validate execution metadata without proving authenticity."""

    request = _validate_request(request)

    def unknown(reason):
        return _unknown(request, reason)

    try:
        if (
            not _valid_identifier(expected_executor)
            or expected_executor
            == "internal:postgres-write-validation"
        ):
            return unknown(
                "Invalid expected executor identity"
            )

        if not isinstance(
            result,
            PostgresWriteExecutionResult,
        ):
            return unknown(
                "Write execution result is unavailable"
            )

        if not isinstance(
            result.status,
            PostgresWriteExecutionStatus,
        ):
            return unknown(
                "Invalid write execution status"
            )

        raw_flags = (
            result.primary_role_confirmed,
            result.writable_transaction_confirmed,
            result.insert_confirmed,
            result.commit_confirmed,
        )

        if any(
            type(value) is not bool
            for value in raw_flags
        ):
            return unknown(
                "Invalid write confirmation values"
            )

        validated = (
            PostgresWriteExecutionResult.model_validate(
                result.model_dump()
            )
        )

        if validated.request != request:
            return unknown(
                "Write execution request mismatch"
            )

        if validated.executor != expected_executor:
            return unknown(
                "Write execution identity mismatch"
            )

        current = datetime.now(timezone.utc)

        if not _is_fresh(
            request.requested_at,
            current,
        ):
            return unknown("Write request expired")

        if not _is_fresh(
            validated.completed_at,
            current,
        ):
            return unknown(
                "Write execution result expired"
            )

        if (
            validated.completed_at
            < request.requested_at
        ):
            return unknown(
                "Write execution timestamp mismatch"
            )

        if (
            validated.status
            is PostgresWriteExecutionStatus.COMMITTED
        ):
            if not all(
                value is True
                for value in raw_flags
            ):
                return unknown(
                    "Commit confirmations are incomplete"
                )

            if (
                validated.observed_database_target_id
                != request.database_target_id
                or validated.observed_primary_instance
                != request.primary_instance
            ):
                return unknown(
                    "Observed PostgreSQL target mismatch"
                )

            if not validated.evidence_reference:
                return unknown(
                    "Commit evidence reference is missing"
                )

        return validated

    except Exception:
        return unknown(
            "PostgreSQL write result validation failed"
        )
