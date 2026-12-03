"""PostgreSQL submission and transaction coordination.

Only isolated transaction execution is currently supported.
Live write authority remains blocked.
"""

import os

from datetime import datetime, timezone

from app.models.postgres_write_verification import (
    PostgresWriteExecutionResult,
    PostgresWriteExecutionStatus,
)

from app.services.postgres_write_submission import (
    PostgresWriteSubmissionRepository,
)

from app.services.postgres_write_transaction import (
    IsolatedProbeConnection,
    execute_isolated_transaction,
    validate_probe_request,
)


class PostgresWriteRuntime:

    def __init__(
        self,
        *,
        connection,
        process_lock,
    ):
        self._connection = connection
        self._process_lock = process_lock

        self._repository = (
            PostgresWriteSubmissionRepository(
                connection=connection,
                process_lock=process_lock,
            )
        )

    def _assert_runtime(self):
        self._repository._guard()

        self._process_lock.assert_owned()

        if os.environ.get(
            "ELDERBERRY_AUTO_RECOVERY_ENABLED"
        ) != "true":
            raise PermissionError(
                "Automatic recovery disabled"
            )

        if os.environ.get(
            "ELDERBERRY_AUTO_EXECUTION_ENABLED"
        ) != "true":
            raise PermissionError(
                "Automatic execution disabled"
            )

    def _assert_live_interlock(self, *, request):
        self._assert_runtime()

        from app.services.persistent_fencing_interlock import (
            require_persistent_fencing,
        )
        require_persistent_fencing(
            reason='POSTGRES_LIVE_INTERLOCK_REQUIRED',
            request=request,
            runtime=self,
        )

    def _assert_live_stage_context(
        self,
        *,
        request,
        stage_service,
        dispatch,
    ):
        from app.services.recovery_stage_execution import (
            RecoveryStageExecutionService,
        )

        self._assert_runtime()

        request = validate_probe_request(request)

        if type(stage_service) is not RecoveryStageExecutionService:
            raise TypeError("Invalid stage service")

        if (
            stage_service._connection is not self._connection
            or stage_service._process_lock
                is not self._process_lock
        ):
            raise PermissionError("Stage context mismatch")

        operation = stage_service._operation(request)

        if (
            dispatch.operation != operation
            or operation.operation_id != request.operation_id
        ):
            raise PermissionError("Dispatch identity mismatch")

        history = stage_service._history(
            operation,
            include_current=True,
        )

        stage_service._assert_active(
            operation,
            history,
        )

        stage_service.assert_dispatch_context(
            request=request,
            dispatch=dispatch,
        )

        self._process_lock.assert_owned()

        return request

    def prepare_live_submission(
        self,
        *,
        request,
        stage_service,
        dispatch,
    ):
        request = self._assert_live_stage_context(
            request=request,
            stage_service=stage_service,
            dispatch=dispatch,
        )

        self._assert_live_interlock(
            request=request,
        )

        self._repository.install_schema()

        self._assert_live_stage_context(
            request=request,
            stage_service=stage_service,
            dispatch=dispatch,
        )

        self._assert_live_interlock(
            request=request,
        )

        self._repository.reserve(
            request=request,
        )

        try:
            self._assert_live_stage_context(
                request=request,
                stage_service=stage_service,
                dispatch=dispatch,
            )

            self._assert_live_interlock(
                request=request,
            )

            if self._repository.load(
                request=request,
            ) != ("SUBMISSION_STARTED", None):
                raise RuntimeError(
                    "Durable reservation unavailable"
                )

            return {
                "operation_id": request.operation_id,
                "reservation_recorded": True,
                "live_mutation_authorized": False,
                "next_stage_authorized": False,
                "retry_authorized": False,
                "lock_release_authorized": False,
            }

        except BaseException:
            self._repository.mark_reconcile_required(
                request=request,
            )
            raise

    def _trusted_system_identifier(self, *, request):
        self._assert_runtime()

        from app.services.postgres_journal_trust_provider import (
            JournalPostgresTrustProvider,
        )

        connection = getattr(self, "_connection", None)
        process_lock = getattr(self, "_process_lock", None)

        if connection is None or process_lock is None:
            raise PermissionError(
                "POSTGRES_TRUSTED_SYSTEM_IDENTIFIER_REQUIRED"
            )

        provider = JournalPostgresTrustProvider(
            connection=connection,
            process_lock=process_lock,
        )

        identity = provider.resolve(request=request)

        if (
            type(identity) is not str
            or not identity.isascii()
            or not identity.isdecimal()
            or len(identity) > 20
            or identity.startswith("0")
            or not 0 < int(identity) <= 18446744073709551615
        ):
            raise PermissionError(
                "Invalid trusted PostgreSQL system identifier"
            )

        self._assert_runtime()

        return identity

    def submit_live(
        self,
        *,
        request,
        stage_service=None,
        dispatch=None,
    ):
        from app.services.postgres_live_writer import (
            connect_writer,
        )
        from app.services.postgres_live_identity import (
            observe_live_primary_identity,
        )
        from app.services.postgres_live_write_execution import (
            _execute_writer_transaction,
        )

        self._assert_live_interlock(
            request=request,
        )

        request = self._assert_live_stage_context(
            request=request,
            stage_service=stage_service,
            dispatch=dispatch,
        )

        expected_system_identifier = (
            self._trusted_system_identifier(
                request=request,
            )
        )

        if (
            type(expected_system_identifier) is not str
            or not expected_system_identifier.isascii()
            or not expected_system_identifier.isdecimal()
            or int(expected_system_identifier) <= 0
        ):
            raise PermissionError(
                "Invalid trusted PostgreSQL system identifier"
            )

        expected_user = os.environ.get(
            "ELDERBERRY_POSTGRES_WRITER_USER"
        )

        monitor_user = os.environ.get(
            "ELDERBERRY_POSTGRES_MONITOR_USER"
        )

        if (
            not expected_user
            or not monitor_user
            or expected_user == monitor_user
        ):
            raise PermissionError(
                "Separate PostgreSQL identities required"
            )

        reservation = self.prepare_live_submission(
            request=request,
            stage_service=stage_service,
            dispatch=dispatch,
        )

        try:
            if (
                reservation["operation_id"]
                    != request.operation_id
                or reservation["reservation_recorded"]
                    is not True
            ):
                raise RuntimeError(
                    "PostgreSQL reservation mismatch"
                )

            def assert_interlock():
                self._assert_live_stage_context(
                    request=request,
                    stage_service=stage_service,
                    dispatch=dispatch,
                )

                self._assert_live_interlock(
                    request=request,
                )

                if self._trusted_system_identifier(
                    request=request,
                ) != expected_system_identifier:
                    raise PermissionError(
                        "Trusted system identity changed"
                    )

                if self._repository.load(
                    request=request,
                ) != ("SUBMISSION_STARTED", None):
                    raise PermissionError(
                        "Durable reservation changed"
                    )

                self._process_lock.assert_owned()

            assert_interlock()

            primary = observe_live_primary_identity()

            if (
                primary["cluster_uid"]
                    != request.cluster_uid
                or primary["primary_instance"]
                    != request.primary_instance
            ):
                raise PermissionError(
                    "PostgreSQL primary identity mismatch"
                )

            assert_interlock()

            connection = connect_writer(
                read_only=True,
            )

            observation = _execute_writer_transaction(
                request=request,
                connection=connection,
                primary=primary,
                expected_user=expected_user,
                expected_system_identifier=(
                    expected_system_identifier
                ),
                observe_primary=observe_live_primary_identity,
                assert_interlock=assert_interlock,
            )

            if (
                observation["operation_id"]
                    != request.operation_id
                or observation["observed_operation_id"]
                    != request.operation_id
                or observation["observed_probe_token"]
                    != request.probe_token
                or observation["transaction_commit_returned"]
                    is not True
                or observation["independent_verification_required"]
                    is not True
                or observation["journal_result_persisted"]
                    is not False
                or observation["write_verified"] is not False
                or observation["next_stage_authorized"] is not False
                or observation["retry_authorized"] is not False
                or observation["lock_release_authorized"] is not False
            ):
                raise RuntimeError(
                    "Unexpected PostgreSQL commit observation"
                )

            result = PostgresWriteExecutionResult(
                request=request,
                status=PostgresWriteExecutionStatus.COMMITTED,
                executor="live:postgres-writer",
                completed_at=datetime.fromisoformat(
                    observation["completed_at"]
                ),
                reason="POSTGRES_COMMIT_RETURNED",
                observed_database_target_id=(
                    request.database_target_id
                ),
                observed_primary_instance=(
                    primary["primary_instance"]
                ),
                primary_role_confirmed=True,
                writable_transaction_confirmed=True,
                insert_confirmed=True,
                commit_confirmed=True,
                evidence_reference=(
                    "live:postgres-write:"
                    + request.operation_id
                ),
            )

            self._assert_runtime()

            self._repository.record_commit(
                request=request,
                result=result,
            )

            return self.record_committed_journal(
                request=request,
                stage_service=stage_service,
                dispatch=dispatch,
            )

        except BaseException:
            self._repository.mark_reconcile_required(
                request=request,
            )
            raise

    def record_committed_journal(
        self,
        *,
        request,
        stage_service,
        dispatch,
    ):
        request = self._assert_live_stage_context(
            request=request,
            stage_service=stage_service,
            dispatch=dispatch,
        )

        self._assert_live_interlock(
            request=request,
        )

        state, result = self._repository.load(
            request=request,
        )

        if (
            state != "COMMIT_RECORDED"
            or type(result) is not PostgresWriteExecutionResult
            or result.request != request
            or result.status
                is not PostgresWriteExecutionStatus.COMMITTED
            or result.executor != "live:postgres-writer"
            or result.commit_confirmed is not True
            or result.insert_confirmed is not True
            or result.primary_role_confirmed is not True
            or result.writable_transaction_confirmed is not True
            or result.observed_database_target_id
                != request.database_target_id
            or result.observed_primary_instance
                != request.primary_instance
            or result.evidence_reference
                != "live:postgres-write:" + request.operation_id
        ):
            raise PermissionError(
                "Durable PostgreSQL commit evidence required"
            )

        try:
            self._assert_live_stage_context(
                request=request,
                stage_service=stage_service,
                dispatch=dispatch,
            )

            self._assert_live_interlock(
                request=request,
            )

            self._process_lock.assert_owned()

            entry = stage_service._journal.record_result(
                request=request,
                attempt_id=dispatch.operation.attempt_id,
                lock_acquired_at=(
                    dispatch.operation.lock_acquired_at
                ),
                result=result,
                expected_executor="live:postgres-writer",
                execution_evidence_reference=(
                    result.evidence_reference
                ),
            )

            if (
                entry.operation_id != request.operation_id
                or entry.status.value != "RESULT_RECORDED"
                or entry.revision != 2
            ):
                raise RuntimeError(
                    "Unexpected PostgreSQL journal result"
                )

            return {
                "operation_id": request.operation_id,
                "journal_result_persisted": True,
                "independent_verification_required": True,
                "write_verified": False,
                "next_stage_authorized": False,
                "retry_authorized": False,
                "lock_release_authorized": False,
            }

        except BaseException:
            self._repository.mark_reconcile_required(
                request=request,
            )
            raise


    def _assert_trusted_readback_identity(
        self,
        *,
        request,
        expected_system_identifier,
    ):
        self._assert_runtime()

        trusted = self._trusted_system_identifier(
            request=request,
        )

        if (
            type(trusted) is not str
            or not trusted.isascii()
            or not trusted.isdecimal()
            or len(trusted) > 20
            or not 0 < int(trusted) <= 18446744073709551615
            or type(expected_system_identifier) is not str
            or expected_system_identifier != trusted
        ):
            raise PermissionError(
                "POSTGRES_TRUSTED_READBACK_IDENTITY_MISMATCH"
            )

        self._assert_runtime()

        return trusted

    def collect_independent_readback(
        self,
        *,
        request,
        expected_system_identifier,
    ):
        from app.services.postgres_live_readback import (
            observe_live_write_readback,
        )

        self._assert_runtime()

        request = validate_probe_request(request)

        self._assert_live_interlock(
            request=request,
        )

        state, result = self._repository.load(
            request=request,
        )

        if (
            state != "COMMIT_RECORDED"
            or type(result) is not PostgresWriteExecutionResult
            or result.request != request
            or result.status
                is not PostgresWriteExecutionStatus.COMMITTED
            or result.commit_confirmed is not True
        ):
            raise PermissionError(
                "Committed PostgreSQL receipt required"
            )

        expected_system_identifier = (
            self._assert_trusted_readback_identity(
                request=request,
                expected_system_identifier=(
                    expected_system_identifier
                ),
            )
        )

        observation = observe_live_write_readback(
            request=request,
            expected_system_identifier=(
                expected_system_identifier
            ),
        )

        if (
            observation.get("operation_id")
                != request.operation_id
            or observation.get("event_id")
                != request.event_id
            or observation.get("incident_id")
                != request.incident_id
            or observation.get("promotion_operation_id")
                != request.promotion_operation_id
            or observation.get("fencing_operation_id")
                != request.fencing_operation_id
            or observation.get("cluster_uid")
                != request.cluster_uid
            or observation.get("primary_instance")
                != request.primary_instance
            or observation.get("database_target_id")
                != request.database_target_id
            or observation.get("system_identifier")
                != expected_system_identifier
            or observation.get("probe_record_confirmed")
                is not True
            or observation.get("server_identity_confirmed")
                is not True
            or observation.get("primary_role_confirmed")
                is not True
            or observation.get("read_only_transaction_confirmed")
                is not True
            or observation.get("journal_verified")
                is not False
            or observation.get("next_stage_authorized")
                is not False
        ):
            raise PermissionError(
                "Independent PostgreSQL evidence mismatch"
            )

        checked_at = datetime.fromisoformat(
            observation["checked_at"]
        )

        from datetime import timedelta

        if (
            checked_at < result.completed_at
            or not (
                timedelta(0)
                <= datetime.now(timezone.utc) - checked_at
                <= timedelta(seconds=30)
            )
        ):
            raise PermissionError(
                "Independent readback chronology mismatch"
            )

        self._assert_runtime()

        self._assert_live_interlock(
            request=request,
        )

        if self._repository.load(
            request=request,
        ) != (state, result):
            raise PermissionError(
                "Durable commit evidence changed"
            )

        self._process_lock.assert_owned()

        self._assert_trusted_readback_identity(
            request=request,
            expected_system_identifier=(
                expected_system_identifier
            ),
        )

        self._process_lock.assert_owned()

        return observation

    def verify_submission(
        self,
        *,
        request,
        stage_service,
        verifier,
        expected_system_identifier,
    ):
        from app.services.recovery_stage_execution import (
            RecoveryStageExecutionService,
        )

        from app.db.recovery_stage_evidence_repository import (
            RecoveryStageEvidenceRepository,
        )

        from app.services.postgres_write_verifier import (
            PostgresWriteVerifier,
        )

        from app.models.postgres_write_verification import (
            PostgresWriteVerificationResult,
        )

        from app.models.postgres_write_verification import (
            PostgresWriteVerificationStatus,
        )

        self._assert_runtime()

        request = validate_probe_request(request)

        if type(stage_service) is not RecoveryStageExecutionService:
            raise TypeError("Invalid stage service")

        if type(verifier) is not PostgresWriteVerifier:
            raise TypeError("Invalid PostgreSQL verifier")

        if (
            stage_service._connection is not self._connection
            or stage_service._process_lock
                is not self._process_lock
        ):
            raise PermissionError("Stage context mismatch")

        operation = stage_service._operation(request)

        history = stage_service._history(
            operation,
            include_current=True,
        )

        stage_service._assert_active(
            operation,
            history,
        )

        previous = history[-1]

        if (
            previous.operation.operation_id != request.operation_id
            or previous.status.value != "RESULT_RECORDED"
            or previous.revision != 2
        ):
            raise PermissionError(
                "PostgreSQL result journal required"
            )

        try:
            self._assert_live_interlock(
                request=request,
            )

            receipt = self._repository.load(
                request=request,
            )

            if receipt is None:
                raise PermissionError(
                    "Durable commit evidence unavailable"
                )

            state, execution = receipt

            if (
                state != "COMMIT_RECORDED"
                or type(execution) is not PostgresWriteExecutionResult
                or execution.request != request
                or execution.status
                    is not PostgresWriteExecutionStatus.COMMITTED
                or execution.executor != "live:postgres-writer"
                or execution.evidence_reference
                    != "live:postgres-write:" + request.operation_id
            ):
                raise PermissionError(
                    "Durable commit evidence required"
                )

            observation = self.collect_independent_readback(
                request=request,
                expected_system_identifier=(
                    expected_system_identifier
                ),
            )

            checked_at = datetime.fromisoformat(
                observation["checked_at"]
            )

            if checked_at < previous.recorded_at:
                raise PermissionError(
                    "Readback precedes result journal"
                )

            if (
                observation.get("probe_record_confirmed")
                    is not True
                or observation.get("server_identity_confirmed")
                    is not True
                or observation.get("primary_role_confirmed")
                    is not True
                or observation.get("read_only_transaction_confirmed")
                    is not True
            ):
                raise PermissionError(
                    "Independent probe evidence incomplete"
                )

            result = PostgresWriteVerificationResult(
                request=request,
                status=PostgresWriteVerificationStatus.VERIFIED,
                verifier="live:postgres-readback",
                checked_at=checked_at,
                reason="INDEPENDENT_POSTGRES_READBACK_CONFIRMED",
                observed_database_target_id=(
                    observation["database_target_id"]
                ),
                observed_primary_instance=(
                    observation["primary_instance"]
                ),
                observed_operation_id=(
                    observation["observed_operation_id"]
                ),
                observed_probe_token=observation["observed_probe_token"],
                primary_role_confirmed=True,
                independent_connection_confirmed=True,
                persisted_record_confirmed=True,
                evidence_reference=(
                    "live:postgres-readback:"
                    + request.operation_id
                ),
            )

            self._assert_runtime()

            self._assert_live_interlock(
                request=request,
            )

            current = stage_service._history(
                operation,
                include_current=True,
            )

            if current != history:
                raise PermissionError(
                    "Execution history changed"
                )

            stage_service._assert_active(
                operation,
                current,
            )

            if self._repository.load(
                request=request,
            ) != (state, execution):
                raise PermissionError(
                    "Durable commit evidence changed"
                )

            evidence_repository = RecoveryStageEvidenceRepository(
                connection=self._connection,
                process_lock=self._process_lock,
            )

            self._process_lock.assert_owned()

            entry = stage_service._journal.record_verification(
                request=request,
                attempt_id=operation.attempt_id,
                lock_acquired_at=operation.lock_acquired_at,
                execution=execution,
                observation=result,
                verifier=verifier,
                expected_verifier="live:postgres-readback",
                execution_evidence_reference=(
                    execution.evidence_reference
                ),
                stage_evidence_repository=evidence_repository,
            )

            if (
                entry.operation.operation_id != request.operation_id
                or entry.status.value != "VERIFIED"
                or entry.revision != 3
            ):
                raise RuntimeError(
                    "Unexpected PostgreSQL verification journal"
                )

            return entry

        except BaseException:
            self._process_lock.assert_owned()

            current = stage_service._history(
                operation,
                include_current=True,
            )

            if (
                current[-1].operation.operation_id == request.operation_id
                and current[-1].status.value in (
                    "RESULT_RECORDED",
                    "RECONCILE_REQUIRED",
                )
            ):
                try:
                    receipt = self._repository.load(
                        request=request,
                    )

                    if receipt is not None:
                        self._repository.mark_reconcile_required(
                            request=request,
                        )

                finally:
                    self._process_lock.assert_owned()

                    stage_service.interrupt_stage(
                        request=request,
                        reason="POSTGRES_VERIFICATION_REVIEW_REQUIRED",
                    )

            raise

    def execute_isolated(
        self,
        *,
        request,
        probe_connection,
        expected_server_address,
        expected_server_port,
    ):
        self._assert_runtime()

        request = validate_probe_request(request)

        if type(probe_connection) is not (
            IsolatedProbeConnection
        ):
            raise PermissionError(
                "Live PostgreSQL connection prohibited"
            )

        path = self._connection.execute(
            "PRAGMA database_list"
        ).fetchall()

        from pathlib import Path

        databases = [
            Path(row[2]).resolve()
            for row in path
            if row[1] == "main" and row[2]
        ]

        if (
            len(databases) != 1
            or not databases[0].is_relative_to("/tmp")
            or not any(
                part.startswith("pytest-")
                for part in databases[0].parts
            )
        ):
            raise PermissionError(
                "Isolated database required"
            )

        self._repository.install_schema()

        self._repository.reserve(
            request=request,
        )

        try:
            self._assert_runtime()

            if self._repository.load(
                request=request
            ) != ("SUBMISSION_STARTED", None):
                raise RuntimeError(
                    "Durable reservation unavailable"
                )

            result = execute_isolated_transaction(
                request=request,
                connection=probe_connection,
                expected_server_address=(
                    expected_server_address
                ),
                expected_server_port=(
                    expected_server_port
                ),
            )

            if (
                result["operation_id"]
                    != request.operation_id
                or result["synthetic_commit_confirmed"]
                    is not True
                or result["live_mutation_authorized"]
                    is not False
                or result["next_stage_authorized"]
                    is not False
            ):
                raise RuntimeError(
                    "Unexpected transaction result"
                )

            self._assert_runtime()

            # Synthetic commits must never be persisted
            # as actual live COMMITTED evidence.
            self._repository.mark_reconcile_required(
                request=request,
            )

            return {
                "operation_id": request.operation_id,
                "reason":
                    "ISOLATED_COMMIT_OBSERVED_NO_LIVE_EVIDENCE",
                "synthetic_commit_confirmed": True,
                "durable_state": "RECONCILE_REQUIRED",
                "live_commit_recorded": False,
                "independent_verification_required": True,
                "next_stage_authorized": False,
                "retry_authorized": False,
                "lock_release_authorized": False,
            }

        except BaseException:
            self._process_lock.assert_owned()

            self._repository.mark_reconcile_required(
                request=request,
            )

            raise
