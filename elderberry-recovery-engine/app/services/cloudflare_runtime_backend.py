import sqlite3

from app.db.cloudflare_submission_store import (
    CloudflareSubmissionStore,
)
from app.models.cloudflare_dns import (
    CloudflareDNSRequest,
)
from app.services.cloudflare_live_transport import (
    CloudflareLiveTransport,
)
from app.services.recovery_stage_execution import (
    RecoveryStageExecutionService,
)


class CloudflareRuntimeBackend:
    """Journal-bound DNS preparation and submission storage."""

    def __init__(
        self, *, connection, process_lock, stage_service
    ):
        if type(connection) is not sqlite3.Connection:
            raise TypeError("Invalid connection")

        if type(stage_service) is not RecoveryStageExecutionService:
            raise TypeError("Invalid stage service")

        if stage_service._connection is not connection:
            raise RuntimeError("Stage database mismatch")

        if stage_service._process_lock is not process_lock:
            raise RuntimeError("Stage process lock mismatch")

        self.connection = connection
        self.process_lock = process_lock
        self.stage_service = stage_service

        self.store = CloudflareSubmissionStore(
            connection=connection,
        )

    def assert_verified_predecessors(self, *, request):
        """Require verified journal entries for all prior stages."""

        if type(request) is not CloudflareDNSRequest:
            raise TypeError("Invalid DNS request")

        expected = (
            request.fencing_operation_id,
            request.promotion_operation_id,
            request.write_operation_id,
        )

        if len(set(expected + (request.operation_id,))) != 4:
            raise RuntimeError("Duplicate operation identity")

        current = self.connection.execute("""
            SELECT event_id, incident_id, attempt_id,
                   lock_acquired_at
            FROM recovery_execution_operations
            WHERE operation_id = ?
        """, (request.operation_id,)).fetchone()

        if current is None:
            raise RuntimeError("DNS operation missing")

        if tuple(current[:2]) != (
            request.event_id,
            request.incident_id,
        ):
            raise RuntimeError("DNS operation identity mismatch")

        stages = (
            "PRIMARY_FENCING",
            "CNPG_PROMOTION",
            "POSTGRES_WRITE",
        )

        for operation_id, expected_stage in zip(
            expected, stages, strict=True
        ):
            row = self.connection.execute("""
                SELECT o.event_id, o.incident_id,
                       o.attempt_id, o.lock_acquired_at,
                       j.status, o.stage
                FROM recovery_execution_operations AS o
                JOIN recovery_execution_journal AS j
                  ON j.operation_id = o.operation_id
                WHERE o.operation_id = ?
                ORDER BY j.revision DESC
                LIMIT 1
            """, (operation_id,)).fetchone()

            if row is None:
                raise RuntimeError("Predecessor missing")

            if tuple(row[:4]) != tuple(current):
                raise RuntimeError("Predecessor context mismatch")

            if row[4] != "VERIFIED":
                raise RuntimeError("Predecessor not verified")

            if row[5] != expected_stage:
                raise RuntimeError("Predecessor stage mismatch")


        from app.db.recovery_stage_evidence_repository import (
            RecoveryStageEvidenceRepository,
        )
        from app.services.recovery_predecessor_evidence import (
            validate_predecessor_evidence,
        )

        self.process_lock.assert_owned()

        if (
            self.stage_service._connection is not self.connection
            or self.stage_service._process_lock is not self.process_lock
        ):
            raise RuntimeError(
                "DNS durable evidence context mismatch"
            )

        operation = self.stage_service._operation(request)

        history = self.stage_service._history(
            operation,
            include_current=True,
        )

        self.stage_service._assert_active(
            operation,
            history,
        )

        predecessors = history[:-1]

        if len(predecessors) != 3:
            raise RuntimeError(
                "Three durable predecessors required"
            )

        durable_repository = RecoveryStageEvidenceRepository(
            connection=self.connection,
            process_lock=self.process_lock,
        )

        evidence = tuple(
            durable_repository.load(operation_id)
            for operation_id in expected
        )

        validated = validate_predecessor_evidence(
            request=request,
            attempt_id=self.stage_service._attempt_id,
            lock_acquired_at=self.stage_service._lock_acquired_at,
            predecessors=predecessors,
            evidence=evidence,
        )

        durable_repository.assert_durable_predecessors(
            predecessors=predecessors,
            evidence=validated,
        )

        confirmed = self.stage_service._history(
            operation,
            include_current=True,
        )

        if confirmed != history:
            raise RuntimeError(
                "DNS predecessor history changed"
            )

        self.stage_service._assert_active(
            operation,
            confirmed,
        )

        self.process_lock.assert_owned()


    def assert_live_context(self, *, request, dispatch):
        from app.core.recovery_runtime_database import (
            validate_execution_database,
        )

        validate_execution_database(
            connection=self.connection,
            process_lock=self.process_lock,
        )

        self.stage_service.assert_dispatch_context(
            request=request,
            dispatch=dispatch,
        )

        self.assert_verified_predecessors(
            request=request,
        )

    def prepare(self, *, request, dispatch):
        if type(request) is not CloudflareDNSRequest:
            raise TypeError("Invalid DNS request")

        request = CloudflareDNSRequest.model_validate(
            request.model_dump()
        )

        self.stage_service.assert_dispatch_context(
            request=request,
            dispatch=dispatch,
        )

        transport = CloudflareLiveTransport()

        try:
            prepared = transport.prepare_live_failover(
                request=request,
            )

            self.stage_service.assert_dispatch_context(
                request=request,
                dispatch=dispatch,
            )

            return {
                "operation_id": request.operation_id,
                "method": prepared.method,
                "endpoint": prepared.url,
                "dispatch_authorized": False,
                "retry_allowed": False,
                "next_stage_authorized": False,
                "lock_release_allowed": False,
            }

        finally:
            transport.close()

    def record_submission_started(
        self, *, request, dispatch
    ):
        self.assert_live_context(
            request=request,
            dispatch=dispatch,
        )

        self.store.install_schema()

        self.assert_live_context(
            request=request,
            dispatch=dispatch,
        )

        self.store.record_started(
            request=request,
        )

        return {
            "operation_id": request.operation_id,
            "submission_recorded": True,
            "dispatch_authorized": False,
            "retry_allowed": False,
        }

    def record_uncertain_submission(
        self, *, request
    ):
        row = self.store.read(
            operation_id=request.operation_id,
        )

        if row is None:
            raise RuntimeError(
                "DNS submission record missing"
            )

        if row[0] == "SUBMISSION_STARTED":
            self.store.record_outcome(
                request=request,
            )

        elif row[0] != "RECONCILE_REQUIRED":
            raise RuntimeError(
                "Existing DNS receipt requires review"
            )

        return {
            "operation_id": request.operation_id,
            "reconcile_required": True,
            "retry_allowed": False,
            "next_stage_authorized": False,
            "lock_release_allowed": False,
        }

    def record_api_receipt(
        self, *, request, dispatch, transport, response
    ):
        import json
        from datetime import datetime, timezone

        self.assert_live_context(
            request=request,
            dispatch=dispatch,
        )

        if type(transport) is not CloudflareLiveTransport:
            raise TypeError("Invalid DNS transport")

        row = self.store.read(
            operation_id=request.operation_id,
        )

        if row is None or row[0] != "SUBMISSION_STARTED":
            raise RuntimeError("Active submission missing")

        receipt = transport.validate_change_response(
            response=response,
            request=request,
        )

        if receipt["operation_id"] != request.operation_id:
            raise RuntimeError("Receipt identity mismatch")

        if (
            receipt["api_success_confirmed"] is not True
            or receipt["update_confirmed"] is not True
            or receipt["observed_record"] != request.desired_record
        ):
            raise RuntimeError("DNS receipt not confirmed")

        payload = {
            "completed_at": datetime.now(
                timezone.utc
            ).isoformat(),
            "operation_id": request.operation_id,
            "observed_record": receipt[
                "observed_record"
            ].model_dump(mode="json"),
            "api_success_confirmed": True,
            "update_confirmed": True,
            "independent_verification_required": True,
        }

        self.store.record_outcome(
            request=request,
            receipt_json=json.dumps(
                payload,
                sort_keys=True,
            ),
        )

        return payload

    def interrupt_submission(self, *, request):
        row = self.store.read(
            operation_id=request.operation_id,
        )

        if row is None:
            raise RuntimeError(
                "Submission missing; stop orchestration"
            )

        if row[0] == "SUBMISSION_STARTED":
            self.record_uncertain_submission(
                request=request,
            )

        elif row[0] not in (
            "RECONCILE_REQUIRED",
            "RECEIPT_RECORDED",
        ):
            raise RuntimeError("Unexpected submission state")

        return self.stage_service.interrupt_stage(
            request=request,
            reason="CLOUDFLARE_SUBMISSION_REVIEW_REQUIRED",
        )

    def build_execution_result(
        self, *, request, dispatch
    ):
        import json
        from datetime import datetime, timezone

        from app.models.cloudflare_dns import (
            CloudflareDNSExecutionResult,
            CloudflareDNSExecutionStatus,
        )

        self.assert_live_context(
            request=request,
            dispatch=dispatch,
        )

        row = self.store.read(
            operation_id=request.operation_id,
        )

        if row is None or row[0] != "RECEIPT_RECORDED":
            raise RuntimeError("Confirmed DNS receipt missing")

        receipt = json.loads(row[1])

        if (
            receipt["operation_id"] != request.operation_id
            or receipt["api_success_confirmed"] is not True
            or receipt["update_confirmed"] is not True
            or receipt["independent_verification_required"] is not True
            or receipt["observed_record"]
                != request.desired_record.model_dump(mode="json")
        ):
            raise RuntimeError("Invalid durable DNS receipt")

        completed_at = datetime.fromisoformat(
            receipt["completed_at"]
        )

        if completed_at.tzinfo is None:
            raise RuntimeError("Receipt timezone missing")

        if not (
            request.requested_at
            <= completed_at
            <= datetime.now(timezone.utc)
        ):
            raise RuntimeError("Invalid receipt timestamp")

        return CloudflareDNSExecutionResult(
            request=request,
            status=CloudflareDNSExecutionStatus.UPDATED,
            executor="live:cloudflare-dns",
            completed_at=completed_at,
            reason="DNS_UPDATE_ACCEPTED_NOT_VERIFIED",
            observed_record=request.desired_record,
            api_success_confirmed=True,
            update_confirmed=True,
            evidence_reference=(
                "live:cloudflare:receipt:"
                + request.operation_id
            ),
        )

    def record_execution_journal(
        self, *, request, dispatch
    ):
        self.assert_live_context(
            request=request,
            dispatch=dispatch,
        )

        result = self.build_execution_result(
            request=request,
            dispatch=dispatch,
        )

        current = self.connection.execute("""
            SELECT attempt_id, lock_acquired_at
            FROM recovery_execution_operations
            WHERE operation_id = ?
        """, (request.operation_id,)).fetchone()

        if current is None:
            raise RuntimeError("DNS operation missing")

        attempt_id = self.stage_service._attempt_id
        lock_acquired_at = self.stage_service._lock_acquired_at

        if current[0] != attempt_id:
            raise RuntimeError("Attempt identity mismatch")

        from datetime import datetime

        if datetime.fromisoformat(
            current[1]
        ) != lock_acquired_at:
            raise RuntimeError("Lock generation mismatch")

        entry = self.stage_service._journal.record_result(
            request=request,
            attempt_id=attempt_id,
            lock_acquired_at=lock_acquired_at,
            result=result,
            expected_executor="live:cloudflare-dns",
            execution_evidence_reference=(
                result.evidence_reference
            ),
        )

        return entry

    def verify_submission(
        self, *, request, execution, verifier
    ):
        from app.core.recovery_runtime_database import (
            validate_execution_database,
        )
        from app.models.cloudflare_dns import (
            CloudflareDNSExecutionResult,
            CloudflareDNSExecutionStatus,
            CloudflareDNSVerificationStatus,
        )
        from app.models.recovery_execution_journal import (
            JournalStatus,
        )
        from app.services.cloudflare_dns_verifier import (
            CloudflareDNSVerifier,
        )
        from app.services.cloudflare_live_adapter import (
            CloudflareLiveAdapter,
        )

        validate_execution_database(
            connection=self.connection,
            process_lock=self.process_lock,
        )

        if type(verifier) is not CloudflareDNSVerifier:
            raise TypeError("Invalid DNS verifier")

        if type(execution) is not CloudflareDNSExecutionResult:
            raise TypeError("Invalid DNS execution result")

        if (
            execution.request != request
            or execution.status
                is not CloudflareDNSExecutionStatus.UPDATED
            or execution.executor != "live:cloudflare-dns"
        ):
            raise RuntimeError("DNS execution mismatch")

        self._assert_persistent_fencing_interlock(
            request=request,
        )

        self.assert_verified_predecessors(
            request=request,
        )

        operation = self.stage_service._operation(request)

        history = self.stage_service._history(
            operation,
            include_current=True,
        )

        self.stage_service._assert_active(
            operation,
            history,
        )

        if (
            history[-1].status
                is not JournalStatus.RESULT_RECORDED
            or history[-1].revision != 2
        ):
            raise RuntimeError(
                "Recorded DNS execution required"
            )

        try:
            import json
            from datetime import datetime

            row = self.store.read(
                operation_id=request.operation_id,
            )

            if row is None or row[0] != "RECEIPT_RECORDED":
                raise RuntimeError(
                    "Durable DNS receipt missing"
                )

            receipt = json.loads(row[1])

            if (
                receipt["operation_id"] != request.operation_id
                or receipt["api_success_confirmed"] is not True
                or receipt["update_confirmed"] is not True
                or receipt["independent_verification_required"] is not True
                or receipt["observed_record"]
                    != request.desired_record.model_dump(mode="json")
                or datetime.fromisoformat(receipt["completed_at"])
                    != execution.completed_at
                or execution.evidence_reference
                    != "live:cloudflare:receipt:" + request.operation_id
            ):
                raise RuntimeError(
                    "Durable DNS execution mismatch"
                )

            self._assert_persistent_fencing_interlock(
                request=request,
            )

            adapter = CloudflareLiveAdapter()

            try:
                observation = adapter.verify_live_record(
                    request=request,
                )
            finally:
                adapter.close()

            if (
                observation.status
                    is not CloudflareDNSVerificationStatus.VERIFIED
                or observation.checked_at < execution.completed_at
                or observation.observed_record
                    != request.desired_record
            ):
                raise RuntimeError(
                    "Independent DNS verification failed"
                )

            self.process_lock.assert_owned()

            self._assert_persistent_fencing_interlock(
                request=request,
            )

            self.assert_verified_predecessors(
                request=request,
            )

            if self.stage_service._history(
                operation,
                include_current=True,
            ) != history:
                raise RuntimeError(
                    "DNS verification history changed"
                )

            if self.store.read(
                operation_id=request.operation_id,
            ) != row:
                raise RuntimeError(
                    "Durable DNS receipt changed"
                )

            from app.db.recovery_stage_evidence_repository import RecoveryStageEvidenceRepository

            entry = self.stage_service._journal.record_verification(
                request=request,
                attempt_id=self.stage_service._attempt_id,
                lock_acquired_at=(
                    self.stage_service._lock_acquired_at
                ),
                execution=execution,
                observation=observation,
                verifier=verifier,
                expected_verifier=(
                    "live:cloudflare-dns-readback"
                ),
                execution_evidence_reference=(
                    execution.evidence_reference
                ),
                stage_evidence_repository=(
                    RecoveryStageEvidenceRepository(
                        connection=(
                            self.stage_service
                            ._journal._repository._connection
                        ),
                        process_lock=self.process_lock,
                    )
                ),
            )

            if entry.status is not JournalStatus.VERIFIED:
                raise RuntimeError(
                    "DNS journal verification failed"
                )

            return entry

        except Exception:
            self.stage_service.interrupt_stage(
                request=request,
                reason="CLOUDFLARE_VERIFICATION_REVIEW_REQUIRED",
            )
            raise

    def _assert_persistent_fencing_interlock(
        self, *, request
    ):
        import os

        from app.core.recovery_runtime_database import (
            validate_execution_database,
        )

        if type(request) is not CloudflareDNSRequest:
            raise TypeError("Invalid DNS request")

        CloudflareDNSRequest.model_validate(
            request.model_dump()
        )

        for key in (
            "ELDERBERRY_AUTO_RECOVERY_ENABLED",
            "ELDERBERRY_AUTO_EXECUTION_ENABLED",
        ):
            if os.environ.get(key) != "true":
                raise PermissionError(
                    "Automatic execution disabled"
                )

        validate_execution_database(
            connection=self.connection,
            process_lock=self.process_lock,
        )

        self.process_lock.assert_owned()

        # Live persistent fencing evidence is not connected.
        raise PermissionError(
            "CLOUDFLARE_PERSISTENT_FENCING_REQUIRED"
        )

    def _assert_mutation_interlock(
        self, *, request, dispatch
    ):
        self.assert_live_context(
            request=request,
            dispatch=dispatch,
        )

        self._assert_persistent_fencing_interlock(
            request=request,
        )

        # Require independently observed current safety
        # conditions before enabling actual DNS mutation.
        from app.services.persistent_fencing_interlock import (
            require_persistent_fencing,
        )
        require_persistent_fencing(
            reason='CLOUDFLARE_LIVE_INTERLOCK_REQUIRED',
        )

    def submit(
        self, *, request, dispatch
    ):
        import os

        if os.environ.get(
            "ELDERBERRY_AUTO_EXECUTION_ENABLED"
        ) != "true":
            raise PermissionError(
                "Automatic execution disabled"
            )

        self._assert_mutation_interlock(
            request=request,
            dispatch=dispatch,
        )

        transport = CloudflareLiveTransport()

        try:
            prepared = transport.prepare_live_failover(
                request=request,
            )

            self._assert_mutation_interlock(
                request=request,
                dispatch=dispatch,
            )

            self.record_submission_started(
                request=request,
                dispatch=dispatch,
            )

            try:
                self._assert_mutation_interlock(
                    request=request,
                    dispatch=dispatch,
                )

                response = transport._session.send(
                    prepared,
                    timeout=(5, 10),
                    verify=True,
                    allow_redirects=False,
                )

                self.record_api_receipt(
                    request=request,
                    dispatch=dispatch,
                    transport=transport,
                    response=response,
                )

                execution = self.build_execution_result(
                    request=request,
                    dispatch=dispatch,
                )

                entry = self.record_execution_journal(
                    request=request,
                    dispatch=dispatch,
                )

                return {
                    "operation_id": request.operation_id,
                    "journal_entry": entry,
                    "execution": execution,
                    "independent_verification_required": True,
                    "retry_allowed": False,
                    "next_stage_authorized": False,
                    "lock_release_allowed": False,
                }

            except Exception:
                self.interrupt_submission(
                    request=request,
                )
                raise

        finally:
            transport.close()
