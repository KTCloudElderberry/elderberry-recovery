"""Request-bound CNPG runtime preparation."""

from datetime import datetime, timezone, timedelta

from app.models.cnpg_promotion import CNPGPromotionRequest

from app.services.cnpg_live_transport import (
    CNPGLiveTransport,
)

from app.services.cnpg_promotion_transport import (
    build_transport_parameters,
)

from app.core.recovery_runtime_database import (
    validate_execution_database,
)


class CNPGRuntimeBackend:

    def __init__(self, *, connection, process_lock):

        self._connection = connection
        self._process_lock = process_lock

    def _assert_live_runtime(self):

        import os
        import sqlite3

        from pathlib import Path

        from app.core.recovery_process_lock import (
            RecoveryProcessLock,
        )

        if type(self._connection) is not sqlite3.Connection:
            raise PermissionError("Invalid runtime connection")

        if type(self._process_lock) is not RecoveryProcessLock:
            raise PermissionError("Invalid runtime process lock")

        if os.environ.get(
            "ELDERBERRY_AUTO_RECOVERY_ENABLED"
        ) != "true":
            raise PermissionError("Automatic recovery disabled")

        database = validate_execution_database(
            connection=self._connection,
            process_lock=self._process_lock,
        )

        expected = (
            Path.home()
            / "elderberry-recovery-integration"
            / "runtime"
            / "integration-recovery.db"
        )

        if database != expected:
            raise PermissionError(
                "Live CNPG backend requires integration runtime"
            )

        self._process_lock.assert_owned()

        return database

    def assert_fencing_predecessor(self, *, request):

        self._assert_live_runtime()

        if type(request) is not CNPGPromotionRequest:
            raise ValueError("Invalid promotion request")

        request = CNPGPromotionRequest.model_validate(
            request.model_dump()
        )

        rows = self._connection.execute(
            """
            SELECT o.event_id,
                   o.incident_id,
                   o.stage,
                   j.status,
                   e.status,
                   e.incident_status,
                   l.event_id,
                   o.lock_acquired_at,
                   l.acquired_at
            FROM recovery_execution_operations o
            JOIN recovery_execution_journal j
              ON j.operation_id = o.operation_id
            JOIN recovery_events e
              ON e.event_id = o.event_id
            JOIN recovery_execution_locks l
              ON l.event_id = o.event_id
            WHERE o.operation_id = ?
              AND l.lock_name = 'GLOBAL_RECOVERY'
            ORDER BY j.revision DESC
            LIMIT 1
            """,
            (request.fencing_operation_id,),
        ).fetchall()

        if len(rows) != 1:
            raise PermissionError(
                "Fencing predecessor unavailable"
            )

        row = rows[0]

        expected = (
            request.event_id,
            request.incident_id,
            "PRIMARY_FENCING",
            "VERIFIED",
            "RECOVERING",
            "OPEN",
            request.event_id,
        )

        manual_fencing = row[3] == "MANUAL_ATTESTED"

        if manual_fencing:
            expected = (
                *expected[:3],
                "MANUAL_ATTESTED",
                *expected[4:],
            )

        if tuple(row[:7]) != expected:
            raise PermissionError(
                "Fencing predecessor context mismatch"
            )

        if not row[7] or row[7] != row[8]:
            raise PermissionError(
                "Fencing lock generation mismatch"
            )

        if manual_fencing:
            from app.db.recovery_execution_journal_repository import (
                RecoveryExecutionJournalRepository,
            )

            from app.services.recovery_predecessor_status import (
                is_manual_fencing_entry,
                load_completed_predecessor,
            )

            from app.services.manual_fencing_predecessor import (
                load_manual_fencing_predecessor,
            )

            from app.services.recovery_execution_journal import (
                build_journal_operation,
            )

            repository = RecoveryExecutionJournalRepository(
                connection=self._connection,
            )

            history = repository.list_locked_operations()

            if len(history) != 2:
                raise PermissionError(
                    "Manual CNPG history mismatch"
                )

            predecessor, current = history

            if (
                not is_manual_fencing_entry(predecessor)
                or predecessor.operation.operation_id
                    != request.fencing_operation_id
            ):
                raise PermissionError(
                    "Manual fencing predecessor mismatch"
                )

            operation = build_journal_operation(
                request=request,
                attempt_id=predecessor.operation.attempt_id,
                lock_acquired_at=(
                    predecessor.operation.lock_acquired_at
                ),
            )

            if current.operation != operation:
                raise PermissionError(
                    "Manual CNPG request identity mismatch"
                )

            load_completed_predecessor(
                connection=self._connection,
                process_lock=self._process_lock,
                entry=predecessor,
            )

            evidence = load_manual_fencing_predecessor(
                connection=self._connection,
                process_lock=self._process_lock,
                request=request,
                attempt_id=operation.attempt_id,
                lock_acquired_at=operation.lock_acquired_at,
            )

            if (
                evidence.operation != predecessor.operation
                or evidence.independently_verified is not False
                or evidence.authority
                    != "ADMINISTRATOR_ATTESTATION"
            ):
                raise PermissionError(
                    "Manual fencing authority mismatch"
                )

            if repository.list_locked_operations() != history:
                raise PermissionError(
                    "Manual CNPG history changed"
                )

        self._process_lock.assert_owned()

    def prepare(self, *, request):

        self._assert_live_runtime()

        if type(request) is not CNPGPromotionRequest:
            raise ValueError("Invalid promotion request")

        request = CNPGPromotionRequest.model_validate(
            request.model_dump()
        )

        self.assert_fencing_predecessor(
            request=request,
        )

        transport = CNPGLiveTransport()

        try:
            prepared = transport.prepare_promotion_request(
                request=request,
            )

            cluster = transport.read_cluster()

            if (
                cluster["metadata"]["resourceVersion"]
                != prepared["resource_version"]
            ):
                raise RuntimeError(
                    "CNPG resource changed during preparation"
                )

            parameters = build_transport_parameters(
                cluster=cluster,
                expected_uid=request.cluster_uid,
                expected_resource_version=(
                    prepared["resource_version"]
                ),
            )

            if parameters.get("body") != prepared["patch"]:
                raise RuntimeError(
                    "CNPG patch contract mismatch"
                )

            if not (
                timedelta(0)
                <= datetime.now(timezone.utc)
                - request.requested_at
                <= timedelta(seconds=30)
            ):
                raise RuntimeError(
                    "Promotion request expired"
                )

            validate_execution_database(
                connection=self._connection,
                process_lock=self._process_lock,
            )

            return {
                "request": request,
                "cluster": cluster,
                "parameters": parameters,
                "dispatch_authorized": False,
                "promotion_authorized": False,
            }

        finally:
            transport.close()

    def install_submission_schema(self):

        self._assert_live_runtime()

        self._connection.execute("BEGIN IMMEDIATE")

        try:
            self._connection.execute("""
                CREATE TABLE IF NOT EXISTS
                main.cnpg_live_submissions (
                    operation_id TEXT PRIMARY KEY,
                    event_id TEXT NOT NULL,
                    incident_id TEXT NOT NULL,
                    fencing_operation_id TEXT NOT NULL,
                    cluster_uid TEXT NOT NULL,
                    resource_version TEXT NOT NULL,
                    request_json TEXT NOT NULL,
                    patch_json TEXT NOT NULL,
                    submitted_at TEXT NOT NULL,
                    state TEXT NOT NULL CHECK (
                        state IN (
                            'SUBMISSION_STARTED',
                            'RECEIPT_RECORDED',
                            'RECONCILE_REQUIRED'
                        )
                    ),
                    receipt_json TEXT,
                    FOREIGN KEY (operation_id)
                        REFERENCES recovery_execution_operations(
                            operation_id
                        ),
                    FOREIGN KEY (fencing_operation_id)
                        REFERENCES recovery_execution_operations(
                            operation_id
                        )
                )
            """)

            self._process_lock.assert_owned()
            self._connection.commit()

        except BaseException:
            self._connection.rollback()
            raise

    def record_submission_started(
        self,
        *,
        request,
        stage_service,
        dispatch,
    ):

        import json

        from app.services.recovery_stage_execution import (
            RecoveryStageExecutionService,
        )

        if type(stage_service) is not RecoveryStageExecutionService:
            raise PermissionError(
                "Trusted stage service required"
            )

        if (
            stage_service._connection is not self._connection
            or stage_service._process_lock
            is not self._process_lock
        ):
            raise PermissionError(
                "Stage runtime context mismatch"
            )

        self._assert_live_runtime()

        stage_service.assert_dispatch_context(
            request=request,
            dispatch=dispatch,
        )

        prepared = self.prepare(request=request)

        request = prepared["request"]

        self.install_submission_schema()

        stage_service.assert_dispatch_context(
            request=request,
            dispatch=dispatch,
        )

        self.assert_fencing_predecessor(
            request=request,
        )

        parameters = prepared["parameters"]

        version = prepared["cluster"]["metadata"][
            "resourceVersion"
        ]

        request_json = request.model_dump_json()

        patch_json = json.dumps(
            parameters,
            sort_keys=True,
            allow_nan=False,
        )

        self._connection.execute("BEGIN IMMEDIATE")

        try:
            self._process_lock.assert_owned()

            self._connection.execute("""
                INSERT INTO main.cnpg_live_submissions (
                    operation_id,
                    event_id,
                    incident_id,
                    fencing_operation_id,
                    cluster_uid,
                    resource_version,
                    request_json,
                    patch_json,
                    submitted_at,
                    state
                ) VALUES (
                    ?, ?, ?, ?, ?, ?, ?, ?, ?,
                    'SUBMISSION_STARTED'
                )
            """, (
                request.operation_id,
                request.event_id,
                request.incident_id,
                request.fencing_operation_id,
                request.cluster_uid,
                version,
                request_json,
                patch_json,
                datetime.now(timezone.utc).isoformat(),
            ))

            self._process_lock.assert_owned()
            self._connection.commit()

        except BaseException:
            self._connection.rollback()
            raise

        return {
            "operation_id": request.operation_id,
            "submission_recorded": True,
            "promotion_authorized": False,
            "retry_authorized": False,
        }

    def record_submission_result(
        self,
        *,
        request,
        stage_service,
        dispatch,
        response=None,
    ):

        import json

        from app.services.recovery_stage_execution import (
            RecoveryStageExecutionService,
        )

        from app.services.cnpg_promotion_transport import (
            assess_transport_response,
        )

        if type(request) is not CNPGPromotionRequest:
            raise ValueError("Invalid promotion request")

        request = CNPGPromotionRequest.model_validate(
            request.model_dump()
        )

        if type(stage_service) is not RecoveryStageExecutionService:
            raise PermissionError("Trusted stage service required")

        if (
            stage_service._connection is not self._connection
            or stage_service._process_lock
            is not self._process_lock
        ):
            raise PermissionError("Stage context mismatch")

        self._assert_live_runtime()

        stage_service.assert_dispatch_context(
            request=request,
            dispatch=dispatch,
        )

        row = self._connection.execute("""
            SELECT request_json, resource_version, state
            FROM main.cnpg_live_submissions
            WHERE operation_id = ?
        """, (request.operation_id,)).fetchone()

        if row is None:
            raise RuntimeError("Submission record missing")

        if row[2] != "SUBMISSION_STARTED":
            raise RuntimeError("Submission already processed")

        if (
            CNPGPromotionRequest.model_validate_json(row[0])
            != request
        ):
            raise RuntimeError("Submission request mismatch")

        state = "RECONCILE_REQUIRED"

        receipt_data = {
            "accepted": False,
            "reconcile_required": True,
            "reason": "CNPG_RESPONSE_UNCERTAIN",
        }

        if response is not None:
            try:
                receipt = assess_transport_response(
                    response=response,
                    expected_uid=request.cluster_uid,
                    previous_resource_version=row[1],
                )

                if (
                    receipt.accepted is True
                    and receipt.reconcile_required is False
                ):
                    state = "RECEIPT_RECORDED"

                    receipt_data = {
                        "accepted": True,
                        "reconcile_required": False,
                        "reason": receipt.reason,
                        "resource_version": receipt.resource_version,
                    }

            except Exception:
                pass

        receipt_json = json.dumps(
            receipt_data,
            sort_keys=True,
            allow_nan=False,
        )

        self._connection.execute("BEGIN IMMEDIATE")

        try:
            self._process_lock.assert_owned()

            cursor = self._connection.execute("""
                UPDATE main.cnpg_live_submissions
                SET state = ?, receipt_json = ?
                WHERE operation_id = ?
                  AND state = 'SUBMISSION_STARTED'
                  AND request_json = ?
            """, (
                state,
                receipt_json,
                request.operation_id,
                row[0],
            ))

            if cursor.rowcount != 1:
                raise RuntimeError(
                    "Submission state changed"
                )

            self._process_lock.assert_owned()
            self._connection.commit()

        except BaseException:
            self._connection.rollback()
            raise

        return {
            "operation_id": request.operation_id,
            "state": state,
            "receipt_persisted": True,
            "promotion_verified": False,
            "retry_authorized": False,
            "next_stage_authorized": False,
        }

    def interrupt_uncertain_submission(
        self,
        *,
        request,
        stage_service,
    ):

        from app.services.recovery_stage_execution import (
            RecoveryStageExecutionService,
        )

        if type(stage_service) is not RecoveryStageExecutionService:
            raise PermissionError("Trusted stage service required")

        if (
            stage_service._connection is not self._connection
            or stage_service._process_lock
            is not self._process_lock
        ):
            raise PermissionError("Stage context mismatch")

        self._assert_live_runtime()

        if type(request) is not CNPGPromotionRequest:
            raise ValueError("Invalid promotion request")

        request = CNPGPromotionRequest.model_validate(
            request.model_dump()
        )

        row = self._connection.execute("""
            SELECT request_json, state
            FROM main.cnpg_live_submissions
            WHERE operation_id = ?
        """, (request.operation_id,)).fetchone()

        if row is None:
            raise RuntimeError("Submission record missing")

        if (
            CNPGPromotionRequest.model_validate_json(row[0])
            != request
        ):
            raise RuntimeError("Submission identity mismatch")

        if row[1] not in (
            "SUBMISSION_STARTED",
            "RECONCILE_REQUIRED",
            "RECEIPT_RECORDED",
        ):
            raise RuntimeError("Unexpected submission state")

        self._process_lock.assert_owned()

        if row[1] == "SUBMISSION_STARTED":

            import json

            receipt = json.dumps({
                "accepted": False,
                "reconcile_required": True,
                "reason": "CNPG_SUBMISSION_INTERRUPTED",
            }, sort_keys=True)

            self._connection.execute("BEGIN IMMEDIATE")

            try:
                self._process_lock.assert_owned()

                cursor = self._connection.execute("""
                    UPDATE main.cnpg_live_submissions
                    SET state = 'RECONCILE_REQUIRED',
                        receipt_json = ?
                    WHERE operation_id = ?
                      AND request_json = ?
                      AND state = 'SUBMISSION_STARTED'
                """, (
                    receipt,
                    request.operation_id,
                    row[0],
                ))

                if cursor.rowcount != 1:
                    raise RuntimeError(
                        "Submission state changed"
                    )

                self._process_lock.assert_owned()
                self._connection.commit()

            except BaseException:
                self._connection.rollback()
                raise

        self._assert_live_runtime()

        stage_service.interrupt_stage(
            request=request,
            reason="CNPG_LIVE_SUBMISSION_REVIEW_REQUIRED",
        )

        self._process_lock.assert_owned()

        return {
            "operation_id": request.operation_id,
            "hold_recorded": True,
            "reconcile_required": True,
            "retry_authorized": False,
            "next_stage_authorized": False,
            "lock_release_authorized": False,
        }

    def _record_accepted_journal_result(
        self,
        *,
        request,
        stage_service,
        dispatch,
    ):

        import json

        from app.models.cnpg_promotion import (
            CNPGPromotionExecutionResult,
            CNPGPromotionExecutionStatus,
        )

        from app.services.recovery_stage_execution import (
            RecoveryStageExecutionService,
        )

        if type(request) is not CNPGPromotionRequest:
            raise ValueError("Invalid promotion request")

        request = CNPGPromotionRequest.model_validate(
            request.model_dump()
        )

        if type(stage_service) is not RecoveryStageExecutionService:
            raise PermissionError("Trusted stage service required")

        if (
            stage_service._connection is not self._connection
            or stage_service._process_lock
            is not self._process_lock
        ):
            raise PermissionError("Stage context mismatch")

        self._assert_live_runtime()

        stage_service.assert_dispatch_context(
            request=request,
            dispatch=dispatch,
        )

        self.assert_fencing_predecessor(
            request=request,
        )

        row = self._connection.execute("""
            SELECT request_json, state, receipt_json
            FROM main.cnpg_live_submissions
            WHERE operation_id = ?
        """, (request.operation_id,)).fetchone()

        if row is None:
            raise RuntimeError("Submission record missing")

        if row[1] != "RECEIPT_RECORDED":
            raise RuntimeError("Accepted receipt required")

        if (
            CNPGPromotionRequest.model_validate_json(row[0])
            != request
        ):
            raise RuntimeError("Submission identity mismatch")

        receipt = json.loads(row[2])

        if (
            receipt.get("accepted") is not True
            or receipt.get("reconcile_required") is not False
            or not isinstance(
                receipt.get("resource_version"), str
            )
            or not receipt["resource_version"]
        ):
            raise RuntimeError("Invalid receipt")

        executor = "live:cnpg-sdk"

        result = CNPGPromotionExecutionResult(
            request=request,
            status=CNPGPromotionExecutionStatus.REQUESTED,
            executor=executor,
            completed_at=datetime.now(timezone.utc),
            reason="CNPG_PATCH_ACCEPTED_NOT_VERIFIED",
        )

        self._process_lock.assert_owned()

        entry = stage_service._journal.record_result(
            request=request,
            attempt_id=dispatch.operation.attempt_id,
            lock_acquired_at=(
                dispatch.operation.lock_acquired_at
            ),
            result=result,
            expected_executor=executor,
            execution_evidence_reference=(
                "live:cnpg:" + request.operation_id
            ),
        )

        if (
            entry.operation != dispatch.operation
            or entry.status.value != "RESULT_RECORDED"
            or entry.revision != 2
        ):
            raise RuntimeError("Unexpected journal result")

        self._process_lock.assert_owned()

        return {
            "operation_id": request.operation_id,
            "journal_result_persisted": True,
            "promotion_verified": False,
            "next_stage_authorized": False,
            "retry_authorized": False,
            "lock_release_authorized": False,
        }

    def _assert_persistent_fencing_interlock(
        self, *, request
    ):
        self._assert_live_runtime()

        self.assert_fencing_predecessor(
            request=request,
        )

        # Fail closed until independent live fencing
        # verification is connected.
        from app.services.persistent_fencing_interlock import (
            require_persistent_fencing,
        )
        require_persistent_fencing(
            reason='LIVE_FENCING_INTERLOCK_REQUIRED',
            request=request,
            runtime=self,
        )

    def submit(self, *, request, stage_service, dispatch):
        """Submit a journal-bound promotion exactly once."""

        import json
        import os

        if os.environ.get(
            "ELDERBERRY_AUTO_EXECUTION_ENABLED"
        ) != "true":
            raise PermissionError(
                "Automatic execution disabled"
            )

        from app.services.cnpg_live_transport import (
            CNPGLiveTransport,
        )

        self._assert_live_runtime()

        stage_service.assert_dispatch_context(
            request=request,
            dispatch=dispatch,
        )

        self.assert_fencing_predecessor(
            request=request,
        )

        # Block before creating a durable submission record.
        self._assert_persistent_fencing_interlock(
            request=request,
        )

        self.record_submission_started(
            request=request,
            stage_service=stage_service,
            dispatch=dispatch,
        )

        transport = None

        try:
            row = self._connection.execute("""
                SELECT state, resource_version, request_json,
                       patch_json
                FROM main.cnpg_live_submissions
                WHERE operation_id = ?
            """, (request.operation_id,)).fetchone()

            if row is None or row[0] != "SUBMISSION_STARTED":
                raise RuntimeError("Durable submission missing")

            if (
                CNPGPromotionRequest.model_validate_json(row[2])
                != request
            ):
                raise RuntimeError("Submission identity mismatch")

            transport = CNPGLiveTransport()

            cluster = transport.read_cluster()

            if cluster["metadata"]["resourceVersion"] != row[1]:
                raise RuntimeError("Resource version changed")

            patch = transport.prepare_promotion(cluster)

            from app.services.cnpg_promotion_transport import (
                build_transport_parameters,
            )

            parameters = build_transport_parameters(
                cluster=cluster,
                expected_uid=request.cluster_uid,
                expected_resource_version=row[1],
            )

            if json.dumps(
                parameters,
                sort_keys=True,
                allow_nan=False,
            ) != row[3]:
                raise RuntimeError(
                    "Durable transport parameters mismatch"
                )

            self._assert_live_runtime()

            stage_service.assert_dispatch_context(
                request=request,
                dispatch=dispatch,
            )

            self.assert_fencing_predecessor(
                request=request,
            )

            self._assert_persistent_fencing_interlock(
                request=request,
            )

            stage_service.assert_dispatch_context(
                request=request,
                dispatch=dispatch,
            )

            self._process_lock.assert_owned()

            if not (
                timedelta(0)
                <= datetime.now(timezone.utc)
                - request.requested_at
                <= timedelta(seconds=30)
            ):
                raise RuntimeError(
                    "Promotion request expired before dispatch"
                )

            if os.environ.get(
                "ELDERBERRY_AUTO_EXECUTION_ENABLED"
            ) != "true":
                raise PermissionError(
                    "Automatic execution disabled"
                )

            response = transport._api.call_api(
                transport.PATH,
                "PATCH",
                header_params={
                    "Accept": "application/json",
                    "Content-Type": "application/json-patch+json",
                },
                body=patch,
                response_type="object",
                auth_settings=["BearerToken"],
                _return_http_data_only=True,
                _request_timeout=(5, 10),
            )

            receipt = self.record_submission_result(
                request=request,
                stage_service=stage_service,
                dispatch=dispatch,
                response=response,
            )

            return self._record_accepted_journal_result(
                request=request,
                stage_service=stage_service,
                dispatch=dispatch,
            )

        except Exception:
            self.interrupt_uncertain_submission(
                request=request,
                stage_service=stage_service,
            )
            raise

        finally:
            if transport is not None:
                transport.close()


    def verify_submission(
        self,
        *,
        request,
        stage_service,
        verifier,
    ):
        """Verify a recorded promotion using independent readback."""

        import json

        from app.models.cnpg_promotion import (
            CNPGPromotionExecutionResult,
            CNPGPromotionExecutionStatus,
            CNPGPromotionVerificationResult,
            CNPGPromotionVerificationStatus,
        )

        from app.models.recovery_execution_journal import (
            JournalStatus,
        )

        from app.services.cnpg_promotion_verifier import (
            CNPGPromotionVerifier,
        )

        from app.services.recovery_stage_execution import (
            RecoveryStageExecutionService,
        )

        from app.services.cnpg_live_verification import (
            observe_live_promotion,
        )

        from app.db.recovery_stage_evidence_repository import (
            RecoveryStageEvidenceRepository,
        )

        self._assert_live_runtime()

        if type(request) is not CNPGPromotionRequest:
            raise TypeError("Invalid promotion request")

        request = CNPGPromotionRequest.model_validate(
            request.model_dump()
        )

        if type(stage_service) is not RecoveryStageExecutionService:
            raise TypeError("Invalid stage service")

        if type(verifier) is not CNPGPromotionVerifier:
            raise TypeError("Invalid promotion verifier")

        if (
            stage_service._connection is not self._connection
            or stage_service._process_lock
                is not self._process_lock
        ):
            raise PermissionError("Stage context mismatch")

        self.assert_fencing_predecessor(
            request=request,
        )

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
            previous.operation != operation
            or previous.status is not JournalStatus.RESULT_RECORDED
            or previous.revision != 2
            or previous.executor != "live:cnpg-sdk"
            or previous.outcome.value != "REQUESTED"
            or previous.execution_completed_at is None
            or previous.execution_evidence_reference
                != "live:cnpg:" + request.operation_id
        ):
            raise RuntimeError(
                "Recorded CNPG execution required"
            )

        try:
            self._assert_persistent_fencing_interlock(
                request=request,
            )

            row = self._connection.execute(
                """
                SELECT request_json, state, receipt_json
                FROM main.cnpg_live_submissions
                WHERE operation_id = ?
                """,
                (request.operation_id,),
            ).fetchone()

            if (
                row is None
                or row[1] != "RECEIPT_RECORDED"
                or CNPGPromotionRequest.model_validate_json(
                    row[0]
                ) != request
            ):
                raise RuntimeError(
                    "Durable CNPG receipt unavailable"
                )

            receipt = json.loads(row[2])

            if (
                receipt.get("accepted") is not True
                or receipt.get("reconcile_required") is not False
                or not isinstance(
                    receipt.get("resource_version"), str
                )
                or not receipt["resource_version"]
            ):
                raise RuntimeError(
                    "Invalid durable CNPG receipt"
                )

            execution = CNPGPromotionExecutionResult(
                request=request,
                status=CNPGPromotionExecutionStatus.REQUESTED,
                executor=previous.executor,
                completed_at=previous.execution_completed_at,
                reason="CNPG_PATCH_ACCEPTED_NOT_VERIFIED",
            )

            observed = observe_live_promotion(
                request=request,
            )

            for field in (
                "event_id",
                "incident_id",
                "operation_id",
                "fencing_operation_id",
                "cluster_uid",
            ):
                if observed.get(field) != getattr(request, field):
                    raise RuntimeError(
                        "CNPG observation identity mismatch"
                    )

            if (
                observed.get("replica_disabled") is not True
                or observed.get("postgres_primary_observed")
                    is not True
                or observed.get("write_verified") is not False
                or observed.get("promotion_authorized")
                    is not False
                or observed.get("next_stage_authorized")
                    is not False
            ):
                raise RuntimeError(
                    "CNPG observation contract mismatch"
                )

            observation = CNPGPromotionVerificationResult(
                request=request,
                status=CNPGPromotionVerificationStatus.VERIFIED,
                verifier="live:cnpg-readback",
                checked_at=datetime.fromisoformat(
                    observed["checked_at"]
                ),
                reason="CNPG_AND_POSTGRES_PRIMARY_OBSERVED",
                observed_cluster_uid=observed["cluster_uid"],
                observed_primary_instance=(
                    observed["primary_instance"]
                ),
                primary_role_confirmed=True,
                operator_state_confirmed=True,
                evidence_reference=(
                    "live:cnpg-readback:" + request.operation_id
                ),
            )

            if observation.checked_at < previous.recorded_at:
                raise RuntimeError(
                    "Observation predates journal result"
                )

            self._assert_live_runtime()

            self._assert_persistent_fencing_interlock(
                request=request,
            )

            current = stage_service._history(
                operation,
                include_current=True,
            )

            if current != history:
                raise RuntimeError(
                    "CNPG journal changed during observation"
                )

            stage_service._assert_active(
                operation,
                current,
            )

            self._process_lock.assert_owned()

            entry = stage_service._journal.record_verification(
                request=request,
                attempt_id=operation.attempt_id,
                lock_acquired_at=operation.lock_acquired_at,
                execution=execution,
                observation=observation,
                verifier=verifier,
                expected_verifier="live:cnpg-readback",
                execution_evidence_reference=(
                    previous.execution_evidence_reference
                ),
                stage_evidence_repository=(
                    RecoveryStageEvidenceRepository(
                        connection=self._connection,
                        process_lock=self._process_lock,
                    )
                ),
            )

            if (
                entry.operation != operation
                or entry.status is not JournalStatus.VERIFIED
                or entry.revision != 3
            ):
                raise RuntimeError(
                    "Unexpected CNPG verification journal"
                )

            self._process_lock.assert_owned()

            return entry

        except Exception:
            self._process_lock.assert_owned()

            latest = (
                stage_service._journal._repository.get_latest(
                    operation.operation_id
                )
            )

            if (
                latest is not None
                and latest.operation == operation
                and latest.status.value in (
                    "RESULT_RECORDED",
                    "RECONCILE_REQUIRED",
                )
            ):
                stage_service.interrupt_stage(
                    request=request,
                    reason="CNPG_VERIFICATION_REVIEW_REQUIRED",
                )

            raise

