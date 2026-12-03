"""Isolated recovery worker runtime entry point."""

import argparse
import os
import signal
import sqlite3
import threading
from pathlib import Path





def run_runtime_cycle(
    worker,
    *,
    successor_targets=None,
    external_safety_config=None, dispatch_provider=None,
):
    """Reconcile existing owned execution before new validation."""

    import os
    from datetime import datetime

    from app.models.recovery import RecoveryStatus
    from app.models.recovery_execution_journal import (
        STAGE_ORDER,
        JournalStatus,
    )
    from app.db.recovery_execution_journal_repository import (
        RecoveryExecutionJournalRepository,
    )
    from app.db.recovery_orchestration_repository import (
        RecoveryOrchestrationRepository,
    )

    connection = worker._connection
    lock = worker._process_lock

    lock.assert_owned()

    if connection.in_transaction:
        raise RuntimeError("Idle connection required")

    if os.environ.get(
        "ELDERBERRY_AUTO_RECOVERY_ENABLED"
    ) != "true":
        raise PermissionError("Automatic recovery disabled")

    foreign_keys = connection.execute(
        "PRAGMA foreign_keys"
    ).fetchone()

    if (
        foreign_keys is None
        or len(foreign_keys) != 1
        or foreign_keys[0] != 1
    ):
        raise RuntimeError("Foreign keys required")

    rows = connection.execute("""
        SELECT o.operation_id,
               e.event_id,
               e.incident_id,
               e.status,
               l.acquired_at,
               e.failure_type
        FROM main.recovery_execution_operations AS o
        JOIN main.recovery_events AS e
          ON e.event_id = o.event_id
        JOIN main.recovery_execution_locks AS l
          ON l.event_id = e.event_id
        WHERE e.incident_status = 'OPEN'
          AND l.lock_name = 'GLOBAL_RECOVERY'
        ORDER BY o.requested_at
    """).fetchall()

    if not rows:

        held = connection.execute("""
            SELECT e.event_id,
                   e.incident_id,
                   l.acquired_at
            FROM main.recovery_events AS e
            JOIN main.recovery_execution_locks AS l
              ON l.event_id = e.event_id
            WHERE e.incident_status = 'OPEN'
              AND e.failure_type = 'SITE_OUTAGE'
              AND e.status = 'HOLD'
              AND l.lock_name = 'GLOBAL_RECOVERY'
        """).fetchall()

        if not held:
            return worker.run_live_validation()

        result = {
            "reason": "HELD_SAFETY_REVALIDATION_REQUIRED",
            "state_transition": None,
            "stage": None,
            "operation_id": None,
            "safety_observation": None,
            "dispatch_authorized": False,
            "promotion_authorized": False,
            "lock_release_authorized": False,
        }

        if len(held) != 1:
            result["reason"] = "HELD_CONTEXT_CONFLICT"
            return result

        event_id, incident_id, acquired = held[0]

        from app.services.live_infrastructure_provider import (
            build_live_provider,
        )

        from datetime import timezone

        started_at = datetime.now(timezone.utc)

        try:
            observed = build_live_provider().collect(
                incident_id
            )

            completed_at = datetime.now(timezone.utc)

            if observed.incident_id != incident_id:
                raise RuntimeError(
                    "Safety incident mismatch"
                )

            checks = {
                "recovery_site": observed.recovery_site,
                "replication": observed.replication,
                "standby_readiness": observed.standby_readiness,
                "primary_fencing": observed.primary_fencing,
            }

            timestamps = [
                observed.collected_at,
                *(
                    check.checked_at
                    for check in checks.values()
                ),
            ]

            for timestamp in timestamps:

                if (
                    timestamp.tzinfo is None
                    or timestamp.utcoffset() is None
                    or not (
                        started_at
                        <= timestamp
                        <= completed_at
                    )
                    or (
                        completed_at - timestamp
                    ).total_seconds() > 30
                ):
                    raise RuntimeError(
                        "Safety observation expired"
                    )

            if (
                completed_at - started_at
            ).total_seconds() > 30:
                raise RuntimeError(
                    "Safety collection deadline exceeded"
                )

            result["safety_observation"] = {
                name: {
                    "status": check.status.value,
                    "provider": check.provider,
                    "reason": check.reason,
                    "checked_at": check.checked_at.isoformat(),
                }
                for name, check in checks.items()
            }

        except Exception as error:

            result["reason"] = (
                "HELD_SAFETY_OBSERVATION_UNAVAILABLE:"
                + type(error).__name__
            )

            return result

        lock.assert_owned()

        if connection.in_transaction:
            raise RuntimeError(
                "Unexpected active transaction"
            )

        current = connection.execute("""
            SELECT e.event_id,
                   e.incident_id,
                   l.acquired_at
            FROM main.recovery_events AS e
            JOIN main.recovery_execution_locks AS l
              ON l.event_id = e.event_id
            WHERE e.incident_status = 'OPEN'
              AND e.failure_type = 'SITE_OUTAGE'
              AND e.status = 'HOLD'
              AND l.lock_name = 'GLOBAL_RECOVERY'
        """).fetchall()

        if current != held:
            result["reason"] = "HELD_CONTEXT_CHANGED"
            return result

        count = connection.execute("""
            SELECT COUNT(*)
            FROM main.recovery_execution_operations
            WHERE event_id = ?
        """, (event_id,)).fetchone()[0]

        if count != 0:
            result["reason"] = (
                "EXISTING_EXECUTION_REQUIRES_RECONCILIATION"
            )
            return result

        ready = all(
            checks[name].status.value == "PASS"
            for name in (
                "recovery_site",
                "replication",
                "standby_readiness",
            )
        )

        result["reason"] = (
            "HELD_SAFETY_READY_REENTRY_REQUIRED"
            if ready
            else "HELD_SAFETY_CONDITIONS_UNSATISFIED"
        )

        return result

    result = {
        "reason": "EXISTING_EXECUTION_REQUIRES_RECONCILIATION",
        "state_transition": None,
        "stage": None,
        "operation_id": None,
        "dispatch_authorized": False,
        "promotion_authorized": False,
        "lock_release_authorized": False,
    }

    contexts = {
        tuple(row[1:]) for row in rows
    }

    if len(contexts) != 1:
        result["reason"] = "RECOVERY_CONTEXT_CONFLICT"
        return result

    event_id, incident_id, status, acquired, failure = (
        next(iter(contexts))
    )

    if failure != "SITE_OUTAGE":
        result["reason"] = "UNSUPPORTED_RECOVERY_CONTEXT"
        return result

    if status == "HOLD":
        result["reason"] = "EXISTING_EXECUTION_HELD"
        return result

    if status not in (
        "VALIDATING",
        "RECOVERING",
        "VERIFYING",
    ):
        return result

    repository = RecoveryExecutionJournalRepository(
        connection=connection,
    )

    entries = []

    for row in rows:
        latest = repository.get_latest(row[0])

        if latest is None:
            result["reason"] = "EXECUTION_JOURNAL_MISSING"
            return result

        operation = latest.operation

        if (
            operation.operation_id != row[0]
            or operation.event_id != event_id
            or operation.incident_id != incident_id
            or operation.lock_acquired_at
                != datetime.fromisoformat(acquired)
            or operation.stage not in STAGE_ORDER
        ):
            result["reason"] = "EXECUTION_IDENTITY_MISMATCH"
            return result

        entries.append(latest)

    attempts = {
        entry.operation.attempt_id
        for entry in entries
    }

    if len(attempts) != 1:
        result["reason"] = "EXECUTION_ATTEMPT_CONFLICT"
        return result

    entries.sort(
        key=lambda entry: STAGE_ORDER.index(
            entry.operation.stage
        )
    )

    indexes = [
        STAGE_ORDER.index(entry.operation.stage)
        for entry in entries
    ]

    if indexes != list(range(len(entries))):
        result["reason"] = "EXECUTION_STAGE_ORDER_CONFLICT"
        return result

    latest = entries[-1]
    operation = latest.operation

    result["stage"] = operation.stage.value
    result["operation_id"] = operation.operation_id

    def finish():
        lock.assert_owned()

        if connection.in_transaction:
            raise RuntimeError("Unexpected active transaction")

        current = connection.execute("""
            SELECT e.status
            FROM main.recovery_events AS e
            JOIN main.recovery_execution_locks AS l
              ON l.event_id = e.event_id
            WHERE e.event_id = ?
              AND e.incident_id = ?
              AND e.incident_status = 'OPEN'
              AND l.lock_name = 'GLOBAL_RECOVERY'
              AND l.acquired_at = ?
        """, (
            event_id,
            incident_id,
            acquired,
        )).fetchone()

        if current is None:
            raise RuntimeError("Recovery ownership changed")

        if current[0] == "HOLD":
            result["state_transition"] = "HOLD"

        return result

    def hold(reason, *, expected_status=None):
        lock.assert_owned()

        if connection.in_transaction:
            raise RuntimeError("Idle connection required")

        current = connection.execute("""
            SELECT status
            FROM main.recovery_events
            WHERE event_id = ?
              AND incident_id = ?
              AND incident_status = 'OPEN'
        """, (
            event_id,
            incident_id,
        )).fetchone()

        if current is None:
            raise RuntimeError("Recovery context unavailable")

        if current[0] != "HOLD":

            required_status = (
                status if expected_status is None
                else expected_status
            )
            if current[0] != required_status:
                raise RuntimeError("Recovery state changed")

            states = RecoveryOrchestrationRepository(
                connection=connection,
                process_lock=lock,
            )

            states.transition_owned(
                event_id=event_id,
                incident_id=incident_id,
                attempt_id=operation.attempt_id,
                lock_acquired_at=operation.lock_acquired_at,
                expected_status=RecoveryStatus(required_status),
                new_status=RecoveryStatus.HOLD,
                reason=reason,
            )

        result["reason"] = reason

        return finish()

    if any(
        entry.status is not JournalStatus.VERIFIED
        for entry in entries[:-1]
    ):
        return hold("PREDECESSOR_VERIFICATION_REQUIRED")

    from app.services.recovery_runtime_context import (
        restore_runtime_context,
    )

    try:
        restored = restore_runtime_context(
            connection=connection,
            process_lock=lock,
            entry=latest,
        )

    except Exception:
        lock.assert_owned()

        if connection.in_transaction:
            raise

        return hold(
            "DURABLE_RUNTIME_CONTEXT_REVIEW_REQUIRED"
        )

    if (
        restored.entry != latest
        or restored.dispatch_authorized is not False
        or restored.promotion_authorized is not False
        or restored.retry_authorized is not False
        or restored.lock_release_authorized is not False
    ):
        return hold(
            "DURABLE_RUNTIME_AUTHORITY_CONFLICT"
        )

    result["request_restored"] = True

    if latest.status is JournalStatus.VERIFIED:
        import os

        if os.environ.get(
            "ELDERBERRY_AUTO_EXECUTION_ENABLED"
        ) != "true":
            result["reason"] = (
                "VERIFIED_STAGE_ADVANCEMENT_REQUIRED"
            )
            return finish()

        lock.assert_owned()

        try:
            worker._assert_external_service_live_interlock(
                request=restored.request,
            )
        except PermissionError as exc:
            if str(exc) != (
                "EXTERNAL_SERVICE_PERSISTENT_FENCING_REQUIRED"
            ):
                raise

            result["reason"] = (
                "VERIFIED_STAGE_PERSISTENT_FENCING_REQUIRED"
            )
            return finish()

        index = STAGE_ORDER.index(operation.stage)

        target_fields = None
        final_config = None

        if index == len(STAGE_ORDER) - 1:
            from app.services.external_service_safety import (
                ExternalServiceSafetyConfig,
            )

            if type(external_safety_config) is not ExternalServiceSafetyConfig:
                result["reason"] = (
                    "VERIFIED_STAGE_TARGET_CONTEXT_REQUIRED"
                )
                return finish()

            final_config = external_safety_config

            if (
                final_config.target != restored.request.target
                or final_config.required_consecutive_successes
                    != restored.request.required_consecutive_successes
                or final_config.minimum_probe_interval_seconds
                    != restored.request.minimum_probe_interval_seconds
                or final_config.verification_window_seconds
                    != restored.request.verification_window_seconds
            ):
                result["reason"] = (
                    "VERIFIED_STAGE_TRUST_CONFIG_MISMATCH"
                )
                return finish()

        else:
            if type(successor_targets) is not dict:
                result["reason"] = (
                    "VERIFIED_STAGE_TARGET_CONTEXT_REQUIRED"
                )
                return finish()

            target_fields = successor_targets.get(
                STAGE_ORDER[index + 1].value
            )

            if type(target_fields) is not dict:
                result["reason"] = (
                    "VERIFIED_STAGE_TARGET_CONTEXT_REQUIRED"
                )
                return finish()

            target_fields = dict(target_fields)

        lock.assert_owned()

        if connection.in_transaction:
            raise RuntimeError("Idle connection required")

        if repository.get_latest(operation.operation_id) != latest:
            raise RuntimeError("Verified runtime context changed")

        try:
            advanced = worker.run_verified_successor_cycle(
                request=restored.request,
                stage_service=restored.stage_service,
                target_fields=target_fields,
                external_safety_config=final_config,
            )
        except (PermissionError, RuntimeError, ValueError):
            # A promotion-to-write construction failure must
            # not authorize another mutation or erase VERIFIED.
            if operation.stage != STAGE_ORDER[1]:
                raise

            lock.assert_owned()

            if connection.in_transaction:
                raise

            if repository.get_latest(
                operation.operation_id
            ) != latest:
                raise

            if tuple(
                repository.list_locked_operations()
            ) != tuple(entries):
                # Advancement may already have committed.
                # Do not classify it as a precommit failure.
                raise

            return hold(
                "POSTGRES_SUCCESSOR_REVIEW_REQUIRED"
            )

        lock.assert_owned()

        if connection.in_transaction:
            raise RuntimeError("Unfinished advancement transaction")

        if (
            advanced["operation_id"] != operation.operation_id
            or advanced["stage"] != operation.stage.value
            or advanced["automatic_retry_authorized"] is not False
        ):
            raise RuntimeError("Unexpected advancement result")

        outcome = advanced["result"]

        if outcome["retry_authorized"] is not False:
            raise RuntimeError("Unexpected retry authority")

        if index == len(STAGE_ORDER) - 1:
            if (
                outcome["completed"] is not True
                or outcome["next_intent"] is not None
                or outcome["state"].status is not RecoveryStatus.COMPLETED
            ):
                raise RuntimeError("Unexpected finalization result")

            saved = connection.execute("""
                SELECT status
                FROM main.recovery_events
                WHERE event_id = ?
                  AND incident_id = ?
                  AND incident_status = 'OPEN'
            """, (event_id, incident_id)).fetchone()

            remaining = connection.execute("""
                SELECT COUNT(*)
                FROM main.recovery_execution_locks
                WHERE lock_name = 'GLOBAL_RECOVERY'
            """).fetchone()[0]

            if (
                saved is None
                or tuple(saved) != ("COMPLETED",)
                or remaining != 0
            ):
                raise RuntimeError("Finalization readback mismatch")

            if repository.get_latest(operation.operation_id) != latest:
                raise RuntimeError("Final journal changed")

            result["reason"] = "VERIFIED_RECOVERY_COMPLETED"
            result["state_transition"] = "COMPLETED"
            result["completed"] = True

            return result

        successor = outcome["next_intent"]

        if (
            outcome["completed"] is not False
            or successor is None
            or successor.status is not JournalStatus.INTENT_RECORDED
            or successor.revision != 0
            or successor.operation.stage != STAGE_ORDER[index + 1]
            or successor.operation.event_id != event_id
            or successor.operation.incident_id != incident_id
            or successor.operation.attempt_id != operation.attempt_id
            or successor.operation.lock_acquired_at
                != operation.lock_acquired_at
            or successor.operation.predecessor_operation_ids
                != tuple(
                    entry.operation.operation_id
                    for entry in entries
                )
            or repository.get_latest(
                successor.operation.operation_id
            ) != successor
        ):
            raise RuntimeError("Successor runtime readback mismatch")

        expected_state = {
            0: "RECOVERING",
            3: "VERIFYING",
        }.get(index, status)

        current = connection.execute("""
            SELECT e.status
            FROM main.recovery_events AS e
            JOIN main.recovery_execution_locks AS l
              ON l.event_id = e.event_id
            WHERE e.event_id = ?
              AND e.incident_id = ?
              AND e.incident_status = 'OPEN'
              AND l.lock_name = 'GLOBAL_RECOVERY'
              AND l.acquired_at = ?
        """, (event_id, incident_id, acquired)).fetchone()

        if (
            current is None
            or tuple(current) != (expected_state,)
        ):
            raise RuntimeError("Successor state readback mismatch")

        result["reason"] = "VERIFIED_STAGE_SUCCESSOR_RECORDED"
        result["next_operation_id"] = successor.operation.operation_id
        result["next_stage"] = successor.operation.stage.value
        result["completed"] = False

        if expected_state != status:
            result["state_transition"] = expected_state

        if dispatch_provider is not None:
            try:
                from app.services.recovery_dispatch_context import (
                    dispatch_new_successor,
                )

                if not callable(dispatch_provider):
                    raise TypeError("Invalid dispatch provider")

                lock.assert_owned()

                dependencies = dispatch_provider(
                    successor=successor,
                    connection=connection,
                    process_lock=lock,
                )

                if (
                    type(dependencies) is not dict
                    or set(dependencies) not in (
                        {"safety_service", "probe"},
                        {
                            "safety_service",
                            "probe",
                            "verification_provider",
                        },
                    )
                ):
                    raise TypeError(
                        "Invalid dispatch dependencies"
                    )

                verification_provider = dependencies.get(
                    "verification_provider"
                )

                if (
                    "verification_provider" in dependencies
                    and not callable(verification_provider)
                ):
                    raise TypeError(
                        "Invalid verification provider"
                    )

                lock.assert_owned()

                if connection.in_transaction:
                    raise RuntimeError(
                        "Unfinished dependency provider transaction"
                    )

                dispatched = dispatch_new_successor(
                    worker=worker,
                    successor=successor,
                    repository=repository,
                    connection=connection,
                    process_lock=lock,
                    safety_service=dependencies["safety_service"],
                    probe=dependencies["probe"],
                )

                lock.assert_owned()

                if connection.in_transaction:
                    raise RuntimeError(
                        "Unfinished successor dispatch transaction"
                    )

                result["reason"] = (
                    "VERIFIED_STAGE_SUCCESSOR_PROCESSED"
                )

                result["dispatch_action"] = (
                    dispatched["processed_action"]
                )

                if verification_provider is not None:
                    from app.services.recovery_dispatch_context import (
                        verify_dispatched_successor,
                    )

                    submitted = repository.get_latest(
                        successor.operation.operation_id
                    )

                    if (
                        successor.operation.stage
                            in STAGE_ORDER[1:4]
                        and submitted is not None
                        and submitted.operation
                            == successor.operation
                        and submitted.status
                            is JournalStatus.RESULT_RECORDED
                        and submitted.revision == 2
                    ):
                        lock.assert_owned()

                        if connection.in_transaction:
                            raise RuntimeError(
                                "Idle verification connection required"
                            )

                        verification = verification_provider(
                            successor=successor,
                            submitted=submitted,
                            dispatch_result=dispatched,
                        )

                        if (
                            type(verification) is not dict
                            or set(verification) != {
                                "verifier",
                                "execution",
                                "expected_system_identifier",
                            }
                        ):
                            raise TypeError(
                                "Invalid verification dependencies"
                            )

                        verified = verify_dispatched_successor(
                            worker=worker,
                            successor=successor,
                            repository=repository,
                            connection=connection,
                            process_lock=lock,
                            verifier=verification["verifier"],
                            execution=verification["execution"],
                            expected_system_identifier=(
                                verification[
                                    "expected_system_identifier"
                                ]
                            ),
                        )

                        result["reason"] = (
                            "VERIFIED_STAGE_SUCCESSOR_VERIFIED"
                        )

                        result["verification_action"] = (
                            verified["processed_action"]
                        )
            except Exception:
                lock.assert_owned()
                if connection.in_transaction:
                    raise RuntimeError(
                        "Unresolved execution transaction"
                    )
                return hold(
                    "SUCCESSOR_EXECUTION_REVIEW_REQUIRED",
                    expected_status=expected_state,
                )

        return finish()

    if (
        latest.status in (
            JournalStatus.INTENT_RECORDED,
            JournalStatus.RECONCILE_REQUIRED,
            JournalStatus.HOLD,
        )
        or (
            operation.stage == STAGE_ORDER[3]
            and latest.status in (
                JournalStatus.DISPATCHING,
                JournalStatus.RESULT_RECORDED,
            )
        )
    ):
        reason = (
            operation.stage.value
            + "_EXECUTION_REVIEW_REQUIRED"
        )

        lock.assert_owned()

        restored.stage_service.interrupt_stage(
            request=restored.request,
            reason=reason,
        )

        lock.assert_owned()

        if connection.in_transaction:
            raise RuntimeError(
                "Unexpected interruption transaction"
            )

        saved = repository.get_latest(
            operation.operation_id
        )

        if (
            saved is None
            or saved.operation != operation
            or saved.status is not JournalStatus.HOLD
        ):
            raise RuntimeError(
                "Durable interruption incomplete"
            )

        result["reason"] = reason
        result["journal_hold_recorded"] = True
        result["automatic_retry_authorized"] = False

        completed = finish()

        if completed["state_transition"] != "HOLD":
            raise RuntimeError(
                "Interruption state transition incomplete"
            )

        return completed

    if (
        operation.stage == STAGE_ORDER[0]
        and status == "VALIDATING"
    ):
        decision = worker.recover_aws_submission(
            operation_id=operation.operation_id,
        )

        result["reason"] = decision.reason

        if (
            decision.reason == "AWS_RECEIPT_RECOVERY_CONFIRMED"
            and decision.update_id
            and decision.receipt_persisted is True
            and decision.journal_result_persisted is True
        ):
            lock.assert_owned()

            if connection.in_transaction:
                raise RuntimeError(
                    "Idle connection required"
                )

            if os.environ.get(
                "ELDERBERRY_AUTO_RECOVERY_ENABLED"
            ) != "true":
                raise PermissionError(
                    "Automatic recovery disabled"
                )

            import boto3

            from app.services.aws_client_factory import (
                create_aws_read_clients,
            )

            from botocore.exceptions import (
                BotoCoreError,
                ClientError,
            )

            clients = None

            try:
                clients = create_aws_read_clients(
                    session=boto3.Session(
                        region_name="ap-northeast-2",
                    ),
                )

                continued = worker.continue_aws_fencing(
                    operation_id=operation.operation_id,
                    read_clients=clients,
                )

                result["reason"] = continued.reason

            except (BotoCoreError, ClientError):
                lock.assert_owned()

                if connection.in_transaction:
                    raise

                return hold(
                    "AWS_FENCING_OBSERVATION_UNAVAILABLE"
                )

            finally:
                if clients is not None:
                    clients.close()

        return finish()

    if (
        operation.stage == STAGE_ORDER[1]
        and status == "RECOVERING"
    ):
        try:
            decision = worker.recover_cnpg_submission(
                operation_id=operation.operation_id,
            )

        except RuntimeError:
            if connection.in_transaction:
                raise

            return hold(
                "CNPG_SUBMISSION_REVIEW_REQUIRED"
            )

        result["reason"] = decision.reason
        return finish()

    return hold(
        operation.stage.value
        + "_RECONCILIATION_REQUIRED"
    )




def main(*, runtime_config=None, dispatch_provider=None):
    from app.services.recovery_runtime_config import (
        runtime_cycle_kwargs,
    )

    runtime_cycle_kwargs(runtime_config)

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--lock-directory",
        required=True,
    )

    parser.add_argument(
        "--interval",
        type=float,
        default=5.0,
    )

    parser.add_argument(
        "--max-cycles",
        type=int,
        default=0,
    )

    args = parser.parse_args()

    if not 1 <= args.interval <= 60:
        raise ValueError("Invalid polling interval")

    if args.max_cycles < 0:
        raise ValueError("Invalid cycle limit")

    raw_database = os.environ.get(
        "ELDERBERRY_DB_PATH"
    )

    if not raw_database:
        raise RuntimeError(
            "Explicit database path required"
        )

    raw_path = Path(raw_database)

    if not raw_path.is_absolute():
        raise PermissionError(
            "Absolute database path required"
        )

    database = raw_path.resolve(strict=True)

    if database != raw_path or raw_path.is_symlink():
        raise PermissionError(
            "Canonical database path required"
        )

    integration_database = (
        Path.home()
        / "elderberry-recovery-integration"
        / "runtime"
        / "integration-recovery.db"
    )

    isolated_database = (
        database.parent.parent == Path("/tmp")
        and database.parent.name.startswith(
            "pytest-elderberry-"
        )
        and database.name == "recovery.sqlite3"
    )

    if (
        not database.is_file()
        or not (
            isolated_database
            or database == integration_database
        )
    ):
        raise PermissionError(
            "Unauthorized worker database"
        )

    if database == integration_database:
        if os.environ.get(
            "ELDERBERRY_AUTO_RECOVERY_ENABLED"
        ) == "true":
            raise PermissionError(
                "Live mutation backend not ready"
            )

    lock_directory = Path(
        args.lock_directory
    ).resolve()

    if lock_directory != database.parent / "locks":
        raise PermissionError(
            "Unexpected lock directory"
        )

    if not lock_directory.is_dir():
        raise RuntimeError(
            "Existing lock directory required"
        )

    if os.environ.get(
        "ELDERBERRY_AUTO_RECOVERY_ENABLED"
    ) != "true":

        print(
            "Worker policy: DISABLED",
            flush=True,
        )

        return 0

    from app.core.recovery_process_lock import (
        RecoveryProcessLock,
        RecoveryProcessLockBusy,
    )

    from app.services.automatic_recovery_worker import (
        AutomaticRecoveryWorker,
    )

    stopping = threading.Event()

    def request_stop(signum, frame):
        stopping.set()

    signal.signal(
        signal.SIGTERM,
        request_stop,
    )

    signal.signal(
        signal.SIGINT,
        request_stop,
    )

    process_lock = RecoveryProcessLock(
        lock_directory
    )

    connection = sqlite3.connect(
        str(database),
        timeout=5,
    )

    connection.execute(
        "PRAGMA foreign_keys=ON"
    )

    try:

        try:

            process_lock.acquire()

        except RecoveryProcessLockBusy:

            print(
                "Worker runtime: LOCK_BUSY",
                flush=True,
            )

            return 17

        try:

            worker = (
                AutomaticRecoveryWorker.start_runtime(
                    connection=connection,
                    process_lock=process_lock,
                )
            )

            print(
                "Worker runtime: STARTED",
                flush=True,
            )

            cycles = 0

            while not stopping.is_set():

                if os.environ.get(
                    "ELDERBERRY_AUTO_RECOVERY_ENABLED"
                ) != "true":

                    print(
                        "Worker policy: DISABLED",
                        flush=True,
                    )

                    break

                process_lock.assert_owned()

                if connection.in_transaction:
                    raise RuntimeError(
                        "Unexpected active transaction"
                    )

                result = run_runtime_cycle(worker, **runtime_cycle_kwargs(runtime_config), dispatch_provider=dispatch_provider)

                cycles += 1

                print(
                    "Cycle:",
                    cycles,
                    "Decision:",
                    result["reason"],
                    flush=True,
                )

                transition = result["state_transition"]

                if transition is not None:

                    print(
                        "State transition:",
                        (transition if isinstance(transition, str) else transition.status.value),
                        flush=True,
                    )

                if any(
                    result[name] is not False
                    for name in (
                        "dispatch_authorized",
                        "promotion_authorized",
                        "lock_release_authorized",
                    )
                ):
                    raise RuntimeError(
                        "Unexpected execution authority"
                    )

                if connection.in_transaction:
                    raise RuntimeError(
                        "Unfinished worker transaction"
                    )

                process_lock.assert_owned()

                if (
                    args.max_cycles
                    and cycles >= args.max_cycles
                ):
                    break

                stopping.wait(args.interval)

        finally:

            process_lock.release()

        print(
            "Worker runtime: STOPPED",
            flush=True,
        )

    finally:

        connection.close()

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
