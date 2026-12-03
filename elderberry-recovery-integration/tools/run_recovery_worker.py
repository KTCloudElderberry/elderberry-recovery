"""Isolated recovery worker runtime entry point."""

import argparse
import os
import signal
import sqlite3
import threading
from pathlib import Path






def process_approved_retry(
    *,
    worker,
    connection,
    lock,
    approval,
    confirmations,
    baseline,
    manual_fencing_target,
    cnpg_target,
    safety_observation,
    safety_started_at,
    dispatch_provider,
    result,
    hold,
    STAGE_ORDER,
    JournalStatus,
    aws_session=None,
):
    """Process a prepared retry through the existing successor path."""

    from app.services.recovery_retry_handoff import (
        prepare_retry_handoff,
    )

    from app.services.recovery_bound_runtime import (
        BoundRuntimeProvider,
    )

    lock.assert_owned()

    if connection.in_transaction:
        raise RuntimeError("Idle connection required")

    if (
        os.environ.get(
            "ELDERBERRY_AUTO_RECOVERY_ENABLED"
        ) != "true"
        or os.environ.get(
            "ELDERBERRY_AUTO_EXECUTION_ENABLED"
        ) != "true"
    ):
        raise PermissionError("Automatic recovery disabled")

    if type(dispatch_provider) is not BoundRuntimeProvider:
        raise PermissionError("Bound runtime required")

    if not callable(hold):
        raise TypeError("Recovery hold handler required")

    handoff = prepare_retry_handoff(
        connection=connection,
        process_lock=lock,
        approval=approval,
        confirmations=confirmations,
        baseline=baseline,
        manual_fencing_target=manual_fencing_target,
        cnpg_target=cnpg_target,
        safety_observation=safety_observation,
        safety_started_at=safety_started_at,
        aws_session=aws_session,
    )

    if handoff["handoff_prepared"] is not True:
        raise PermissionError("Retry handoff incomplete")

    for key in (
        "dispatch_performed",
        "execution_authorized",
        "promotion_authorized",
    ):
        if handoff[key] is not False:
            raise PermissionError(
                "Unexpected retry handoff authority"
            )

    successor = handoff["successor_entry"]
    manual = handoff["manual_entry"]
    repository = handoff["repository"]

    lock.assert_owned()

    if connection.in_transaction:
        raise RuntimeError("Unfinished retry transaction")

    result["state_transition"] = "HOLD_TO_RECOVERING"
    result["stage"] = successor.operation.stage.value
    result["operation_id"] = successor.operation.operation_id
    result["manual_fencing_operation_id"] = (
        manual.operation.operation_id
    )
    result["retry_attempt_id"] = successor.operation.attempt_id

    generation = successor.operation.lock_acquired_at

    if hasattr(generation, "isoformat"):
        generation = generation.isoformat()

    if (
        successor.operation.event_id != approval.event_id
        or successor.operation.incident_id != approval.incident_id
        or not isinstance(generation, str)
        or not generation
        or generation == approval.previous_lock_acquired_at
        or successor.operation.attempt_id
            == approval.previous_attempt_id
    ):
        raise RuntimeError("Invalid committed retry ownership")

    result["retry_ownership"] = {
        "event_id": successor.operation.event_id,
        "incident_id": successor.operation.incident_id,
        "attempt_id": successor.operation.attempt_id,
        "lock_acquired_at": generation,
    }
    result["reason"] = "RETRY_CNPG_INTENT_PREPARED"

    def retry_hold(reason, *, expected_status=None):
        from app.models.recovery import RecoveryStatus
        from app.db.recovery_orchestration_repository import (
            RecoveryOrchestrationRepository,
        )

        lock.assert_owned()

        if connection.in_transaction:
            raise RuntimeError("Idle connection required")

        operation = successor.operation

        generation = operation.lock_acquired_at

        if hasattr(generation, "isoformat"):
            generation = generation.isoformat()

        current = connection.execute("""
            SELECT e.status
            FROM main.recovery_events e
            JOIN main.recovery_execution_locks l
              ON l.event_id = e.event_id
            JOIN main.recovery_execution_operations o
              ON o.event_id = e.event_id
             AND o.incident_id = e.incident_id
             AND o.lock_acquired_at = l.acquired_at
            WHERE e.event_id = ?
              AND e.incident_id = ?
              AND e.incident_status = 'OPEN'
              AND e.failure_type = 'SITE_OUTAGE'
              AND l.lock_name = 'GLOBAL_RECOVERY'
              AND l.acquired_at = ?
              AND o.operation_id = ?
              AND o.attempt_id = ?
        """, (
            operation.event_id,
            operation.incident_id,
            generation,
            operation.operation_id,
            operation.attempt_id,
        )).fetchall()

        if len(current) != 1:
            raise RuntimeError(
                "Retry recovery ownership changed"
            )

        if current[0][0] != "HOLD":

            if expected_status not in (
                None,
                "RECOVERING",
            ):
                raise RuntimeError(
                    "Unexpected retry recovery state"
                )

            if current[0][0] != "RECOVERING":
                raise RuntimeError(
                    "Retry recovery state changed"
                )

            states = RecoveryOrchestrationRepository(
                connection=connection,
                process_lock=lock,
            )

            states.transition_owned(
                event_id=operation.event_id,
                incident_id=operation.incident_id,
                attempt_id=operation.attempt_id,
                lock_acquired_at=operation.lock_acquired_at,
                expected_status=RecoveryStatus("RECOVERING"),
                new_status=RecoveryStatus.HOLD,
                reason=reason,
            )

        lock.assert_owned()

        result["reason"] = reason
        result["state_transition"] = "HOLD"

        return result

    processed = process_fresh_successor(
        worker=worker,
        successor=successor,
        repository=repository,
        connection=connection,
        lock=lock,
        dispatch_provider=dispatch_provider,
        result=result,
        hold=retry_hold,
        expected_state="RECOVERING",
        STAGE_ORDER=STAGE_ORDER,
        JournalStatus=JournalStatus,
    )

    if processed is None:
        return result

    if processed is not result:
        raise RuntimeError("Unexpected retry result identity")

    return processed



def process_fresh_successor(
    *,
    worker,
    successor,
    repository,
    connection,
    lock,
    dispatch_provider,
    result,
    hold,
    expected_state,
    STAGE_ORDER,
    JournalStatus,
):
    """Process only a freshly committed successor.

    The caller must validate the durable journal,
    active recovery context and persistent fencing.
    """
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
        except Exception as error:
            import traceback

            print(
                "SUCCESSOR EXECUTION ERROR:",
                type(error).__name__,
                flush=True,
            )

            current_error = error
            while current_error is not None:
                print(
                    "ERROR TYPE:",
                    type(current_error).__name__,
                    flush=True,
                )

                for frame in traceback.extract_tb(
                    current_error.__traceback__
                ):
                    print(
                        Path(frame.filename).name,
                        frame.lineno,
                        frame.name,
                        flush=True,
                    )

                current_error = current_error.__cause__

            lock.assert_owned()
            if connection.in_transaction:
                raise RuntimeError(
                    "Unresolved execution transaction"
                )
            return hold(
                "SUCCESSOR_EXECUTION_REVIEW_REQUIRED",
                expected_status=expected_state,
            )

    return None


def run_runtime_cycle(
    worker,
    *,
    successor_targets=None,
    external_safety_config=None, dispatch_provider=None,
    manual_fencing_target=None,
    cnpg_target=None,
    retry_provider=None,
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
          AND o.lock_acquired_at = l.acquired_at
        ORDER BY o.requested_at
    """).fetchall()

    if retry_provider is not None and not rows:
        raise PermissionError(
            "Retry requires existing owned execution"
        )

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

        from app.services.manual_fencing_worker import (
            collect_held_fencing_evidence,
        )

        result["manual_fencing_observation"] = None

        from app.services.postgres_lineage_selection import (
            select_lineage_baseline,
        )

        target = manual_fencing_target

        try:
            if type(target) is not dict or set(target) != {
                "fencing_target_id",
                "cluster_uid",
                "database_target_id",
            }:
                raise RuntimeError("Trusted target unavailable")

            event = connection.execute("""
                SELECT detected_at
                FROM main.recovery_events
                WHERE event_id = ?
                  AND incident_id = ?
                  AND incident_status = 'OPEN'
                  AND status = 'HOLD'
            """, (event_id, incident_id)).fetchone()

            if event is None:
                raise RuntimeError("Held event unavailable")

            history = connection.execute("""
                SELECT detected_at, received_at
                FROM main.diagnosis_event_history
                WHERE incident_id = ?
                  AND recovery_event_id = ?
                  AND failure_type = 'SITE_OUTAGE'
            """, (incident_id, event_id)).fetchall()

            matching = [
                row for row in history
                if datetime.fromisoformat(row[0])
                == datetime.fromisoformat(event[0])
            ]

            if len(matching) != 1:
                raise RuntimeError("Diagnosis chronology ambiguous")

            from app.db.postgres_lineage_repository import (
                PostgresLineageRepository,
            )

            repository = PostgresLineageRepository(
                connection=connection,
                process_lock=lock,
            )

            repository._guard()
            repository._assert_schema()

            connection.execute("""
                CREATE TABLE IF NOT EXISTS
                    manual_fencing_baseline_bindings (
                    event_id TEXT PRIMARY KEY,
                    incident_id TEXT NOT NULL,
                    lock_acquired_at TEXT NOT NULL,
                    baseline_id TEXT NOT NULL,
                    FOREIGN KEY(event_id)
                        REFERENCES recovery_events(event_id),
                    FOREIGN KEY(baseline_id)
                        REFERENCES recovery_postgres_lineage_baselines(
                            baseline_id
                        )
                )
            """)

            for action in ("UPDATE", "DELETE"):
                connection.execute(f"""
                    CREATE TRIGGER IF NOT EXISTS
                        manual_fencing_binding_no_{action.lower()}
                    BEFORE {action}
                    ON manual_fencing_baseline_bindings
                    BEGIN
                        SELECT RAISE(ABORT, 'Immutable baseline binding');
                    END
                """)

            saved = connection.execute("""
                SELECT incident_id, lock_acquired_at, baseline_id
                FROM main.manual_fencing_baseline_bindings
                WHERE event_id = ?
            """, (event_id,)).fetchone()

            if saved is not None:
                if tuple(saved[:2]) != (incident_id, acquired):
                    raise PermissionError("Baseline binding conflict")

                baseline = repository.load(
                    baseline_id=saved[2],
                    **target,
                )

            else:
                baseline = select_lineage_baseline(
                    connection=connection,
                    process_lock=lock,
                    detected_at=event[0],
                    received_at=(
                        datetime.strptime(
                            matching[0][1],
                            "%Y-%m-%d %H:%M:%S",
                        ).replace(
                            tzinfo=timezone.utc
                        ).isoformat()
                        if datetime.fromisoformat(
                            matching[0][1]
                        ).tzinfo is None
                        else matching[0][1]
                    ),
                    lock_acquired_at=acquired,
                    max_baseline_age_seconds=3600,
                    **target,
                )

                lock.assert_owned()

                connection.execute("BEGIN IMMEDIATE")

                try:
                    current_binding = connection.execute("""
                        SELECT e.event_id, e.incident_id, l.acquired_at
                        FROM main.recovery_events AS e
                        JOIN main.recovery_execution_locks AS l
                          ON l.event_id = e.event_id
                        WHERE e.event_id = ?
                          AND e.incident_id = ?
                          AND e.incident_status = 'OPEN'
                          AND e.status = 'HOLD'
                          AND e.failure_type = 'SITE_OUTAGE'
                          AND l.lock_name = 'GLOBAL_RECOVERY'
                    """, (event_id, incident_id)).fetchone()

                    if current_binding is None or tuple(
                        current_binding
                    ) != (event_id, incident_id, acquired):
                        raise PermissionError("Recovery context changed")

                    connection.execute("""
                        INSERT INTO main.manual_fencing_baseline_bindings
                        VALUES (?, ?, ?, ?)
                    """, (
                        event_id,
                        incident_id,
                        acquired,
                        baseline.baseline_id,
                    ))

                    lock.assert_owned()
                    connection.commit()

                except BaseException:
                    connection.rollback()
                    raise

        except Exception as error:
            result["reason"] = (
                "MANUAL_FENCING_BASELINE_UNAVAILABLE:"
                + type(error).__name__
            )
            return result

        started_at = datetime.now(timezone.utc)

        try:
            import boto3

            observed = build_live_provider(
                aws_session=boto3.Session(
                    region_name="ap-northeast-2",
                ),
            ).collect(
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

        from app.services.persistent_fencing_interlock import (
            load_administrator_confirmation,
        )

        confirmation = load_administrator_confirmation(
            connection=connection,
            process_lock=lock,
            event_id=event_id,
            incident_id=incident_id,
        )

        result["administrator_fencing_confirmation"] = confirmation

        try:
            result["manual_fencing_observation"] = (
                collect_held_fencing_evidence(
                    connection=connection,
                    process_lock=lock,
                    event_id=event_id,
                    incident_id=incident_id,
                    baseline_id=baseline.baseline_id,
                    aws_session=boto3.Session(
                        region_name="ap-northeast-2",
                    ),
                    **(
                        {"administrator_confirmed": True}
                        if confirmation is not None else {}
                    ),
                    **target,
                )
            )

        except Exception as error:
            result["reason"] = (
                "MANUAL_FENCING_EVIDENCE_UNAVAILABLE:"
                + type(error).__name__
            )
            return result

        ready = all(
            checks[name].status.value == "PASS"
            for name in (
                "recovery_site",
                "replication",
                "standby_readiness",
                "primary_fencing",
            )
        )

        manual = result["manual_fencing_observation"]

        if confirmation is not None:
            if manual.get("status") == "FAIL":
                result["reason"] = "MANUAL_FENCING_OBSERVATION_FAILED"
            elif manual.get("aws_checks_complete") is not True:
                result["reason"] = "MANUAL_FENCING_AWS_UNCONFIRMED"
            elif manual["historical_wal_satisfied"] is not True:
                result["reason"] = "MANUAL_FENCING_WAL_UNCONFIRMED"
            elif checks["replication"].status.value not in (
                "PASS", "UNKNOWN",
            ):
                result["reason"] = "MANUAL_REPLICATION_FAILED"
            elif not all(
                checks[name].status.value == "PASS"
                for name in (
                    "recovery_site",
                    "standby_readiness",
                )
            ):
                result["reason"] = "HELD_SAFETY_CONDITIONS_UNSATISFIED"
            else:
                import os as recovery_env

                from app.services.manual_recovery_entry_policy import (
                    assess_manual_recovery_entry,
                )

                from app.services.manual_fencing_authority import (
                    load_bound_manual_fencing_authority,
                )

                manual_authority = load_bound_manual_fencing_authority(
                    connection=connection,
                    process_lock=lock,
                    event_id=event_id,
                    incident_id=incident_id,
                )

                lock.assert_owned()

                result["manual_fencing_authority"] = {
                    "accepted": manual_authority.accepted,
                    "reason": manual_authority.reason,
                    "authority": manual_authority.authority,
                    "independently_verified": False,
                    "execution_authorized": False,
                }

                decision = assess_manual_recovery_entry(
                    administrator_confirmed=True,
                    historical_wal_satisfied=(
                        manual["historical_wal_satisfied"] is True
                    ),
                    recovery_site_ready=(
                        checks["recovery_site"].status.value == "PASS"
                    ),
                    replication_ready=(
                        checks["replication"].status.value == "PASS"
                    ),
                    standby_ready=(
                        checks["standby_readiness"].status.value == "PASS"
                    ),
                    persistent_fencing_verified=False,
                    automatic_recovery_enabled=(
                        recovery_env.environ.get(
                            "ELDERBERRY_AUTO_RECOVERY_ENABLED"
                        ) == "true"
                    ),
                    automatic_execution_enabled=(
                        recovery_env.environ.get(
                            "ELDERBERRY_AUTO_EXECUTION_ENABLED"
                        ) == "true"
                    ),
                )

                result["manual_recovery_entry"] = {
                    "ready": decision.ready,
                    "reason": decision.reason,
                    "dispatch_authorized": False,
                    "promotion_authorized": False,
                }

                # Administrator attestation is a separate
                # recovery authority, not independent verification.
                manual_entry_ready = (
                    manual_authority.accepted is True
                    and manual_authority.authority
                        == "ADMINISTRATOR_ATTESTATION"
                    and manual_authority.independently_verified
                        is False
                    and manual_authority.execution_authorized
                        is False
                    and recovery_env.environ.get(
                        "ELDERBERRY_AUTO_RECOVERY_ENABLED"
                    ) == "true"
                    and recovery_env.environ.get(
                        "ELDERBERRY_AUTO_EXECUTION_ENABLED"
                    ) == "true"
                )

                result["manual_recovery_entry"] = {
                    "ready": manual_entry_ready,
                    "authority": manual_authority.authority,
                    "independently_verified": False,
                    "dispatch_authorized": False,
                    "promotion_authorized": False,
                }

                from app.services.recovery_bound_runtime import (
                    BoundRuntimeProvider,
                )

                if (
                    cnpg_target is None
                    and successor_targets is not None
                ):
                    cnpg_target = successor_targets.get(
                        STAGE_ORDER[1].value
                    )

                manual_successor_runtime_connected = (
                    type(dispatch_provider) is BoundRuntimeProvider
                    and type(cnpg_target) is dict
                    and bool(cnpg_target)
                )

                if not manual_authority.accepted:
                    result["reason"] = manual_authority.reason

                elif not manual_entry_ready:
                    result["reason"] = (
                        "MANUAL_RECOVERY_EXECUTION_DISABLED"
                    )

                elif not manual_successor_runtime_connected:
                    result["reason"] = (
                        "MANUAL_SUCCESSOR_RUNTIME_NOT_CONNECTED"
                    )

                else:
                    from app.services.manual_recovery_reentry import (
                        prepare_manual_recovery_reentry,
                    )

                    try:
                        lock.assert_owned()

                        manual_entry, successor_entry = (
                            prepare_manual_recovery_reentry(
                                connection=connection,
                                process_lock=lock,
                                event_id=event_id,
                                incident_id=incident_id,
                                lock_acquired_at=(
                                    datetime.fromisoformat(acquired)
                                ),
                                manual_fencing_target=target,
                                cnpg_target=cnpg_target,
                                safety_observation=observed,
                                safety_started_at=started_at,
                                manual_observation=manual,
                            )
                        )

                        result["state_transition"] = (
                            "HOLD_TO_RECOVERING"
                        )

                        result["stage"] = (
                            successor_entry.operation.stage.value
                        )

                        result["operation_id"] = (
                            successor_entry.operation.operation_id
                        )

                        result["manual_fencing_operation_id"] = (
                            manual_entry.operation.operation_id
                        )

                        result["reason"] = (
                            "MANUAL_RECOVERY_CNPG_INTENT_PREPARED"
                        )

                        operation = successor_entry.operation

                        journal = RecoveryExecutionJournalRepository(
                            connection=connection,
                        )

                        def manual_hold(
                            reason,
                            *,
                            expected_status=None,
                        ):
                            lock.assert_owned()

                            if connection.in_transaction:
                                raise RuntimeError(
                                    "Idle connection required"
                                )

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
                                raise RuntimeError(
                                    "Recovery ownership changed"
                                )

                            if current[0] != "HOLD":
                                if current[0] != "RECOVERING":
                                    raise RuntimeError(
                                        "Recovery state changed"
                                    )

                                states = RecoveryOrchestrationRepository(
                                    connection=connection,
                                    process_lock=lock,
                                )

                                states.transition_owned(
                                    event_id=event_id,
                                    incident_id=incident_id,
                                    attempt_id=operation.attempt_id,
                                    lock_acquired_at=operation.lock_acquired_at,
                                    expected_status=RecoveryStatus("RECOVERING"),
                                    new_status=RecoveryStatus.HOLD,
                                    reason=reason,
                                )

                            lock.assert_owned()

                            result["reason"] = reason
                            result["state_transition"] = "HOLD"

                            return result

                        try:
                            lock.assert_owned()

                            if connection.in_transaction:
                                raise RuntimeError(
                                    "Idle connection required"
                                )

                            entries = journal.list_locked_operations()

                            if (
                                tuple(entries) != (
                                    manual_entry,
                                    successor_entry,
                                )
                                or manual_entry.status.value
                                    != "MANUAL_ATTESTED"
                                or successor_entry.status
                                    is not JournalStatus.INTENT_RECORDED
                                or successor_entry.revision != 0
                                or operation.stage is not STAGE_ORDER[1]
                                or operation.event_id != event_id
                                or operation.incident_id != incident_id
                                or operation.lock_acquired_at
                                    != datetime.fromisoformat(acquired)
                                or operation.predecessor_operation_ids
                                    != (
                                        manual_entry.operation.operation_id,
                                    )
                                or journal.get_latest(
                                    operation.operation_id
                                ) != successor_entry
                            ):
                                raise RuntimeError(
                                    "Manual successor readback mismatch"
                                )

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

                            if (
                                current is None
                                or tuple(current) != ("RECOVERING",)
                            ):
                                raise RuntimeError(
                                    "Manual recovery state mismatch"
                                )

                            outcome = process_fresh_successor(
                                worker=worker,
                                successor=successor_entry,
                                repository=journal,
                                connection=connection,
                                lock=lock,
                                dispatch_provider=dispatch_provider,
                                result=result,
                                hold=manual_hold,
                                expected_state="RECOVERING",
                                STAGE_ORDER=STAGE_ORDER,
                                JournalStatus=JournalStatus,
                            )

                            if outcome is not None:
                                return outcome

                            lock.assert_owned()

                            if connection.in_transaction:
                                raise RuntimeError(
                                    "Unresolved successor transaction"
                                )

                        except Exception:
                            if connection.in_transaction:
                                raise

                            return manual_hold(
                                "MANUAL_CNPG_EXECUTION_REVIEW_REQUIRED",
                                expected_status="RECOVERING",
                            )


                    except Exception as error:
                        result["reason"] = (
                            "MANUAL_RECOVERY_REENTRY_REJECTED:"
                            + type(error).__name__
                        )
        elif manual["status"] == "FAIL":
            result["reason"] = "MANUAL_FENCING_FAILED"
        elif manual["aws_checks_complete"] is not True:
            result["reason"] = "MANUAL_FENCING_AWS_UNCONFIRMED"
        elif manual["historical_wal_satisfied"] is not True:
            result["reason"] = "MANUAL_FENCING_WAL_UNCONFIRMED"
        elif not ready:
            result["reason"] = "HELD_SAFETY_CONDITIONS_UNSATISFIED"
        else:
            result["reason"] = "PERSISTENT_FENCING_REENTRY_REQUIRED"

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

    if retry_provider is not None:
        target = getattr(
            retry_provider, "retry_target", None
        )

        if type(target) is not dict:
            raise PermissionError(
                "Explicit retry target required"
            )

        if (
            event_id != target.get("event_id")
            or incident_id != target.get("incident_id")
        ):
            raise PermissionError(
                "Selected retry incident mismatch"
            )

        if (
            status == "HOLD"
            and acquired != target.get("lock_acquired_at")
        ):
            raise PermissionError(
                "Selected retry generation mismatch"
            )

    if status == "HOLD":
        result["reason"] = "EXISTING_EXECUTION_HELD"

        if retry_provider is None:
            return result

        if not callable(retry_provider):
            raise TypeError("Invalid retry provider")

        lock.assert_owned()

        if connection.in_transaction:
            raise RuntimeError("Idle connection required")

        # Explicit opt-in only. This provider must validate
        # administrator approval and the exact recovery context.
        retry_result = retry_provider(
            connection=connection,
            process_lock=lock,
            event_id=event_id,
            incident_id=incident_id,
            lock_acquired_at=acquired,
        )

        if retry_result is None:
            return result

        if type(retry_result) is not dict:
            raise TypeError("Invalid retry provider result")

        from app.models.recovery_retry_approval import (
            RecoveryRetryApproval,
        )
        from datetime import datetime, timezone

        approval = retry_result.get("approval")

        if type(approval) is not RecoveryRetryApproval:
            raise PermissionError(
                "Typed retry approval required"
            )

        for key in (
            "retry_authorized",
            "execution_authorized",
            "promotion_authorized",
        ):
            if retry_result.get(key) is not False:
                raise PermissionError(
                    "Unexpected retry authority: " + key
                )

        if (
            approval.event_id != event_id
            or approval.incident_id != incident_id
            or approval.previous_lock_acquired_at != acquired
        ):
            raise PermissionError(
                "Retry approval context mismatch"
            )

        approval.require_fresh(
            now=datetime.now(timezone.utc)
        )

        lock.assert_owned()

        if connection.in_transaction:
            raise RuntimeError(
                "Idle connection required"
            )

        result["retry_approval_id"] = approval.approval_id
        result["reason"] = "RETRY_APPROVAL_VALIDATED"

        retry_context = retry_result.get("execution_context")

        if retry_context is None:
            result["reason"] = "RETRY_EXECUTION_CONTEXT_REQUIRED"
            return result

        if type(retry_context) is not dict:
            raise PermissionError("Invalid retry execution context")

        required = {
            "confirmations",
            "baseline",
            "safety_observation",
            "safety_started_at",
        }

        if set(retry_context) != required:
            raise PermissionError("Incomplete retry execution context")

        if manual_fencing_target is None or cnpg_target is None:
            raise PermissionError("Bound recovery targets required")

        from app.services.recovery_bound_runtime import (
            BoundRuntimeProvider,
        )

        if type(dispatch_provider) is not BoundRuntimeProvider:
            raise PermissionError("Bound runtime required")

        if (
            os.environ.get(
                "ELDERBERRY_AUTO_RECOVERY_ENABLED"
            ) != "true"
            or os.environ.get(
                "ELDERBERRY_AUTO_EXECUTION_ENABLED"
            ) != "true"
        ):
            result["reason"] = "RETRY_AUTOMATIC_EXECUTION_DISABLED"
            return result

        approval.require_fresh(
            now=datetime.now(timezone.utc)
        )

        lock.assert_owned()

        if connection.in_transaction:
            raise RuntimeError("Idle connection required")

        def unbound_hold(*args, **kwargs):
            raise RuntimeError(
                "Unbound retry HOLD handler must not be used"
            )

        return process_approved_retry(
            worker=worker,
            connection=connection,
            lock=lock,
            approval=approval,
            confirmations=retry_context["confirmations"],
            baseline=retry_context["baseline"],
            manual_fencing_target=manual_fencing_target,
            cnpg_target=cnpg_target,
            safety_observation=retry_context["safety_observation"],
            safety_started_at=retry_context["safety_started_at"],
            dispatch_provider=dispatch_provider,
            result=result,
            hold=unbound_hold,
            STAGE_ORDER=STAGE_ORDER,
            JournalStatus=JournalStatus,
        )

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

    from app.services.recovery_predecessor_status import (
        is_manual_fencing_entry,
        load_completed_predecessor,
    )

    for index, entry in enumerate(entries[:-1]):
        if entry.status is JournalStatus.VERIFIED:
            continue

        if index != 0 or not is_manual_fencing_entry(entry):
            return hold("PREDECESSOR_VERIFICATION_REQUIRED")

        try:
            load_completed_predecessor(
                connection=connection,
                process_lock=lock,
                entry=entry,
            )

            lock.assert_owned()

        except Exception:
            return hold(
                "MANUAL_FENCING_PREDECESSOR_EVIDENCE_REQUIRED"
            )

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

        dispatch_outcome = process_fresh_successor(
            worker=worker,
            successor=successor,
            repository=repository,
            connection=connection,
            lock=lock,
            dispatch_provider=dispatch_provider,
            result=result,
            hold=hold,
            expected_state=expected_state,
            STAGE_ORDER=STAGE_ORDER,
            JournalStatus=JournalStatus,
        )

        if dispatch_outcome is not None:
            return dispatch_outcome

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

            try:
                with create_aws_read_clients(
                    session=boto3.Session(
                        region_name="ap-northeast-2",
                    ),
                ) as clients:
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




def main(
    *,
    runtime_config=None,
    dispatch_provider=None,
    lineage_collector_factory=None,
    retry_provider=None,
):
    from app.services.recovery_runtime_config import (
        runtime_cycle_kwargs,
    )

    runtime_cycle_kwargs(runtime_config)

    if retry_provider is not None:
        if not callable(retry_provider):
            raise TypeError("Invalid retry provider")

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
            "ELDERBERRY_AUTO_EXECUTION_ENABLED"
        ) == "true":
            from app.services.recovery_bound_runtime import (
                BoundRuntimeProvider as LiveBoundRuntimeProvider,
            )
            from app.services.recovery_runtime_config import (
                RecoveryRuntimeConfig as LiveRuntimeConfig,
            )

            if (
                type(runtime_config) is not LiveRuntimeConfig
                or type(dispatch_provider) is not LiveBoundRuntimeProvider
                or not callable(lineage_collector_factory)
            ):
                raise PermissionError(
                    "Live execution dependencies not connected"
                )

            bound_kwargs = dispatch_provider.main_kwargs()

            if (
                bound_kwargs.get("runtime_config") is not runtime_config
                or bound_kwargs.get("dispatch_provider") is not dispatch_provider
            ):
                raise PermissionError(
                    "Live runtime binding mismatch"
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

            lineage_collector = None

            if lineage_collector_factory is not None:
                from app.services.postgres_periodic_lineage import (
                    PeriodicLineageCollector,
                )

                if not callable(lineage_collector_factory):
                    raise TypeError(
                        "Invalid lineage collector factory"
                    )

                lineage_collector = lineage_collector_factory(
                    connection=connection,
                    process_lock=process_lock,
                )

                if type(lineage_collector) is not PeriodicLineageCollector:
                    raise TypeError(
                        "Invalid lineage collector"
                    )

                if (
                    lineage_collector.connection is not connection
                    or lineage_collector.lock is not process_lock
                ):
                    raise RuntimeError(
                        "Lineage runtime binding mismatch"
                    )

                process_lock.assert_owned()

                lineage_collector.repository.install_schema()

                if connection.in_transaction:
                    raise RuntimeError(
                        "Unfinished lineage schema transaction"
                    )

                print(
                    "Lineage collector: INITIALIZED",
                    flush=True,
                )

            cycles = 0

            from time import monotonic
            from app.services.recovery_retry_lifecycle_guard import (
                assess_owned_retry,
            )

            retry_started_at = monotonic()
            retry_ownership = None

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

                if retry_ownership is not None:
                    lifecycle = assess_owned_retry(
                        connection=connection,
                        process_lock=process_lock,
                        **retry_ownership,
                        elapsed_seconds=(
                            monotonic() - retry_started_at
                        ),
                    )

                    if not lifecycle.continue_running:
                        print(
                            "Retry lifecycle:",
                            lifecycle.reason,
                            flush=True,
                        )
                        break

                if lineage_collector is not None:
                    lineage_result = lineage_collector.tick()

                    process_lock.assert_owned()

                    if connection.in_transaction:
                        raise RuntimeError(
                            "Unfinished lineage collection transaction"
                        )

                    print(
                        "Lineage decision:",
                        lineage_result,
                        flush=True,
                    )

                if retry_provider is not None:
                    target = getattr(
                        retry_provider, "retry_target", None
                    )

                    if type(target) is not dict or set(target) != {
                        "event_id",
                        "incident_id",
                        "lock_acquired_at",
                    }:
                        raise PermissionError(
                            "Explicit retry target required"
                        )

                    expected = (
                        retry_ownership
                        if retry_ownership is not None
                        else target
                    )

                    process_lock.assert_owned()

                    rows = connection.execute(
                        '''
                        SELECT e.event_id, e.incident_id,
                               l.acquired_at, e.status
                        FROM recovery_execution_locks l
                        JOIN recovery_events e
                          ON e.event_id = l.event_id
                        WHERE l.lock_name = 'GLOBAL_RECOVERY'
                          AND e.incident_status = 'OPEN'
                          AND e.failure_type = 'SITE_OUTAGE'
                        '''
                    ).fetchall()

                    allowed = (
                        {"RECOVERING", "VERIFYING"}
                        if retry_ownership is not None
                        else {"HOLD"}
                    )

                    if (
                        len(rows) != 1
                        or tuple(rows[0][:3]) != (
                            expected["event_id"],
                            expected["incident_id"],
                            expected["lock_acquired_at"],
                        )
                        or rows[0][3] not in allowed
                    ):
                        raise PermissionError(
                            "Retry target ownership mismatch"
                        )

                result = run_runtime_cycle(worker,
                    manual_fencing_target=(
                        dict(lineage_collector.target)
                        if lineage_collector is not None
                        else None
                    ), **runtime_cycle_kwargs(runtime_config), dispatch_provider=dispatch_provider, retry_provider=retry_provider)

                if retry_provider is not None:
                    ownership = result.get("retry_ownership")

                    if ownership is not None:
                        if (
                            type(ownership) is not dict
                            or set(ownership) != {
                                "event_id",
                                "incident_id",
                                "attempt_id",
                                "lock_acquired_at",
                            }
                        ):
                            raise RuntimeError(
                                "Invalid retry ownership result"
                            )

                        if (
                            retry_ownership is not None
                            and ownership != retry_ownership
                        ):
                            raise RuntimeError(
                                "Retry ownership changed"
                            )

                        retry_ownership = dict(ownership)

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

                if retry_provider is not None:
                    if retry_ownership is None:
                        print(
                            "Retry lifecycle: NO_COMMITTED_RETRY",
                            flush=True,
                        )
                        break

                    lifecycle = assess_owned_retry(
                        connection=connection,
                        process_lock=process_lock,
                        **retry_ownership,
                        elapsed_seconds=(
                            monotonic() - retry_started_at
                        ),
                    )

                    print(
                        "Retry lifecycle:",
                        lifecycle.reason,
                        flush=True,
                    )

                    if not lifecycle.continue_running:
                        break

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
