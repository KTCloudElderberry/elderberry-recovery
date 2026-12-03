"""Shared fail-closed persistent fencing boundary."""

def manual_fencing_evidence_is_fresh(
    *, observed_at, confirmed_at, now=None
):
    from datetime import datetime, timezone

    try:
        observed = datetime.fromisoformat(observed_at)
        confirmed = datetime.fromisoformat(confirmed_at)

        if now is None:
            now = datetime.now(timezone.utc)

        if any(
            value.utcoffset() is None
            for value in (observed, confirmed, now)
        ):
            return False

        return (
            confirmed <= observed <= now
            and 0 <= (
                now - observed
            ).total_seconds() <= 30
        )

    except (TypeError, ValueError, AttributeError):
        return False


def inspect_persistent_fencing_evidence(
    *,
    connection,
    process_lock,
    event_id,
    incident_id, participate_in_transaction=False,
):
    """Inspect durable evidence without granting execution authority."""
    import json

    process_lock.assert_owned()

    if type(participate_in_transaction) is not bool:
        raise TypeError("Invalid transaction ownership")

    if participate_in_transaction:
        if not connection.in_transaction:
            raise RuntimeError(
                "Active outer transaction required"
            )

        if connection.execute(
            "PRAGMA foreign_keys"
        ).fetchone()[0] != 1:
            raise PermissionError(
                "Foreign keys required"
            )

        if connection.execute(
            "SELECT name FROM sqlite_temp_master "
            "WHERE type IN ('table', 'view', 'trigger') "
            "LIMIT 1"
        ).fetchone() is not None:
            raise PermissionError(
                "Temporary database objects prohibited"
            )

    elif connection.in_transaction:
        raise RuntimeError("Idle connection required")

    if connection.execute(
        "PRAGMA foreign_keys"
    ).fetchone()[0] != 1:
        raise PermissionError("Foreign keys required")

    context = connection.execute("""
        SELECT e.event_id, e.incident_id, l.acquired_at
        FROM main.recovery_events AS e
        JOIN main.recovery_execution_locks AS l
          ON l.event_id = e.event_id
        WHERE e.event_id = ?
          AND e.incident_id = ?
          AND e.incident_status = 'OPEN'
          AND e.failure_type = 'SITE_OUTAGE'
          AND l.lock_name = 'GLOBAL_RECOVERY'
    """, (event_id, incident_id)).fetchall()

    if len(context) != 1:
        raise PermissionError("Recovery ownership unavailable")

    from app.db.manual_fencing_journal_source_guard import (
        _generation_binding_query,
        _require_observation_generation,
    )

    binding_query = _generation_binding_query(connection)

    binding = connection.execute(f"""
        SELECT baseline_id
        FROM ({binding_query})
        WHERE event_id = ?
          AND incident_id = ?
          AND lock_acquired_at = ?
    """, (
        event_id,
        incident_id,
        context[0][2],
    )).fetchone()

    if binding is None:
        raise PermissionError("Durable baseline binding unavailable")

    row = connection.execute("""
        SELECT evidence_id, evidence_json, observed_at
        FROM main.manual_fencing_observations
        WHERE event_id = ?
          AND incident_id = ?
          AND baseline_id = ?
        ORDER BY observed_at DESC
        LIMIT 1
    """, (
        event_id,
        incident_id,
        binding[0],
    )).fetchone()

    if row is None:
        raise PermissionError("Manual fencing evidence unavailable")

    payload = json.loads(row[1])

    _require_observation_generation(
        connection,
        event_id=event_id,
        incident_id=incident_id,
        baseline_id=binding[0],
        generation=context[0][2],
        observed_at=row[2],
        payload=payload,
    )

    from app.services.manual_fencing_mode_binding import (
        current_fencing_mode,
        require_fencing_mode,
    )

    require_fencing_mode(
        connection=connection,
        event_id=event_id,
        incident_id=incident_id,
        lock_acquired_at=context[0][2],
        baseline_id=binding[0],
    )

    if (
        type(payload) is not dict
        or payload.get("fencing_mode")
            != current_fencing_mode()
    ):
        raise PermissionError(
            "FENCING_OBSERVATION_MODE_MISMATCH"
        )

    if (
        payload.get("status") != "UNKNOWN"
        or payload.get("aws_checks_complete") is not True
        or payload.get("historical_wal_satisfied") is not True
        or payload.get("promotion_authorized") is not False
        or payload.get("execution_authorized") is not False
    ):
        raise PermissionError("Manual fencing conditions unsatisfied")

    process_lock.assert_owned()

    return {
        "fencing_mode": payload["fencing_mode"],
        "evidence_id": row[0],
        "baseline_id": binding[0],
        "observed_at": row[2],
        "historical_conditions_satisfied": True,
        "aws_checks_complete": True,
        "persistent_fencing_verified": False,
        "execution_authorized": False,
    }


# Independent live fencing verification is not connected yet.
# Keep every live recovery mutation blocked until it is implemented.
_INDEPENDENT_FENCING_VERIFIER_CONNECTED = False


_ALLOWED_REASONS = frozenset({
    "LIVE_FENCING_INTERLOCK_REQUIRED",
    "POSTGRES_LIVE_INTERLOCK_REQUIRED",
    "CLOUDFLARE_LIVE_INTERLOCK_REQUIRED",
    "EXTERNAL_SERVICE_PERSISTENT_FENCING_REQUIRED",
})


def require_persistent_fencing(
    *,
    reason,
    request=None,
    runtime=None,
):
    """Require administrator fencing completion and durable WAL evidence."""
    if type(reason) is not str or reason not in _ALLOWED_REASONS:
        raise PermissionError(
            "PERSISTENT_FENCING_CONTEXT_INVALID"
        )

    if request is not None and runtime is not None:
        try:
            if reason == "CLOUDFLARE_LIVE_INTERLOCK_REQUIRED":
                connection = runtime.connection
                process_lock = runtime.process_lock
            else:
                connection = runtime._connection
                process_lock = runtime._process_lock

            import os
            from datetime import datetime

            from app.db.recovery_execution_journal_repository import (
                RecoveryExecutionJournalRepository,
            )
            from app.models.recovery_execution_journal import (
                JournalStatus,
            )
            from app.services.recovery_predecessor_status import (
                load_completed_predecessor,
            )
            from app.services.manual_fencing_live_validation import (
                assess_live_manual_fencing,
            )

            if (
                os.environ.get("ELDERBERRY_AUTO_RECOVERY_ENABLED") != "true"
                or os.environ.get("ELDERBERRY_AUTO_EXECUTION_ENABLED") != "true"
            ):
                raise PermissionError("Automatic execution disabled")

            process_lock.assert_owned()

            # Select manual authority only from the durable
            # execution journal, never from a caller flag.
            journal = RecoveryExecutionJournalRepository(
                connection=connection,
            )

            entries = journal.list_locked_operations()

            if (
                entries
                and entries[0].status
                    is JournalStatus.MANUAL_ATTESTED
            ):
                first = entries[0]
                operation = first.operation

                from app.services.manual_fencing_predecessor import (
                    build_journal_operation,
                )

                current_operation = build_journal_operation(
                    request=request,
                    attempt_id=operation.attempt_id,
                    lock_acquired_at=operation.lock_acquired_at,
                )

                if (
                    operation.event_id != request.event_id
                    or operation.incident_id != request.incident_id
                    or not current_operation.predecessor_operation_ids
                    or operation.operation_id
                        != current_operation.predecessor_operation_ids[0]
                    or entries[-1].operation != current_operation
                ):
                    raise PermissionError(
                        "MANUAL_FENCING_RUNTIME_CONTEXT_MISMATCH"
                    )

                load_completed_predecessor(
                    connection=connection,
                    process_lock=process_lock,
                    entry=first,
                )

                assessment = assess_live_manual_fencing(
                    connection=connection,
                    process_lock=process_lock,
                    request=request,
                    attempt_id=operation.attempt_id,
                    lock_acquired_at=operation.lock_acquired_at,
                )

                if (
                    assessment.accepted is not True
                    or assessment.independently_verified is not False
                    or assessment.execution_authorized is not False
                ):
                    raise PermissionError(
                        "MANUAL_FENCING_RUNTIME_VALIDATION_FAILED"
                    )

                if journal.list_locked_operations() != entries:
                    raise PermissionError(
                        "MANUAL_FENCING_RUNTIME_HISTORY_CHANGED"
                    )

                process_lock.assert_owned()
                return

            confirmation = load_administrator_confirmation(
                connection=connection,
                process_lock=process_lock,
                event_id=request.event_id,
                incident_id=request.incident_id,
            )

            if confirmation is None:
                raise PermissionError("Administrator fencing completion required")

            evidence = inspect_persistent_fencing_evidence(
                connection=connection,
                process_lock=process_lock,
                event_id=request.event_id,
                incident_id=request.incident_id,
            )

            if (
                _INDEPENDENT_FENCING_VERIFIER_CONNECTED is not True
                or not isinstance(evidence, dict)
                or evidence.get("persistent_fencing_verified") is not True
                or evidence.get("execution_authorized") is not False
                or evidence.get("baseline_id") != confirmation["baseline_id"]
                or evidence.get("historical_conditions_satisfied") is not True
                or not manual_fencing_evidence_is_fresh(
                    observed_at=evidence["observed_at"],
                    confirmed_at=confirmation["confirmed_at"],
                )
            ):
                raise PermissionError("Independent persistent fencing verification required")

            process_lock.assert_owned()
            return

        except Exception as error:
            raise PermissionError(reason) from error

    # Historical observations cannot establish persistent isolation.
    raise PermissionError(reason)


def load_administrator_confirmation(
    *, connection, process_lock, event_id, incident_id, participate_in_transaction=False
):
    from datetime import datetime, timezone

    process_lock.assert_owned()

    if type(participate_in_transaction) is not bool:
        raise TypeError("Invalid transaction ownership")

    if participate_in_transaction:
        if not connection.in_transaction:
            raise RuntimeError(
                "Active outer transaction required"
            )

        if connection.execute(
            "PRAGMA foreign_keys"
        ).fetchone()[0] != 1:
            raise PermissionError(
                "Foreign keys required"
            )

        if connection.execute(
            "SELECT name FROM sqlite_temp_master "
            "WHERE type IN ('table', 'view', 'trigger') "
            "LIMIT 1"
        ).fetchone() is not None:
            raise PermissionError(
                "Temporary database objects prohibited"
            )

    elif connection.in_transaction:
        raise RuntimeError("Idle connection required")

    exists = connection.execute("""
        SELECT 1 FROM main.sqlite_master
        WHERE type = 'table'
          AND name = 'administrator_fencing_confirmations'
    """).fetchone()

    if exists is None:
        return None

    baseline_binding_query = """
        SELECT event_id, incident_id,
               lock_acquired_at, baseline_id
        FROM main.manual_fencing_baseline_bindings
    """

    retry_table = connection.execute("""
        SELECT type
        FROM main.sqlite_master
        WHERE name = 'recovery_retry_fencing_bindings'
    """).fetchone()

    if retry_table is not None:
        if retry_table[0] != "table":
            raise PermissionError(
                "Invalid retry binding schema"
            )

        baseline_binding_query += """
            UNION ALL
            SELECT event_id, incident_id,
                   lock_acquired_at, baseline_id
            FROM main.recovery_retry_fencing_bindings
        """

    rows = connection.execute(f"""
        SELECT c.baseline_id, c.confirmed_at,
               c.authority, l.acquired_at, c.fencing_mode
        FROM main.administrator_fencing_confirmations c
        JOIN main.recovery_events e
          ON e.event_id = c.event_id
         AND e.incident_id = c.incident_id
        JOIN main.recovery_execution_locks l
          ON l.event_id = e.event_id
         AND l.acquired_at = c.lock_acquired_at
        JOIN (
            {baseline_binding_query}
        ) b
          ON b.event_id = c.event_id
         AND b.incident_id = c.incident_id
         AND b.baseline_id = c.baseline_id
         AND b.lock_acquired_at = l.acquired_at
        WHERE c.event_id = ?
          AND c.incident_id = ?
          AND e.incident_status = 'OPEN'
          AND e.failure_type = 'SITE_OUTAGE'
          AND l.lock_name = 'GLOBAL_RECOVERY'
    """, (event_id, incident_id)).fetchall()

    if not rows:
        return None

    if len(rows) != 1:
        raise PermissionError("Ambiguous fencing confirmation")

    baseline_id, confirmed_at, authority, acquired_at, stored_mode = rows[0]

    from app.services.manual_fencing_mode_binding import (
        current_fencing_mode,
        require_fencing_mode,
    )

    bound_mode = require_fencing_mode(
        connection=connection,
        event_id=event_id,
        incident_id=incident_id,
        lock_acquired_at=acquired_at,
        baseline_id=baseline_id,
    )

    if stored_mode != bound_mode:
        raise PermissionError(
            "FENCING_CONFIRMATION_MODE_MISMATCH"
        )

    if authority != "ADMINISTRATOR_ATTESTATION":
        raise PermissionError("Invalid fencing authority")

    if not (
        datetime.fromisoformat(acquired_at)
        <= datetime.fromisoformat(confirmed_at)
        <= datetime.now(timezone.utc)
    ):
        raise PermissionError("Invalid confirmation timestamp")

    process_lock.assert_owned()

    return {
        "baseline_id": baseline_id,
        "confirmed_at": confirmed_at,
        "fencing_mode": stored_mode,
        "authority": authority,
        "administrator_confirmed": True,
        "aws_independently_verified": False,
        "fencing_mode": current_fencing_mode(),
    }
