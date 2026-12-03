import pytest

from test_multistage_atomic_advancement import (
    scenario,
    dns_updated,
    multistage,
)

from test_durable_stage_evidence_atomicity import context

from app.services.automatic_recovery_worker import (
    AutomaticRecoveryWorker,
)

from app.models.recovery_execution_journal import (
    JournalStatus,
)

from app.services.recovery_stage_execution import (
    STAGE_ORDER,
)

from tools.run_recovery_worker import run_runtime_cycle


@pytest.mark.parametrize(
    "mode",
    [
        "disabled",
        "fencing_blocked",
        "missing_target",
        "advance",
    ],
)
def test_runtime_dns_successor(
    multistage,
    monkeypatch,
    mode,
):
    data = multistage
    ctx = data["context"]
    connection = ctx["connection"]
    lock = ctx["lock"]

    worker = AutomaticRecoveryWorker(
        connection=connection,
        process_lock=lock,
    )

    monkeypatch.setenv(
        "ELDERBERRY_AUTO_RECOVERY_ENABLED",
        "true",
    )

    monkeypatch.setenv(
        "ELDERBERRY_AUTO_EXECUTION_ENABLED",
        "false" if mode == "disabled" else "true",
    )

    if mode != "fencing_blocked":
        monkeypatch.setattr(
            worker,
            "_assert_external_service_live_interlock",
            lambda **kwargs: None,
        )

    successor = data["successor"]

    fields = {
        "target": successor.target,
        "required_consecutive_successes":
            successor.required_consecutive_successes,
        "minimum_probe_interval_seconds":
            successor.minimum_probe_interval_seconds,
        "verification_window_seconds":
            successor.verification_window_seconds,
    }

    targets = {
        STAGE_ORDER[4].value: fields,
    }

    before = "\n".join(connection.iterdump())

    result = run_runtime_cycle(
        worker,
        successor_targets=(
            None if mode == "missing_target"
            else targets
        ),
    )

    for name in (
        "dispatch_authorized",
        "promotion_authorized",
        "lock_release_authorized",
    ):
        assert result[name] is False

    if mode != "advance":
        expected = {
            "disabled":
                "VERIFIED_STAGE_ADVANCEMENT_REQUIRED",
            "fencing_blocked":
                "VERIFIED_STAGE_PERSISTENT_FENCING_REQUIRED",
            "missing_target":
                "VERIFIED_STAGE_TARGET_CONTEXT_REQUIRED",
        }

        assert result["reason"] == expected[mode]
        assert result["state_transition"] is None
        assert "\n".join(connection.iterdump()) == before

    else:
        assert result["reason"] == (
            "VERIFIED_STAGE_SUCCESSOR_RECORDED"
        )

        assert result["state_transition"] == "VERIFYING"
        assert result["completed"] is False
        assert result["next_stage"] == STAGE_ORDER[4].value

        entry = ctx["journal"].get_latest(
            result["next_operation_id"]
        )

        assert entry.status is JournalStatus.INTENT_RECORDED
        assert entry.revision == 0
        assert entry.operation.stage is STAGE_ORDER[4]

        assert entry.operation.predecessor_operation_ids == tuple(
            item.operation.operation_id
            for item in data["history"]
        )

        saved = connection.execute("""
            SELECT status
            FROM main.recovery_events
            WHERE event_id = ?
        """, (successor.event_id,)).fetchone()

        assert tuple(saved) == ("VERIFYING",)

        assert connection.execute("""
            SELECT COUNT(*)
            FROM main.recovery_execution_locks
            WHERE lock_name = 'GLOBAL_RECOVERY'
        """).fetchone()[0] == 1

    assert not connection.in_transaction

    assert tuple(
        connection.execute(
            "PRAGMA integrity_check"
        ).fetchone()
    ) == ("ok",)

    assert connection.execute(
        "PRAGMA foreign_key_check"
    ).fetchall() == []

    lock.assert_owned()
