import pytest

from tools.run_recovery_worker import run_runtime_cycle

from app.models.recovery_execution_journal import (
    STAGE_ORDER,
    JournalStatus,
)

from test_multistage_atomic_advancement import (
    scenario,
    dns_updated,
    multistage,
)
from test_durable_stage_evidence_atomicity import context


@pytest.mark.parametrize(
    "mode",
    [
        "unconfigured",
        "connected",
        "provider_failure",
        "dispatch_failure",
        "invalid_dependencies",
        "invalid_verification_provider",
    ],
)
def test_runtime_successor_dispatch(
    multistage,
    monkeypatch,
    mode,
):
    data = multistage
    ctx = data["context"]

    worker = data["worker"]
    connection = ctx["connection"]
    lock = ctx["lock"]
    repository = ctx["journal"]

    monkeypatch.setenv(
        "ELDERBERRY_AUTO_RECOVERY_ENABLED", "true"
    )
    monkeypatch.setenv(
        "ELDERBERRY_AUTO_EXECUTION_ENABLED", "true"
    )

    # Synthetic fixture only.
    monkeypatch.setattr(
        worker,
        "_assert_external_service_live_interlock",
        lambda **kwargs: None,
    )

    request = data["successor"]

    targets = {
        STAGE_ORDER[-1].value: {
            "target": request.target,
            "required_consecutive_successes":
                request.required_consecutive_successes,
            "minimum_probe_interval_seconds":
                request.minimum_probe_interval_seconds,
            "verification_window_seconds":
                request.verification_window_seconds,
        }
    }

    provider_calls = []
    dispatch_calls = []

    safety = object()
    probe = object()

    def provider(**kwargs):
        provider_calls.append(kwargs)

        successor = kwargs["successor"]

        assert kwargs["connection"] is connection
        assert kwargs["process_lock"] is lock
        assert successor.status is JournalStatus.INTENT_RECORDED
        assert successor.revision == 0

        assert repository.get_latest(
            successor.operation.operation_id
        ) == successor

        assert not connection.in_transaction

        if mode == "provider_failure":
            raise RuntimeError(
                "Synthetic provider unavailable"
            )

        if mode == "invalid_dependencies":
            return {"unexpected": object()}

        if mode == "invalid_verification_provider":
            return {
                "safety_service": safety,
                "probe": probe,
                "verification_provider": object(),
            }

        return {
            "safety_service": safety,
            "probe": probe,
        }

    def synthetic_dispatch(**kwargs):
        dispatch_calls.append(kwargs)

        successor = kwargs["successor"]

        assert kwargs["worker"] is worker
        assert kwargs["repository"].get_latest(
            successor.operation.operation_id
        ) == successor

        assert kwargs["safety_service"] is safety
        assert kwargs["probe"] is probe

        if mode == "dispatch_failure":
            raise RuntimeError("Synthetic dispatch failure")

        return {
            "operation_id":
                successor.operation.operation_id,
            "stage":
                successor.operation.stage.value,
            "processed_action": "PREPARE_STAGE",
            "result": None,
            "automatic_retry_authorized": False,
        }

    monkeypatch.setattr(
        "app.services.recovery_dispatch_context."
        "dispatch_new_successor",
        synthetic_dispatch,
    )

    kwargs = {
        "successor_targets": targets,
        "dispatch_provider": (
            None if mode == "unconfigured"
            else provider
        ),
    }

    if mode in {
        "provider_failure",
        "dispatch_failure",
        "invalid_dependencies",
        "invalid_verification_provider",
    }:
        result = run_runtime_cycle(worker, **kwargs)

        assert result["reason"] == (
            "SUCCESSOR_EXECUTION_REVIEW_REQUIRED"
        )
        assert result["state_transition"] == "HOLD"
        for field in (
            "dispatch_authorized",
            "promotion_authorized",
            "lock_release_authorized",
        ):
            assert result[field] is False

        assert len(provider_calls) == 1
        assert len(dispatch_calls) == (
            1 if mode == "dispatch_failure" else 0
        )

        successor = provider_calls[0]["successor"]

        operation = successor.operation

        assert repository.get_latest(
            operation.operation_id
        ) == successor

        current = connection.execute("""
            SELECT e.status, e.incident_status, l.lock_name
            FROM main.recovery_events AS e
            JOIN main.recovery_execution_locks AS l
              ON l.event_id = e.event_id
            WHERE e.event_id = ?
              AND e.incident_id = ?
        """, (
            operation.event_id,
            operation.incident_id,
        )).fetchone()

        assert tuple(current) == (
            "HOLD",
            "OPEN",
            "GLOBAL_RECOVERY",
        )

        assert not connection.in_transaction

    else:
        result = run_runtime_cycle(worker, **kwargs)

        if mode == "connected":
            assert result["reason"] == (
                "VERIFIED_STAGE_SUCCESSOR_PROCESSED"
            )

            assert len(provider_calls) == 1
            assert len(dispatch_calls) == 1

        else:
            assert result["reason"] == (
                "VERIFIED_STAGE_SUCCESSOR_RECORDED"
            )

            assert provider_calls == []
            assert dispatch_calls == []

    assert not connection.in_transaction

    before_provider = len(provider_calls)
    before_dispatch = len(dispatch_calls)

    before_second = "\\n".join(connection.iterdump())

    second = run_runtime_cycle(
        worker,
        successor_targets=targets,
        dispatch_provider=provider,
    )

    print("Second runtime reason:", second["reason"])
    print("Second transition:", second["state_transition"])

    if mode in {
        "provider_failure",
        "dispatch_failure",
        "invalid_dependencies",
        "invalid_verification_provider",
    }:
        assert second["reason"] == "EXISTING_EXECUTION_HELD"
        assert second["state_transition"] is None

        assert "\\n".join(
            connection.iterdump()
        ) == before_second

    else:
        assert second["state_transition"] == "HOLD"

    for field in (
        "dispatch_authorized",
        "promotion_authorized",
        "lock_release_authorized",
    ):
        assert second[field] is False

    current = connection.execute("""
        SELECT e.status, e.incident_status, l.lock_name
        FROM main.recovery_events AS e
        JOIN main.recovery_execution_locks AS l
          ON l.event_id = e.event_id
        WHERE l.lock_name = 'GLOBAL_RECOVERY'
    """).fetchall()

    assert [tuple(row) for row in current] == [
        ("HOLD", "OPEN", "GLOBAL_RECOVERY")
    ]

    assert len(provider_calls) == before_provider
    assert len(dispatch_calls) == before_dispatch

    assert not connection.in_transaction
    lock.assert_owned()

    assert tuple(
        connection.execute(
            "PRAGMA integrity_check"
        ).fetchone()
    ) == ("ok",)

    assert connection.execute(
        "PRAGMA foreign_key_check"
    ).fetchall() == []
