import pytest

from app.services.recovery_dispatch_context import (
    build_dispatch_authorization,
)
from app.services.recovery_runtime_context import (
    restore_runtime_context,
)
from app.core.recovery_execution_authorization import (
    RecoveryExecutionAuthorization,
)

from test_multistage_atomic_advancement import (
    scenario,
    dns_updated,
    multistage,
    advance,
)
from test_durable_stage_evidence_atomicity import context


@pytest.mark.parametrize(
    "mode",
    ["new_intent", "verified", "wrong_connection"],
)
def test_durable_dispatch_authorization(
    multistage,
    mode,
    monkeypatch,
):
    data = multistage
    ctx = data["context"]

    connection = ctx["connection"]
    lock = ctx["lock"]
    repository = ctx["journal"]

    if mode == "verified":
        entry = repository.get_latest(
            data["request"].operation_id
        )
    else:
        monkeypatch.setattr(
            data["worker"],
            "_assert_external_service_live_interlock",
            lambda **kwargs: None,
        )

        advance(data)

        entry = repository.get_latest(
            data["successor"].operation_id
        )

    restored = restore_runtime_context(
        connection=connection,
        process_lock=lock,
        entry=entry,
    )

    before = "\n".join(connection.iterdump())

    kwargs = {
        "restored": restored,
        "repository": repository,
        "connection": (
            object() if mode == "wrong_connection"
            else connection
        ),
        "process_lock": lock,
    }

    if mode == "verified":
        with pytest.raises(PermissionError):
            build_dispatch_authorization(**kwargs)

    elif mode == "wrong_connection":
        with pytest.raises(
            (PermissionError, AttributeError)
        ):
            build_dispatch_authorization(**kwargs)

    else:
        result = build_dispatch_authorization(**kwargs)

        assert type(result) is (
            RecoveryExecutionAuthorization
        )

    assert "\n".join(connection.iterdump()) == before
    assert not connection.in_transaction
    lock.assert_owned()


@pytest.mark.parametrize(
    "mode",
    ["disabled", "fencing_blocked", "connected"],
)
def test_successor_dispatch_connection(
    multistage,
    monkeypatch,
    mode,
):
    from app.services.recovery_dispatch_context import (
        dispatch_new_successor,
    )

    data = multistage
    ctx = data["context"]
    connection = ctx["connection"]
    lock = ctx["lock"]
    repository = ctx["journal"]
    worker = data["worker"]

    # Synthetic fixture only: create the successor.
    with monkeypatch.context() as fixture_patch:
        fixture_patch.setattr(
            worker,
            "_assert_external_service_live_interlock",
            lambda **kwargs: None,
        )

        advance(data)

    successor = repository.get_latest(
        data["successor"].operation_id
    )

    monkeypatch.setenv(
        "ELDERBERRY_AUTO_RECOVERY_ENABLED",
        "true",
    )

    monkeypatch.setenv(
        "ELDERBERRY_AUTO_EXECUTION_ENABLED",
        "false" if mode == "disabled" else "true",
    )

    calls = []
    safety = object()
    probe = object()

    def synthetic_dispatch(**kwargs):
        calls.append(kwargs)

        assert kwargs["request"] == data["successor"]

        assert type(kwargs["authorization"]) is (
            RecoveryExecutionAuthorization
        )

        assert kwargs["safety_service"] is safety
        assert kwargs["probe"] is probe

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
        worker,
        "run_live_stage_cycle",
        synthetic_dispatch,
    )

    if mode == "connected":
        monkeypatch.setattr(
            worker,
            "_assert_external_service_live_interlock",
            lambda **kwargs: None,
        )

    before = "\n".join(connection.iterdump())

    kwargs = {
        "worker": worker,
        "successor": successor,
        "repository": repository,
        "connection": connection,
        "process_lock": lock,
        "safety_service": safety,
        "probe": probe,
    }

    if mode == "disabled":
        with pytest.raises(
            PermissionError,
            match="LIVE_RECOVERY_EXECUTION_DISABLED",
        ):
            dispatch_new_successor(**kwargs)

        assert calls == []

    elif mode == "fencing_blocked":
        with pytest.raises(
            PermissionError,
            match="EXTERNAL_SERVICE_PERSISTENT_FENCING_REQUIRED",
        ):
            dispatch_new_successor(**kwargs)

        assert calls == []

    else:
        result = dispatch_new_successor(**kwargs)

        assert len(calls) == 1
        assert result["processed_action"] == "PREPARE_STAGE"
        assert result["automatic_retry_authorized"] is False

    assert "\n".join(connection.iterdump()) == before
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
