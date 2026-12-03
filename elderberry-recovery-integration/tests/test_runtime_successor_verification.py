from types import SimpleNamespace

import pytest

from app.models.recovery_execution_journal import (
    JournalStatus,
    STAGE_ORDER,
)
from app.services.recovery_dispatch_context import (
    verify_dispatched_successor,
)


@pytest.mark.parametrize(
    "mode",
    [
        "disabled",
        "missing_verifier",
        "external_stage",
        "missing_result",
        "intent_only",
        "already_verified",
    ],
)
def test_verification_rejects_invalid_context(
    monkeypatch,
    mode,
):
    monkeypatch.setenv(
        "ELDERBERRY_AUTO_RECOVERY_ENABLED", "true"
    )
    monkeypatch.setenv(
        "ELDERBERRY_AUTO_EXECUTION_ENABLED",
        "false" if mode == "disabled" else "true",
    )

    operation = SimpleNamespace(
        operation_id="synthetic-operation",
        stage=(
            STAGE_ORDER[-1]
            if mode == "external_stage"
            else STAGE_ORDER[1]
        ),
    )

    successor = SimpleNamespace(
        operation=operation,
        status=JournalStatus.INTENT_RECORDED,
        revision=0,
    )

    latest = None

    if mode == "intent_only":
        latest = successor

    elif mode == "already_verified":
        latest = SimpleNamespace(
            operation=operation,
            status=JournalStatus.VERIFIED,
            revision=3,
        )

    calls = []

    def unexpected_execution(**kwargs):
        calls.append(kwargs)
        pytest.fail("Unexpected execution")

    worker = SimpleNamespace(
        run_live_stage_cycle=unexpected_execution,
    )

    repository = SimpleNamespace(
        get_latest=lambda operation_id: latest,
    )

    connection = SimpleNamespace(
        in_transaction=False,
    )

    process_lock = SimpleNamespace(
        assert_owned=lambda: None,
    )

    with pytest.raises(PermissionError):
        verify_dispatched_successor(
            worker=worker,
            successor=successor,
            repository=repository,
            connection=connection,
            process_lock=process_lock,
            verifier=(
                None
                if mode == "missing_verifier"
                else object()
            ),
        )

    assert calls == []


def test_runtime_verification_follows_dispatch():
    import ast
    from pathlib import Path

    tree = ast.parse(
        Path("tools/run_recovery_worker.py").read_text()
    )

    cycle = next(
        node for node in tree.body
        if isinstance(node, ast.FunctionDef)
        and node.name == "run_runtime_cycle"
    )

    helper = next(
        node for node in tree.body
        if isinstance(node, ast.FunctionDef)
        and node.name == "process_fresh_successor"
    )

    handoffs = [
        node for node in ast.walk(cycle)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id == "process_fresh_successor"
    ]

    assert len(handoffs) == 2

    cycle_parents = {
        child: parent
        for parent in ast.walk(cycle)
        for child in ast.iter_child_nodes(parent)
    }

    verified_handoffs = []

    for handoff in handoffs:
        node = handoff
        conditions = []

        while node in cycle_parents:
            node = cycle_parents[node]

            if isinstance(node, ast.If):
                conditions.append(ast.unparse(node.test))

        if "latest.status is JournalStatus.VERIFIED" in conditions:
            verified_handoffs.append(handoff)

    assert len(verified_handoffs) == 1

    calls = {}

    for node in ast.walk(helper):
        if (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id in {
                "dispatch_new_successor",
                "verify_dispatched_successor",
                "verification_provider",
            }
        ):
            calls.setdefault(
                node.func.id, []
            ).append(node)

    assert set(calls) == {
        "dispatch_new_successor",
        "verify_dispatched_successor",
        "verification_provider",
    }

    assert all(
        len(items) == 1
        for items in calls.values()
    )

    dispatch = calls["dispatch_new_successor"][0]
    provider = calls["verification_provider"][0]
    verify = calls["verify_dispatched_successor"][0]

    assert (
        dispatch.lineno
        < provider.lineno
        < verify.lineno
    )

    parents = {
        child: parent
        for parent in ast.walk(helper)
        for child in ast.iter_child_nodes(parent)
    }

    conditions = []
    node = verify

    while node in parents:
        node = parents[node]

        if isinstance(node, ast.If):
            conditions.append(ast.unparse(node.test))

    assert (
        "dispatch_provider is not None"
        in conditions
    )

    assert (
        "verification_provider is not None"
        in conditions
    )

    assert any(
        "JournalStatus.RESULT_RECORDED" in condition
        and "submitted.revision == 2" in condition
        and "STAGE_ORDER[1:4]" in condition
        for condition in conditions
    )


def test_runtime_verification_context_forwarding():
    import ast
    from pathlib import Path

    tree = ast.parse(
        Path("tools/run_recovery_worker.py").read_text()
    )

    call = next(
        node for node in ast.walk(tree)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id == "verify_dispatched_successor"
    )

    assert {
        item.arg: ast.unparse(item.value)
        for item in call.keywords
    } == {
        "worker": "worker",
        "successor": "successor",
        "repository": "repository",
        "connection": "connection",
        "process_lock": "lock",
        "verifier": "verification['verifier']",
        "execution": "verification['execution']",
        "expected_system_identifier":
            "verification['expected_system_identifier']",
    }


from test_multistage_atomic_advancement import (
    scenario,
    dns_updated,
    multistage,
)
from test_durable_stage_evidence_atomicity import context


@pytest.mark.parametrize(
    "mode",
    [
        "verified",
        "fencing_blocked",
        "verification_failure",
        "invalid_action",
        "missing_durable_verification",
    ],
)
def test_durable_successor_verification_connection(
    multistage,
    monkeypatch,
    mode,
):
    from app.services import recovery_runtime_context
    from app.services import recovery_dispatch_context

    data = multistage
    ctx = data["context"]

    connection = ctx["connection"]
    lock = ctx["lock"]
    journal = ctx["journal"]

    worker = data["worker"]
    request = data["request"]

    history = journal.get_latest(
        request.operation_id
    )

    assert history.status is JournalStatus.VERIFIED
    assert history.revision == 3

    # Read the actual durable operation history using
    # the existing stage service.
    operation = data["service"]._operation(request)

    entries = data["service"]._history(
        operation,
        include_current=True,
    )

    assert entries[-1] == history

    # _history may return one latest entry per stage.
    # Read the individual operation revisions directly
    # through the repository's existing history API.
    import inspect

    candidates = []

    for name in dir(journal):
        if name.startswith("_"):
            continue

        method = getattr(journal, name)

        if not callable(method):
            continue

        if "history" not in name:
            continue

        signature = inspect.signature(method)

        if list(signature.parameters) == ["operation_id"]:
            candidates.append(method)

    assert len(candidates) == 1, (
        "Expected one operation history reader"
    )

    reader = candidates[0]

    revisions = tuple(
        reader(operation_id=operation.operation_id)
    )

    assert len(revisions) == 4

    intent, dispatch, submitted, verified = revisions

    assert intent.status is JournalStatus.INTENT_RECORDED
    assert dispatch.status is JournalStatus.DISPATCHING
    assert submitted.status is JournalStatus.RESULT_RECORDED
    assert verified.status is JournalStatus.VERIFIED

    assert [item.revision for item in revisions] == [
        0, 1, 2, 3
    ]

    assert all(
        item.operation == operation
        for item in revisions
    )

    monkeypatch.setenv(
        "ELDERBERRY_AUTO_RECOVERY_ENABLED", "true"
    )

    monkeypatch.setenv(
        "ELDERBERRY_AUTO_EXECUTION_ENABLED", "true"
    )

    restored = recovery_runtime_context.restore_runtime_context(
        connection=connection,
        process_lock=lock,
        entry=verified,
    )

    assert restored.request == request

    # Synthetic readback timing: use real durable entries
    # without rewriting the already verified journal.
    current = {"entry": submitted}

    repository = SimpleNamespace(
        get_latest=lambda operation_id: current["entry"]
    )

    calls = []

    def restore(**kwargs):
        assert kwargs["connection"] is connection
        assert kwargs["process_lock"] is lock
        assert kwargs["entry"] == submitted
        return restored

    monkeypatch.setattr(
        recovery_runtime_context,
        "restore_runtime_context",
        restore,
    )

    if mode != "fencing_blocked":
        monkeypatch.setattr(
            worker,
            "_assert_external_service_live_interlock",
            lambda **kwargs: None,
        )

    verifier = object()
    execution = object()

    def verify(**kwargs):
        calls.append(kwargs)

        assert kwargs["request"] == request
        assert kwargs["stage_service"] is restored.stage_service
        assert kwargs["verifier"] is verifier
        assert kwargs["execution"] is execution

        if mode == "verification_failure":
            raise RuntimeError(
                "Synthetic verification failure"
            )

        if mode != "missing_durable_verification":
            current["entry"] = verified

        return {
            "operation_id": operation.operation_id,
            "stage": operation.stage.value,
            "processed_action": (
                "PREPARE_STAGE"
                if mode == "invalid_action"
                else "INDEPENDENT_VERIFICATION_REQUIRED"
            ),
            "result": None,
            "automatic_retry_authorized": False,
        }

    monkeypatch.setattr(
        worker,
        "run_live_stage_cycle",
        verify,
    )

    before = "\n".join(connection.iterdump())

    kwargs = {
        "worker": worker,
        "successor": intent,
        "repository": repository,
        "connection": connection,
        "process_lock": lock,
        "verifier": verifier,
        "execution": execution,
    }

    if mode == "verified":
        result = (
            recovery_dispatch_context
            .verify_dispatched_successor(**kwargs)
        )

        assert result["processed_action"] == (
            "INDEPENDENT_VERIFICATION_REQUIRED"
        )

        assert len(calls) == 1

        # Already verified operation must not run again.
        with pytest.raises(PermissionError):
            recovery_dispatch_context.verify_dispatched_successor(
                **kwargs
            )

        assert len(calls) == 1

    elif mode == "fencing_blocked":
        with pytest.raises(
            PermissionError,
            match="EXTERNAL_SERVICE_PERSISTENT_FENCING_REQUIRED",
        ):
            recovery_dispatch_context.verify_dispatched_successor(
                **kwargs
            )

        assert calls == []

    else:
        messages = {
            "verification_failure":
                "Synthetic verification failure",
            "invalid_action":
                "Unexpected verification result",
            "missing_durable_verification":
                "Independent verification not durable",
        }

        with pytest.raises(
            RuntimeError,
            match=messages[mode],
        ):
            recovery_dispatch_context.verify_dispatched_successor(
                **kwargs
            )

        assert len(calls) == 1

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
