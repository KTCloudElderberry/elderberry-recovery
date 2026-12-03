import ast
from pathlib import Path

import pytest


def runtime_cycle():
    path = Path("tools/run_recovery_worker.py")

    tree = ast.parse(path.read_text())

    return next(
        node for node in tree.body
        if isinstance(node, ast.FunctionDef)
        and node.name == "run_runtime_cycle"
    )


def test_dispatch_provider_defaults_to_disabled():
    cycle = runtime_cycle()

    defaults = {
        arg.arg: value
        for arg, value in zip(
            cycle.args.kwonlyargs,
            cycle.args.kw_defaults,
        )
    }

    default = defaults["dispatch_provider"]

    assert isinstance(default, ast.Constant)
    assert default.value is None


def test_dispatch_only_in_verified_successor_branch():
    from pathlib import Path
    import ast

    tree = ast.parse(
        Path("tools/run_recovery_worker.py").read_text()
    )

    functions = {
        node.name: node
        for node in tree.body
        if isinstance(node, ast.FunctionDef)
    }

    cycle = functions["run_runtime_cycle"]
    helper = functions["process_fresh_successor"]

    def calls(node, name):
        return [
            item for item in ast.walk(node)
            if isinstance(item, ast.Call)
            and isinstance(item.func, ast.Name)
            and item.func.id == name
        ]

    assert not calls(cycle, "dispatch_new_successor")
    assert len(calls(helper, "dispatch_new_successor")) == 1

    handoffs = calls(cycle, "process_fresh_successor")
    assert len(handoffs) == 2

    handoff = next(
        call for call in handoffs
        if any(
            kw.arg == "successor"
            and ast.unparse(kw.value) == "successor"
            for kw in call.keywords
        )
    )

    manual_handoff = next(
        call for call in handoffs
        if any(
            kw.arg == "successor"
            and ast.unparse(kw.value) == "successor_entry"
            for kw in call.keywords
        )
    )

    assert manual_handoff is not handoff

    assert any(
        isinstance(node, ast.If)
        and ast.unparse(node.test)
            == "not manual_successor_runtime_connected"
        and any(
            item is manual_handoff
            for child in node.orelse
            for item in ast.walk(child)
        )
        for node in ast.walk(cycle)
    )

    verified_branches = [
        node for node in ast.walk(cycle)
        if isinstance(node, ast.If)
        and "latest.status is JournalStatus.VERIFIED"
            in ast.unparse(node.test)
        and any(
            item is handoff
            for child in node.body
            for item in ast.walk(child)
        )
    ]

    assert verified_branches

    assert any(
        isinstance(node, ast.If)
        and ast.unparse(node.test)
            == "dispatch_provider is not None"
        and calls(node, "dispatch_new_successor")
        for node in ast.walk(helper)
    )


def test_dispatch_after_successor_readback():
    from pathlib import Path
    import ast

    source = Path(
        "tools/run_recovery_worker.py"
    ).read_text()

    tree = ast.parse(source)

    cycle = next(
        node for node in tree.body
        if isinstance(node, ast.FunctionDef)
        and node.name == "run_runtime_cycle"
    )

    body = ast.get_source_segment(source, cycle)

    markers = (
        "Successor runtime readback mismatch",
        "Successor state readback mismatch",
        "VERIFIED_STAGE_SUCCESSOR_RECORDED",
        "dispatch_outcome = process_fresh_successor(",
    )

    positions = [body.index(marker) for marker in markers]

    assert positions == sorted(positions)
    assert len(set(positions)) == len(positions)


def test_dispatch_context_forwarded():
    from pathlib import Path
    import ast

    tree = ast.parse(
        Path("tools/run_recovery_worker.py").read_text()
    )

    functions = {
        node.name: node
        for node in tree.body
        if isinstance(node, ast.FunctionDef)
    }

    def arguments(function, call_name):
        calls = [
            node for node in ast.walk(function)
            if isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id == call_name
        ]

        if call_name == "process_fresh_successor":
            assert len(calls) == 2

            calls = [
                call for call in calls
                if any(
                    kw.arg == "successor"
                    and ast.unparse(kw.value) == "successor"
                    for kw in call.keywords
                )
            ]

        assert len(calls) == 1

        return {
            kw.arg: ast.unparse(kw.value)
            for kw in calls[0].keywords
        }

    handoff = arguments(
        functions["run_runtime_cycle"],
        "process_fresh_successor",
    )

    assert handoff == {
        "worker": "worker",
        "successor": "successor",
        "repository": "repository",
        "connection": "connection",
        "lock": "lock",
        "dispatch_provider": "dispatch_provider",
        "result": "result",
        "hold": "hold",
        "expected_state": "expected_state",
        "STAGE_ORDER": "STAGE_ORDER",
        "JournalStatus": "JournalStatus",
    }

    dispatch = arguments(
        functions["process_fresh_successor"],
        "dispatch_new_successor",
    )

    assert dispatch == {
        "worker": "worker",
        "successor": "successor",
        "repository": "repository",
        "connection": "connection",
        "process_lock": "lock",
        "safety_service": "dependencies['safety_service']",
        "probe": "dependencies['probe']",
    }


def test_manual_dispatch_context_and_readback():
    import ast
    from pathlib import Path

    source = Path(
        "tools/run_recovery_worker.py"
    ).read_text()

    tree = ast.parse(source)

    cycle = next(
        node for node in tree.body
        if isinstance(node, ast.FunctionDef)
        and node.name == "run_runtime_cycle"
    )

    calls = [
        node for node in ast.walk(cycle)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id == "process_fresh_successor"
    ]

    manual = next(
        node for node in calls
        if any(
            kw.arg == "successor"
            and ast.unparse(kw.value) == "successor_entry"
            for kw in node.keywords
        )
    )

    assert {
        kw.arg: ast.unparse(kw.value)
        for kw in manual.keywords
    } == {
        "worker": "worker",
        "successor": "successor_entry",
        "repository": "journal",
        "connection": "connection",
        "lock": "lock",
        "dispatch_provider": "dispatch_provider",
        "result": "result",
        "hold": "manual_hold",
        "expected_state": "'RECOVERING'",
        "STAGE_ORDER": "STAGE_ORDER",
        "JournalStatus": "JournalStatus",
    }

    markers = (
        "prepare_manual_recovery_reentry(",
        "Manual successor readback mismatch",
        "Manual recovery state mismatch",
        "outcome = process_fresh_successor(",
    )

    positions = [
        source.index(marker)
        for marker in markers
    ]

    assert positions == sorted(positions)

    assert (
        "type(dispatch_provider) is BoundRuntimeProvider"
        in source
    )

    assert (
        "Live execution dependencies not connected"
        in source
    )
