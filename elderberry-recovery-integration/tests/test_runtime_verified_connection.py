import ast
import inspect
import textwrap

from tools.run_recovery_worker import run_runtime_cycle


def runtime_tree():
    return ast.parse(
        textwrap.dedent(
            inspect.getsource(run_runtime_cycle)
        )
    )


def test_runtime_configuration_is_explicit():
    parameters = inspect.signature(
        run_runtime_cycle
    ).parameters

    for name in (
        "successor_targets",
        "external_safety_config",
    ):
        assert parameters[name].kind is (
            inspect.Parameter.KEYWORD_ONLY
        )
        assert parameters[name].default is None


def test_runtime_calls_verified_successor_cycle():
    calls = [
        node for node in ast.walk(runtime_tree())
        if isinstance(node, ast.Call)
        and ast.unparse(node.func)
            == "worker.run_verified_successor_cycle"
    ]

    assert len(calls) == 1

    assert {
        item.arg for item in calls[0].keywords
    } == {
        "request",
        "stage_service",
        "target_fields",
        "external_safety_config",
    }


def test_fencing_precedes_advancement():
    calls = [
        node for node in ast.walk(runtime_tree())
        if isinstance(node, ast.Call)
    ]

    fencing = [
        node.lineno for node in calls
        if ast.unparse(node.func)
            == "worker._assert_external_service_live_interlock"
    ]

    advance = [
        node.lineno for node in calls
        if ast.unparse(node.func)
            == "worker.run_verified_successor_cycle"
    ]

    assert len(fencing) == len(advance) == 1
    assert fencing[0] < advance[0]


def test_runtime_does_not_directly_release_global_lock():
    source = inspect.getsource(run_runtime_cycle)

    assert "DELETE FROM" not in source
    assert "release_lock(" not in source


def test_runtime_does_not_derive_trusted_identities():
    source = inspect.getsource(run_runtime_cycle)

    assert "latest.executor" not in source
    assert "latest.verifier" not in source
    assert "ExternalServiceSafetyConfig(" not in source
