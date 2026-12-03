import ast
from pathlib import Path

import pytest

from app.services.recovery_runtime_config import (
    RecoveryRuntimeConfig,
    runtime_cycle_kwargs,
)


def test_missing_config_preserves_default():
    assert runtime_cycle_kwargs(None) == {}


@pytest.mark.parametrize(
    "value",
    [{}, True, "invalid", object()],
)
def test_invalid_runtime_config_rejected(value):
    with pytest.raises(TypeError):
        runtime_cycle_kwargs(value)


def test_incomplete_successor_targets_rejected():
    with pytest.raises(
        ValueError,
        match="Incomplete successor configuration",
    ):
        RecoveryRuntimeConfig(
            successor_targets={},
            external_safety_config=None,
        )


def test_runtime_main_forwards_configuration():
    tree = ast.parse(
        Path("tools/run_recovery_worker.py").read_text()
    )

    main = next(
        node for node in tree.body
        if isinstance(node, ast.FunctionDef)
        and node.name == "main"
    )

    assert [
        arg.arg for arg in main.args.kwonlyargs
    ] == [
        "runtime_config",
        "dispatch_provider",
        "lineage_collector_factory",
        "retry_provider",
    ]

    assert len(main.args.kw_defaults) == 4

    assert all(
        isinstance(value, ast.Constant)
        and value.value is None
        for value in main.args.kw_defaults
    )

    calls = [
        node for node in ast.walk(main)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id == "run_runtime_cycle"
    ]

    assert len(calls) == 1

    call = calls[0]

    assert len(call.args) == 1
    assert ast.unparse(call.args[0]) == "worker"

    assert len(call.keywords) == 4

    forwarded = {
        item.arg: ast.unparse(item.value)
        for item in call.keywords
    }

    assert forwarded == {
        None: "runtime_cycle_kwargs(runtime_config)",
        "dispatch_provider": "dispatch_provider",
        "retry_provider": "retry_provider",
        "manual_fencing_target": (
            "dict(lineage_collector.target) "
            "if lineage_collector is not None else None"
        ),
    }


def test_lineage_factory_optional_70e2():
    tree = ast.parse(
        Path("tools/run_recovery_worker.py").read_text()
    )

    main = next(
        node for node in tree.body
        if isinstance(node, ast.FunctionDef)
        and node.name == "main"
    )

    arguments = dict(zip(
        [arg.arg for arg in main.args.kwonlyargs],
        main.args.kw_defaults,
    ))

    assert set(arguments) == {
        "runtime_config",
        "dispatch_provider",
        "lineage_collector_factory",
        "retry_provider",
    }

    for default in arguments.values():
        assert isinstance(default, ast.Constant)
        assert default.value is None
