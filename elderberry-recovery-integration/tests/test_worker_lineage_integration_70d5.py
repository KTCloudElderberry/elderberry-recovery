
import ast
from pathlib import Path

import pytest

from app.services.postgres_periodic_lineage import (
    PeriodicLineageCollector,
)
from test_postgres_lineage_repository import (
    context,
    TARGET,
)


def worker_section(start, end):
    source = Path(
        "tools/run_recovery_worker.py"
    ).read_text()

    import textwrap

    begin = source.index(start)
    finish = source.index(end, begin)

    return compile(
        textwrap.dedent(source[begin:finish]),
        "<worker-lineage-section>",
        "exec",
    )


def initialize(context, factory):
    namespace = {
        "connection": context[1],
        "process_lock": context[2],
        "lineage_collector_factory": factory,
        "retry_provider": None,
    }

    code = worker_section(
        "            lineage_collector = None",
        "            cycles = 0",
    )

    exec(code, namespace)

    return namespace


def test_optional_collector(context):
    namespace = initialize(context, None)

    assert namespace["lineage_collector"] is None


def test_initialize_and_tick(context, monkeypatch):
    calls = []

    def unavailable():
        calls.append("COLLECTED")
        raise TimeoutError()

    def factory(**kwargs):
        return PeriodicLineageCollector(
            **kwargs,
            **TARGET,
            collector=unavailable,
        )

    namespace = initialize(context, factory)

    service = namespace["lineage_collector"]

    assert service.connection is context[1]
    assert service.lock is context[2]

    service.repository._assert_schema()

    monkeypatch.setattr(
        service, "_blocked", lambda: None
    )

    before = tuple(context[1].iterdump())

    code = worker_section(
        "                if lineage_collector is not None:",
        "                result = run_runtime_cycle(",
    )

    exec(code, namespace)

    assert namespace["lineage_result"] == (
        "OBSERVATION_UNAVAILABLE"
    )

    assert calls == ["COLLECTED"]

    exec(code, namespace)

    assert namespace["lineage_result"] == "NOT_DUE"
    assert calls == ["COLLECTED"]

    assert tuple(context[1].iterdump()) == before
    assert not context[1].in_transaction


def test_invalid_factory(context):
    with pytest.raises(
        TypeError, match="Invalid lineage collector factory"
    ):
        initialize(context, object())


def test_invalid_collector(context):
    with pytest.raises(
        TypeError, match="Invalid lineage collector"
    ):
        initialize(context, lambda **kwargs: object())


@pytest.mark.parametrize(
    "attribute", ["connection", "lock"]
)
def test_binding_mismatch(context, attribute):
    def factory(**kwargs):
        service = PeriodicLineageCollector(
            **kwargs,
            **TARGET,
        )

        setattr(service, attribute, object())

        return service

    with pytest.raises(
        RuntimeError,
        match="Lineage runtime binding mismatch",
    ):
        initialize(context, factory)


def test_existing_authority_boundaries():
    source = Path(
        "tools/run_recovery_worker.py"
    ).read_text()

    ast.parse(source)

    tree = ast.parse(source)

    live_guards = []

    for node in ast.walk(tree):
        if not isinstance(node, ast.If):
            continue

        if ast.unparse(node.test) != (
            "database == integration_database"
        ):
            continue

        for child in node.body:
            if not isinstance(child, ast.If):
                continue

            if ast.unparse(child.test) != (
                "os.environ.get("
                "'ELDERBERRY_AUTO_EXECUTION_ENABLED'"
                ") == 'true'"
            ):
                continue

            dependency_guards = [
                guard for guard in child.body
                if isinstance(guard, ast.If)
                and ast.dump(guard.test) == ast.dump(
                    ast.parse(
                        "type(runtime_config) is not LiveRuntimeConfig"
                        " or type(dispatch_provider) is not LiveBoundRuntimeProvider"
                        " or not callable(lineage_collector_factory)",
                        mode="eval",
                    ).body
                )
            ]

            assert len(dependency_guards) == 1

            binding_guards = [
                guard for guard in child.body
                if isinstance(guard, ast.If)
                and ast.dump(guard.test) == ast.dump(
                    ast.parse(
                        "bound_kwargs.get('runtime_config') is not runtime_config"
                        " or bound_kwargs.get('dispatch_provider') is not dispatch_provider",
                        mode="eval",
                    ).body
                )
            ]

            assert len(binding_guards) == 1

            assert any(
                isinstance(statement, ast.Raise)
                and isinstance(statement.exc, ast.Call)
                and ast.unparse(statement.exc.func) == "PermissionError"
                and len(statement.exc.args) == 1
                and isinstance(statement.exc.args[0], ast.Constant)
                and statement.exc.args[0].value
                    == "Live runtime binding mismatch"
                for statement in binding_guards[0].body
            )

            for statement in dependency_guards[0].body:
                if (
                    isinstance(statement, ast.Raise)
                    and isinstance(statement.exc, ast.Call)
                    and isinstance(
                        statement.exc.func, ast.Name
                    )
                    and statement.exc.func.id
                        == "PermissionError"
                    and len(statement.exc.args) == 1
                    and isinstance(
                        statement.exc.args[0],
                        ast.Constant,
                    )
                    and statement.exc.args[0].value
                        == "Live execution dependencies not connected"
                ):
                    live_guards.append(statement)

    assert len(live_guards) == 1

    manual_runtime_guards = [
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.Assign)
        and any(
            isinstance(target, ast.Name)
            and target.id
                == "manual_successor_runtime_connected"
            for target in node.targets
        )
    ]

    assert len(manual_runtime_guards) == 1
    guard = manual_runtime_guards[0].value

    assert isinstance(guard, ast.BoolOp)
    assert isinstance(guard.op, ast.And)

    assert [ast.unparse(value) for value in guard.values] == [
        "type(dispatch_provider) is BoundRuntimeProvider",
        "type(cnpg_target) is dict",
        "bool(cnpg_target)",
    ]

    from app.services.recovery_bound_runtime import (
        BoundRuntimeProvider,
    )

    class DerivedProvider(BoundRuntimeProvider):
        pass

    bound = object.__new__(BoundRuntimeProvider)
    derived = object.__new__(DerivedProvider)

    expression = compile(
        ast.Expression(body=guard),
        "<manual-runtime-guard>",
        "eval",
    )

    for provider, target, expected in (
        (None, {"cluster_uid": "test"}, False),
        (object(), {"cluster_uid": "test"}, False),
        (derived, {"cluster_uid": "test"}, False),
        (bound, None, False),
        (bound, {}, False),
        (bound, "invalid", False),
        (bound, {"cluster_uid": "test"}, True),
    ):
        actual = eval(
            expression,
            {
                "__builtins__": {
                    "type": type,
                    "bool": bool,
                    "dict": dict,
                },
                "BoundRuntimeProvider": BoundRuntimeProvider,
                "dispatch_provider": provider,
                "cnpg_target": target,
            },
        )

        assert actual is expected
    assert "Unexpected execution authority" in source

    for authority in (
        "dispatch_authorized",
        "promotion_authorized",
        "lock_release_authorized",
    ):
        assert authority in source
