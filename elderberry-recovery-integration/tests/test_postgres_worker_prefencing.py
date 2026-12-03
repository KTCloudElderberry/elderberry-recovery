import ast
from pathlib import Path

import pytest

from app.services import automatic_recovery_worker


def worker_methods():
    path = Path(automatic_recovery_worker.__file__)
    tree = ast.parse(path.read_text())

    return {
        node.name: node
        for node in ast.walk(tree)
        if isinstance(node, ast.FunctionDef)
    }


def calls(node):
    return {
        child.func.attr
        for child in ast.walk(node)
        if isinstance(child, ast.Call)
        and isinstance(child.func, ast.Attribute)
    }


def test_atomic_intent_connected():
    method = worker_methods()["prepare_fencing_stage"]

    assert "record_intent" in calls(method)
    assert "load_durable_request" in calls(method)
    assert "revalidate_fencing_candidate" in calls(method)
    assert "hold" in calls(method)


def test_legacy_worker_intent_blocked():
    method = worker_methods()["prepare_fencing_intent"]

    assert "record_intent" not in calls(method)

    assert any(
        isinstance(node, ast.Constant)
        and node.value
        == "Atomic PostgreSQL trust and fencing intent required"
        for node in ast.walk(method)
    )


@pytest.mark.parametrize("forbidden", [
    "prepare_fencing_intent",
    "prepare_fencing_dispatch",
    "prepare_mutation_dispatch",
    "submit_live",
    "submit_aws_fencing",
    "commit",
    "rollback",
    "release",
])
def test_no_dispatch_or_mutation(forbidden):
    method = worker_methods()["prepare_fencing_stage"]

    assert forbidden not in calls(method)


def test_existing_dispatch_boundary_preserved():
    method = worker_methods()["prepare_fencing_dispatch"]

    assert "prepare_mutation_dispatch" in calls(method)
    assert "interrupt_stage" in calls(method)
