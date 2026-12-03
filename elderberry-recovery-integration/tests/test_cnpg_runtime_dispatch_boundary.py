import ast
import inspect
import json
import textwrap

import pytest

from app.services.cnpg_runtime_backend import (
    CNPGRuntimeBackend,
)


def submit_tree():
    return ast.parse(
        textwrap.dedent(
            inspect.getsource(
                CNPGRuntimeBackend.submit
            )
        )
    )


@pytest.mark.parametrize(
    "value",
    [None, "", "false", "TRUE", "1"],
)
def test_execution_policy_blocks_before_context(
    monkeypatch,
    value,
):
    key = "ELDERBERRY_AUTO_EXECUTION_ENABLED"

    if value is None:
        monkeypatch.delenv(key, raising=False)
    else:
        monkeypatch.setenv(key, value)

    backend = object.__new__(
        CNPGRuntimeBackend
    )

    with pytest.raises(
        PermissionError,
        match="Automatic execution disabled",
    ):
        backend.submit(
            request=None,
            stage_service=None,
            dispatch=None,
        )


def test_transport_serialization_roundtrip():
    parameters = {
        "_request_timeout": (5, 10),
        "body": [
            {
                "op": "test",
                "path": "/metadata/uid",
                "value": "synthetic-uid",
            },
        ],
    }

    persisted = json.dumps(
        parameters,
        sort_keys=True,
        allow_nan=False,
    )

    assert parameters != json.loads(persisted)

    assert json.dumps(
        parameters,
        sort_keys=True,
        allow_nan=False,
    ) == persisted

    changed = dict(parameters)
    changed["_request_timeout"] = (5, 20)

    assert json.dumps(
        changed,
        sort_keys=True,
        allow_nan=False,
    ) != persisted


def test_submit_uses_canonical_comparison():
    tree = submit_tree()

    matches = [
        node for node in ast.walk(tree)
        if isinstance(node, ast.Compare)
        and isinstance(node.left, ast.Call)
        and ast.unparse(node.left.func)
            == "json.dumps"
        and any(
            ast.unparse(value) == "row[3]"
            for value in node.comparators
        )
    ]

    assert len(matches) == 1


def test_interruption_signature_matches():
    calls = [
        node for node in ast.walk(submit_tree())
        if isinstance(node, ast.Call)
        and ast.unparse(node.func)
            == "self.interrupt_uncertain_submission"
    ]

    assert len(calls) == 1

    arguments = {
        item.arg for item in calls[0].keywords
    }

    signature = inspect.signature(
        CNPGRuntimeBackend.interrupt_uncertain_submission
    )

    assert arguments == (
        set(signature.parameters) - {"self"}
    )


def test_fencing_checked_before_record_and_patch():
    calls = [
        node for node in ast.walk(submit_tree())
        if isinstance(node, ast.Call)
    ]

    fencing = sorted(
        node.lineno for node in calls
        if ast.unparse(node.func)
            == "self._assert_persistent_fencing_interlock"
    )

    record = [
        node.lineno for node in calls
        if ast.unparse(node.func)
            == "self.record_submission_started"
    ]

    patch = [
        node.lineno for node in calls
        if ast.unparse(node.func)
            == "transport._api.call_api"
    ]

    assert len(fencing) == 2
    assert len(record) == 1
    assert len(patch) == 1

    assert (
        fencing[0]
        < record[0]
        < fencing[1]
        < patch[0]
    )


def test_persistent_fencing_remains_blocked(
    monkeypatch,
):
    backend = object.__new__(
        CNPGRuntimeBackend
    )

    monkeypatch.setattr(
        CNPGRuntimeBackend,
        "_assert_live_runtime",
        lambda self: None,
    )

    monkeypatch.setattr(
        CNPGRuntimeBackend,
        "assert_fencing_predecessor",
        lambda self, **kwargs: None,
    )

    with pytest.raises(
        PermissionError,
        match="LIVE_FENCING_INTERLOCK_REQUIRED",
    ):
        backend._assert_persistent_fencing_interlock(
            request=None,
        )
