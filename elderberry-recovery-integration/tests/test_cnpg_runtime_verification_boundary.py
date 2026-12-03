import ast
import inspect
import textwrap

import pytest

from app.services.cnpg_runtime_backend import (
    CNPGRuntimeBackend,
)


def method_tree():
    return ast.parse(
        textwrap.dedent(
            inspect.getsource(
                CNPGRuntimeBackend.verify_submission
            )
        )
    )


def test_runtime_checked_before_verification(
    monkeypatch,
):
    backend = object.__new__(
        CNPGRuntimeBackend
    )

    def blocked(self):
        raise PermissionError("Synthetic runtime blocked")

    monkeypatch.setattr(
        CNPGRuntimeBackend,
        "_assert_live_runtime",
        blocked,
    )

    with pytest.raises(
        PermissionError,
        match="Synthetic runtime blocked",
    ):
        backend.verify_submission(
            request=None,
            stage_service=None,
            verifier=None,
        )


def test_invalid_request_blocked(monkeypatch):
    backend = object.__new__(
        CNPGRuntimeBackend
    )

    monkeypatch.setattr(
        CNPGRuntimeBackend,
        "_assert_live_runtime",
        lambda self: None,
    )

    with pytest.raises(
        TypeError,
        match="Invalid promotion request",
    ):
        backend.verify_submission(
            request=None,
            stage_service=None,
            verifier=None,
        )


def test_independent_observation_precedes_journal():
    calls = [
        node for node in ast.walk(method_tree())
        if isinstance(node, ast.Call)
    ]

    observation = [
        node.lineno for node in calls
        if ast.unparse(node.func)
            == "observe_live_promotion"
    ]

    fencing = sorted(
        node.lineno for node in calls
        if ast.unparse(node.func)
            == "self._assert_persistent_fencing_interlock"
    )

    journal = [
        node.lineno for node in calls
        if ast.unparse(node.func)
            == "stage_service._journal.record_verification"
    ]

    assert len(observation) == 1
    assert len(fencing) == 2
    assert len(journal) == 1

    assert (
        fencing[0]
        < observation[0]
        < fencing[1]
        < journal[0]
    )


def test_journal_requires_durable_evidence():
    calls = [
        node for node in ast.walk(method_tree())
        if isinstance(node, ast.Call)
        and ast.unparse(node.func)
            == "stage_service._journal.record_verification"
    ]

    assert len(calls) == 1

    arguments = {
        keyword.arg: keyword.value
        for keyword in calls[0].keywords
    }

    assert (
        ast.unparse(
            arguments["stage_evidence_repository"].func
        )
        == "RecoveryStageEvidenceRepository"
    )

    assert (
        arguments["expected_verifier"].value
        == "live:cnpg-readback"
    )


def test_no_direct_mutation_or_advancement():
    source = inspect.getsource(
        CNPGRuntimeBackend.verify_submission
    )

    for forbidden in (
        "call_api(",
        "connect_writer(",
        "release_lock(",
        "advance_stage(",
        "transition_owned(",
    ):
        assert forbidden not in source


def test_no_caller_supplied_execution_or_observation():
    parameters = inspect.signature(
        CNPGRuntimeBackend.verify_submission
    ).parameters

    assert set(parameters) == {
        "self",
        "request",
        "stage_service",
        "verifier",
    }
