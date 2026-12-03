import ast
import inspect
import textwrap

import pytest

from app.services.postgres_write_runtime import (
    PostgresWriteRuntime,
)


def source():
    return inspect.getsource(
        PostgresWriteRuntime.verify_submission
    )


def calls():
    tree = ast.parse(
        textwrap.dedent(source())
    )

    return [
        (
            ast.unparse(node.func),
            node.lineno,
        )
        for node in ast.walk(tree)
        if isinstance(node, ast.Call)
    ]


def positions(name):
    return sorted(
        line
        for function, line in calls()
        if function == name
    )


def test_live_interlock_remains_blocked(
    monkeypatch,
):
    runtime = object.__new__(
        PostgresWriteRuntime
    )

    monkeypatch.setattr(
        runtime,
        "_assert_runtime",
        lambda: None,
    )

    with pytest.raises(
        PermissionError,
        match="POSTGRES_LIVE_INTERLOCK_REQUIRED",
    ):
        runtime._assert_live_interlock(
            request=None,
        )


def test_commit_required_before_readback():
    assert (
        positions("self._repository.load")[0]
        < positions(
            "self.collect_independent_readback"
        )[0]
    )

    assert 'state != "COMMIT_RECORDED"' in source()


def test_readback_precedes_verified_journal():
    assert (
        positions(
            "self.collect_independent_readback"
        )[0]
        < positions(
            "stage_service._journal.record_verification"
        )[0]
    )


def test_interlock_rechecked_before_verification():
    interlocks = positions(
        "self._assert_live_interlock"
    )

    readback = positions(
        "self.collect_independent_readback"
    )[0]

    journal = positions(
        "stage_service._journal.record_verification"
    )[0]

    assert len(interlocks) == 2

    assert (
        interlocks[0]
        < readback
        < interlocks[1]
        < journal
    )


def test_durable_evidence_repository_connected():
    assert positions(
        "RecoveryStageEvidenceRepository"
    )

    assert (
        "stage_evidence_repository=evidence_repository"
        in source()
    )


def test_history_revalidated():
    assert "current != history" in source()

    assert len(
        positions("stage_service._assert_active")
    ) == 2


def test_verification_failure_requires_review():
    assert positions(
        "self._repository.mark_reconcile_required"
    )

    assert positions(
        "stage_service.interrupt_stage"
    )

    assert (
        "POSTGRES_VERIFICATION_REVIEW_REQUIRED"
        in source()
    )


def test_verified_stage_not_interrupted():
    assert (
        'current[-1].status.value in ('
        in source()
    )

    assert '"RESULT_RECORDED"' in source()
    assert '"RECONCILE_REQUIRED"' in source()


def test_no_direct_dns_mutation():
    assert "cloudflare" not in source().lower()
    assert "connect_writer(" not in source()
    assert "commit(" not in source()
