import ast
import inspect
import textwrap

import pytest

from app.services.aws_fencing_execution import (
    AWSFencingExecutionError,
    record_approved_live_submission,
    record_sdk_submission,
    record_synthetic_submission,
    _submit_with_durable_guard,
)


def function_tree(function):
    return ast.parse(
        textwrap.dedent(
            inspect.getsource(function)
        )
    ).body[0]


def source(function):
    return inspect.getsource(function)


class ForbiddenDependency:
    def __getattribute__(self, name):
        raise AssertionError(
            "Blocked live submission touched a dependency"
        )


def test_live_submission_blocked_before_dependencies():
    forbidden = ForbiddenDependency()

    with pytest.raises(
        AWSFencingExecutionError,
        match=(
            "LIVE_AWS_SUBMISSION_REQUIRES_"
            "AUTHORITATIVE_TRUST"
        ),
    ):
        record_approved_live_submission(
            connection=forbidden,
            process_lock=forbidden,
            stage_service=forbidden,
            request=forbidden,
            plan=forbidden,
            dispatch=forbidden,
            mutation_client=forbidden,
            approval_path=forbidden,
        )


@pytest.mark.parametrize(
    "enabled",
    ["true", "false"],
)
def test_live_submission_blocked_regardless_of_flag(
    monkeypatch,
    enabled,
):
    monkeypatch.setenv(
        "ELDERBERRY_AUTO_RECOVERY_ENABLED",
        enabled,
    )

    monkeypatch.setenv(
        "ELDERBERRY_AUTO_EXECUTION_ENABLED",
        enabled,
    )

    with pytest.raises(
        AWSFencingExecutionError,
        match="LIVE_AWS_SUBMISSION",
    ):
        record_approved_live_submission(
            connection=None,
            process_lock=None,
            stage_service=None,
            request=None,
            plan=None,
            dispatch=None,
            mutation_client=None,
            approval_path=None,
        )


def test_live_block_is_first_executable_statement():
    tree = function_tree(
        record_approved_live_submission
    )

    assert isinstance(tree.body[1], ast.Raise)


def test_sdk_initial_trust_precedes_durable_guard():
    text = source(record_sdk_submission)

    assert text.index(
        "trust_before = validator.validate("
    ) < text.index(
        "return _submit_with_durable_guard("
    )


def test_sdk_final_trust_precedes_transport():
    text = source(record_sdk_submission)

    assert text.index(
        "trust_now = validator.validate("
    ) < text.index(
        "return mutation_client.submit("
    )


def test_sdk_trust_continuity_required():
    text = source(record_sdk_submission)

    assert text.index(
        "if trust_now != trust_before:"
    ) < text.index(
        "return mutation_client.submit("
    )


def test_sdk_uses_guarded_transport():
    text = source(record_sdk_submission)

    assert "submit=guarded_submit," in text
    assert "submit=mutation_client.submit," not in text


def test_sdk_requires_dispatching_trust_twice():
    text = source(record_sdk_submission)

    assert text.count(
        "expected_status=JournalStatus.DISPATCHING"
    ) == 2


def test_sdk_network_denial_preserved():
    text = source(record_sdk_submission)

    assert "handlers.register_first(" in text
    assert "handlers.unregister(" in text
    assert "deny_live_request" in text
    assert "Live AWS mutation prohibited" in text

    assert text.index(
        "handlers.register_first("
    ) < text.index(
        "return _submit_with_durable_guard("
    )


def test_durable_guard_precedes_transport():
    text = source(_submit_with_durable_guard)

    assert text.index(
        "submission_guard.begin_submission("
    ) < text.index(
        "response = submit(parameters)"
    )


def test_transport_failure_requires_reconciliation():
    text = source(_submit_with_durable_guard)

    assert text.index(
        "response = submit(parameters)"
    ) < text.index(
        "submission_guard.require_reconciliation("
    )


def test_synthetic_transport_remains_separate():
    text = source(record_synthetic_submission)

    assert "return synthetic_response" in text
    assert "submit=submit" in text
    assert "mutation_client" not in text
