import ast
from pathlib import Path


def worker_method():
    tree = ast.parse(
        Path(
            "app/services/automatic_recovery_worker.py"
        ).read_text()
    )
    methods = [
        node for node in ast.walk(tree)
        if isinstance(node, ast.FunctionDef)
        and node.name == "execute_external_service_stage"
    ]
    assert len(methods) == 1
    return methods[0]


def test_external_worker_boundary_exists():
    assert worker_method()


def test_external_worker_uses_authorized_observation():
    source = ast.unparse(worker_method())
    assert "ExternalServiceAuthorizedObservation(" in source
    assert "observation.execute()" in source


def test_external_worker_checks_lock():
    source = ast.unparse(worker_method())
    assert source.count(
        "self._process_lock.assert_owned()"
    ) == 2


def test_external_worker_rejects_authority():
    source = ast.unparse(worker_method())

    for flag in (
        "dispatch_authorized",
        "journal_recording_authorized",
        "finalization_authorized",
        "lock_release_allowed",
    ):
        assert f"decision.{flag} is not False" in source


def test_external_worker_remains_blocked():
    method = worker_method()
    assert isinstance(method.body[-1], ast.Raise)
    assert (
        "EXTERNAL_SERVICE_EXECUTION_CONTROLS_REQUIRED"
        in ast.unparse(method)
    )


def test_external_worker_has_no_completion_side_effect():
    source = ast.unparse(worker_method())

    for forbidden in (
        ".consume(",
        ".issue(",
        ".record_result(",
        ".record_aggregate_verification(",
        ".transition_owned(",
        ".release(",
        ".commit(",
    ):
        assert forbidden not in source
