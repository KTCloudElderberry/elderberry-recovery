import inspect
from unittest.mock import Mock

import pytest

from app.services import automatic_recovery_worker
from app.services.cloudflare_runtime_backend import (
    CloudflareRuntimeBackend,
)


def worker_class():
    classes = [
        cls for cls in vars(automatic_recovery_worker).values()
        if isinstance(cls, type)
        and "execute_postgres_stage" in cls.__dict__
    ]

    assert len(classes) == 1
    return classes[0]


def test_execution_fencing_before_dispatch():
    source = inspect.getsource(
        worker_class().execute_cloudflare_stage
    )

    assert (
        source.index("backend._assert_persistent_fencing_interlock(")
        < source.index("self.prepare_followup_stage(")
        < source.index("backend.submit(")
    )


def test_verification_fencing_before_readback():
    source = inspect.getsource(
        worker_class().verify_cloudflare_stage
    )

    assert (
        source.index("backend._assert_persistent_fencing_interlock(")
        < source.index("backend.verify_submission(")
    )


def test_runtime_fencing_remains_blocked():
    source = inspect.getsource(
        CloudflareRuntimeBackend._assert_persistent_fencing_interlock
    )

    import ast
    import textwrap

    tree = ast.parse(textwrap.dedent(source))

    calls = [
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id == "require_persistent_fencing"
    ]

    assert len(calls) == 1

    arguments = {
        keyword.arg: ast.unparse(keyword.value)
        for keyword in calls[0].keywords
    }

    assert arguments == {
        "reason": "'CLOUDFLARE_LIVE_INTERLOCK_REQUIRED'",
        "request": "request",
        "runtime": "self",
    }

    from app.services.persistent_fencing_interlock import (
        require_persistent_fencing,
    )

    import pytest

    with pytest.raises(PermissionError):
        require_persistent_fencing(
            reason="CLOUDFLARE_LIVE_INTERLOCK_REQUIRED",
        )


def test_runtime_rejects_invalid_request():
    backend = object.__new__(CloudflareRuntimeBackend)

    with pytest.raises(TypeError, match="Invalid DNS request"):
        backend._assert_persistent_fencing_interlock(
            request=None,
        )


def test_mutation_gate_preserved():
    backend = object.__new__(CloudflareRuntimeBackend)

    backend.assert_live_context = Mock()
    backend._assert_persistent_fencing_interlock = Mock(
        side_effect=PermissionError("Synthetic fencing denied")
    )

    with pytest.raises(
        PermissionError,
        match="Synthetic fencing denied",
    ):
        backend._assert_mutation_interlock(
            request=None,
            dispatch=None,
        )

    backend.assert_live_context.assert_called_once()


def test_durable_receipt_before_readback():
    source = inspect.getsource(
        CloudflareRuntimeBackend.verify_submission
    )

    assert (
        source.index("self.store.read(")
        < source.index("adapter.verify_live_record(")
        < source.index("._journal.record_verification(")
    )

    assert "Durable DNS execution mismatch" in source
    assert "Durable DNS receipt changed" in source


def test_worker_does_not_authorize_completion():
    source = inspect.getsource(
        worker_class().verify_cloudflare_stage
    )

    assert '"service_verified": False' in source
    assert '"next_stage_authorized": False' in source
    assert '"retry_authorized": False' in source
    assert '"lock_release_authorized": False' in source


def test_worker_requires_recorded_execution():
    source = inspect.getsource(
        worker_class().execute_cloudflare_stage
    )

    assert 'entry.status.value != "RESULT_RECORDED"' in source
    assert "entry.revision != 2" in source
    assert '"dns_verified": False' in source
