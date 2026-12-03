import pytest

from app.services.persistent_fencing_interlock import (
    require_persistent_fencing,
)


@pytest.mark.parametrize("reason", [
    "LIVE_FENCING_INTERLOCK_REQUIRED",
    "POSTGRES_LIVE_INTERLOCK_REQUIRED",
    "CLOUDFLARE_LIVE_INTERLOCK_REQUIRED",
    "EXTERNAL_SERVICE_PERSISTENT_FENCING_REQUIRED",
])
def test_all_stages_fail_closed(reason):
    with pytest.raises(
        PermissionError,
        match=reason,
    ):
        require_persistent_fencing(
            reason=reason,
        )


@pytest.mark.parametrize("reason", [
    None,
    True,
    False,
    "",
    "VERIFIED",
    "SUCCESS",
    "ALLOW",
    1,
    {},
    [],
])
def test_invalid_context_fails_closed(reason):
    with pytest.raises(
        PermissionError,
        match="PERSISTENT_FENCING_CONTEXT_INVALID",
    ):
        require_persistent_fencing(
            reason=reason,
        )


def test_environment_cannot_bypass_fencing(monkeypatch):
    monkeypatch.setenv(
        "ELDERBERRY_AUTO_RECOVERY_ENABLED",
        "true",
    )

    monkeypatch.setenv(
        "ELDERBERRY_AUTO_EXECUTION_ENABLED",
        "true",
    )

    with pytest.raises(
        PermissionError,
        match="LIVE_FENCING_INTERLOCK_REQUIRED",
    ):
        require_persistent_fencing(
            reason="LIVE_FENCING_INTERLOCK_REQUIRED",
        )
