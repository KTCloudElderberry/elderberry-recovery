"""Shared fail-closed persistent fencing boundary."""

_ALLOWED_REASONS = frozenset({
    "LIVE_FENCING_INTERLOCK_REQUIRED",
    "POSTGRES_LIVE_INTERLOCK_REQUIRED",
    "CLOUDFLARE_LIVE_INTERLOCK_REQUIRED",
    "EXTERNAL_SERVICE_PERSISTENT_FENCING_REQUIRED",
})


def require_persistent_fencing(*, reason):
    """Deny execution until an independent provider is integrated."""
    if type(reason) is not str or reason not in _ALLOWED_REASONS:
        raise PermissionError(
            "PERSISTENT_FENCING_CONTEXT_INVALID"
        )

    raise PermissionError(reason)
