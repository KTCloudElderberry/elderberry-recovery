
import pytest

from app.services.postgres_write_runtime import (
    PostgresWriteRuntime as Runtime,
)


@pytest.mark.parametrize(
    "trusted, supplied, accepted",
    [
        ("123456789", "123456789", True),
        ("123456789", "987654321", False),
        (None, "123456789", False),
        ("", "", False),
        ("0", "0", False),
        ("-1", "-1", False),
        ("１２３", "１２３", False),
        (123, 123, False),
        ("18446744073709551616",
         "18446744073709551616", False),
        ("123456789", None, False),
    ],
)
def test_trusted_readback_identity(
    monkeypatch,
    trusted,
    supplied,
    accepted,
):
    runtime = object.__new__(Runtime)
    request = object()
    calls = []

    monkeypatch.setattr(
        runtime,
        "_assert_runtime",
        lambda: None,
    )

    def trusted_provider(**kwargs):
        assert kwargs["request"] is request
        calls.append(kwargs)
        return trusted

    monkeypatch.setattr(
        runtime,
        "_trusted_system_identifier",
        trusted_provider,
    )

    kwargs = {
        "request": request,
        "expected_system_identifier": supplied,
    }

    if accepted:
        assert runtime._assert_trusted_readback_identity(
            **kwargs
        ) == trusted
    else:
        with pytest.raises(PermissionError):
            runtime._assert_trusted_readback_identity(
                **kwargs
            )

    assert len(calls) == 1


def test_missing_durable_identity_blocks_readback(
    monkeypatch,
):
    runtime = object.__new__(Runtime)

    monkeypatch.setattr(
        runtime,
        "_assert_runtime",
        lambda: None,
    )

    with pytest.raises(
        PermissionError,
        match="POSTGRES_TRUSTED_SYSTEM_IDENTIFIER_REQUIRED",
    ):
        runtime._assert_trusted_readback_identity(
            request=object(),
            expected_system_identifier="123456789",
        )
