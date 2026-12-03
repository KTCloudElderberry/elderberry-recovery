import pytest

from app.services.recovery_execution_journal import (
    restore_journal_request,
    JournalRequestError,
)


@pytest.mark.parametrize("operation", [
    None,
    {},
    [],
    True,
    "operation",
    123,
])
def test_invalid_operation_blocked(operation):
    with pytest.raises(
        JournalRequestError,
        match="Invalid stored operation",
    ):
        restore_journal_request(
            operation=operation,
            request_json="{}",
        )
