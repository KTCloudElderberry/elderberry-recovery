from unittest.mock import Mock

import pytest

from app.services.postgres_verifier import verify_postgres_readonly


def make_connection(row=(1,)):
    connection = Mock()
    cursor = Mock()

    connection.cursor.return_value = cursor
    cursor.fetchone.return_value = row

    return connection, cursor


def test_postgres_connection_and_query_success():
    connection, cursor = make_connection()

    result = verify_postgres_readonly(lambda: connection)

    assert result == (True, True)
    cursor.execute.assert_called_once_with("SELECT 1")
    cursor.fetchone.assert_called_once()
    cursor.close.assert_called_once()
    connection.close.assert_called_once()


def test_postgres_connection_failure():
    factory = Mock(side_effect=OSError("Connection refused"))

    result = verify_postgres_readonly(factory)

    assert result == (None, None)


def test_postgres_query_failure():
    connection, cursor = make_connection()
    cursor.execute.side_effect = RuntimeError("Query failed")

    result = verify_postgres_readonly(lambda: connection)

    assert result == (True, None)
    connection.close.assert_called_once()


@pytest.mark.parametrize(
    "row",
    [
        None,
        (0,),
        (2,),
        ("1",),
        (True,),
        (),
        (1, 2),
    ],
)
def test_postgres_unexpected_query_result(row):
    connection, _ = make_connection(row)

    result = verify_postgres_readonly(lambda: connection)

    assert result == (True, False)


def test_postgres_cursor_creation_failure():
    connection = Mock()
    connection.cursor.side_effect = RuntimeError("Cursor unavailable")

    result = verify_postgres_readonly(lambda: connection)

    assert result == (True, None)
    connection.close.assert_called_once()
