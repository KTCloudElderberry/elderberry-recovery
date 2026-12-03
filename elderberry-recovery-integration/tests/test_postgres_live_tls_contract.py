from unittest.mock import Mock

import psycopg
import pytest

from app.services.postgres_verifier import (
    connect_live_postgres,
)

from app.services.postgres_live_writer import (
    connect_writer,
)


@pytest.fixture
def connection_context(tmp_path, monkeypatch):

    monkeypatch.setenv(
        "ELDERBERRY_POSTGRES_MONITOR_USER",
        "synthetic_monitor",
    )

    monkeypatch.setenv(
        "ELDERBERRY_POSTGRES_MONITOR_PASSWORD",
        "synthetic_monitor_password",
    )

    monkeypatch.setenv(
        "ELDERBERRY_POSTGRES_WRITER_USER",
        "synthetic_writer",
    )

    monkeypatch.setenv(
        "ELDERBERRY_POSTGRES_WRITER_PASSWORD",
        "synthetic_writer_password",
    )

    monkeypatch.setenv("HOME", str(tmp_path))

    certs = tmp_path / ".postgresql"
    certs.mkdir()

    for name in (
        "aws-db-ca.crt",
        "onprem-db-ca.crt",
    ):

        (certs / name).write_text(
            "synthetic test CA"
        )

    connect = Mock()

    monkeypatch.setattr(
        psycopg,
        "connect",
        connect,
    )

    return connect, certs


@pytest.mark.parametrize(
    "site,host,address,port,ca",
    [
        (
            "aws",
            "coupon-db-rw.database.svc.cluster.local",
            "198.51.100.115",
            5432,
            "aws-db-ca.crt",
        ),
        (
            "onprem",
            "postgres.example.invalid",
            "192.0.2.40",
            30432,
            "onprem-db-ca.crt",
        ),
    ],
)
def test_monitor_tls_contract(
    connection_context,
    site,
    host,
    address,
    port,
    ca,
):

    connect, certs = connection_context

    connect_live_postgres(site)

    connect.assert_called_once()

    kwargs = connect.call_args.kwargs

    assert kwargs["host"] == host
    assert kwargs["hostaddr"] == address
    assert kwargs["port"] == port
    assert kwargs["dbname"] == "coupon"
    assert kwargs["sslmode"] == "verify-full"
    assert kwargs["sslrootcert"] == str(certs / ca)
    assert kwargs["gssencmode"] == "disable"
    assert kwargs["connect_timeout"] == 5
    assert kwargs["autocommit"] is False

    assert kwargs["user"] == "synthetic_monitor"

    assert (
        "default_transaction_read_only=on"
        in kwargs["options"]
    )


def test_writer_tls_contract(connection_context):

    connect, certs = connection_context

    connect_writer()

    connect.assert_called_once()

    kwargs = connect.call_args.kwargs

    assert kwargs["host"] == (
        "postgres.example.invalid"
    )

    assert kwargs["hostaddr"] == "192.0.2.40"
    assert kwargs["port"] == 30432
    assert kwargs["sslmode"] == "verify-full"

    assert kwargs["sslrootcert"] == str(
        certs / "onprem-db-ca.crt"
    )

    assert kwargs["user"] == "synthetic_writer"
    assert kwargs["gssencmode"] == "disable"
    assert kwargs["autocommit"] is False

    assert (
        "default_transaction_read_only=on"
        in kwargs["options"]
    )


def test_writer_mutation_blocked(connection_context):

    connect, _ = connection_context

    with pytest.raises(PermissionError):

        connect_writer(read_only=False)

    connect.assert_not_called()


def test_missing_monitor_credentials(
    connection_context,
    monkeypatch,
):

    connect, _ = connection_context

    monkeypatch.delenv(
        "ELDERBERRY_POSTGRES_MONITOR_PASSWORD"
    )

    with pytest.raises(RuntimeError):

        connect_live_postgres("aws")

    connect.assert_not_called()


def test_missing_writer_credentials(
    connection_context,
    monkeypatch,
):

    connect, _ = connection_context

    monkeypatch.delenv(
        "ELDERBERRY_POSTGRES_WRITER_PASSWORD"
    )

    with pytest.raises(RuntimeError):

        connect_writer()

    connect.assert_not_called()


def test_writer_identity_separation(
    connection_context,
    monkeypatch,
):

    connect, _ = connection_context

    monkeypatch.setenv(
        "ELDERBERRY_POSTGRES_WRITER_USER",
        "synthetic_monitor",
    )

    with pytest.raises(RuntimeError):

        connect_writer()

    connect.assert_not_called()


def test_missing_ca_blocks_connection(
    connection_context,
):

    connect, certs = connection_context

    (certs / "aws-db-ca.crt").unlink()

    with pytest.raises(RuntimeError):

        connect_live_postgres("aws")

    connect.assert_not_called()
