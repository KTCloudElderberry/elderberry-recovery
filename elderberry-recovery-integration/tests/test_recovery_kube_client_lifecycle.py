from unittest.mock import Mock

import httpx
import pytest

from app.services.recovery_client_lifecycle import RecoveryClientLifecycle


def test_external_kube_client_is_not_closed():
    kube_client = Mock()

    lifecycle = RecoveryClientLifecycle(
        kube_api_client=kube_client,
        owns_kube_api_client=False,
    )

    lifecycle.close()

    kube_client.close.assert_not_called()
    assert lifecycle.kube_api_client is kube_client


def test_owned_kube_client_is_closed_once():
    kube_client = Mock()

    lifecycle = RecoveryClientLifecycle(
        kube_api_client=kube_client,
        owns_kube_api_client=True,
    )

    lifecycle.close()
    lifecycle.close()

    kube_client.close.assert_called_once_with()
    assert lifecycle.kube_api_client is None


def test_kube_client_closes_even_if_http_close_fails():
    http_client = Mock(spec=httpx.Client)
    http_client.close.side_effect = RuntimeError("Mock HTTP close failure")
    kube_client = Mock()

    lifecycle = RecoveryClientLifecycle(
        http_client=http_client,
        owns_http_client=True,
        kube_api_client=kube_client,
        owns_kube_api_client=True,
    )

    with pytest.raises(RuntimeError, match="Mock HTTP close failure"):
        lifecycle.close()

    http_client.close.assert_called_once_with()
    kube_client.close.assert_called_once_with()
    assert lifecycle.http_client is None
    assert lifecycle.kube_api_client is None


def test_context_manager_closes_owned_kube_client():
    kube_client = Mock()

    with RecoveryClientLifecycle(
        kube_api_client=kube_client,
        owns_kube_api_client=True,
    ) as lifecycle:
        assert lifecycle.kube_api_client is kube_client

    kube_client.close.assert_called_once_with()
    assert lifecycle.kube_api_client is None
