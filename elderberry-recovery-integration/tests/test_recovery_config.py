import pytest

from app.core.config import load_recovery_settings


ENV_KEYS = [
    "ELDERBERRY_READINESS_ENABLED",
    "ELDERBERRY_KUBECONFIG",
    "ELDERBERRY_CNPG_NAMESPACE",
    "ELDERBERRY_CNPG_CLUSTER",
    "ELDERBERRY_PROMETHEUS_URL",
    "ELDERBERRY_REPLICATION_LAG_QUERY",
    "ELDERBERRY_REPLICATION_HEALTH_QUERY",
    "ELDERBERRY_MAX_REPLICATION_LAG_SECONDS",
]


def clear_environment(monkeypatch):
    for key in ENV_KEYS:
        monkeypatch.delenv(key, raising=False)


def configure_environment(monkeypatch):
    monkeypatch.setenv("ELDERBERRY_READINESS_ENABLED", "true")
    monkeypatch.setenv(
        "ELDERBERRY_KUBECONFIG", "/tmp/test-kubeconfig"
    )
    monkeypatch.setenv("ELDERBERRY_CNPG_NAMESPACE", "database")
    monkeypatch.setenv("ELDERBERRY_CNPG_CLUSTER", "standby-db")
    monkeypatch.setenv(
        "ELDERBERRY_PROMETHEUS_URL", "http://localhost:9090"
    )
    monkeypatch.setenv(
        "ELDERBERRY_REPLICATION_LAG_QUERY", "mock_replication_lag"
    )
    monkeypatch.setenv(
        "ELDERBERRY_REPLICATION_HEALTH_QUERY", "mock_replication_health"
    )


def test_readiness_disabled_by_default(monkeypatch):
    clear_environment(monkeypatch)

    settings = load_recovery_settings()

    assert settings.readiness_collection_enabled is False
    assert settings.readiness_configured is False


def test_readiness_requires_all_settings(monkeypatch):
    clear_environment(monkeypatch)
    monkeypatch.setenv("ELDERBERRY_READINESS_ENABLED", "true")

    settings = load_recovery_settings()

    assert settings.readiness_collection_enabled is True
    assert settings.readiness_configured is False


def test_readiness_configured_with_all_settings(monkeypatch):
    clear_environment(monkeypatch)
    configure_environment(monkeypatch)

    settings = load_recovery_settings()

    assert settings.readiness_collection_enabled is True
    assert settings.readiness_configured is True


def test_readiness_explicitly_disabled(monkeypatch):
    clear_environment(monkeypatch)
    configure_environment(monkeypatch)
    monkeypatch.setenv("ELDERBERRY_READINESS_ENABLED", "false")

    settings = load_recovery_settings()

    assert settings.readiness_collection_enabled is False
    assert settings.readiness_configured is False


def test_replication_lag_threshold_defaults_to_five_seconds(monkeypatch):
    clear_environment(monkeypatch)

    settings = load_recovery_settings()

    assert settings.max_replication_lag_seconds == 5.0


def test_replication_lag_threshold_reads_environment(monkeypatch):
    clear_environment(monkeypatch)
    monkeypatch.setenv(
        "ELDERBERRY_MAX_REPLICATION_LAG_SECONDS", "3.5"
    )

    settings = load_recovery_settings()

    assert settings.max_replication_lag_seconds == 3.5


@pytest.mark.parametrize("value", ["-1", "nan", "inf", "-inf"])
def test_replication_lag_threshold_rejects_invalid_values(
    monkeypatch, value
):
    clear_environment(monkeypatch)
    monkeypatch.setenv(
        "ELDERBERRY_MAX_REPLICATION_LAG_SECONDS", value
    )

    with pytest.raises(ValueError):
        load_recovery_settings()


def test_replication_lag_threshold_rejects_non_numeric_value(monkeypatch):
    clear_environment(monkeypatch)
    monkeypatch.setenv(
        "ELDERBERRY_MAX_REPLICATION_LAG_SECONDS", "invalid"
    )

    with pytest.raises(ValueError):
        load_recovery_settings()
