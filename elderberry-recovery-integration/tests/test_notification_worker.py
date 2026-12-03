"""Tests for the standalone notification worker."""

import logging

import pytest

from app.services import notification_worker as worker


@pytest.fixture(autouse=True)
def reset_stop_event():
    worker.STOP_EVENT.clear()
    yield
    worker.STOP_EVENT.clear()


@pytest.mark.parametrize(
    "result",
    ["SENT", "FAILED", "EMPTY"],
)
def test_worker_handles_dispatch_results(monkeypatch, result):
    calls = []

    def fake_dispatch():
        calls.append("dispatch")
        worker.STOP_EVENT.set()
        return result

    monkeypatch.setattr(
        worker,
        "dispatch_one_notification",
        fake_dispatch,
    )

    worker.run_worker(interval_seconds=1.0)

    assert calls == ["dispatch"]


def test_worker_continues_after_dispatch_exception(monkeypatch, caplog):
    calls = []

    def fake_dispatch():
        calls.append("dispatch")

        if len(calls) == 1:
            raise RuntimeError("simulated failure")

        worker.STOP_EVENT.set()
        return "EMPTY"

    monkeypatch.setattr(
        worker,
        "dispatch_one_notification",
        fake_dispatch,
    )

    with caplog.at_level(logging.ERROR):
        worker.run_worker(interval_seconds=1.0)

    assert calls == ["dispatch", "dispatch"]
    assert "Notification worker iteration failed" in caplog.text


@pytest.mark.parametrize(
    "interval",
    [0, -1, 0.5],
)
def test_worker_rejects_invalid_interval(interval):
    with pytest.raises(ValueError):
        worker.run_worker(interval_seconds=interval)


def test_worker_does_not_dispatch_after_shutdown(monkeypatch):
    calls = []

    def fake_dispatch():
        calls.append("dispatch")
        return "SENT"

    monkeypatch.setattr(
        worker,
        "dispatch_one_notification",
        fake_dispatch,
    )

    worker.request_shutdown(None, None)
    worker.run_worker(interval_seconds=1.0)

    assert calls == []
