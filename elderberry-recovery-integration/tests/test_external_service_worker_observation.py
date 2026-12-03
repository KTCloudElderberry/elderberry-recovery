from unittest.mock import Mock, patch

import pytest

from app.services.automatic_recovery_worker import (
    AutomaticRecoveryWorker,
)

from app.services.external_service_deadline import (
    DeadlineObservation,
)


def make_worker():
    worker = object.__new__(AutomaticRecoveryWorker)
    worker._process_lock = Mock(
        spec_set=["assert_owned"]
    )
    return worker


def test_worker_observation_no_completion_authority():
    worker = make_worker()

    with patch(
        "app.services.external_service_deadline."
        "DeadlineServiceObserver"
    ) as observer:
        observer.return_value.observe.return_value = (
            DeadlineObservation(
                None, "OBSERVATION_FAILED"
            )
        )

        result = worker.observe_external_service_live()

        observer.return_value.observe.assert_called_once_with(
            target="PUBLIC"
        )

    assert result["observation_completed"] is False

    for key in (
        "journal_verified",
        "service_verified",
        "finalization_authorized",
        "next_stage_authorized",
        "retry_authorized",
        "lock_release_authorized",
    ):
        assert result[key] is False

    assert worker._process_lock.assert_owned.call_count == 2


def test_worker_observation_lock_required():
    worker = make_worker()

    worker._process_lock.assert_owned.side_effect = (
        PermissionError("LOCK_LOST")
    )

    with patch(
        "app.services.external_service_deadline."
        "DeadlineServiceObserver"
    ) as observer:
        with pytest.raises(
            PermissionError, match="LOCK_LOST"
        ):
            worker.observe_external_service_live()

        observer.assert_not_called()


def test_worker_observation_lock_loss_after_read():
    worker = make_worker()

    worker._process_lock.assert_owned.side_effect = [
        None, PermissionError("LOCK_LOST")
    ]

    with patch(
        "app.services.external_service_deadline."
        "DeadlineServiceObserver"
    ) as observer:
        observer.return_value.observe.return_value = (
            DeadlineObservation(
                None, "OBSERVATION_FAILED"
            )
        )

        with pytest.raises(
            PermissionError, match="LOCK_LOST"
        ):
            worker.observe_external_service_live()
