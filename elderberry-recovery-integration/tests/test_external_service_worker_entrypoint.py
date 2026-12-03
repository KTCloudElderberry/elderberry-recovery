from unittest.mock import Mock, patch

import pytest

from app.services.automatic_recovery_worker import (
    AutomaticRecoveryWorker,
)


def make_worker():
    worker = object.__new__(AutomaticRecoveryWorker)
    worker._process_lock = Mock(
        spec_set=["assert_owned"]
    )
    return worker


def make_result():
    return {
        "entry": object(),
        "journal_verified": True,
        "finalization_authorized": False,
        "next_stage_authorized": False,
        "retry_authorized": False,
        "lock_release_authorized": False,
    }


def test_entrypoint_blocks_without_fencing():
    worker = make_worker()

    with patch.object(
        worker, "_run_external_service_probe_session"
    ) as session:
        with pytest.raises(
            PermissionError,
            match="EXTERNAL_SERVICE_PERSISTENT_FENCING_REQUIRED",
        ):
            worker.execute_external_service_verified_session(
                request=None,
                authorization=None,
                probe=None,
            )

        session.assert_not_called()


def test_entrypoint_dispatches_verified_session():
    worker = make_worker()
    request = object()
    authorization = object()
    probe = object()
    result = make_result()

    with (
        patch.object(
            worker,
            "_assert_external_service_live_interlock",
        ),
        patch.object(
            worker,
            "_run_external_service_probe_session",
            return_value=result,
        ) as session,
    ):
        output = worker.execute_external_service_verified_session(
            request=request,
            authorization=authorization,
            probe=probe,
        )

    session.assert_called_once_with(
        request=request,
        authorization=authorization,
        probe=probe,
    )

    assert output is result


def test_entrypoint_rejects_unverified_journal():
    worker = make_worker()
    result = make_result()
    result["journal_verified"] = False

    with (
        patch.object(
            worker,
            "_assert_external_service_live_interlock",
        ),
        patch.object(
            worker,
            "_run_external_service_probe_session",
            return_value=result,
        ),
    ):
        with pytest.raises(
            RuntimeError,
            match="EXTERNAL_SERVICE_JOURNAL_NOT_VERIFIED",
        ):
            worker.execute_external_service_verified_session(
                request=None,
                authorization=None,
                probe=object(),
            )


@pytest.mark.parametrize("key", [
    "finalization_authorized",
    "next_stage_authorized",
    "retry_authorized",
    "lock_release_authorized",
])
def test_entrypoint_rejects_unexpected_authority(key):
    worker = make_worker()
    result = make_result()
    result[key] = True

    with (
        patch.object(
            worker,
            "_assert_external_service_live_interlock",
        ),
        patch.object(
            worker,
            "_run_external_service_probe_session",
            return_value=result,
        ),
    ):
        with pytest.raises(
            PermissionError,
            match="EXTERNAL_SERVICE_UNEXPECTED_AUTHORITY",
        ):
            worker.execute_external_service_verified_session(
                request=None,
                authorization=None,
                probe=object(),
            )
