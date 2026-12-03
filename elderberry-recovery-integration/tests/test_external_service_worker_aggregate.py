from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest

from app.services.automatic_recovery_worker import (
    AutomaticRecoveryWorker,
)
from app.core.external_service_probe_authorization import (
    ExternalServiceProbeAuthorization,
    MAX_PROBES,
)
from app.services.external_service_probe import (
    ExternalServiceProbe,
)


def setup_flow():
    worker = object.__new__(AutomaticRecoveryWorker)
    worker._process_lock = Mock(
        spec_set=["assert_owned"]
    )

    request = SimpleNamespace(
        required_consecutive_successes=2,
        operation_id="test-operation",
        requested_at=datetime.now(timezone.utc),
        minimum_probe_interval_seconds=3,
        verification_window_seconds=120,
    )

    authorization = object.__new__(
        ExternalServiceProbeAuthorization
    )
    authorization._request = request

    probe = object.__new__(ExternalServiceProbe)

    return worker, request, authorization, probe


@pytest.mark.parametrize(
    "outcomes,expected_calls",
    [
        ([True, True], 2),
        ([True, True, True], 2),
    ],
)
def test_aggregate_consecutive_success(
    outcomes, expected_calls
):
    worker, request, authorization, probe = setup_flow()

    entry = object()

    with (
        patch("time.sleep"),
        patch.object(
            worker,
            "_assert_external_service_live_interlock",
        ),
        patch.object(
            ExternalServiceProbeAuthorization,
            "start",
        ) as start,
        patch.object(
            worker,
            "_record_authorized_external_probe",
            side_effect=[
                {
                    "probe_recorded": True,
                    "probe_successful": value,
                    "entry": SimpleNamespace(
                        recorded_at=request.requested_at,
                        probe=SimpleNamespace(
                            checked_at=request.requested_at,
                            successful=value,
                        ),
                    ),
                }
                for value in outcomes
            ],
        ) as record,
        patch.object(
            ExternalServiceProbeAuthorization,
            "record_aggregate_verification",
            return_value=entry,
        ) as aggregate,
        patch.object(
            ExternalServiceProbeAuthorization,
            "close",
        ) as close,
    ):
        result = worker._run_external_service_probe_session(
            request=request,
            authorization=authorization,
            probe=probe,
        )

    start.assert_called_once()
    assert record.call_count == expected_calls
    aggregate.assert_called_once_with(
        evidence_reference="live:external-service:test-operation"
    )
    close.assert_called_once()

    assert result["entry"] is entry
    assert result["journal_verified"] is True

    for key in (
        "finalization_authorized",
        "next_stage_authorized",
        "retry_authorized",
        "lock_release_authorized",
    ):
        assert result[key] is False


def test_aggregate_insufficient_success():
    worker, request, authorization, probe = setup_flow()

    with (
        patch("time.sleep"),
        patch.object(
            worker,
            "_assert_external_service_live_interlock",
        ),
        patch.object(
            ExternalServiceProbeAuthorization, "start"
        ),
        patch.object(
            worker,
            "_record_authorized_external_probe",
            return_value={
                "probe_recorded": True,
                "probe_successful": False,
            },
        ) as record,
        patch.object(
            ExternalServiceProbeAuthorization,
            "record_aggregate_verification",
        ) as aggregate,
        patch.object(
            ExternalServiceProbeAuthorization, "close"
        ) as close,
    ):
        with pytest.raises(
            PermissionError,
            match="External service probe unsuccessful",
        ):
            worker._run_external_service_probe_session(
                request=request,
                authorization=authorization,
                probe=probe,
            )

    record.assert_called_once()
    aggregate.assert_not_called()
    close.assert_called_once()


def test_aggregate_interlock_blocks_session():
    worker, request, authorization, probe = setup_flow()

    with patch.object(
        ExternalServiceProbeAuthorization, "start"
    ) as start:
        with pytest.raises(
            PermissionError,
            match="EXTERNAL_SERVICE_PERSISTENT_FENCING_REQUIRED",
        ):
            worker._run_external_service_probe_session(
                request=request,
                authorization=authorization,
                probe=probe,
            )

    start.assert_not_called()
