from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

from app.services.external_service_health_probe import (
    ExternalServiceHealthProbe,
)
from app.services.external_service_safety import (
    ExternalServiceSafetyResult,
    ExternalServiceSafetyStatus,
)
from unittest.mock import Mock, patch

import pytest

from app.services.automatic_recovery_worker import (
    AutomaticRecoveryWorker,
)

from app.core.external_service_probe_authorization import (
    ExternalServiceProbeAuthorization,
)

from app.services.external_service_probe import (
    ExternalServiceProbe,
)



def _build_mock_safety(*, request, status, checked_at):
    result = object.__new__(ExternalServiceSafetyResult)

    for name, value in (
        ("request", request),
        ("status", status),
        ("checked_at", checked_at),
        ("reason", "TEST_SAFETY_PASSED"),
    ):
        object.__setattr__(result, name, value)

    assert type(result) is ExternalServiceSafetyResult
    assert result.request is request
    assert result.status is status
    assert result.checked_at == checked_at

    return result


def setup_flow():
    worker = object.__new__(AutomaticRecoveryWorker)
    worker._process_lock = Mock(
        spec_set=["assert_owned"]
    )

    request = SimpleNamespace(
        target=SimpleNamespace(service_health_only=True),
        requested_at=datetime.now(timezone.utc)
            - timedelta(seconds=1),
        verification_window_seconds=120,
    )

    authorization = object.__new__(
        ExternalServiceProbeAuthorization
    )
    authorization._request = request

    probe = object.__new__(ExternalServiceProbe)
    probe._backend = ExternalServiceHealthProbe(
        provider_id="test-provider",
    )
    probe._config = SimpleNamespace(
        probe_provider="test-provider",
    )

    return worker, request, authorization, probe


def test_live_interlock_blocks_probe():
    worker, request, authorization, probe = setup_flow()

    with patch.object(
        ExternalServiceProbeAuthorization, "issue"
    ) as issue:
        with pytest.raises(
            PermissionError,
            match="EXTERNAL_SERVICE_PERSISTENT_FENCING_REQUIRED",
        ):
            worker._record_authorized_external_probe(
                request=request,
                authorization=authorization,
                probe=probe,
            )

        issue.assert_not_called()


@pytest.mark.parametrize("successful", [True, False])
def test_probe_flow_order(successful):
    worker, request, authorization, probe = setup_flow()

    calls = []
    eligibility = SimpleNamespace(probe_id="test-probe")
    safety = _build_mock_safety(
        request=request,
        status=ExternalServiceSafetyStatus.PASSED,
        checked_at=datetime.now(timezone.utc),
    )
    result = object()
    entry = SimpleNamespace(
        probe=SimpleNamespace(successful=successful)
    )

    def issue():
        calls.append("issue")
        return eligibility

    def consume(**kwargs):
        assert kwargs["eligibility"] is eligibility
        calls.append("consume")
        return safety

    def execute(**kwargs):
        assert kwargs["request"] is request
        assert kwargs["probe_id"] == eligibility.probe_id
        calls.append("execute")
        return result

    def record(**kwargs):
        assert kwargs["eligibility"] is eligibility
        assert kwargs["result"] is result
        calls.append("record")
        return entry

    with (
        patch(
            "app.services.external_service_probe._matches_config",
            return_value=True,
        ),
        patch(
            "app.services.external_service_probe._validate_request",
            side_effect=lambda request: request,
        ),
        patch(
            "app.services.external_service_probe."
            "validate_external_service_probe_result",
            side_effect=lambda **kwargs: kwargs["result"],
        ),
        patch.object(
            ExternalServiceProbeAuthorization,
            "_assert_dispatch",
        ),
        patch.object(
            worker,
            "_assert_external_service_live_interlock",
        ),
        patch.object(
            ExternalServiceProbeAuthorization,
            "issue", side_effect=issue,
        ),
        patch.object(
            ExternalServiceProbeAuthorization,
            "consume", side_effect=consume,
        ),
        patch.object(
            ExternalServiceHealthProbe, "probe", side_effect=execute,
        ),
        patch.object(
            ExternalServiceProbeAuthorization,
            "record_result", side_effect=record,
        ),
    ):
        output = worker._record_authorized_external_probe(
            request=request,
            authorization=authorization,
            probe=probe,
        )

    assert calls == [
        "issue", "consume", "execute", "record"
    ]

    assert output["entry"] is entry
    assert output["probe_recorded"] is True
    assert output["probe_successful"] is successful

    for key in (
        "journal_verified",
        "finalization_authorized",
        "next_stage_authorized",
        "retry_authorized",
        "lock_release_authorized",
    ):
        assert output[key] is False


@pytest.mark.parametrize(
    "failure_method",
    ["issue", "consume", "execute", "record_result"],
)
def test_probe_failure_closes_session(failure_method):
    worker, request, authorization, probe = setup_flow()

    with (
        patch(
            "app.services.external_service_probe._matches_config",
            return_value=True,
        ),
        patch(
            "app.services.external_service_probe._validate_request",
            side_effect=lambda request: request,
        ),
        patch(
            "app.services.external_service_probe."
            "validate_external_service_probe_result",
            side_effect=lambda **kwargs: kwargs["result"],
        ),
        patch.object(
            ExternalServiceProbeAuthorization,
            "_assert_dispatch",
        ),
        patch.object(
            worker,
            "_assert_external_service_live_interlock",
        ),
        patch.object(
            ExternalServiceProbeAuthorization, "issue",
            return_value=SimpleNamespace(probe_id="test"),
        ) as issue,
        patch.object(
            ExternalServiceProbeAuthorization, "consume",
            return_value=(
                _build_mock_safety(
                    request=request,
                    status=ExternalServiceSafetyStatus.PASSED,
                    checked_at=datetime.now(timezone.utc),
                )
            ),
        ) as consume,
        patch.object(
            ExternalServiceHealthProbe, "probe",
        ) as execute,
        patch.object(
            ExternalServiceProbeAuthorization, "record_result",
        ) as record,
        patch.object(
            ExternalServiceProbeAuthorization, "close",
        ) as close,
    ):
        methods = {
            "issue": issue,
            "consume": consume,
            "execute": execute,
            "record_result": record,
        }

        methods[failure_method].side_effect = RuntimeError(
            "PROBE_FLOW_FAILED"
        )

        with pytest.raises(
            RuntimeError, match="PROBE_FLOW_FAILED"
        ):
            worker._record_authorized_external_probe(
                request=request,
                authorization=authorization,
                probe=probe,
            )

        assert close.call_count >= 1

        if failure_method == "issue":
            consume.assert_not_called()
            execute.assert_not_called()
            record.assert_not_called()

        if failure_method == "consume":
            execute.assert_not_called()
            record.assert_not_called()

        if failure_method == "execute":
            record.assert_not_called()
