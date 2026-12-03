from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from app.services import (
    aws_persistent_fencing_evidence_provider as provider,
)


@pytest.fixture
def inputs(monkeypatch):
    # Synthetic plan used only for integration contract tests.
    plan = SimpleNamespace(
        cluster_arn="cluster-test",
        nodegroup_arn="nodegroup-test",
        asg_arn="asg-test",
    )

    monkeypatch.setattr(
        provider,
        "PersistentFencingPlan",
        SimpleNamespace,
    )

    return {
        "plan": plan,
        "observed_at": None,
        "expected_update_id": "test-update",
        "eks_update": {},
        "eks_nodegroup": {},
        "asg_response": {},
        "ec2_response": {},
        "warm_pool_response": {},
        "alternative_report": {},
    }


def assert_no_authority(result):
    assert result.status == "HOLD"

    for field in (
        "evidence_complete",
        "durable_execution_confirmed",
        "persistent_fence_confirmed",
        "fencing_authorized",
        "promotion_authorized",
        "mutation_authorized",
        "retry_authorized",
        "lock_release_authorized",
    ):
        assert getattr(result, field) is False


@pytest.mark.parametrize(
    "aws_ok,alternative_ok",
    [
        (True, True),
        (True, False),
        (False, True),
        (False, False),
    ],
)
def test_combined_observations(
    monkeypatch,
    inputs,
    aws_ok,
    alternative_ok,
):
    aws = Mock(return_value=SimpleNamespace(
        aws_conditions_complete=aws_ok,
        reasons=() if aws_ok else ("EC2_ACTIVE",),
    ))

    alternative = Mock(return_value=SimpleNamespace(
        observed_checks_complete=alternative_ok,
        reasons=() if alternative_ok else ("KARPENTER_UNKNOWN",),
    ))

    monkeypatch.setattr(
        provider, "assess_aws_readback", aws,
    )

    monkeypatch.setattr(
        provider, "assess_alternative_compute", alternative,
    )

    result = provider.assess_integrated_fencing_evidence(
        **inputs
    )

    assert result.aws_conditions_complete is aws_ok
    assert (
        result.alternative_observations_complete
        is alternative_ok
    )

    aws.assert_called_once()
    alternative.assert_called_once()

    assert (
        alternative.call_args.kwargs["expected_cluster_arn"]
        == inputs["plan"].cluster_arn
    )

    assert (
        alternative.call_args.kwargs["expected_nodegroup_arn"]
        == inputs["plan"].nodegroup_arn
    )

    assert (
        alternative.call_args.kwargs["expected_asg_arn"]
        == inputs["plan"].asg_arn
    )

    if not aws_ok:
        assert "AWS:EC2_ACTIVE" in result.reasons

    if not alternative_ok:
        assert (
            "ALTERNATIVE:KARPENTER_UNKNOWN"
            in result.reasons
        )

    assert_no_authority(result)


@pytest.mark.parametrize(
    "function",
    [
        "assess_aws_readback",
        "assess_alternative_compute",
    ],
)
def test_validation_exception(
    monkeypatch,
    inputs,
    function,
):
    monkeypatch.setattr(
        provider,
        function,
        Mock(side_effect=RuntimeError("test")),
    )

    result = provider.assess_integrated_fencing_evidence(
        **inputs
    )

    assert any(
        "OBSERVATION_VALIDATION_FAILED" in reason
        for reason in result.reasons
    )

    assert_no_authority(result)


def test_invalid_plan(monkeypatch, inputs):
    aws = Mock()
    alternative = Mock()

    monkeypatch.setattr(
        provider, "assess_aws_readback", aws,
    )

    monkeypatch.setattr(
        provider, "assess_alternative_compute", alternative,
    )

    inputs["plan"] = object()

    result = provider.assess_integrated_fencing_evidence(
        **inputs
    )

    assert result.reasons == ("INVALID_PLAN",)

    aws.assert_not_called()
    alternative.assert_not_called()

    assert_no_authority(result)


@pytest.mark.parametrize("value", [1, "true", None])
def test_non_boolean_evidence(
    monkeypatch,
    inputs,
    value,
):
    monkeypatch.setattr(
        provider,
        "assess_aws_readback",
        Mock(return_value=SimpleNamespace(
            aws_conditions_complete=value,
            reasons=(),
        )),
    )

    monkeypatch.setattr(
        provider,
        "assess_alternative_compute",
        Mock(return_value=SimpleNamespace(
            observed_checks_complete=value,
            reasons=(),
        )),
    )

    result = provider.assess_integrated_fencing_evidence(
        **inputs
    )

    assert result.aws_conditions_complete is False
    assert result.alternative_observations_complete is False

    assert_no_authority(result)


def test_conflicting_reasons(monkeypatch, inputs):
    monkeypatch.setattr(
        provider,
        "assess_aws_readback",
        Mock(return_value=SimpleNamespace(
            aws_conditions_complete=True,
            reasons=("CONFLICT",),
        )),
    )

    monkeypatch.setattr(
        provider,
        "assess_alternative_compute",
        Mock(return_value=SimpleNamespace(
            observed_checks_complete=True,
            reasons=("CONFLICT",),
        )),
    )

    result = provider.assess_integrated_fencing_evidence(
        **inputs
    )

    assert result.aws_conditions_complete is False
    assert result.alternative_observations_complete is False

    assert_no_authority(result)
