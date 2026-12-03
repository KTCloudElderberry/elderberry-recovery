from dataclasses import replace
from datetime import datetime, timezone, timedelta

import pytest

from app.services.aws_persistent_fencing_policy import (
    PersistentFencingEvidence,
    REQUIRED_CONDITIONS,
    assess_persistent_fencing,
)


IDENTITIES = {
    "operation_id": "isolated-test-operation",
    "cluster_arn": "isolated-test-cluster",
    "nodegroup_arn": "isolated-test-nodegroup",
    "asg_arn": "isolated-test-asg",
}


def evidence():
    return PersistentFencingEvidence(
        **IDENTITIES,
        observed_at=datetime.now(timezone.utc),
        **{
            condition: True
            for condition in REQUIRED_CONDITIONS
        },
    )


def assess(value, **kwargs):
    arguments = {
        "expected_" + key: item
        for key, item in IDENTITIES.items()
    }

    arguments.update(kwargs)

    return assess_persistent_fencing(
        evidence=value,
        **arguments,
    )


def assert_no_authority(result):
    assert result.fencing_authorized is False
    assert result.promotion_authorized is False
    assert result.mutation_authorized is False
    assert result.lock_release_authorized is False


def test_complete_evidence_has_no_authority():
    result = assess(evidence())

    assert result.evidence_complete is True
    assert result.reasons == ()

    assert_no_authority(result)


@pytest.mark.parametrize(
    "condition",
    REQUIRED_CONDITIONS,
)
@pytest.mark.parametrize(
    "value",
    [False, None, 1, "true"],
)
def test_each_condition_fails_closed(
    condition,
    value,
):
    result = assess(
        replace(
            evidence(),
            **{condition: value},
        )
    )

    assert result.evidence_complete is False

    assert (
        condition.upper() + "_UNCONFIRMED"
        in result.reasons
    )

    assert_no_authority(result)


@pytest.mark.parametrize(
    "field",
    tuple(IDENTITIES),
)
def test_identity_mismatch(field):
    result = assess(
        replace(
            evidence(),
            **{field: "different-resource"},
        )
    )

    assert result.evidence_complete is False
    assert_no_authority(result)


@pytest.mark.parametrize(
    "seconds",
    [-31, 1, -3600],
)
def test_invalid_observation_age(seconds):
    result = assess(
        replace(
            evidence(),
            observed_at=(
                datetime.now(timezone.utc)
                + timedelta(seconds=seconds)
            ),
        )
    )

    assert result.evidence_complete is False
    assert_no_authority(result)


def test_naive_observation():
    result = assess(
        replace(
            evidence(),
            observed_at=datetime.now(),
        )
    )

    assert result.evidence_complete is False


@pytest.mark.parametrize(
    "age",
    [0, 31, True, None, "30"],
)
def test_invalid_age_policy(age):
    result = assess(
        evidence(),
        max_age_seconds=age,
    )

    assert result.evidence_complete is False


@pytest.mark.parametrize(
    "value",
    [None, {}, True, "verified"],
)
def test_invalid_evidence_type(value):
    result = assess(value)

    assert result.evidence_complete is False
    assert_no_authority(result)


def test_multiple_missing_conditions():
    result = assess(
        replace(
            evidence(),
            asg_launch_suspended=False,
            warm_pool_empty=False,
            karpenter_block_confirmed=False,
        )
    )

    assert result.evidence_complete is False
    assert len(result.reasons) == 3

    assert_no_authority(result)
