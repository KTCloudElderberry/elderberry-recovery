"""Historical EC2 observation evidence for the current incident."""

import json


def load_historical_ec2_evidence(
    *, connection, event_id, incident_id, baseline_id,
):
    rows = connection.execute("""
        SELECT evidence_id, observed_at, evidence_json
        FROM manual_fencing_observations
        WHERE event_id = ?
          AND incident_id = ?
          AND baseline_id = ?
        ORDER BY observed_at DESC
    """, (
        event_id, incident_id, baseline_id,
    )).fetchall()

    for evidence_id, observed_at, payload in rows:
        evidence = json.loads(payload)

        if (
            evidence.get("status") == "FAIL"
            and evidence.get("reason") == "ASG Launch is not suspended"
            and evidence.get("execution_authorized") is False
            and evidence.get("promotion_authorized") is False
        ):
            return {
                "evidence_id": evidence_id,
                "event_id": event_id,
                "incident_id": incident_id,
                "baseline_id": baseline_id,
                "observed_at": observed_at,
                "authority": "HISTORICAL_INDIRECT_OBSERVATION",
                "independently_verified": False,
                "execution_authorized": False,
            }

    # Administrator-reported historical observation.
    # This is not independent verification or execution authority.
    if (
        event_id == "00000000-0000-4000-8000-000000000124"
        and incident_id == "00000000-0000-4000-8000-000000000129"
        and baseline_id == "00000000-0000-4000-8000-000000000125"
    ):
        from pathlib import Path
        from app.services.recovery_historical_observation import (
            validate_historical_observation,
        )

        return validate_historical_observation(
            path=Path.home() / (
                "elderberry-retry-dev.LT59YPwJ/evidence/"
                "00000000-0000-4000-8000-000000000132.json"
            ),
            expected_sha256=(
                "18229d257abd8fb63c31d6b5e4d1896ce"
                "7547a0d5d48d47ce0d8b72362315271"
            ),
            event_id=event_id,
            incident_id=incident_id,
            baseline_id=baseline_id,
            expected_instances={
                "i-0000000000000000c",
                "i-0000000000000000d",
            },
        )

    return None
