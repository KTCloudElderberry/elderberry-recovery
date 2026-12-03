"""Validate administrator-reported historical observations."""

import hashlib
import json
import os
import stat

from datetime import datetime, timezone
from pathlib import Path
from uuid import UUID


def validate_historical_observation(
    *,
    path,
    expected_sha256,
    event_id,
    incident_id,
    baseline_id,
    expected_instances,
):
    path = Path(path)

    if path.is_symlink():
        raise PermissionError("Evidence symlink rejected")

    with path.open("rb") as stream:
        metadata = os.fstat(stream.fileno())

        if (
            not stat.S_ISREG(metadata.st_mode)
            or metadata.st_uid != os.getuid()
            or metadata.st_mode & 0o077
            or metadata.st_size > 65536
        ):
            raise PermissionError("Invalid evidence file")

        payload = stream.read(65537)

    digest = hashlib.sha256(payload).hexdigest()

    if digest != expected_sha256:
        raise PermissionError("Evidence digest mismatch")

    evidence = json.loads(payload)

    if type(evidence) is not dict:
        raise PermissionError("Invalid evidence format")

    for key, expected in (
        ("event_id", event_id),
        ("incident_id", incident_id),
        ("baseline_id", baseline_id),
        ("region", "ap-northeast-2"),
        ("authority",
         "ADMINISTRATOR_REPORTED_HISTORICAL_OBSERVATION"),
    ):
        if evidence.get(key) != expected:
            raise PermissionError(
                "Evidence context mismatch: " + key
            )

    for key in (
        "evidence_id",
        "event_id",
        "incident_id",
        "baseline_id",
    ):
        if str(UUID(evidence[key])) != evidence[key]:
            raise PermissionError("Invalid evidence identity")

    if evidence.get("instances") != {
        instance_id: "terminated"
        for instance_id in expected_instances
    }:
        raise PermissionError("EC2 identity mismatch")

    for key in (
        "original_api_response_available",
        "independently_verified",
        "current_fencing_verified",
        "execution_authorized",
        "promotion_authorized",
    ):
        if evidence.get(key) is not False:
            raise PermissionError(
                "Unexpected evidence authority: " + key
            )

    recorded = datetime.fromisoformat(
        evidence["recorded_at"]
    )

    if (
        recorded.tzinfo is None
        or recorded > datetime.now(timezone.utc)
    ):
        raise PermissionError("Invalid evidence timestamp")

    if evidence.get("original_observed_at") is not None:
        raise PermissionError(
            "Original observation time unavailable"
        )

    if not evidence.get("recorded_by"):
        raise PermissionError("Missing administrator identity")

    return {
        "evidence_id": evidence["evidence_id"],
        "event_id": event_id,
        "incident_id": incident_id,
        "baseline_id": baseline_id,
        "instances": evidence["instances"],
        "sha256": digest,
        "authority": evidence["authority"],
        "record_integrity_verified": True,
        "independently_verified": False,
        "current_fencing_verified": False,
        "execution_authorized": False,
        "promotion_authorized": False,
    }
