"""Incoming diagnosis-engine event contract.

Diagnosis evidence is untrusted input and must not authorize recovery.
"""

import json
from datetime import datetime
from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator


MAX_DIAGNOSIS_OBJECT_BYTES = 8192


def validate_diagnosis_object_size(value: BaseModel) -> None:
    """Reject oversized untrusted diagnosis metadata."""
    encoded = json.dumps(
        value.model_dump(mode="json"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")

    if len(encoded) > MAX_DIAGNOSIS_OBJECT_BYTES:
        raise ValueError(
            "Diagnosis metadata object exceeds 8192 bytes"
        )


class DiagnosisResult(BaseModel):
    model_config = ConfigDict(extra="allow")

    rule: str | None = Field(default=None, max_length=256)
    alerts: list[Annotated[str, Field(max_length=128)]] = Field(default_factory=list, max_length=32)


    @model_validator(mode="after")
    def check_json_size(self):
        validate_diagnosis_object_size(self)
        return self


class DiagnosisEvidence(BaseModel):
    model_config = ConfigDict(extra="allow")

    service_domain_probe_success: int | None = Field(
        default=None, ge=0, le=1
    )
    aws_alb_probe_success: int | None = Field(
        default=None, ge=0, le=1
    )
    aws_metrics_absent: bool | None = None


    @model_validator(mode="after")
    def check_json_size(self):
        validate_diagnosis_object_size(self)
        return self


class DiagnosisContext(BaseModel):
    model_config = ConfigDict(extra="allow")

    failed_env: str | None = Field(default=None, max_length=128)
    standby_env: str | None = Field(default=None, max_length=128)


    @model_validator(mode="after")
    def check_json_size(self):
        validate_diagnosis_object_size(self)
        return self



from typing import Literal as _LifecycleLiteral
from datetime import datetime as _LifecycleDatetime
from pydantic import model_validator as _lifecycle_model_validator

class DiagnosisEventRequest(BaseModel):
    """External diagnosis event, not a recovery authorization."""

    model_config = ConfigDict(extra="forbid")

    event_id: str = Field(min_length=1, max_length=128)
    incident_id: str = Field(min_length=1, max_length=128)
    failure_type: Literal[
        "AWS_SITE_FAILURE",
        "SITE_OUTAGE",
        "RECOVERY_UNAVAILABLE",
    ]
    source: str = Field(min_length=1, max_length=128)
    detected_at: datetime
    description: str = Field(default="", max_length=2048)

    # Accepted for compatibility, never trusted as execution policy.
    mode: Literal["AUTO", "MANUAL"] | None = None

    diagnosis_result: DiagnosisResult = Field(
        default_factory=DiagnosisResult
    )
    evidence: DiagnosisEvidence = Field(
        default_factory=DiagnosisEvidence
    )

    replication_lag_seconds: float | None = Field(
        default=None, ge=0
    )
    ready_pods: int | None = Field(default=None, ge=0)
    desired_pods: int | None = Field(default=None, ge=0)

    context: DiagnosisContext = Field(
        default_factory=DiagnosisContext
    )


    status: _LifecycleLiteral["firing", "resolved"] = "firing"
    resolved_at: _LifecycleDatetime | None = None

    @_lifecycle_model_validator(mode="after")
    def validate_diagnosis_lifecycle(self):
        if self.status == "firing":
            if self.resolved_at is not None:
                raise ValueError(
                    "Firing event must not contain resolved_at"
                )
            return self

        if self.resolved_at is None:
            raise ValueError(
                "Resolved event requires resolved_at"
            )

        if (
            self.resolved_at.tzinfo is None
            or self.resolved_at.utcoffset() is None
        ):
            raise ValueError(
                "resolved_at must be timezone-aware"
            )

        if (
            self.detected_at.tzinfo is None
            or self.detected_at.utcoffset() is None
        ):
            raise ValueError(
                "detected_at must be timezone-aware"
            )

        if self.resolved_at < self.detected_at:
            raise ValueError(
                "resolved_at precedes detected_at"
            )

        return self



