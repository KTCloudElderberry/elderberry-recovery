"""Convert external diagnosis events to internal recovery events.

This adapter does not authorize recovery or trust diagnosis evidence
as proof of infrastructure safety.
"""

from uuid import uuid4

from app.core.safety import SafetyContext
from app.models.diagnosis import DiagnosisEventRequest
from app.models.events import FailureEvent, FailureType
from app.models.recovery import RecoveryMode


FAILURE_TYPE_MAPPING = {
    "AWS_SITE_FAILURE": FailureType.SITE_OUTAGE,
    "SITE_OUTAGE": FailureType.SITE_OUTAGE,
    "RECOVERY_UNAVAILABLE": FailureType.RECOVERY_UNAVAILABLE,
}


def to_failure_event(
    diagnosis: DiagnosisEventRequest,
) -> FailureEvent:
    """Create a new internal event for a newly accepted incident."""
    return FailureEvent(
        event_id=uuid4(),
        failure_type=FAILURE_TYPE_MAPPING[diagnosis.failure_type],
        source=diagnosis.source,
        detected_at=diagnosis.detected_at,
        description=diagnosis.description,
    )


def get_recovery_mode(
    diagnosis: DiagnosisEventRequest,
) -> RecoveryMode:
    """Recovery policy is internal; ignore externally supplied mode."""
    return RecoveryMode.AUTO


def get_untrusted_safety_context(
    diagnosis: DiagnosisEventRequest,
) -> SafetyContext:
    """Never infer trusted safety booleans from diagnosis evidence."""
    return SafetyContext(
        recovery_site_available=False,
        primary_fenced=False,
        replication_healthy=False,
    )
