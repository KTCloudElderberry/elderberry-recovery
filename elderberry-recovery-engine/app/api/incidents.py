"""Administrator-only incident lifecycle API."""

from fastapi import APIRouter, Depends, HTTPException

from app.core.admin_auth import require_admin_api_key
from app.core.admin_mutation_guard import (
    require_admin_mutations_enabled,
)
from app.db.incident_repository import (
    IncidentLifecycleConflict,
    close_incident_guarded,
    get_incident_lifecycle_history,
)
from app.db.incident_diagnosis_repository import get_incident_diagnosis_history
from app.db.incident_reevaluation_repository import (
    IncidentReevaluationConflict,
    get_incident_reevaluation_history,
    reevaluate_incident_guarded,
)

from app.models.incident import (
    IncidentCloseApiRequest,
    IncidentCloseRequest,
)


router = APIRouter(
    prefix="/api/v1/incidents",
    tags=["Incident Management"],
)


@router.post("/{incident_id}/close")
def close_incident_api(
    incident_id: str,
    request: IncidentCloseApiRequest,
    actor: str = Depends(require_admin_mutations_enabled),
):
    """Close an incident using the authenticated administrator identity."""

    internal_request = IncidentCloseRequest(
        actor=actor,
        reason=request.reason,
    )

    try:
        return close_incident_guarded(
            incident_id=incident_id,
            request=internal_request,
        )

    except IncidentLifecycleConflict as error:
        if str(error) == "Incident not found":
            raise HTTPException(
                status_code=404,
                detail="Incident not found",
            ) from error

        raise HTTPException(
            status_code=409,
            detail=str(error),
        ) from error



@router.get("/{incident_id}/history")
def get_incident_history_api(
    incident_id: str,
    actor: str = Depends(require_admin_api_key),
):
    """Return administrator-only incident lifecycle history."""

    history = get_incident_lifecycle_history(incident_id)

    if history is None:
        raise HTTPException(
            status_code=404,
            detail="Incident not found",
        )

    return history



@router.post("/{incident_id}/reevaluate")
def reevaluate_incident_api(
    incident_id: str,
    actor: str = Depends(require_admin_mutations_enabled),
):
    """Record an administrator-requested HOLD reevaluation."""

    try:
        return reevaluate_incident_guarded(
            incident_id=incident_id,
            actor=actor,
        )

    except IncidentReevaluationConflict as error:
        if str(error) == "Incident not found":
            raise HTTPException(
                status_code=404,
                detail="Incident not found",
            ) from error

        raise HTTPException(
            status_code=409,
            detail=str(error),
        ) from error


@router.get("/{incident_id}/reevaluations")
def get_incident_reevaluations_api(
    incident_id: str,
    actor: str = Depends(require_admin_api_key),
):
    """Return administrator-only HOLD reevaluation history."""

    history = get_incident_reevaluation_history(
        incident_id
    )

    if history is None:
        raise HTTPException(
            status_code=404,
            detail="Incident not found",
        )

    return history


@router.get("/{incident_id}/diagnoses")
def get_incident_diagnoses_api(
    incident_id: str,
    actor: str = Depends(require_admin_api_key),
):
    """Read diagnosis evidence without changing recovery state."""
    history = get_incident_diagnosis_history(incident_id)

    if history is None:
        raise HTTPException(
            status_code=404,
            detail="Incident not found",
        )

    return {
        "incident_id": incident_id,
        "diagnoses": history,
        "count": len(history),
    }
