from app.api.diagnosis import router as diagnosis_router
from app.api.incidents import router as incidents_router
from fastapi import FastAPI
from app.api.control_center import register_control_center

from app.api.infrastructure import router as infrastructure_router
from app.api.recovery import router as recovery_router
from app.api.notifications import router as notifications_router

app = FastAPI(
    title="Elderberry Recovery Engine",
    version="0.1.0",
    description="Disaster Recovery Orchestration API",
)

app.include_router(recovery_router)
app.include_router(infrastructure_router)
app.include_router(notifications_router)
app.include_router(diagnosis_router)
app.include_router(incidents_router)


@app.get("/health")
def health_check():
    return {
        "service": "elderberry-recovery-engine",
        "status": "healthy",
    }


register_control_center(app)
