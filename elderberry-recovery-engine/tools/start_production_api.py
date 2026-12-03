import os
import sys
from pathlib import Path
from dotenv import dotenv_values

root = Path(__file__).resolve().parents[1]

os.chdir(root)

values = dotenv_values(root / ".env")

for key, value in values.items():
    if key.startswith("ELDERBERRY_"):
        if value is not None:
            os.environ[key] = value

os.environ.update({
    "ELDERBERRY_DB_PATH": str(root / "recovery.db"),
    "ELDERBERRY_AUTO_RECOVERY_ENABLED": "false",
    "ELDERBERRY_AUTO_EXECUTION_ENABLED": "false",
    "ELDERBERRY_ADMIN_MUTATIONS_ENABLED": "false",
    "ELDERBERRY_NOTIFICATION_WORKER_ENABLED": "false",
    "ELDERBERRY_READINESS_ENABLED": "false",
    "ELDERBERRY_NOTIFICATION_MIN_ID": "3",
    "ELDERBERRY_LIVE_DASHBOARD_ENABLED": "true",
    "AWS_EC2_METADATA_DISABLED": "true",
    "PYTHONDONTWRITEBYTECODE": "1",
})

os.execv(
    sys.executable,
    [
        sys.executable,
        "-m",
        "uvicorn",
        "app.main:app",
        "--host", "127.0.0.1",
        "--port", "8000",
        "--workers", "1",
        "--no-access-log",
    ],
)
