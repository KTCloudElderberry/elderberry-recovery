import os
import sys
from pathlib import Path
from dotenv import dotenv_values

root = Path(__file__).resolve().parent.parent
values = dotenv_values(root / ".env")

for key, value in values.items():
    if key.startswith("ELDERBERRY_") and value is not None:
        os.environ[key] = value

if not os.environ.get("ELDERBERRY_DISCORD_WEBHOOK_URL"):
    raise SystemExit("Discord webhook missing")

os.environ.update({
    "ELDERBERRY_DB_PATH": str(root / "recovery.db"),
    "ELDERBERRY_NOTIFICATION_WORKER_ENABLED": "true",
    "ELDERBERRY_NOTIFICATION_MIN_ID": "3",
    "ELDERBERRY_AUTO_RECOVERY_ENABLED": "false",
    "ELDERBERRY_AUTO_EXECUTION_ENABLED": "false",
    "ELDERBERRY_ADMIN_MUTATIONS_ENABLED": "false",
    "ELDERBERRY_READINESS_ENABLED": "false",
    "AWS_EC2_METADATA_DISABLED": "true",
    "PYTHONDONTWRITEBYTECODE": "1",
})

os.chdir(root)

os.execv(sys.executable, [
    sys.executable,
    "-m",
    "app.services.notification_worker",
    "--interval",
    "5",
])
