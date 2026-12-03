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
    "ELDERBERRY_DB_PATH": str(root / "runtime/integration-recovery.db"),
    "ELDERBERRY_AUTO_RECOVERY_ENABLED": "true",
    "ELDERBERRY_AUTO_EXECUTION_ENABLED": "false",
    "ELDERBERRY_ADMIN_MUTATIONS_ENABLED": "false",
    "ELDERBERRY_NOTIFICATION_ACK_ENABLED": "true",
    "ELDERBERRY_NOTIFICATION_WORKER_ENABLED": "true",
    "ELDERBERRY_READINESS_ENABLED": "true",
    "ELDERBERRY_NOTIFICATION_MIN_ID": "2",
    "ELDERBERRY_LIVE_DASHBOARD_ENABLED": "true",
    "AWS_EC2_METADATA_DISABLED": "true",
    "PYTHONDONTWRITEBYTECODE": "1",
})

os.environ['ELDERBERRY_PROMETHEUS_URL'] = 'http://192.0.2.121:9090'
os.environ['ELDERBERRY_REPLICATION_LAG_QUERY'] = '(cnpg_pg_replication_lag{env="onprem",namespace="database",cluster="example-db-onprem",job="cnpg"} offset 2s) and (time() - timestamp(cnpg_pg_replication_lag{env="onprem",namespace="database",cluster="example-db-onprem",job="cnpg"} offset 2s) < 28)'
os.environ['ELDERBERRY_REPLICATION_HEALTH_QUERY'] = '(cnpg_pg_replication_is_wal_receiver_up{env="onprem",namespace="database",cluster="example-db-onprem",job="cnpg"} offset 2s) and (time() - timestamp(cnpg_pg_replication_is_wal_receiver_up{env="onprem",namespace="database",cluster="example-db-onprem",job="cnpg"} offset 2s) < 28)'
os.environ['ELDERBERRY_MAX_REPLICATION_LAG_SECONDS'] = '5.0'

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
