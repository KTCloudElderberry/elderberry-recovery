"""Read-only replication observations for dashboard display.

These observations do not authorize database promotion,
primary fencing, or automatic recovery.
"""

import math
import time


def collect_dashboard_replication(
    http_client,
    prometheus_url,
):
    selector = (
        'env="aws",namespace="database",'
        'cluster="coupon-db",job="cnpg"'
    )

    try:
        if prometheus_url.rstrip("/") != (
            "http://192.0.2.121:9090"
        ):
            return None, None

        evaluation_time = time.time()

        def query(expression):
            response = http_client.get(
                prometheus_url.rstrip("/") + "/api/v1/query",
                params={
                    "query": expression,
                    "time": evaluation_time,
                },
                timeout=5.0,
                follow_redirects=False,
            )

            response.raise_for_status()
            payload = response.json()

            if payload["status"] != "success":
                raise RuntimeError("Query failed")

            if payload["data"]["resultType"] != "vector":
                raise RuntimeError("Invalid result type")

            return payload["data"]["result"]

        def identity(row):
            return {
                k: v
                for k, v in row["metric"].items()
                if k != "__name__"
            }

        def observe(expression):
            rows = query(expression)
            stamps = query("timestamp(" + expression + ")")

            if len(rows) != 1 or len(stamps) != 1:
                raise RuntimeError("Ambiguous metric")

            if identity(rows[0]) != identity(stamps[0]):
                raise RuntimeError("Metric identity mismatch")

            value = float(rows[0]["value"][1])
            stamp = float(stamps[0]["value"][1])

            if not (
                math.isfinite(value)
                and math.isfinite(stamp)
                and 0 <= time.time() - stamp <= 30
            ):
                raise RuntimeError("Stale metric")

            return value, stamp, identity(rows[0])

        roles = query(
            "cnpg_pg_replication_in_recovery"
            "{" + selector + "}"
        )

        primary = [
            row for row in roles
            if float(row["value"][1]) == 0
        ]

        if len(primary) != 1:
            return None, None

        pod = primary[0]["metric"].get("pod")

        if pod not in ("coupon-db-1", "coupon-db-2"):
            return None, None

        selected = selector + ',pod="' + pod + '"'

        replica = (
            selected
            + ',application_name="example-db-onprem"'
        )

        up = observe(
            "cnpg_collector_up{" + selected + "}"
        )

        error = observe(
            "cnpg_collector_last_collection_error"
            "{" + selected + "}"
        )

        role = observe(
            "cnpg_pg_replication_in_recovery"
            "{" + selected + "}"
        )

        lag = observe(
            "cnpg_pg_stat_replication_replay_lag_seconds"
            "{" + replica + "}"
        )

        diff = observe(
            "cnpg_pg_stat_replication_replay_diff_bytes"
            "{" + replica + "}"
        )

        observations = (up, error, role, lag, diff)

        for _, stamp, labels in observations:
            if (
                labels.get("pod") != pod
                or labels.get("env") != "aws"
                or labels.get("namespace") != "database"
                or labels.get("cluster") != "coupon-db"
                or labels.get("job") != "cnpg"
                or not labels.get("instance")
                or labels.get("instance")
                    != role[2].get("instance")
                or not 0 <= time.time() - stamp <= 30
            ):
                return None, None

        timestamps = [item[1] for item in observations]

        if max(timestamps) - min(timestamps) > 15:
            return None, None

        if (
            lag[2] != diff[2]
            or lag[2].get("application_name")
                != "example-db-onprem"
        ):
            return None, None

        if up[0] != 1 or error[0] != 0 or role[0] != 0:
            return None, None

        if lag[0] < 0 or diff[0] < 0:
            return None, None

        return True, lag[0]

    except Exception:
        return None, None
