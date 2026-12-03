"""Read-only external service observation."""

import requests
from datetime import datetime, timezone


class ExternalLiveTransport:

    DOMAINS = {
        "service": "service.example.invalid",
        "aws": "aws.example.invalid",
        "onprem": "onprem.example.invalid",
    }

    PATHS = (
        "/healthz",
        "/readyz",
        "/api/coupons/status",
    )

    def __init__(self):

        self._session = requests.Session()
        self._session.trust_env = False
        self._session.verify = True

    def close(self):
        self._session.close()

    def observe(self, target):

        if target not in self.DOMAINS:
            raise ValueError("Unexpected service target")

        domain = self.DOMAINS[target]

        result = {
            "target": target,
            "domain": domain,
            "checked_at": datetime.now(
                timezone.utc
            ).isoformat(),
            "endpoints": {},
            "site": None,
            "db_role": None,
            "cache_status": None,
            "available": False,
            "origin_identity_verified": False,
            "write_verified": False,
            "next_stage_authorized": False,
            "lock_release_authorized": False,
        }

        for path in self.PATHS:

            try:

                response = self._session.get(
                    "https://" + domain + path,
                    headers={
                        "Cache-Control":
                            "no-cache, no-store",
                        "Pragma": "no-cache",
                    },
                    timeout=(3, 8),
                    allow_redirects=False,
                )

            except requests.RequestException as error:

                result["endpoints"][path] = {
                    "error": type(error).__name__,
                }

                continue

            result["endpoints"][path] = {
                "http_status": response.status_code,
            }

            if (
                path != "/api/coupons/status"
                or response.status_code != 200
            ):
                continue

            try:
                body = response.json()
            except ValueError:
                continue

            if not isinstance(body, dict):
                continue

            site = body.get("site")
            role = body.get("db_role")

            if site in ("aws", "onprem"):
                result["site"] = site

            if role in ("primary", "replica"):
                result["db_role"] = role

            result["cache_status"] = (
                response.headers.get("CF-Cache-Status")
            )

        result["available"] = all(
            result["endpoints"].get(
                path, {}
            ).get("http_status") == 200
            for path in self.PATHS
        )

        return result

    def assess_expected_state(
        self,
        observation,
        *,
        expected_site,
        expected_role,
    ):

        if expected_site not in ("aws", "onprem"):
            raise ValueError("Invalid expected site")

        if expected_role not in ("primary", "replica"):
            raise ValueError("Invalid expected role")

        return (
            observation.get("available") is True
            and observation.get("site") == expected_site
            and observation.get("db_role") == expected_role
            and observation.get("cache_status")
            in ("DYNAMIC", "BYPASS")
        )

    def observe_failover(self):
        """Collect cross-domain failover observations.

        Reported application state is not independent
        origin identity or database write evidence.
        """

        from datetime import timedelta
        import time

        started = datetime.now(timezone.utc)
        monotonic_started = time.monotonic()

        public = self.observe("service")
        onprem = self.observe("onprem")

        completed = datetime.now(timezone.utc)

        def fresh(observation, target):

            try:
                checked = datetime.fromisoformat(
                    observation["checked_at"]
                )

                return (
                    observation["target"] == target
                    and observation["domain"]
                        == self.DOMAINS[target]
                    and checked.tzinfo is not None
                    and started <= checked <= completed
                    and timedelta(0)
                        <= completed - checked
                        <= timedelta(seconds=30)
                )

            except (ValueError, TypeError, KeyError):
                return False

        observations_fresh = (
            fresh(public, "service")
            and fresh(onprem, "onprem")
            and timedelta(0)
                <= completed - started
                <= timedelta(seconds=30)
            and time.monotonic()
                - monotonic_started <= 30
        )

        public_matches = self.assess_expected_state(
            public,
            expected_site="onprem",
            expected_role="primary",
        )

        onprem_matches = self.assess_expected_state(
            onprem,
            expected_site="onprem",
            expected_role="primary",
        )

        matches = (
            observations_fresh
            and public_matches
            and onprem_matches
        )

        return {
            "observation": public,
            "onprem_observation": onprem,
            "observations_fresh": observations_fresh,
            "public_state_matches": public_matches,
            "onprem_state_matches": onprem_matches,
            "reported_failover_state_matches": matches,
            "independent_origin_verified": False,
            "write_verified": False,
            "completion_authorized": False,
            "lock_release_authorized": False,
        }
