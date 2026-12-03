"""Bounded HTTPS service observation.

Observation only. Does not authorize recovery,
finalization, or lock release.
"""

from dataclasses import dataclass
from datetime import datetime, timezone
from types import MappingProxyType
import http.client
import json
import secrets
import ssl
from time import monotonic


TARGETS = MappingProxyType({
    "PUBLIC": "service.example.invalid",
    "AWS": "aws.example.invalid",
    "ONPREM": "onprem.example.invalid",
})

STATUS_PATH = "/api/coupons/status"

TIMEOUT_SECONDS = 5
MAX_RESPONSE_BYTES = 16384

ALLOWED_SITES = frozenset({
    "aws",
    "onprem",
})

ALLOWED_DB_ROLES = frozenset({
    "primary",
    "replica",
    "unreachable",
})

ALLOWED_CACHE_STATES = frozenset({
    "DYNAMIC",
    "BYPASS",
    "MISS",
    "HIT",
    "EXPIRED",
    "STALE",
    "UPDATING",
    "REVALIDATED",
})


@dataclass(frozen=True)
class HTTPSServiceObservation:

    target: str
    hostname: str
    started_at: datetime
    checked_at: datetime

    http_status: int | None = None

    tls_verified: bool = False
    redirect_free: bool = False
    json_valid: bool = False

    observed_site: str | None = None
    observed_db_role: str | None = None

    cache_status: str = "ABSENT"
    age_status: str = "ABSENT"

    elapsed_ms: float = 0.0
    reason: str = "UNKNOWN"

    @property
    def cache_bypass_observed(self):

        return (
            type(self.cache_status) is str
            and type(self.age_status) is str
            and self.cache_status in {
                "DYNAMIC",
                "BYPASS",
            }
            and self.age_status in {
                "ABSENT",
                "ZERO",
            }
        )

    @property
    def response_valid(self):

        if any(
            type(value) is not str
            for value in (
                self.target,
                self.hostname,
                self.observed_site,
                self.observed_db_role,
                self.cache_status,
                self.age_status,
                self.reason,
            )
        ):
            return False

        if type(self.elapsed_ms) not in (int, float):
            return False

        if type(self.http_status) is not int:
            return False

        return all((
            self.reason == "RESPONSE_OBSERVED",
            type(self.elapsed_ms) in (int, float),
            0 <= self.elapsed_ms <= TIMEOUT_SECONDS * 1000,
            type(self.target) is str,
            type(self.hostname) is str,
            type(self.http_status) is int,
            type(self.observed_site) is str,
            type(self.observed_db_role) is str,
            self.target in TARGETS,
            TARGETS.get(self.target) == self.hostname,
            self.http_status == 200,
            self.tls_verified is True,
            self.redirect_free is True,
            self.json_valid is True,
            self.observed_site in ALLOWED_SITES,
            self.observed_db_role in {
                "primary",
                "replica",
            },
            self.cache_bypass_observed,
        ))


def _cache_status(value):

    if value is None:
        return "ABSENT"

    value = value.strip().upper()

    if value in ALLOWED_CACHE_STATES:
        return value

    return "UNKNOWN"


def _age_status(value):

    if value is None:
        return "ABSENT"

    value = value.strip()

    if not value.isascii() or not value.isdecimal():
        return "INVALID"

    if len(value) > 12:
        return "INVALID"

    if int(value) == 0:
        return "ZERO"

    return "POSITIVE"


def _unique_object(pairs):

    result = {}

    for key, value in pairs:

        if key in result:
            raise ValueError("Duplicate JSON key")

        result[key] = value

    return result


def _reject_constant(value):

    raise ValueError("Invalid JSON constant")


class ExternalServiceHTTPSBackend:

    """Collect bounded observations from fixed targets."""

    def observe(self, *, target: str):

        if type(target) is not str:
            raise ValueError("Invalid target type")

        if target not in TARGETS:
            raise ValueError("Unconfigured target")

        hostname = TARGETS[target]

        started_at = datetime.now(timezone.utc)
        started_monotonic = monotonic()

        fields = {}

        connection = None

        def result(reason):

            return HTTPSServiceObservation(
                target=target,
                hostname=hostname,
                started_at=started_at,
                checked_at=datetime.now(timezone.utc),
                elapsed_ms=round(
                    (monotonic() - started_monotonic)
                    * 1000,
                    2,
                ),
                reason=reason,
                **fields,
            )

        try:

            context = ssl.create_default_context()

            context.minimum_version = (
                ssl.TLSVersion.TLSv1_2
            )

            context.check_hostname = True
            context.verify_mode = ssl.CERT_REQUIRED

            connection = http.client.HTTPSConnection(
                hostname,
                port=443,
                timeout=TIMEOUT_SECONDS,
                context=context,
            )

            connection.connect()

            fields["tls_verified"] = True

            nonce = secrets.token_hex(16)

            path = (
                STATUS_PATH
                + "?_elderberry_probe="
                + nonce
            )

            connection.request(
                "GET",
                path,
                headers={
                    "Accept": "application/json",
                    "Accept-Encoding": "identity",
                    "Cache-Control": "no-cache, no-store",
                    "Pragma": "no-cache",
                    "User-Agent":
                        "Elderberry-Recovery-Probe/1.0",
                    "Connection": "close",
                },
            )

            response = connection.getresponse()

            fields["http_status"] = response.status

            fields["redirect_free"] = not (
                300 <= response.status < 400
            )

            fields["cache_status"] = _cache_status(
                response.getheader("CF-Cache-Status")
            )

            fields["age_status"] = _age_status(
                response.getheader("Age")
            )

            if response.status != 200:
                return result("UNEXPECTED_HTTP_STATUS")

            content_type = response.getheader(
                "Content-Type",
                "",
            )

            media_type = (
                content_type.split(";", 1)[0]
                .strip()
                .lower()
            )

            if media_type != "application/json":
                return result("INVALID_CONTENT_TYPE")

            encoding = response.getheader(
                "Content-Encoding",
                "identity",
            ).strip().lower()

            if encoding != "identity":
                return result("UNSUPPORTED_ENCODING")

            length = response.getheader(
                "Content-Length"
            )

            if length is not None:

                if (
                    not length.isascii()
                    or not length.isdecimal()
                    or len(length) > 12
                ):
                    return result("INVALID_CONTENT_LENGTH")

                if int(length) > MAX_RESPONSE_BYTES:
                    return result("RESPONSE_TOO_LARGE")

            body = response.read(
                MAX_RESPONSE_BYTES + 1
            )

            if len(body) > MAX_RESPONSE_BYTES:
                return result("RESPONSE_TOO_LARGE")

            payload = json.loads(
                body.decode("utf-8"),
                object_pairs_hook=_unique_object,
                parse_constant=_reject_constant,
            )

            if type(payload) is not dict:
                return result("INVALID_JSON_OBJECT")

            fields["json_valid"] = True

            site = payload.get("site")
            role = payload.get("db_role")

            if (
                type(site) is str
                and site in ALLOWED_SITES
            ):
                fields["observed_site"] = site

            if (
                type(role) is str
                and role in ALLOWED_DB_ROLES
            ):
                fields["observed_db_role"] = role

            if monotonic() - started_monotonic > (
                TIMEOUT_SECONDS
            ):
                return result("OBSERVATION_TOO_SLOW")

            return result("RESPONSE_OBSERVED")

        except ssl.SSLError:
            return result("TLS_ERROR")

        except TimeoutError:
            return result("TIMEOUT")

        except (ValueError, UnicodeError):
            return result("INVALID_RESPONSE")

        except (OSError, http.client.HTTPException):
            return result("CONNECTION_ERROR")

        except Exception:
            return result("OBSERVATION_ERROR")

        finally:

            if connection is not None:

                try:
                    connection.close()

                except Exception:
                    pass


# Explicit observation policies.
# These policies do not authorize recovery or lock release.

EXPECTED_SERVICE_STATE = MappingProxyType({
    ("NORMAL", "PUBLIC"): ("aws", "primary"),
    ("NORMAL", "AWS"): ("aws", "primary"),
    ("NORMAL", "ONPREM"): ("onprem", "replica"),
    ("RECOVERY", "PUBLIC"): ("onprem", "primary"),
    ("RECOVERY", "ONPREM"): ("onprem", "primary"),
})


@dataclass(frozen=True)
class HTTPSServiceAssessment:

    accepted: bool
    reason: str

    # Current API cannot independently establish these.
    origin_identity_proven: bool = False
    origin_freshness_proven: bool = False


def assess_service_observation(
    observation: HTTPSServiceObservation,
    *,
    phase: str,
    expected_target: str,
) -> HTTPSServiceAssessment:

    def reject(reason):

        return HTTPSServiceAssessment(
            accepted=False,
            reason=reason,
        )

    if type(observation) is not HTTPSServiceObservation:
        return reject("INVALID_OBSERVATION_TYPE")

    if type(phase) is not str:
        return reject("INVALID_PHASE")

    if type(expected_target) is not str:
        return reject("INVALID_TARGET")

    expected = EXPECTED_SERVICE_STATE.get(
        (phase, expected_target)
    )

    if expected is None:
        return reject("UNSUPPORTED_POLICY")

    if observation.target != expected_target:
        return reject("TARGET_MISMATCH")

    if observation.hostname != TARGETS.get(
        expected_target
    ):
        return reject("HOSTNAME_MISMATCH")

    if not observation.response_valid:
        return reject("INVALID_RESPONSE")

    if not isinstance(
        observation.started_at, datetime
    ) or not isinstance(
        observation.checked_at, datetime
    ):
        return reject("INVALID_TIMESTAMP")

    if (
        observation.started_at.utcoffset() is None
        or observation.checked_at.utcoffset() is None
    ):
        return reject("INVALID_TIMESTAMP")

    if observation.checked_at < observation.started_at:
        return reject("INVALID_TIMESTAMP_ORDER")

    duration = (
        observation.checked_at
        - observation.started_at
    ).total_seconds()

    if not 0 <= duration <= TIMEOUT_SECONDS:
        return reject("INVALID_OBSERVATION_DURATION")

    now = datetime.now(timezone.utc)

    if observation.checked_at > now:
        return reject("FUTURE_OBSERVATION")

    age = (
        now - observation.checked_at
    ).total_seconds()

    if not 0 <= age <= TIMEOUT_SECONDS:
        return reject("STALE_OBSERVATION")

    expected_site, expected_role = expected

    if observation.observed_site != expected_site:
        return reject("SITE_MISMATCH")

    if observation.observed_db_role != expected_role:
        return reject("DATABASE_ROLE_MISMATCH")

    return HTTPSServiceAssessment(
        accepted=True,
        reason="SERVICE_STATE_MATCHED",
    )
