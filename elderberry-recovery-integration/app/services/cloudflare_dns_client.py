"""Restricted Cloudflare DNS observation and patch construction.

No DNS mutation transport is implemented.
"""

from dataclasses import dataclass
from datetime import datetime, timezone, timedelta
import http.client
import socket
import ssl
import json

from app.models.cloudflare_dns import (
    DNSRecordSnapshot,
    CloudflareDNSRequest,
)

HOST = "api.cloudflare.com"
ZONE_ID = "11111111111111111111111111111111"
RECORD_ID = "22222222222222222222222222222222"
DOMAIN = "service.example.invalid"
AWS_TARGET = "aws.example.invalid"
ONPREM_TARGET = "onprem.example.invalid"

RECORD_PATH = (
    f"/client/v4/zones/{ZONE_ID}"
    f"/dns_records/{RECORD_ID}"
)

TIMEOUT_SECONDS = 8
MAX_RESPONSE_BYTES = 65536
MAX_REQUEST_AGE = timedelta(seconds=30)


def expected_snapshot(content):
    if content not in (AWS_TARGET, ONPREM_TARGET):
        raise ValueError("Unexpected DNS destination")

    return DNSRecordSnapshot(
        zone_id=ZONE_ID,
        record_id=RECORD_ID,
        name=DOMAIN,
        record_type="CNAME",
        content=content,
        proxied=True,
        ttl=1,
    )


def parse_record(record):
    if type(record) is not dict:
        raise ValueError("Invalid DNS record")

    if (
        record.get("id") != RECORD_ID
        or record.get("name") != DOMAIN
        or record.get("type") != "CNAME"
        or record.get("proxied") is not True
        or type(record.get("ttl")) is not int
        or record.get("ttl") != 1
    ):
        raise ValueError("DNS record identity mismatch")

    if (
        "zone_id" in record
        and record["zone_id"] != ZONE_ID
    ):
        raise ValueError("DNS zone identity mismatch")

    return expected_snapshot(record.get("content"))


def _unique_object(pairs):
    result = {}

    for key, value in pairs:
        if key in result:
            raise ValueError("Duplicate JSON key")
        result[key] = value

    return result


def _reject_constant(value):
    raise ValueError("Invalid JSON constant")


class IPv4HTTPSConnection(http.client.HTTPSConnection):

    def connect(self):
        addresses = socket.getaddrinfo(
            self.host,
            self.port,
            socket.AF_INET,
            socket.SOCK_STREAM,
        )

        if not addresses:
            raise OSError("IPv4 unavailable")

        raw = socket.socket(
            socket.AF_INET,
            socket.SOCK_STREAM,
        )

        raw.settimeout(self.timeout)

        try:
            raw.connect(addresses[0][4])

            self.sock = self._context.wrap_socket(
                raw,
                server_hostname=self.host,
            )

        except BaseException:
            raw.close()
            raise


class CloudflareDNSReadClient:

    def __init__(self, *, credential):
        if (
            type(credential) is not str
            or not 20 <= len(credential) <= 512
            or not credential.isascii()
            or not all(
                33 <= ord(c) <= 126
                for c in credential
            )
        ):
            raise ValueError("Invalid credential")

        self._credential = credential

    def read_record(self):
        context = ssl.create_default_context()

        context.minimum_version = (
            ssl.TLSVersion.TLSv1_2
        )

        connection = IPv4HTTPSConnection(
            HOST,
            443,
            timeout=TIMEOUT_SECONDS,
            context=context,
        )

        try:
            connection.request(
                "GET",
                RECORD_PATH,
                headers={
                    "Authorization":
                        "Bearer " + self._credential,
                    "Accept": "application/json",
                    "Accept-Encoding": "identity",
                    "Connection": "close",
                },
            )

            response = connection.getresponse()

            if response.status != 200:
                raise ValueError("DNS read rejected")

            content_type = (
                response.getheader(
                    "Content-Type", ""
                ).split(";")[0].strip().lower()
            )

            if content_type != "application/json":
                raise ValueError("Unexpected response type")

            encoding = response.getheader(
                "Content-Encoding", "identity"
            )

            if encoding.lower() != "identity":
                raise ValueError("Unexpected encoding")

            body = response.read(
                MAX_RESPONSE_BYTES + 1
            )

            if len(body) > MAX_RESPONSE_BYTES:
                raise ValueError("Response too large")

            result = json.loads(
                body,
                object_pairs_hook=_unique_object,
                parse_constant=_reject_constant,
            )

            if (
                type(result) is not dict
                or result.get("success") is not True
            ):
                raise ValueError("DNS API failure")

            return parse_record(result.get("result"))

        except Exception:
            raise RuntimeError(
                "Cloudflare DNS observation failed"
            ) from None

        finally:
            connection.close()


@dataclass(frozen=True)
class CloudflareDNSPatch:
    operation_id: str
    record_path: str
    body_json: str

    def body(self):
        return json.loads(self.body_json)

    @property
    def dispatch_authorized(self):
        return False

    @property
    def retry_allowed(self):
        return False

    @property
    def next_stage_authorized(self):
        return False

    @property
    def lock_release_allowed(self):
        return False


def build_dns_patch(*, request, observed_record):

    if type(request) is not CloudflareDNSRequest:
        raise ValueError("Invalid DNS request")

    request = CloudflareDNSRequest.model_validate(
        request.model_dump()
    )

    now = datetime.now(timezone.utc)

    if not (
        timedelta(0)
        <= now - request.requested_at
        <= MAX_REQUEST_AGE
    ):
        raise ValueError("Invalid request age")

    previous = expected_snapshot(AWS_TARGET)
    desired = expected_snapshot(ONPREM_TARGET)

    if (
        request.zone_name != DOMAIN
        or request.previous_record != previous
        or request.desired_record != desired
    ):
        raise ValueError("Unexpected DNS transition")

    if type(observed_record) is not DNSRecordSnapshot:
        raise ValueError("Invalid DNS observation")

    observed_record = DNSRecordSnapshot.model_validate(
        observed_record.model_dump()
    )

    if observed_record != previous:
        raise ValueError("Current DNS state mismatch")

    return CloudflareDNSPatch(
        operation_id=request.operation_id,
        record_path=RECORD_PATH,
        body_json=json.dumps(
            {"content": ONPREM_TARGET},
            sort_keys=True,
            separators=(",", ":"),
        ),
    )
