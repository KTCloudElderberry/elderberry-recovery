
import json
import os
import re
from pathlib import Path

import requests


class CloudflareLiveTransport:

    DOMAIN = "service.example.invalid"
    AWS = "aws.example.invalid"
    ONPREM = "onprem.example.invalid"

    def __init__(self):
        root = Path(__file__).resolve().parents[2]

        baseline = json.loads(
            (root / "runtime/cloudflare-baseline.json")
            .read_text()
        )

        self.zone = baseline["zone_id"]
        self.record_id = baseline["record_id"]

        if not all(
            re.fullmatch(r"[a-fA-F0-9]{32}", value)
            for value in (self.zone, self.record_id)
        ):
            raise ValueError("Invalid DNS identity")

        if (
            baseline["name"] != self.DOMAIN
            or baseline["type"] != "CNAME"
            or baseline["original_content"] != self.AWS
            or baseline["failover_content"] != self.ONPREM
            or baseline["proxied"] is not True
            or baseline["ttl"] != 1
            or baseline["mutation_authorized"] is not False
        ):
            raise ValueError("Invalid DNS baseline")

        if self.zone != os.environ.get(
            "ELDERBERRY_CLOUDFLARE_ZONE_ID"
        ):
            raise ValueError("Zone configuration mismatch")

        token = os.environ.get(
            "ELDERBERRY_CLOUDFLARE_API_TOKEN", ""
        )

        if not re.fullmatch(r"[A-Za-z0-9_-]+", token):
            raise ValueError("Invalid API token format")

        self.url = (
            "https://api.cloudflare.com/client/v4/zones/"
            + self.zone
            + "/dns_records/"
            + self.record_id
        )

        self._session = requests.Session()
        self._session.trust_env = False
        self._session.headers.update({
            "Authorization": "Bearer " + token,
            "Accept": "application/json",
        })

    def close(self):
        self._session.close()

    def _validate_record(self, record):
        if (
            record["id"] != self.record_id
            or record["name"] != self.DOMAIN
            or record["type"] != "CNAME"
            or record["proxied"] is not True
            or record["ttl"] != 1
            or record["content"].rstrip(".")
                not in (self.AWS, self.ONPREM)
        ):
            raise ValueError("Unexpected DNS record")

        return record

    def read_record(self):
        response = self._session.get(
            self.url,
            timeout=(5, 10),
            verify=True,
            allow_redirects=False,
        )

        if response.status_code != 200:
            raise RuntimeError("DNS read failed")

        data = response.json()

        if data.get("success") is not True:
            raise RuntimeError("DNS read rejected")

        return self._validate_record(data["result"])

    def prepare_change(self, record, *, destination):
        self._validate_record(record)

        current = record["content"].rstrip(".")

        if destination not in (self.AWS, self.ONPREM):
            raise ValueError("Invalid destination")

        if current == destination:
            raise ValueError("DNS already at destination")

        return self._session.prepare_request(
            requests.Request(
                method="PATCH",
                url=self.url,
                json={"content": destination},
            )
        )

    def prepare_live_failover(self, *, request):
        """Prepare a content-only PATCH for the pinned DNS record."""

        import json

        from app.services.cloudflare_dns_client import (
            ZONE_ID,
            RECORD_ID,
            build_dns_patch,
            parse_record,
        )

        if self.zone != ZONE_ID:
            raise ValueError("Unexpected Cloudflare zone")

        if self.record_id != RECORD_ID:
            raise ValueError("Unexpected Cloudflare record")

        expected_url = (
            "https://api.cloudflare.com/client/v4/zones/"
            + ZONE_ID
            + "/dns_records/"
            + RECORD_ID
        )

        if self.url != expected_url:
            raise ValueError("Unexpected Cloudflare endpoint")

        current = self.read_record()

        observed = parse_record(current)

        patch = build_dns_patch(
            request=request,
            observed_record=observed,
        )

        prepared = self.prepare_change(
            current,
            destination=self.ONPREM,
        )

        if prepared.method != "PATCH":
            raise ValueError("Unexpected HTTP method")

        if prepared.url != expected_url:
            raise ValueError("Unexpected PATCH endpoint")

        if json.loads(prepared.body) != {
            "content": self.ONPREM,
        }:
            raise ValueError("Unexpected PATCH body")

        if json.loads(patch.body_json) != {
            "content": self.ONPREM,
        }:
            raise ValueError("Unexpected validated PATCH")

        return prepared

    def validate_change_response(self, *, response, request):
        """Validate the API receipt without granting execution authority."""

        from app.services.cloudflare_dns_client import (
            parse_record,
        )

        if response.status_code != 200:
            raise RuntimeError("DNS update not confirmed")

        data = response.json()

        if type(data) is not dict:
            raise ValueError("Invalid DNS response")

        if data.get("success") is not True:
            raise RuntimeError("DNS update rejected")

        if data.get("errors"):
            raise RuntimeError("DNS response contains errors")

        record = self._validate_record(data["result"])
        observed = parse_record(record)

        if observed != request.desired_record:
            raise RuntimeError("DNS receipt record mismatch")

        return {
            "operation_id": request.operation_id,
            "observed_record": observed,
            "api_success_confirmed": True,
            "update_confirmed": True,
            "independent_verification_required": True,
            "next_stage_authorized": False,
            "retry_allowed": False,
            "lock_release_allowed": False,
        }

    def execute_change(self, *args, **kwargs):
        raise PermissionError(
            "Trusted DNS execution authorization required"
        )
