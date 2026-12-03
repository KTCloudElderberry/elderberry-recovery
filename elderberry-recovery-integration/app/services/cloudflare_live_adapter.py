
from app.services.cloudflare_dns_client import (
    build_dns_patch,
    expected_snapshot,
)

from app.services.cloudflare_live_transport import (
    CloudflareLiveTransport,
)


class CloudflareLiveAdapter:

    def __init__(self):
        self._transport = CloudflareLiveTransport()

    def close(self):
        self._transport.close()

    def read_snapshot(self):
        record = self._transport.read_record()

        content = record["content"].rstrip(".")

        return expected_snapshot(content)

    def prepare_failover(self, *, request):
        observed = self.read_snapshot()

        patch = build_dns_patch(
            request=request,
            observed_record=observed,
        )

        if patch.operation_id != request.operation_id:
            raise ValueError("DNS operation mismatch")

        if patch.dispatch_authorized:
            raise ValueError("Unexpected dispatch authority")

        if patch.retry_allowed:
            raise ValueError("Unexpected retry authority")

        if patch.next_stage_authorized:
            raise ValueError("Unexpected stage authority")

        if patch.lock_release_allowed:
            raise ValueError("Unexpected lock authority")

        return patch

    def observe_failover_record(self, *, request):
        """Read the actual DNS record through a separate client."""

        import os

        from app.models.cloudflare_dns import (
            CloudflareDNSRequest,
        )

        from app.services.cloudflare_dns_client import (
            CloudflareDNSReadClient,
        )

        if type(request) is not CloudflareDNSRequest:
            raise TypeError("Invalid DNS request")

        request = CloudflareDNSRequest.model_validate(
            request.model_dump()
        )

        client = CloudflareDNSReadClient(
            credential=os.environ[
                "ELDERBERRY_CLOUDFLARE_API_TOKEN"
            ]
        )

        observed = client.read_record()

        return {
            "operation_id": request.operation_id,
            "observed_record": observed,
            "desired_record_confirmed": (
                observed == request.desired_record
            ),
            "next_stage_authorized": False,
            "retry_allowed": False,
            "lock_release_allowed": False,
        }

    def verify_live_record(self, *, request):
        """Collect independent DNS configuration evidence."""

        from datetime import datetime, timezone, timedelta
        from uuid import uuid4

        from app.models.cloudflare_dns import (
            CloudflareDNSRequest,
            CloudflareDNSVerificationResult,
            CloudflareDNSVerificationStatus,
        )

        if type(request) is not CloudflareDNSRequest:
            raise TypeError("Invalid DNS request")

        request = CloudflareDNSRequest.model_validate(
            request.model_dump()
        )

        now = datetime.now(timezone.utc)

        if not (
            timedelta(0)
            <= now - request.requested_at
            <= timedelta(seconds=30)
        ):
            raise ValueError("Invalid DNS request age")

        verifier = "live:cloudflare-dns-readback"

        try:
            result = self.observe_failover_record(
                request=request,
            )

            observed = result["observed_record"]
            checked = datetime.now(timezone.utc)

            if not (
                timedelta(0)
                <= checked - request.requested_at
                <= timedelta(seconds=30)
            ):
                raise RuntimeError("DNS evidence expired")

            desired = request.desired_record

            identity_confirmed = all(
                getattr(observed, field)
                == getattr(desired, field)
                for field in (
                    "zone_id",
                    "record_id",
                    "name",
                    "record_type",
                )
            )

            matched = observed == desired

            verified = identity_confirmed and matched

            return CloudflareDNSVerificationResult(
                request=request,
                status=(
                    CloudflareDNSVerificationStatus.VERIFIED
                    if verified else
                    CloudflareDNSVerificationStatus.NOT_VERIFIED
                ),
                verifier=verifier,
                checked_at=checked,
                reason=(
                    "DNS_RECORD_CONFIRMED"
                    if verified else
                    "DNS_RECORD_MISMATCH"
                ),
                observed_record=observed,
                independent_query_confirmed=True,
                record_identity_confirmed=identity_confirmed,
                desired_record_confirmed=matched,
                evidence_reference=(
                    "live:cloudflare:" + uuid4().hex
                ),
            )

        except Exception:
            return CloudflareDNSVerificationResult(
                request=request,
                status=CloudflareDNSVerificationStatus.UNKNOWN,
                verifier=verifier,
                checked_at=datetime.now(timezone.utc),
                reason="DNS_READBACK_UNAVAILABLE",
            )

    def submit(self, request):
        raise PermissionError(
            "Durable journal dispatch authorization required"
        )
