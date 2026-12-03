"""Process-local trusted runtime configuration."""

from dataclasses import dataclass
from copy import deepcopy
from types import MappingProxyType

from app.models.recovery_execution_journal import STAGE_ORDER
from app.services.external_service_safety import (
    ExternalServiceSafetyConfig,
)


@dataclass(frozen=True)
class RecoveryRuntimeConfig:
    successor_targets: dict
    external_safety_config: ExternalServiceSafetyConfig

    def __post_init__(self):
        if type(self.successor_targets) is not dict:
            raise TypeError("Invalid successor configuration")

        expected = {
            stage.value for stage in STAGE_ORDER[1:]
        }

        if set(self.successor_targets) != expected:
            raise ValueError("Incomplete successor configuration")

        for fields in self.successor_targets.values():
            if type(fields) is not dict or not fields:
                raise ValueError("Invalid successor target")

        if type(self.external_safety_config) is not (
            ExternalServiceSafetyConfig
        ):
            raise TypeError("Invalid external safety configuration")

        fields = self.successor_targets[STAGE_ORDER[-1].value]

        expected_external = {
            "target": self.external_safety_config.target,
            "required_consecutive_successes":
                self.external_safety_config.required_consecutive_successes,
            "minimum_probe_interval_seconds":
                self.external_safety_config.minimum_probe_interval_seconds,
            "verification_window_seconds":
                self.external_safety_config.verification_window_seconds,
        }

        if fields != expected_external:
            raise ValueError("External safety configuration mismatch")

        object.__setattr__(
            self,
            "successor_targets",
            MappingProxyType({
                stage: MappingProxyType(deepcopy(fields))
                for stage, fields in self.successor_targets.items()
            }),
        )

    def target_for_stage(self, stage):
        if not any(stage is item for item in STAGE_ORDER[1:]):
            raise ValueError("Invalid successor stage")

        return deepcopy(
            dict(self.successor_targets[stage.value])
        )

    def cycle_kwargs(self):
        return {
            "successor_targets": {
                stage.value: self.target_for_stage(stage)
                for stage in STAGE_ORDER[1:]
            },
            "external_safety_config":
                self.external_safety_config,
        }


def runtime_cycle_kwargs(config):
    if config is None:
        return {}

    if type(config) is not RecoveryRuntimeConfig:
        raise TypeError("Invalid runtime configuration")

    return config.cycle_kwargs()


_PRIMARY_INSTANCE_UNSET = object()


def build_runtime_config(
    *,
    external_safety_config,
    primary_instance=_PRIMARY_INSTANCE_UNSET,
):
    """Build successor targets from independent trusted settings.

    An omitted primary instance is resolved from durable promotion
    evidence when the PostgreSQL successor request is constructed.
    Explicit primary identities remain subject to evidence matching.
    """
    if type(external_safety_config) is not (
        ExternalServiceSafetyConfig
    ):
        raise TypeError("Invalid external safety configuration")

    if primary_instance is not _PRIMARY_INSTANCE_UNSET and (
        type(primary_instance) is not str
        or not primary_instance
        or primary_instance != primary_instance.strip()
        or len(primary_instance) > 253
        or any(ord(char) < 33 for char in primary_instance)
    ):
        raise ValueError("Invalid primary instance")

    external = external_safety_config
    dns = external.dns_config
    write = dns.write_config
    promotion = write.promotion_config

    promotion_target = {
        "kubernetes_cluster_id":
            promotion.kubernetes_cluster_id,
        "namespace": promotion.namespace,
        "cluster_name": promotion.cluster_name,
        "cluster_uid": promotion.cluster_uid,
    }

    write_target = {
        **promotion_target,
        "database_target_id": write.database_target_id,
        "database_name": write.database_name,
        "probe_schema": write.probe_schema,
        "probe_table": write.probe_table,
    }

    if primary_instance is not _PRIMARY_INSTANCE_UNSET:
        write_target["primary_instance"] = primary_instance

    dns_target = {
        "zone_name": dns.zone_name,
        "previous_record": dns.previous_record,
        "desired_record": dns.desired_record,
    }

    external_target = {
        "target": external.target,
        "required_consecutive_successes":
            external.required_consecutive_successes,
        "minimum_probe_interval_seconds":
            external.minimum_probe_interval_seconds,
        "verification_window_seconds":
            external.verification_window_seconds,
    }

    return RecoveryRuntimeConfig(
        successor_targets={
            STAGE_ORDER[1].value: promotion_target,
            STAGE_ORDER[2].value: write_target,
            STAGE_ORDER[3].value: dns_target,
            STAGE_ORDER[4].value: external_target,
        },
        external_safety_config=external,
    )


def build_service_health_runtime_config(
    *,
    external_safety_config,
    primary_instance=_PRIMARY_INSTANCE_UNSET,
):
    """Select service-health verification explicitly.

    Preserve trusted infrastructure identities and provider settings.
    Do not grant execution authority.
    """
    from dataclasses import replace
    from app.models.external_service_verification import (
        ExternalServiceTarget,
        SERVICE_HEALTH_ONLY,
    )

    if type(external_safety_config) is not ExternalServiceSafetyConfig:
        raise TypeError("Invalid external safety configuration")

    original = external_safety_config.target

    if (
        original.hostname != "service.example.invalid"
        or original.health_path != "/api/coupons/status"
        or original.expected_recovery_site_id != "onprem"
        or original.expected_http_status != 200
        or original.cloudflare_proxied is not True
    ):
        raise PermissionError("Unexpected recovery service target")

    target_data = original.model_dump()
    target_data["expected_origin_id"] = SERVICE_HEALTH_ONLY

    target = ExternalServiceTarget.model_validate(target_data)

    config = replace(
        external_safety_config,
        target=target,
    )

    return build_runtime_config(
        external_safety_config=config,
        primary_instance=primary_instance,
    )
