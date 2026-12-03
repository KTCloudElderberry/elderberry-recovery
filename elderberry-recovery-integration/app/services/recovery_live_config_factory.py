"""Assemble explicitly supplied live recovery configuration."""

from app.services.cnpg_promotion_safety import (
    CNPGPromotionSafetyConfig,
)
from app.services.postgres_write_safety import (
    PostgresWriteSafetyConfig,
)
from app.services.cloudflare_dns_safety import (
    CloudflareDNSSafetyConfig,
)
from app.services.external_service_safety import (
    ExternalServiceSafetyConfig,
)
from app.services.recovery_runtime_config import (
    build_runtime_config,
    build_service_health_runtime_config,
)


def build_live_runtime_config(
    *,
    promotion,
    write,
    dns,
    external,
):
    sections = (promotion, write, dns, external)

    if any(type(section) is not dict for section in sections):
        raise TypeError("Explicit configuration required")

    for section in sections:
        if not section:
            raise ValueError("Empty configuration section")

        for value in section.values():
            if value is None:
                raise ValueError("Missing configuration value")

            if isinstance(value, str) and not value.strip():
                raise ValueError("Empty configuration value")

    promotion_config = CNPGPromotionSafetyConfig(
        **promotion,
    )

    write_config = PostgresWriteSafetyConfig(
        promotion_config=promotion_config,
        **write,
    )

    dns_config = CloudflareDNSSafetyConfig(
        write_config=write_config,
        **dns,
    )

    external_config = ExternalServiceSafetyConfig(
        dns_config=dns_config,
        **external,
    )

    if external_config.target.service_health_only:
        return build_service_health_runtime_config(
            external_safety_config=external_config,
        )

    return build_runtime_config(
        external_safety_config=external_config,
    )
