"""Explicit environment configuration for live recovery."""

import os

from app.services.recovery_live_config_factory import (
    build_live_runtime_config,
)


PREFIX = "ELDERBERRY_RUNTIME_"

FIELDS = {
    "promotion": (
        "primary_target_id",
        "kubernetes_cluster_id",
        "namespace",
        "cluster_name",
        "cluster_uid",
        "fencing_executor",
        "fencing_verifier",
    ),
    "write": (
        "promotion_executor",
        "promotion_verifier",
        "database_target_id",
        "database_name",
        "probe_schema",
        "probe_table",
        "observation_provider",
    ),
    "dns": (
        "write_executor",
        "write_verifier",
        "zone_name",
        "observation_provider",
    ),
    "external": (
        "dns_executor",
        "dns_verifier",
        "observation_provider",
        "probe_provider",
        "service_verifier",
        "required_consecutive_successes",
        "minimum_probe_interval_seconds",
        "verification_window_seconds",
    ),
}

INTEGER_FIELDS = frozenset((
    "required_consecutive_successes",
    "minimum_probe_interval_seconds",
    "verification_window_seconds",
))


def environment_key(section, field):
    return PREFIX + section.upper() + "_" + field.upper()


def load_runtime_sections(*, environ=None):
    if environ is None:
        environ = os.environ

    sections = {}
    missing = []

    for section, fields in FIELDS.items():
        values = {}

        for field in fields:
            key = environment_key(section, field)
            value = environ.get(key)

            if type(value) is not str or not value.strip():
                missing.append(key)
                continue

            if value != value.strip():
                raise ValueError(
                    f"Invalid configuration: {key}"
                )

            if field in INTEGER_FIELDS:
                if (
                    not value.isascii()
                    or not value.isdecimal()
                    or len(value) > 10
                    or int(value) <= 0
                ):
                    raise ValueError(
                        f"Invalid integer configuration: {key}"
                    )

                value = int(value)

            values[field] = value

        sections[section] = values

    if missing:
        raise ValueError(
            "Missing runtime configuration: "
            + ", ".join(missing)
        )

    return sections


def load_live_runtime_config(
    *,
    previous_record,
    desired_record,
    external_target,
    environ=None,
):
    sections = load_runtime_sections(
        environ=environ,
    )

    sections["dns"]["previous_record"] = previous_record
    sections["dns"]["desired_record"] = desired_record
    sections["external"]["target"] = external_target

    return build_live_runtime_config(**sections)
