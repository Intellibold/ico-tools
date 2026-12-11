# SPDX-License-Identifier: Apache-2.0
#
# Copyright 2026 Intellibold. All rights reserved.
#
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

"""Vendored canonical v2 schema_profile and manifest registries for ico-bridge.

Kept strictly self-contained inside bridge/ so the operator bridge never imports
from collector scripts or the zero-pip tests/ harness at runtime.
"""

from __future__ import annotations

from typing import Dict, FrozenSet, Tuple

MANIFEST_SCHEMA_VERSION: str = "2.0"

VALID_HYPERSCALERS: FrozenSet[str] = frozenset({"azure", "gcp", "aws"})
VALID_MANIFEST_STATUSES: FrozenSet[str] = frozenset({"complete", "partial", "blocked", "dry_run"})
VALID_MODES: FrozenSet[str] = frozenset({"storage", "direct"})
VALID_DATASET_KINDS: FrozenSet[str] = frozenset({"usage", "commitments", "pricing", "invoicing"})
VALID_BILLING_BASES: FrozenSet[str] = frozenset(
    {"actual", "amortized", "invoice", "catalog", "directional"}
)
VALID_FORMATS: FrozenSet[str] = frozenset({"parquet", "csv", "jsonl"})
VALID_COMPRESSIONS: FrozenSet[str] = frozenset({"snappy", "gzip", "none"})
VALID_DATASET_STATUSES: FrozenSet[str] = frozenset(
    {"complete", "partial", "empty", "no_data", "skipped", "failed"}
)
VALID_CHECKSUM_ALGORITHMS: FrozenSet[str] = frozenset(
    {"content_md5", "crc32c", "sha256_full_object", "sha256_composite", "etag", "sha256"}
)

SCHEMA_PROFILES_BY_HYPERSCALER: Dict[str, Tuple[str, ...]] = {
    "azure": (
        "azure.export.actual_cost.2021_10_01",
        "azure.export.amortized_cost.2021_10_01",
        "azure.direct.actual_cost.v2",
        "azure.direct.amortized_cost.v2",
        "azure.export.reservation_transactions.2023_05_01",
        "azure.export.price_sheet.2023_05_01",
        "azure.commitment.inventory.v2",
        "azure.commitment.utilization.v2",
    ),
    "gcp": (
        "gcp.billing.detailed.v2",
        "gcp.billing.standard.v2",
        "gcp.cud.analysis.v2",
        "gcp.cud.subscriptions.v2",
        "gcp.pricing.export.v2",
        "gcp.compute.commitments.v2",
    ),
    "aws": (
        "aws.cur2.v1",
        "aws.cur_legacy.v1",
        "aws.commitment.inventory.v2",
        "aws.invoicing.summaries.v2",
        "aws.ce.monthly_fallback.v2",
        "aws.ce.commitments_13m.v2",
    ),
}

SCHEMA_PROFILES: FrozenSet[str] = frozenset(
    profile
    for profiles in SCHEMA_PROFILES_BY_HYPERSCALER.values()
    for profile in profiles
)
