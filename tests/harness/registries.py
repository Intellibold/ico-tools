# SPDX-License-Identifier: Apache-2.0
#
# Copyright 2026 Intellibold. All rights reserved.
#
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

"""Canonical v2 registries for schema_profile IDs, limitation codes, and doc anchors.

Single source of truth imported by foundation validators and per-Hyperscaler collector tests.
"""

from dataclasses import dataclass
from typing import Dict, FrozenSet, Tuple


@dataclass(frozen=True)
class LimitationSpec:
    """Canonical definition of a manifest.json limitations[] entry."""

    code: str
    hyperscaler: str
    severity: str
    doc_anchor: str


VALID_HYPERSCALERS: FrozenSet[str] = frozenset({"azure", "gcp", "aws"})
VALID_MANIFEST_STATUSES: FrozenSet[str] = frozenset({"complete", "partial", "blocked", "dry_run"})
VALID_MODES: FrozenSet[str] = frozenset({"storage", "direct"})
VALID_DATASET_KINDS: FrozenSet[str] = frozenset({"usage", "commitments", "pricing", "invoicing"})
VALID_BILLING_BASES: FrozenSet[str] = frozenset({"actual", "amortized", "invoice", "catalog", "directional"})
VALID_FORMATS: FrozenSet[str] = frozenset({"parquet", "csv", "jsonl"})
VALID_COMPRESSIONS: FrozenSet[str] = frozenset({"snappy", "gzip", "none"})
VALID_DATASET_STATUSES: FrozenSet[str] = frozenset(
    {"complete", "partial", "empty", "no_data", "skipped", "failed"}
)
VALID_CHECKSUM_ALGORITHMS: FrozenSet[str] = frozenset(
    {"content_md5", "crc32c", "sha256_full_object", "sha256_composite", "etag", "sha256"}
)
VALID_SEVERITIES: FrozenSet[str] = frozenset({"info", "warning", "critical"})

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

CROSS_HYPERSCALER_ANCHORS: Tuple[str, ...] = (
    "cloud-shell-limits",
    "direct-mode-ceilings",
    "channel-partner-pricing-validity",
    "pdf-invoice-boundary",
)

_LIMITATION_SPECS: Tuple[LimitationSpec, ...] = (
    # Microsoft Azure (9 codes, 9 anchors)
    LimitationSpec("AZURE_CSP_COST_VISIBILITY_RETAIL_ONLY", "azure", "critical", "azure-csp-cost-visibility-retail-only"),
    LimitationSpec("AZURE_READ_ONLY_13M_AND_2GB_LIMIT", "azure", "warning", "azure-read-only-13m-2gb-limit"),
    LimitationSpec("AZURE_COMMITMENT_API_13M_CLIFF", "azure", "info", "azure-commitment-api-13m-cliff"),
    LimitationSpec("AZURE_MCA_PRICESHEET_13M_LIMIT", "azure", "info", "azure-mca-pricesheet-13m-limit"),
    LimitationSpec("AZURE_EA_RI_PRICESHEET_CURRENT_ONLY", "azure", "info", "azure-ea-ri-pricesheet-current-only"),
    LimitationSpec("AZURE_PRICESHEET_SNAPSHOT_CADENCE", "azure", "info", "azure-pricesheet-snapshot-cadence"),
    LimitationSpec("AZURE_MISSING_TENANT_COMMITMENT_RBAC", "azure", "warning", "azure-missing-tenant-commitment-rbac"),
    LimitationSpec("AZURE_RP_NOT_REGISTERED", "azure", "warning", "azure-rp-not-registered"),
    LimitationSpec("AZURE_PRE_INCEPTION_EMPTY_MONTHS", "azure", "info", "azure-pre-inception-empty-months"),
    # Google Cloud Platform (10 codes, 9 anchors)
    LimitationSpec("GCP_BQ_MULTI_REGION_BACKFILL_LIMIT", "gcp", "warning", "gcp-bq-backfill-limits"),
    LimitationSpec("GCP_BQ_SINGLE_REGION_ZERO_BACKFILL", "gcp", "warning", "gcp-bq-backfill-limits"),
    LimitationSpec("GCP_INCOMPLETE_MONTH_COVERAGE", "gcp", "warning", "gcp-incomplete-month-backfill"),
    LimitationSpec("GCP_CHANNEL_PARTNER_RESELLER", "gcp", "critical", "gcp-channel-partner-reseller"),
    LimitationSpec("GCP_PRICING_EXPORT_NOT_AVAILABLE", "gcp", "warning", "gcp-pricing-zero-backfill"),
    LimitationSpec("GCP_CUD_SUBSCRIPTIONS_TTL", "gcp", "info", "gcp-cud-subscriptions-ttl"),
    LimitationSpec("GCP_COST_AT_LIST_HISTORICAL_FLOOR", "gcp", "info", "gcp-cost-at-list-floor"),
    LimitationSpec("GCP_GCS_SOFT_DELETE_ENABLED", "gcp", "warning", "gcp-gcs-soft-delete"),
    LimitationSpec("GCP_NO_PDF_INVOICE_API", "gcp", "info", "gcp-pdf-invoices"),
    LimitationSpec("GCP_FOCUS_TTL_LIMIT", "gcp", "info", "gcp-focus-ttl-limit"),
    # Amazon Web Services (14 codes, 12 anchors)
    LimitationSpec("AWS_CHANNEL_PARTNER_PRO_FORMA", "aws", "critical", "aws-channel-partner"),
    LimitationSpec("AWS_ORG_MEMBER_ACCOUNT", "aws", "warning", "aws-org-member"),
    LimitationSpec("AWS_BILLING_TRANSFER_VIEW", "aws", "info", "aws-billing-transfer"),
    LimitationSpec("AWS_NO_CUR_EXPORT", "aws", "warning", "aws-cur-backfill"),
    LimitationSpec("AWS_CUR_INITIAL_DELIVERY_PENDING", "aws", "warning", "aws-cur-backfill"),
    LimitationSpec("AWS_CUR_MISSING_MONTHS", "aws", "warning", "aws-cur-backfill"),
    LimitationSpec("AWS_CUR_NO_RESOURCES", "aws", "warning", "aws-cur-include-resources"),
    LimitationSpec("AWS_CUR_MANUAL_DISCOUNT_COMPAT", "aws", "warning", "aws-cur-manual-discount-compat"),
    LimitationSpec("AWS_NO_PRIVATE_RATE_CARD_API", "aws", "info", "aws-no-private-rate-card"),
    LimitationSpec("AWS_RI_DESCRIBE_ACCOUNT_SCOPED", "aws", "info", "aws-ri-account-scoped"),
    LimitationSpec("AWS_INVOICING_API_ACCESS_DENIED", "aws", "info", "aws-invoicing-api"),
    LimitationSpec("AWS_CE_DIRECTIONAL_ONLY", "aws", "warning", "aws-ce-fallback"),
    LimitationSpec("AWS_CE_MULTIYEAR_NOT_ENABLED", "aws", "warning", "aws-ce-multiyear"),
    LimitationSpec("AWS_CE_COMMITMENTS_13M_CAP", "aws", "warning", "aws-ce-commitments-13m"),
)

LIMITATION_REGISTRY: Dict[str, LimitationSpec] = {
    spec.code: spec for spec in _LIMITATION_SPECS
}

PROVIDER_DOC_ANCHORS: FrozenSet[str] = frozenset(
    spec.doc_anchor for spec in _LIMITATION_SPECS
)

ALL_DOC_ANCHORS: FrozenSet[str] = frozenset(CROSS_HYPERSCALER_ANCHORS) | PROVIDER_DOC_ANCHORS
