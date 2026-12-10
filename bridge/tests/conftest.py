# SPDX-License-Identifier: Apache-2.0
#
# Copyright 2026 Intellibold. All rights reserved.
#
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

"""Synthetic Parquet and v2 manifest.json fixture builders for ico-bridge tests.

All identifiers are strictly synthetic placeholders (zero Customer or sandbox data).
"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence

import duckdb

SYNTH_SUBSCRIPTION_ID = "00000000-0000-0000-0000-000000000000"
SYNTH_METER_ID = "11111111-1111-1111-1111-111111111111"
SYNTH_RESERVATION_ID = "22222222-2222-2222-2222-222222222222"
SYNTH_BENEFIT_ID = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"

# Exact 63-column 03_azure_ingestion contract from scripts/azure_collect.sh lines 184-208.
EXPECTED_AZURE_63_COLUMNS: List[str] = [
    "SubscriptionId",
    "SubscriptionName",
    "Date",
    "ServiceName",
    "ResourceGroup",
    "MeterCategory",
    "Cost",
    "UsageQuantity",
    "BillingCurrency",
    "BillingAccountId",
    "BillingAccountName",
    "ResourceLocation",
    "ResourceId",
    "ResourceName",
    "ResourceType",
    "MeterId",
    "MeterName",
    "MeterSubcategory",
    "UnitOfMeasure",
    "EffectivePrice",
    "UnitPrice",
    "Tags",
    "ReservationId",
    "ReservationName",
    "Kind",
    "ChargeType",
    "PricingModel",
    "Frequency",
    "PayGPrice",
    "MarketPrice",
    "CostInUSD",
    "PaygCostInBillingCurrency",
    "PaygCostInUSD",
    "ExchangeRate",
    "ExchangeRatePricingToBilling",
    "BenefitId",
    "BenefitName",
    "Term",
    "PlanName",
    "Product",
    "ProductOrderName",
    "OfferId",
    "PartNumber",
    "BillingProfileId",
    "BillingProfileName",
    "InvoiceSectionId",
    "InvoiceSectionName",
    "InvoiceId",
    "CostCenter",
    "AccountName",
    "AccountOwnerId",
    "BillingPeriodStartDate",
    "BillingPeriodEndDate",
    "ServicePeriodStartDate",
    "ServicePeriodEndDate",
    "IsAzureCreditEligible",
    "PublisherType",
    "PublisherName",
    "ConsumedService",
    "ServiceFamily",
    "AdditionalInfo",
    "ServiceInfo1",
    "ServiceInfo2",
]


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def write_parquet_from_sql(path: Path, select_sql: str) -> int:
    """Materialize a synthetic Snappy Parquet file using real DuckDB and return its byte size."""
    path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()
    try:
        escaped = str(path).replace("'", "''")
        con.execute(
            f"COPY ({select_sql}) TO '{escaped}' (FORMAT PARQUET, COMPRESSION SNAPPY)"
        )
    finally:
        con.close()
    return path.stat().st_size


def make_azure_manifest(
    datasets: Sequence[Dict[str, Any]],
    *,
    status: str = "complete",
    contract_topology: str = "mca",
    is_channel_partner: bool = False,
    commercial_pricing_valid: bool = True,
    currency_codes: Sequence[str] = ("USD",),
    limitations: Sequence[Dict[str, Any]] = (),
    coverage_gaps: Sequence[Dict[str, Any]] = (),
    control_totals: Optional[Dict[str, Any]] = None,
    hyperscaler: str = "azure",
    schema_version: str = "2.0",
) -> Dict[str, Any]:
    """Build a canonical schema_version 2.0 manifest dictionary for tests."""
    return {
        "schema_version": schema_version,
        "status": status,
        "customer_id": "synthetic-customer",
        "hyperscaler": hyperscaler,
        "tool": {
            "name": "azure_collect.sh",
            "version": "2.0.0",
            "run_id": "run-synthetic-001",
            "mode": "storage",
            "dry_run": False,
            "started_at": "2026-01-01T00:00:00Z",
            "completed_at": "2026-01-01T00:05:00Z",
        },
        "scope": {
            "contract_topology": contract_topology,
            "is_channel_partner": is_channel_partner,
            "commercial_pricing_valid": commercial_pricing_valid,
            "currency_codes": list(currency_codes),
            "billing_account_id": "00000000-0000-0000-0000-000000000000",
        },
        "requested_window": {
            "start_month": "2025-03",
            "end_month": "2025-03",
            "months": 1,
            "include_current_month": False,
        },
        "actual_coverage": {
            "usage_start_month": "2025-03",
            "usage_end_month": "2025-03",
            "covered_months": ["2025-03"],
            "missing_months": [],
        },
        "datasets": list(datasets),
        "control_totals": control_totals,
        "limitations": list(limitations),
        "coverage_gaps": list(coverage_gaps),
        "reconciliation_hints": {
            "invoice_tie_dataset": "usage_actual",
            "invoice_tie_formula": "SUM(CostInBillingCurrency)",
            "anti_double_count_rules": [
                "Never sum usage_actual and usage_amortized together."
            ],
            "notes": [],
        },
        "handoff": {
            "destination_uri": "https://examplestorage.blob.core.windows.net/billing/run-synthetic-001",
            "artifacts": ["manifest.json", "handoff.txt"],
            "cleanup_not_performed": True,
        },
    }


def write_manifest(run_dir: Path, manifest: Dict[str, Any]) -> Path:
    run_dir.mkdir(parents=True, exist_ok=True)
    path = run_dir / "manifest.json"
    path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    return path
