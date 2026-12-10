# SPDX-License-Identifier: Apache-2.0
#
# Copyright 2026 Intellibold. All rights reserved.
#
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

"""Cross-Hyperscaler Reconciliation Sign-Off Pack summary contract tests (Azure, GCP, AWS)."""

from __future__ import annotations

from decimal import Decimal
import json
from pathlib import Path

import pytest

from ico_bridge import BridgeOptions, load_mapping_spec, run_bridge
from ico_bridge.handlers import registered_hyperscalers
from conftest import (
    SYNTH_SUBSCRIPTION_ID,
    make_azure_manifest,
    write_manifest,
    write_parquet_from_sql,
)
from test_aws_reconciliation import _cur2_dataset_entry, make_aws_manifest
from test_gcp_v1_compat import _gcp_dataset_entry, make_gcp_manifest


@pytest.mark.parametrize("hyperscaler", ["azure", "gcp", "aws"])
def test_sign_off_pack_surfaces_deltas_limitations_coverage_gaps_and_channel_partner_verbatim(
    tmp_path: Path,
    hyperscaler: str,
) -> None:
    """Reconciliation Sign-Off Pack summary surfaces tie-out deltas, limitations[], coverage_gaps[],
    and Channel Partner banners verbatim across Azure, GCP, and AWS."""
    run_dir = tmp_path / f"run_{hyperscaler}"
    out_dir = tmp_path / f"out_{hyperscaler}"

    coverage_gap = {
        "dataset": "usage_primary",
        "missing_months": ["2024-01", "2024-02"],
        "reason_code": f"{hyperscaler.upper()}_HISTORICAL_GAP",
        "backfillable": True,
        "remediation": "Submit Hyperscaler backfill request per LIMITATIONS.md.",
    }

    if hyperscaler == "azure":
        rel = "datasets/usage_actual/2025-03/part-000.parquet"
        size = write_parquet_from_sql(
            run_dir / rel,
            f"SELECT '{SYNTH_SUBSCRIPTION_ID}' AS SubscriptionId, "
            "TIMESTAMP '2025-03-10 00:00:00' AS date, "
            "CAST(42.500000 AS DECIMAL(18,6)) AS costInBillingCurrency",
        )
        cp_lim = {
            "code": "AZURE_CSP_COST_VISIBILITY_RETAIL_ONLY",
            "severity": "critical",
            "dataset": "usage_actual",
            "message": "Azure CSP subscription exposes retail pricing only.",
            "doc_anchor": "azure-csp-cost-visibility-retail-only",
        }
        ds = {
            "name": "usage_actual",
            "kind": "usage",
            "billing_basis": "actual",
            "invoice_reconcilable": True,
            "schema_profile": "azure.export.actual_cost.2021_10_01",
            "format": "parquet",
            "compression": "snappy",
            "status": "partial",
            "window_covered": {"start_month": "2025-03", "end_month": "2025-03"},
            "row_count": 1,
            "total_bytes": size,
            "file_count": 1,
            "files": [
                {
                    "path": rel,
                    "period": "2025-03",
                    "bytes": size,
                    "row_count": 1,
                    "checksum": {"algorithm": "content_md5", "value": "synthetic=="},
                }
            ],
        }
        manifest = make_azure_manifest(
            [ds],
            status="partial",
            contract_topology="csp",
            is_channel_partner=True,
            commercial_pricing_valid=False,
            limitations=[cp_lim],
            coverage_gaps=[coverage_gap],
        )
    elif hyperscaler == "gcp":
        rel = "datasets/usage_billing/2025-03/part-000.parquet"
        size = write_parquet_from_sql(
            run_dir / rel,
            """
            SELECT
                '202503' AS invoice_month,
                '000000-000000-000000' AS billing_account_id,
                'SKU-1' AS sku_id,
                'SVC-1' AS service_id,
                'Compute' AS service_description,
                'VM' AS sku_description,
                'example-proj' AS project_id,
                'Example' AS project_name,
                '123456789012' AS project_number,
                '' AS project_hierarchy,
                TIMESTAMP '2025-03-10 00:00:00' AS usage_start_time,
                TIMESTAMP '2025-03-10 01:00:00' AS usage_end_time,
                'BRL' AS currency,
                5.0::DOUBLE AS currency_conversion_rate,
                'regular' AS cost_type,
                1.0::DOUBLE AS usage_amount,
                'hours' AS usage_unit,
                CAST('100.000000000' AS DECIMAL(38,9)) AS cost_exact,
                CAST('0.000000000' AS DECIMAL(38,9)) AS total_credits_exact,
                CAST('100.000000000' AS DECIMAL(38,9)) AS net_cost_exact,
                CAST('100.000000000' AS DECIMAL(38,9)) AS cost_at_list_exact
            """,
        )
        cp_lim = {
            "code": "GCP_CHANNEL_PARTNER_RESELLER",
            "severity": "critical",
            "dataset": "usage_billing",
            "message": "GCP Reseller subaccount detected; commercial pricing unverified.",
            "doc_anchor": "gcp-channel-partner-reseller",
        }
        manifest = make_gcp_manifest(
            [_gcp_dataset_entry(rel, size, row_count=1)],
            status="partial",
            is_channel_partner=True,
            commercial_pricing_valid=False,
            limitations=[cp_lim],
            coverage_gaps=[coverage_gap],
        )
    else:
        rel = "datasets/cur2_usage/BILLING_PERIOD=2025-03/part-000.parquet"
        size = write_parquet_from_sql(
            run_dir / rel,
            """
            SELECT
                '2025-03' AS billing_period,
                'INV-BRL-001' AS bill_invoice_id,
                'Usage' AS line_item_line_item_type,
                'BRL' AS line_item_currency_code,
                500.00::DOUBLE AS line_item_unblended_cost
            """,
        )
        cp_lim = {
            "code": "AWS_CHANNEL_PARTNER_PRO_FORMA",
            "severity": "critical",
            "dataset": "cur2_usage",
            "message": "AWS Billing Conductor pro-forma CUR detected.",
            "doc_anchor": "aws-channel-partner",
        }
        manifest = make_aws_manifest(
            [_cur2_dataset_entry(rel, size, row_count=1)],
            status="partial",
            contract_topology="channel_partner_pro_forma",
            is_channel_partner=True,
            commercial_pricing_valid=False,
            currency_codes=("BRL",),
            control_totals={
                "2025-03": [
                    {
                        "invoice_id": "INV-BRL-001",
                        "base_currency": "BRL",
                        "total_amount": "500.08",  # R$ 0.08 delta <= R$ 0.10 BRL tolerance
                    }
                ]
            },
            limitations=[cp_lim],
            coverage_gaps=[coverage_gap],
        )

    m_path = write_manifest(run_dir, manifest)
    result = run_bridge(m_path, out_dir, BridgeOptions(allow_channel_partner=True))

    assert result.summary_path is not None and result.summary_path.is_file()
    summary = json.loads(result.summary_path.read_text(encoding="utf-8"))

    # Verbatim top-level fields + structured sign_off_pack block.
    assert summary["hyperscaler"] == hyperscaler
    assert summary["limitations"] == [cp_lim]
    assert summary["coverage_gaps"] == [coverage_gap]
    assert summary["channel_partner_banner"] is not None
    assert "CHANNEL PARTNER" in summary["channel_partner_banner"]

    pack = summary["sign_off_pack"]
    assert pack["overall_status"] == "warn"
    assert pack["channel_partner_warning"] == summary["channel_partner_banner"]
    assert pack["limitations"] == [cp_lim]
    assert pack["coverage_gaps"] == [coverage_gap]
    assert len(pack["tie_out_deltas"]) == len(summary["tie_out_checks"])
    assert len(pack["tie_out_deltas"]) >= 1

    if hyperscaler == "aws":
        inv_delta = next(
            d for d in pack["tie_out_deltas"] if d["name"] == "aws_invoice_summaries_tie_out"
        )
        assert inv_delta["status"] == "pass"
        assert Decimal(inv_delta["details"]["invoices"][0]["delta"]) == Decimal("-0.080000000")


def test_mapping_spec_and_registered_handlers_cover_all_three_hyperscalers() -> None:
    spec = load_mapping_spec()
    assert set(spec["hyperscalers"].keys()) == {"azure", "gcp", "aws"}
    assert set(registered_hyperscalers()) >= {"azure", "gcp", "aws"}
