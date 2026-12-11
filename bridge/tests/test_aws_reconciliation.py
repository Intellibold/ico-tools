# SPDX-License-Identifier: Apache-2.0
#
# Copyright 2026 Intellibold. All rights reserved.
#
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

"""Contract tests for the AWS operator bridge handler (CUR 2.0, Legacy CUR, Invoice Summaries, CE fallback)."""

from __future__ import annotations

from decimal import Decimal
import gzip
import json
from pathlib import Path
from typing import Any, Dict, Optional, Sequence

import pytest

from ico_bridge import ManifestValidationError, ReconciliationError, run_bridge
from conftest import make_azure_manifest, sha256_file, write_manifest, write_parquet_from_sql


def make_aws_manifest(
    datasets: Sequence[Dict[str, Any]],
    *,
    status: str = "complete",
    contract_topology: str = "org_management",
    is_channel_partner: bool = False,
    commercial_pricing_valid: bool = True,
    currency_codes: Sequence[str] = ("USD",),
    control_totals: Optional[Dict[str, Any]] = None,
    limitations: Sequence[Dict[str, Any]] = (),
    coverage_gaps: Sequence[Dict[str, Any]] = (),
) -> Dict[str, Any]:
    manifest = make_azure_manifest(
        datasets,
        status=status,
        contract_topology=contract_topology,
        is_channel_partner=is_channel_partner,
        commercial_pricing_valid=commercial_pricing_valid,
        currency_codes=currency_codes,
        limitations=limitations,
        coverage_gaps=coverage_gaps,
        control_totals=control_totals,
        hyperscaler="aws",
    )
    manifest["tool"]["name"] = "aws_collect.sh"
    manifest["scope"]["billing_account_id"] = "123456789012"
    manifest["handoff"]["destination_uri"] = "s3://example-bucket/run-synthetic-001"
    return manifest


def _cur2_dataset_entry(
    rel_path: str,
    size: int,
    *,
    name: str = "cur2_usage",
    schema_profile: str = "aws.cur2.v1",
    period: str = "2025-03",
    row_count: int = 1,
) -> Dict[str, Any]:
    return {
        "name": name,
        "kind": "usage",
        "billing_basis": "actual",
        "invoice_reconcilable": True,
        "schema_profile": schema_profile,
        "format": "parquet",
        "compression": "snappy",
        "status": "complete",
        "window_covered": {"start_month": period, "end_month": period},
        "row_count": row_count,
        "total_bytes": size,
        "file_count": 1,
        "files": [
            {
                "path": rel_path,
                "period": period,
                "bytes": size,
                "row_count": row_count,
                "checksum": {"algorithm": "sha256_full_object", "value": "synthetic-sha256"},
            }
        ],
    }


def _write_invoice_summaries_jsonl_gz(path: Path, records: Sequence[Dict[str, Any]]) -> Dict[str, Any]:
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = "".join(json.dumps(r) + "\n" for r in records).encode("utf-8")
    compressed = gzip.compress(payload)
    path.write_bytes(compressed)
    size = path.stat().st_size
    return {
        "name": "invoice_summaries",
        "kind": "invoicing",
        "billing_basis": "invoice",
        "invoice_reconcilable": True,
        "schema_profile": "aws.invoicing.summaries.v2",
        "format": "jsonl",
        "compression": "gzip",
        "status": "complete",
        "window_covered": {"start_month": "2025-03", "end_month": "2025-03"},
        "row_count": len(records),
        "total_bytes": size,
        "file_count": 1,
        "files": [
            {
                "path": "datasets/invoice_summaries/invoice_summaries.jsonl.gz",
                "period": "2025-03",
                "bytes": size,
                "row_count": len(records),
                "checksum": {"algorithm": "sha256", "value": sha256_file(path)},
            }
        ],
    }


def test_aws_cur2_string_decimal_and_timestamp_casts_without_legacy_csv(tmp_path: Path) -> None:
    """AWS bridge validates CUR 2.0 Parquet without materializing a legacy CSV, explicitly casting
    all 5 String-typed rate columns, RI unit/count fields, savings_plan_amortized_upfront_commitment_for_billing_period
    to DECIMAL(38,9), and all 4 String-typed RI/SP dates to TIMESTAMP."""
    run_dir = tmp_path / "run_aws_casts"
    out_dir = tmp_path / "out_aws_casts"
    rel = "datasets/cur2_usage/BILLING_PERIOD=2025-03/part-000.parquet"

    size = write_parquet_from_sql(
        run_dir / rel,
        """
        SELECT
            '2025-03' AS billing_period,
            'INV-SYNTH-0001' AS bill_invoice_id,
            'Usage' AS line_item_line_item_type,
            'USD' AS line_item_currency_code,
            100.0::DOUBLE AS line_item_unblended_cost,
            90.0::DOUBLE AS line_item_net_unblended_cost,
            '0.045000000' AS line_item_blended_rate,
            '0.050000000' AS line_item_unblended_rate,
            '0.045000000' AS line_item_net_unblended_rate,
            '0.060000000' AS pricing_public_on_demand_rate,
            '0.038000000' AS savings_plan_savings_plan_rate,
            '2' AS reservation_number_of_reservations,
            '1440' AS reservation_total_reserved_units,
            '5760' AS reservation_total_reserved_normalized_units,
            '720' AS reservation_units_per_reservation,
            '2880' AS reservation_normalized_units_per_reservation,
            '12.345678901' AS savings_plan_amortized_upfront_commitment_for_billing_period,
            '2025-01-01T00:00:00Z' AS reservation_start_time,
            '2026-01-01T00:00:00Z' AS reservation_end_time,
            '2025-02-01T00:00:00Z' AS savings_plan_start_time,
            '2026-02-01T00:00:00Z' AS savings_plan_end_time
        """,
    )
    m_path = write_manifest(run_dir, make_aws_manifest([_cur2_dataset_entry(rel, size, row_count=1)]))

    result = run_bridge(m_path, out_dir)
    assert result.hyperscaler == "aws"
    # AWS CUR 2.0 must NOT materialize a legacy CSV.
    assert result.outputs == ()
    assert list(out_dir.glob("*.csv")) == []
    assert result.dataset_actions["cur2_usage"] == "validated_cur_parquet"

    dec_check = next(c for c in result.tie_out_checks if c.name == "aws_cur2_string_decimal_casts")
    assert dec_check.status == "pass"
    casted_cols = dec_check.details["validated_columns"]
    for col in (
        "line_item_blended_rate",
        "line_item_unblended_rate",
        "line_item_net_unblended_rate",
        "pricing_public_on_demand_rate",
        "savings_plan_savings_plan_rate",
        "reservation_number_of_reservations",
        "reservation_total_reserved_units",
        "reservation_total_reserved_normalized_units",
        "reservation_units_per_reservation",
        "reservation_normalized_units_per_reservation",
        "savings_plan_amortized_upfront_commitment_for_billing_period",
    ):
        assert col in casted_cols
    assert Decimal(casted_cols["savings_plan_amortized_upfront_commitment_for_billing_period"]["sum"]) == Decimal(
        "12.345678901"
    )

    ts_check = next(c for c in result.tie_out_checks if c.name == "aws_cur2_string_timestamp_casts")
    assert ts_check.status == "pass"
    for col in (
        "reservation_start_time",
        "reservation_end_time",
        "savings_plan_start_time",
        "savings_plan_end_time",
    ):
        assert col in ts_check.details["validated_columns"]
        assert ts_check.details["validated_columns"][col]["non_null_count"] == 1

    # Invalid String decimal value fails loudly with ReconciliationError.
    bad_dec_dir = tmp_path / "run_aws_bad_dec"
    bad_dec_size = write_parquet_from_sql(
        bad_dec_dir / rel,
        """
        SELECT
            '2025-03' AS billing_period,
            'INV-SYNTH-0001' AS bill_invoice_id,
            'Usage' AS line_item_line_item_type,
            'USD' AS line_item_currency_code,
            10.0::DOUBLE AS line_item_unblended_cost,
            'not-a-decimal' AS line_item_unblended_rate
        """,
    )
    m_bad_dec = write_manifest(bad_dec_dir, make_aws_manifest([_cur2_dataset_entry(rel, bad_dec_size)]))
    with pytest.raises(ReconciliationError) as exc_info:
        run_bridge(m_bad_dec, tmp_path / "out_bad_dec")
    assert "line_item_unblended_rate" in str(exc_info.value)

    # Invalid String timestamp value fails loudly with ReconciliationError.
    bad_ts_dir = tmp_path / "run_aws_bad_ts"
    bad_ts_size = write_parquet_from_sql(
        bad_ts_dir / rel,
        """
        SELECT
            '2025-03' AS billing_period,
            'INV-SYNTH-0001' AS bill_invoice_id,
            'Usage' AS line_item_line_item_type,
            'USD' AS line_item_currency_code,
            10.0::DOUBLE AS line_item_unblended_cost,
            'not-a-timestamp' AS savings_plan_start_time
        """,
    )
    m_bad_ts = write_manifest(bad_ts_dir, make_aws_manifest([_cur2_dataset_entry(rel, bad_ts_size)]))
    with pytest.raises(ReconciliationError) as exc_info:
        run_bridge(m_bad_ts, tmp_path / "out_bad_ts")
    assert "savings_plan_start_time" in str(exc_info.value)


def test_aws_anti_double_counting_and_invoice_summaries_tie_out(tmp_path: Path) -> None:
    """AWS bridge enforces unblended vs net_unblended and RIFee/SP commitment anti-double-counting
    rules, and ties out (billing_period, bill_invoice_id) against invoice_summaries within tolerance."""
    run_dir = tmp_path / "run_aws_tie"
    out_dir = tmp_path / "out_aws_tie"
    rel = "datasets/cur2_usage/BILLING_PERIOD=2025-03/part-000.parquet"

    # Cash invoice total (SUM of line_item_unblended_cost across ALL line item types):
    #   Usage (100.00) + EdpDiscount (-10.00) + RIFee (30.00) + DiscountedUsage (0.00)
    #   + SavingsPlanRecurringFee (20.00) + SavingsPlanCoveredUsage (25.00) + SavingsPlanNegation (-25.00)
    #   + Tax (14.00) = 154.00
    # Net unblended (excluding standalone EdpDiscount row):
    #   90.00 + 30.00 + 0.00 + 20.00 + 25.00 - 25.00 + 14.00 = 154.00
    # Amortized covered usage (never summed with RIFee/SavingsPlanRecurringFee cash):
    #   reservation_effective_cost (28.00) + savings_plan_savings_plan_effective_cost (20.00)
    #   + reservation_unused_recurring_fee (2.00) = 50.00
    size = write_parquet_from_sql(
        run_dir / rel,
        """
        SELECT * FROM (
            VALUES
            ('2025-03', 'INV-2025-03-01', 'Usage', 'USD', 100.00::DOUBLE, 90.00::DOUBLE, 0.0::DOUBLE, 0.0::DOUBLE, 0.0::DOUBLE),
            ('2025-03', 'INV-2025-03-01', 'EdpDiscount', 'USD', -10.00::DOUBLE, 0.00::DOUBLE, 0.0::DOUBLE, 0.0::DOUBLE, 0.0::DOUBLE),
            ('2025-03', 'INV-2025-03-01', 'RIFee', 'USD', 30.00::DOUBLE, 30.00::DOUBLE, 0.0::DOUBLE, 0.0::DOUBLE, 2.00::DOUBLE),
            ('2025-03', 'INV-2025-03-01', 'DiscountedUsage', 'USD', 0.00::DOUBLE, 0.00::DOUBLE, 28.00::DOUBLE, 0.0::DOUBLE, 0.0::DOUBLE),
            ('2025-03', 'INV-2025-03-01', 'SavingsPlanRecurringFee', 'USD', 20.00::DOUBLE, 20.00::DOUBLE, 0.0::DOUBLE, 0.0::DOUBLE, 0.0::DOUBLE),
            ('2025-03', 'INV-2025-03-01', 'SavingsPlanCoveredUsage', 'USD', 25.00::DOUBLE, 25.00::DOUBLE, 0.0::DOUBLE, 20.00::DOUBLE, 0.0::DOUBLE),
            ('2025-03', 'INV-2025-03-01', 'SavingsPlanNegation', 'USD', -25.00::DOUBLE, -25.00::DOUBLE, 0.0::DOUBLE, 0.0::DOUBLE, 0.0::DOUBLE),
            ('2025-03', 'INV-2025-03-01', 'Tax', 'USD', 14.00::DOUBLE, 14.00::DOUBLE, 0.0::DOUBLE, 0.0::DOUBLE, 0.0::DOUBLE)
        ) AS t(
            billing_period, bill_invoice_id, line_item_line_item_type, line_item_currency_code,
            line_item_unblended_cost, line_item_net_unblended_cost,
            reservation_effective_cost, savings_plan_savings_plan_effective_cost,
            reservation_unused_recurring_fee
        )
        """,
    )

    # Invoice total 154.02 USD -> $0.02 delta (within <= $0.05 tolerance -> PASS)
    inv_ds = _write_invoice_summaries_jsonl_gz(
        run_dir / "datasets/invoice_summaries/invoice_summaries.jsonl.gz",
        [
            {
                "requested_month": "2025-03",
                "summary": {
                    "InvoiceId": "INV-2025-03-01",
                    "BaseCurrencyAmount": {"CurrencyCode": "USD", "TotalAmount": "154.02"},
                },
            }
        ],
    )
    m_path = write_manifest(
        run_dir,
        make_aws_manifest([_cur2_dataset_entry(rel, size, row_count=8), inv_ds]),
    )

    result = run_bridge(m_path, out_dir)
    unblended_check = next(
        c for c in result.tie_out_checks if c.name == "aws_anti_double_count_unblended_vs_net"
    )
    assert unblended_check.status == "pass"
    assert Decimal(unblended_check.details["cash_unblended_total"]) == Decimal("154.000000000")
    assert Decimal(unblended_check.details["net_unblended_excl_standalone_discounts"]) == Decimal("154.000000000")
    assert Decimal(unblended_check.details["standalone_discount_unblended_total"]) == Decimal("-10.000000000")

    commit_check = next(
        c for c in result.tie_out_checks if c.name == "aws_anti_double_count_commitments"
    )
    assert commit_check.status == "pass"
    assert Decimal(commit_check.details["cash_commitment_fees_total"]) == Decimal("25.000000000")
    assert Decimal(commit_check.details["amortized_covered_usage_total"]) == Decimal("48.000000000")
    assert Decimal(commit_check.details["sp_negation_net_check"]) == Decimal("0.000000000")

    tie_check = next(c for c in result.tie_out_checks if c.name == "aws_invoice_summaries_tie_out")
    assert tie_check.status == "pass"
    matched = tie_check.details["invoices"][0]
    assert matched["bill_invoice_id"] == "INV-2025-03-01"
    assert Decimal(matched["cur_total"]) == Decimal("154.000000000")
    assert Decimal(matched["invoice_total"]) == Decimal("154.020000000")
    assert Decimal(matched["delta"]) == Decimal("-0.020000000")

    # Exceeding both 0.01% and $0.05 tolerances (e.g. $1.00 diff on $154.00) must fail with ReconciliationError.
    bad_inv_ds = _write_invoice_summaries_jsonl_gz(
        run_dir / "datasets/invoice_summaries/invoice_summaries.jsonl.gz",
        [
            {
                "requested_month": "2025-03",
                "summary": {
                    "InvoiceId": "INV-2025-03-01",
                    "BaseCurrencyAmount": {"CurrencyCode": "USD", "TotalAmount": "155.00"},
                },
            }
        ],
    )
    m_bad = write_manifest(
        run_dir,
        make_aws_manifest([_cur2_dataset_entry(rel, size, row_count=8), bad_inv_ds]),
    )
    with pytest.raises(ReconciliationError) as exc_info:
        run_bridge(m_bad, tmp_path / "out_bad_tie")
    assert "INV-2025-03-01" in str(exc_info.value)


def test_aws_manual_discount_compat_warning_and_ce_directional_isolation(tmp_path: Path) -> None:
    """AWS bridge warns on AWS_CUR_MANUAL_DISCOUNT_COMPAT and isolates aws.ce.monthly_fallback.v2
    (invoice_reconcilable: false) from Invoice tie-out."""
    run_dir = tmp_path / "run_aws_ce"
    out_dir = tmp_path / "out_aws_ce"

    ce_rel = "datasets/ce_monthly_fallback/ce_monthly.jsonl"
    ce_path = run_dir / ce_rel
    ce_path.parent.mkdir(parents=True, exist_ok=True)
    ce_path.write_text('{"period":"2025-03","service":"AmazonEC2","unblended_cost":"9999.00"}\n', encoding="utf-8")
    ce_size = ce_path.stat().st_size
    ce_ds = {
        "name": "ce_monthly_fallback",
        "kind": "usage",
        "billing_basis": "directional",
        "invoice_reconcilable": False,
        "schema_profile": "aws.ce.monthly_fallback.v2",
        "format": "jsonl",
        "compression": "none",
        "status": "complete",
        "window_covered": {"start_month": "2025-03", "end_month": "2025-03"},
        "row_count": 1,
        "total_bytes": ce_size,
        "file_count": 1,
        "files": [
            {
                "path": ce_rel,
                "period": "2025-03",
                "bytes": ce_size,
                "row_count": 1,
                "checksum": {"algorithm": "sha256", "value": sha256_file(ce_path)},
            }
        ],
    }

    lim_compat = {
        "code": "AWS_CUR_MANUAL_DISCOUNT_COMPAT",
        "severity": "warning",
        "dataset": "cur2_usage",
        "message": "CUR 2.0 export has INCLUDE_MANUAL_DISCOUNT_COMPATIBILITY=TRUE; discount columns omitted.",
        "doc_anchor": "aws-cur-manual-discount-compat",
    }
    inv_ds = _write_invoice_summaries_jsonl_gz(
        run_dir / "datasets/invoice_summaries/invoice_summaries.jsonl.gz",
        [
            {
                "requested_month": "2025-03",
                "summary": {
                    "InvoiceId": "INV-2025-03-99",
                    "BaseCurrencyAmount": {"CurrencyCode": "USD", "TotalAmount": "100.00"},
                },
            }
        ],
    )

    m_path = write_manifest(
        run_dir,
        make_aws_manifest([ce_ds, inv_ds], status="partial", limitations=[lim_compat]),
    )
    result = run_bridge(m_path, out_dir)

    assert result.dataset_actions["ce_monthly_fallback"] == "isolated_directional_non_reconcilable"
    assert any("AWS_CUR_MANUAL_DISCOUNT_COMPAT" in w for w in result.warnings)
    assert any("aws.ce.monthly_fallback.v2" in w or "directional" in w.lower() for w in result.warnings)

    compat_check = next(c for c in result.tie_out_checks if c.name == "aws_cur_manual_discount_compat")
    assert compat_check.status == "warn"

    ce_check = next(c for c in result.tie_out_checks if c.name == "aws_ce_directional_isolation")
    assert ce_check.status == "warn"
    assert ce_check.details["invoice_reconcilable"] is False

    # CE fallback must NEVER be tied out against invoice_summaries (9999 vs 100 did NOT trigger tie-out).
    tie_checks = [c for c in result.tie_out_checks if c.name == "aws_invoice_summaries_tie_out"]
    assert not tie_checks or tie_checks[0].status == "skipped"

    # Falsely marking aws.ce.monthly_fallback.v2 as invoice_reconcilable=True must fail fast.
    bad_ce_ds = dict(ce_ds, invoice_reconcilable=True)
    m_bad_ce = write_manifest(run_dir, make_aws_manifest([bad_ce_ds]))
    with pytest.raises(ManifestValidationError):
        run_bridge(m_bad_ce, tmp_path / "out_bad_ce")


def test_aws_anti_double_counting_fails_on_real_violations(tmp_path: Path) -> None:
    """AWS anti-double-counting checks evaluate real CUR 2.0 invariants and raise
    ReconciliationError when violated (unblended/net standalone discount mismatch,
    unbalanced SavingsPlanNegation, or non-zero DiscountedUsage unblended cash)."""
    rel = "datasets/cur2_usage/BILLING_PERIOD=2025-03/part-000.parquet"

    # Violation 1: EdpDiscount row carries non-zero net_unblended_cost (-10.00) AND net_excl_disc != cash_unblended
    v1_dir = tmp_path / "run_v1_net_double_count"
    v1_size = write_parquet_from_sql(
        v1_dir / rel,
        """
        SELECT * FROM (
            VALUES
            ('2025-03', 'INV-1', 'Usage', 'USD', 100.00::DOUBLE, 100.00::DOUBLE, 0.0::DOUBLE, 0.0::DOUBLE),
            ('2025-03', 'INV-1', 'EdpDiscount', 'USD', -10.00::DOUBLE, -10.00::DOUBLE, 0.0::DOUBLE, 0.0::DOUBLE)
        ) AS t(
            billing_period, bill_invoice_id, line_item_line_item_type, line_item_currency_code,
            line_item_unblended_cost, line_item_net_unblended_cost,
            reservation_effective_cost, savings_plan_savings_plan_effective_cost
        )
        """,
    )
    m_v1 = write_manifest(v1_dir, make_aws_manifest([_cur2_dataset_entry(rel, v1_size, row_count=2)]))
    with pytest.raises(ReconciliationError) as exc1:
        run_bridge(m_v1, tmp_path / "out_v1")
    assert "anti-double-count" in str(exc1.value).lower() or "unblended" in str(exc1.value).lower()

    # Violation 2: SavingsPlanCoveredUsage (+25.00) missing offsetting SavingsPlanNegation (-25.00)
    v2_dir = tmp_path / "run_v2_sp_negation_missing"
    v2_size = write_parquet_from_sql(
        v2_dir / rel,
        """
        SELECT * FROM (
            VALUES
            ('2025-03', 'INV-2', 'SavingsPlanRecurringFee', 'USD', 20.00::DOUBLE, 20.00::DOUBLE, 0.0::DOUBLE, 0.0::DOUBLE),
            ('2025-03', 'INV-2', 'SavingsPlanCoveredUsage', 'USD', 25.00::DOUBLE, 25.00::DOUBLE, 0.0::DOUBLE, 20.00::DOUBLE)
        ) AS t(
            billing_period, bill_invoice_id, line_item_line_item_type, line_item_currency_code,
            line_item_unblended_cost, line_item_net_unblended_cost,
            reservation_effective_cost, savings_plan_savings_plan_effective_cost
        )
        """,
    )
    m_v2 = write_manifest(v2_dir, make_aws_manifest([_cur2_dataset_entry(rel, v2_size, row_count=2)]))
    with pytest.raises(ReconciliationError) as exc2:
        run_bridge(m_v2, tmp_path / "out_v2")
    assert "savingsplannegation" in str(exc2.value).lower() or "commitment" in str(exc2.value).lower()

    # Violation 3: DiscountedUsage carries non-zero line_item_unblended_cost (+15.00) alongside RIFee
    v3_dir = tmp_path / "run_v3_ri_cash_double_count"
    v3_size = write_parquet_from_sql(
        v3_dir / rel,
        """
        SELECT * FROM (
            VALUES
            ('2025-03', 'INV-3', 'RIFee', 'USD', 30.00::DOUBLE, 30.00::DOUBLE, 0.0::DOUBLE, 0.0::DOUBLE),
            ('2025-03', 'INV-3', 'DiscountedUsage', 'USD', 15.00::DOUBLE, 15.00::DOUBLE, 28.00::DOUBLE, 0.0::DOUBLE)
        ) AS t(
            billing_period, bill_invoice_id, line_item_line_item_type, line_item_currency_code,
            line_item_unblended_cost, line_item_net_unblended_cost,
            reservation_effective_cost, savings_plan_savings_plan_effective_cost
        )
        """,
    )
    m_v3 = write_manifest(v3_dir, make_aws_manifest([_cur2_dataset_entry(rel, v3_size, row_count=2)]))
    with pytest.raises(ReconciliationError) as exc3:
        run_bridge(m_v3, tmp_path / "out_v3")
    assert "discountedusage" in str(exc3.value).lower() or "commitment" in str(exc3.value).lower()
