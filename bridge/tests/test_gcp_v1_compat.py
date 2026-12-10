# SPDX-License-Identifier: Apache-2.0
#
# Copyright 2026 Intellibold. All rights reserved.
#
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

"""Contract tests for the GCP operator bridge handler (gcp.billing.detailed.v2 / standard.v2)."""

from __future__ import annotations

import csv
from decimal import Decimal
import json
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence

import pytest

from ico_bridge import BridgeOptions, ReconciliationError, run_bridge
from conftest import make_azure_manifest, write_manifest, write_parquet_from_sql


def make_gcp_manifest(
    datasets: Sequence[Dict[str, Any]],
    *,
    status: str = "complete",
    start_month: str = "2025-03",
    end_month: str = "2025-03",
    currency_codes: Sequence[str] = ("BRL",),
    control_totals: Optional[Dict[str, Any]] = None,
    limitations: Sequence[Dict[str, Any]] = (),
    coverage_gaps: Sequence[Dict[str, Any]] = (),
    is_channel_partner: bool = False,
    commercial_pricing_valid: bool = True,
) -> Dict[str, Any]:
    manifest = make_azure_manifest(
        datasets,
        status=status,
        contract_topology="gcp_reseller" if is_channel_partner else "gcp_direct",
        is_channel_partner=is_channel_partner,
        commercial_pricing_valid=commercial_pricing_valid,
        currency_codes=currency_codes,
        limitations=limitations,
        coverage_gaps=coverage_gaps,
        control_totals=control_totals,
        hyperscaler="gcp",
    )
    manifest["tool"]["name"] = "gcp_collect.sh"
    manifest["scope"]["billing_account_id"] = "000000-000000-000000"
    manifest["requested_window"] = {
        "start_month": start_month,
        "end_month": end_month,
        "months": 1,
        "include_current_month": False,
    }
    manifest["actual_coverage"] = {
        "usage_start_month": start_month,
        "usage_end_month": end_month,
        "covered_months": [start_month] if start_month == end_month else [start_month, end_month],
        "missing_months": [],
    }
    manifest["handoff"]["destination_uri"] = "gs://example-bucket/run-synthetic-001"
    return manifest


def _gcp_dataset_entry(
    rel_path: str,
    size: int,
    *,
    name: str = "usage_billing",
    schema_profile: str = "gcp.billing.detailed.v2",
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
                "checksum": {"algorithm": "crc32c", "value": "AAAAAA=="},
            }
        ],
    }


LEGACY_GCP_V1_COLUMNS = [
    "sku_id",
    "billing_account_id",
    "project_name",
    "project_id",
    "project_number",
    "project_hierarchy",
    "service_description",
    "service_id",
    "sku_description",
    "currency",
    "cost_type",
    "usage_start_time",
    "usage_end_time",
    "usage_amount",
    "usage_unit",
    "cost_brl",
    "conversion_rate",
    "cost_usd",
    "month_start",
    "year_start",
    "day_start",
    "month_end",
    "year_end",
    "day_end",
    "billing_period_start",
    "billing_period_end",
    "total_credits",
    "credit_type",
    "credit_id",
    "credit_name",
    "credit_full_name",
]

GCP_SIDECAR_COLUMNS = [
    "row_index",
    "invoice_month",
    "cost_exact",
    "total_credits_exact",
    "net_cost_exact",
    "cost_at_list_exact",
    "is_month_complete",
]


def _load_legacy_v1_0_0_header_fixture() -> List[str]:
    fixture_path = Path(__file__).resolve().parent / "fixtures" / "gcp_v1_usage_header.txt"
    data_lines = [
        line.strip()
        for line in fixture_path.read_text(encoding="utf-8").splitlines()
        if line.strip() and not line.lstrip().startswith("#")
    ]
    assert len(data_lines) == 1, f"Expected single CSV header line in {fixture_path}"
    return next(csv.reader([data_lines[0]]))


def test_gcp_default_v1_csv_header_matches_legacy_v1_0_0_fixture(tmp_path: Path) -> None:
    """Default GCP v1 CSV header must match the exact legacy header extracted from v1.0.0."""
    expected_header = _load_legacy_v1_0_0_header_fixture()
    run_dir = tmp_path / "run_gcp_header"
    out_dir = tmp_path / "out_gcp_header"
    rel = "datasets/usage_billing/2025-03/part-000.parquet"
    size = write_parquet_from_sql(
        run_dir / rel,
        """
        SELECT
            {'month': '202503', 'publisher_type': 'GOOGLE'} AS invoice,
            '000000-000000-000000' AS billing_account_id,
            {'id': '6F81-5844-456A', 'description': 'Compute Engine'} AS service,
            {'id': '0000-0000-0001', 'description': 'N2 Instance Core'} AS sku,
            {'id': 'example-project-1', 'name': 'Example Project', 'number': '123456789012',
             'labels': [{'key': 'env', 'value': 'prod'}]} AS project,
            TIMESTAMP '2025-03-01 00:00:00' AS usage_start_time,
            TIMESTAMP '2025-03-01 01:00:00' AS usage_end_time,
            'BRL' AS currency,
            5.0::DOUBLE AS currency_conversion_rate,
            'regular' AS cost_type,
            {'amount': 1.0, 'unit': 'seconds'} AS usage,
            10.0::DOUBLE AS cost,
            CAST('10.000000000' AS DECIMAL(38,9)) AS cost_exact,
            []::STRUCT(id VARCHAR, name VARCHAR, full_name VARCHAR, type VARCHAR, amount DOUBLE)[] AS credits,
            CAST('0.000000000' AS DECIMAL(38,9)) AS total_credits_exact,
            CAST('10.000000000' AS DECIMAL(38,9)) AS net_cost_exact,
            CAST('12.000000000' AS DECIMAL(38,9)) AS cost_at_list_exact
        """,
    )
    manifest = make_gcp_manifest(
        [_gcp_dataset_entry(rel, size)],
        control_totals={
            "per_month": [
                {
                    "invoice_month": "202503",
                    "by_currency": [
                        {
                            "currency": "BRL",
                            "gross_cost_exact": "10.000000000",
                            "total_credits_exact": "0.000000000",
                            "net_cost_exact": "10.000000000",
                            "cost_at_list_exact": "12.000000000",
                        }
                    ],
                }
            ]
        },
    )
    manifest_path = write_manifest(run_dir, manifest)

    result = run_bridge(manifest_path, out_dir)
    csv_path = next(a.path for a in result.outputs if a.path.name == "gcp_usage_v1_compat.csv")
    with csv_path.open("r", encoding="utf-8", newline="") as fh:
        actual_header = next(csv.reader(fh))

    assert actual_header == expected_header


def test_gcp_invoice_month_filtering_exact_decimals_and_brl_gating(tmp_path: Path) -> None:
    """GCP bridge filters by invoice.month (keeping Pacific-cutoff rows), uses DECIMAL(38,9) *_exact,
    gates cost_brl strictly to currency='BRL', and warns loudly on non-BRL currencies."""
    run_dir = tmp_path / "run_gcp"
    out_dir = tmp_path / "out_gcp"
    rel = "datasets/usage_billing/2025-03/part-000.parquet"

    # Row 1: usage_start_time is 2025-02-28 23:30:00 UTC (Pacific cutoff -> invoice.month = '202503'), currency BRL.
    #        MUST BE KEPT because filtering is strictly by invoice.month, NOT DATE(usage_start_time).
    # Row 2: invoice.month = '202503', currency USD -> MUST BE KEPT, cost_brl MUST BE NULL/empty, triggers non-BRL warning.
    # Row 3: invoice.month = '202502' (outside requested_window 2025-03..2025-03) -> MUST BE EXCLUDED.
    size = write_parquet_from_sql(
        run_dir / rel,
        """
        SELECT * FROM (
            VALUES
            (
                {'month': '202503', 'publisher_type': 'GOOGLE'},
                '000000-000000-000000',
                {'id': '6F81-5844-456A', 'description': 'Compute Engine'},
                {'id': '0000-0000-0001', 'description': 'N2 Instance Core'},
                {'id': 'example-project-1', 'name': 'Example Project', 'number': '123456789012',
                 'labels': [{'key': 'env', 'value': 'prod'}]},
                TIMESTAMP '2025-02-28 23:30:00',
                TIMESTAMP '2025-03-01 00:30:00',
                'BRL',
                5.000000000::DOUBLE,
                'regular',
                {'amount': 10.0, 'unit': 'seconds'},
                100.123456789::DOUBLE,
                CAST('100.123456789' AS DECIMAL(38,9)),
                [{'id': 'CRED-1', 'name': 'Sustained Use', 'full_name': 'SUD', 'type': 'SUSTAINED_USAGE_DISCOUNT', 'amount': -10.123456789::DOUBLE}],
                CAST('-10.123456789' AS DECIMAL(38,9)),
                CAST('90.000000000' AS DECIMAL(38,9)),
                CAST('120.500000000' AS DECIMAL(38,9))
            ),
            (
                {'month': '202503', 'publisher_type': 'GOOGLE'},
                '000000-000000-000000',
                {'id': '6F81-5844-456A', 'description': 'Compute Engine'},
                {'id': '0000-0000-0002', 'description': 'N2 Instance Ram'},
                {'id': 'example-project-1', 'name': 'Example Project', 'number': '123456789012',
                 'labels': [{'key': 'env', 'value': 'prod'}]},
                TIMESTAMP '2025-03-15 10:00:00',
                TIMESTAMP '2025-03-15 11:00:00',
                'USD',
                1.000000000::DOUBLE,
                'regular',
                {'amount': 20.0, 'unit': 'byte-seconds'},
                50.000000001::DOUBLE,
                CAST('50.000000001' AS DECIMAL(38,9)),
                []::STRUCT(id VARCHAR, name VARCHAR, full_name VARCHAR, type VARCHAR, amount DOUBLE)[],
                CAST('0.000000000' AS DECIMAL(38,9)),
                CAST('50.000000001' AS DECIMAL(38,9)),
                CAST('55.000000001' AS DECIMAL(38,9))
            ),
            (
                {'month': '202502', 'publisher_type': 'GOOGLE'},
                '000000-000000-000000',
                {'id': '6F81-5844-456A', 'description': 'Compute Engine'},
                {'id': '0000-0000-0003', 'description': 'Old Month SKU'},
                {'id': 'example-project-1', 'name': 'Example Project', 'number': '123456789012',
                 'labels': [{'key': 'env', 'value': 'prod'}]},
                TIMESTAMP '2025-02-15 10:00:00',
                TIMESTAMP '2025-02-15 11:00:00',
                'BRL',
                5.000000000::DOUBLE,
                'regular',
                {'amount': 5.0, 'unit': 'seconds'},
                999.0::DOUBLE,
                CAST('999.000000000' AS DECIMAL(38,9)),
                []::STRUCT(id VARCHAR, name VARCHAR, full_name VARCHAR, type VARCHAR, amount DOUBLE)[],
                CAST('0.000000000' AS DECIMAL(38,9)),
                CAST('999.000000000' AS DECIMAL(38,9)),
                CAST('999.000000000' AS DECIMAL(38,9))
            )
        ) AS t(
            invoice, billing_account_id, service, sku, project,
            usage_start_time, usage_end_time, currency, currency_conversion_rate,
            cost_type, usage, cost, cost_exact, credits, total_credits_exact,
            net_cost_exact, cost_at_list_exact
        )
        """,
    )

    manifest = make_gcp_manifest(
        [_gcp_dataset_entry(rel, size, row_count=3)],
        start_month="2025-03",
        end_month="2025-03",
        currency_codes=("BRL", "USD"),
    )
    m_path = write_manifest(run_dir, manifest)

    result = run_bridge(m_path, out_dir)
    assert result.hyperscaler == "gcp"
    assert len(result.outputs) == 2
    by_role = {a.role: a for a in result.outputs}
    out_art = by_role["usage_v1_compat"]
    sidecar_art = by_role["usage_v1_exact_sidecar"]
    assert out_art.path.name == "gcp_usage_v1_compat.csv"
    assert sidecar_art.path.name == "gcp_usage_v1_exact_sidecar.csv"
    assert sidecar_art.path.parent == out_art.path.parent
    assert out_art.row_count == 2  # Row 3 (202502) excluded; Pacific-cutoff Row 1 kept!
    assert out_art.column_count == 31
    assert sidecar_art.row_count == 2
    assert sidecar_art.column_count == 7

    with out_art.path.open("r", encoding="utf-8", newline="") as fh:
        reader = csv.DictReader(fh)
        assert reader.fieldnames == LEGACY_GCP_V1_COLUMNS
        rows = list(reader)

    with sidecar_art.path.open("r", encoding="utf-8", newline="") as fh:
        s_reader = csv.DictReader(fh)
        assert s_reader.fieldnames == GCP_SIDECAR_COLUMNS
        sidecar_rows = list(s_reader)

    assert len(rows) == 2
    assert len(sidecar_rows) == 2
    assert [int(sr["row_index"]) for sr in sidecar_rows] == [1, 2]

    # Join legacy CSV rows and sidecar rows 1-to-1 by row order
    combined_by_sku = {
        row["sku_id"]: (row, sidecar_row)
        for row, sidecar_row in zip(rows, sidecar_rows)
    }
    assert set(combined_by_sku.keys()) == {"0000-0000-0001", "0000-0000-0002"}

    # Row 1: BRL row keeps Pacific-cutoff usage_start_time, exact DECIMAL(38,9) in sidecar, and cost_brl == cost_exact
    r_brl, s_brl = combined_by_sku["0000-0000-0001"]
    assert s_brl["invoice_month"] == "202503"
    assert r_brl["currency"] == "BRL"
    assert Decimal(s_brl["cost_exact"]) == Decimal("100.123456789")
    assert Decimal(r_brl["cost_brl"]) == Decimal("100.123456789")
    assert Decimal(s_brl["total_credits_exact"]) == Decimal("-10.123456789")
    assert Decimal(r_brl["total_credits"]) == Decimal("-10.123456789")
    assert Decimal(s_brl["net_cost_exact"]) == Decimal("90.000000000")
    assert Decimal(s_brl["cost_at_list_exact"]) == Decimal("120.500000000")
    assert s_brl["is_month_complete"].lower() == "true"
    assert r_brl["project_hierarchy"] == "env=prod"
    assert r_brl["credit_type"] == "SUSTAINED_USAGE_DISCOUNT"

    # Row 2: USD row MUST have empty/NULL cost_brl and exact cost_exact in sidecar
    r_usd, s_usd = combined_by_sku["0000-0000-0002"]
    assert s_usd["invoice_month"] == "202503"
    assert r_usd["currency"] == "USD"
    assert r_usd["cost_brl"] == ""
    assert Decimal(s_usd["cost_exact"]) == Decimal("50.000000001")
    assert Decimal(s_usd["net_cost_exact"]) == Decimal("50.000000001")

    # Loud non-BRL warning emitted
    assert any("USD" in w and "cost_brl" in w for w in result.warnings)
    brl_check = next(c for c in result.tie_out_checks if c.name == "gcp_brl_currency_gate")
    assert brl_check.status == "warn"
    assert "USD" in brl_check.details["non_brl_currencies"]


def test_gcp_credits_explosion_and_control_totals_parity_pass_and_fail(tmp_path: Path) -> None:
    """GCP bridge verifies exact DECIMAL(38,9) parity for exploded credits[] and manifest.control_totals,
    failing loudly on any non-zero delta."""
    run_dir = tmp_path / "run_gcp_parity"
    out_dir = tmp_path / "out_gcp_parity"
    rel = "datasets/usage_billing/2025-03/part-000.parquet"

    size = write_parquet_from_sql(
        run_dir / rel,
        """
        SELECT
            {'month': '202503'} AS invoice,
            '000000-000000-000000' AS billing_account_id,
            {'id': 'SVC-1', 'description': 'BigQuery'} AS service,
            {'id': 'SKU-1', 'description': 'Analysis'} AS sku,
            {'id': 'example-proj', 'name': 'Example', 'number': '123456789012',
             'labels': []::STRUCT("key" VARCHAR, "value" VARCHAR)[]} AS project,
            TIMESTAMP '2025-03-10 00:00:00' AS usage_start_time,
            TIMESTAMP '2025-03-10 01:00:00' AS usage_end_time,
            'BRL' AS currency,
            5.0::DOUBLE AS currency_conversion_rate,
            'regular' AS cost_type,
            {'amount': 1.0, 'unit': 'bytes'} AS usage,
            200.50::DOUBLE AS cost,
            CAST('200.500000000' AS DECIMAL(38,9)) AS cost_exact,
            [
                {'id': 'C1', 'name': 'CUD', 'full_name': 'CUD 1', 'type': 'COMMITTED_USAGE_DISCOUNT', 'amount': -20.25::DOUBLE},
                {'id': 'C2', 'name': 'Promo', 'full_name': 'Promo 1', 'type': 'PROMOTION', 'amount': -5.25::DOUBLE}
            ] AS credits,
            CAST('-25.500000000' AS DECIMAL(38,9)) AS total_credits_exact,
            CAST('175.000000000' AS DECIMAL(38,9)) AS net_cost_exact,
            CAST('250.000000000' AS DECIMAL(38,9)) AS cost_at_list_exact
        """,
    )

    good_ct = {
        "source": "bigquery_preflight_numeric_probe",
        "per_month": [
            {
                "invoice_month": "2025-03",
                "row_count": 1,
                "partial_month_warning": None,
                "by_currency": [
                    {
                        "currency": "BRL",
                        "row_count": 1,
                        "gross_cost_exact": "200.500000000",
                        "total_credits_exact": "-25.500000000",
                        "net_cost_exact": "175.000000000",
                        "cost_at_list_exact": "250.000000000",
                    }
                ],
            }
        ],
    }

    manifest = make_gcp_manifest(
        [_gcp_dataset_entry(rel, size, schema_profile="gcp.billing.standard.v2", row_count=1)],
        control_totals=good_ct,
    )
    m_path = write_manifest(run_dir, manifest)

    result = run_bridge(m_path, out_dir)
    credits_check = next(c for c in result.tie_out_checks if c.name == "gcp_credits_explosion_parity")
    assert credits_check.status == "pass"
    assert Decimal(credits_check.details["delta"]) == Decimal("0.000000000")
    assert Decimal(credits_check.details["exploded_credits_total"]) == Decimal("-25.500000000")

    ct_check = next(c for c in result.tie_out_checks if c.name == "gcp_control_totals_parity")
    assert ct_check.status == "pass"
    assert ct_check.details["compared"][0]["deltas"] == {
        "gross_cost_exact": "0.000000000",
        "total_credits_exact": "0.000000000",
        "net_cost_exact": "0.000000000",
        "cost_at_list_exact": "0.000000000",
    }

    # Sub-cent (0.000000001) control_totals drift must fail loudly with ReconciliationError.
    bad_ct = json.loads(json.dumps(good_ct))
    bad_ct["per_month"][0]["by_currency"][0]["net_cost_exact"] = "175.000000001"
    m_bad = write_manifest(
        run_dir,
        make_gcp_manifest(
            [_gcp_dataset_entry(rel, size, schema_profile="gcp.billing.standard.v2", row_count=1)],
            control_totals=bad_ct,
        ),
    )
    with pytest.raises(ReconciliationError) as exc_info:
        run_bridge(m_bad, tmp_path / "out_bad_ct")
    assert "control_totals" in str(exc_info.value)

    # Exploded credits[] mismatch vs total_credits_exact must fail loudly.
    bad_cred_dir = tmp_path / "run_gcp_bad_cred"
    bad_size = write_parquet_from_sql(
        bad_cred_dir / rel,
        """
        SELECT
            {'month': '202503'} AS invoice,
            '000000-000000-000000' AS billing_account_id,
            {'id': 'SVC-1', 'description': 'BigQuery'} AS service,
            {'id': 'SKU-1', 'description': 'Analysis'} AS sku,
            {'id': 'example-proj', 'name': 'Example', 'number': '123456789012',
             'labels': []::STRUCT("key" VARCHAR, "value" VARCHAR)[]} AS project,
            TIMESTAMP '2025-03-10 00:00:00' AS usage_start_time,
            TIMESTAMP '2025-03-10 01:00:00' AS usage_end_time,
            'BRL' AS currency,
            5.0::DOUBLE AS currency_conversion_rate,
            'regular' AS cost_type,
            {'amount': 1.0, 'unit': 'bytes'} AS usage,
            100.0::DOUBLE AS cost,
            CAST('100.000000000' AS DECIMAL(38,9)) AS cost_exact,
            [{'id': 'C1', 'name': 'CUD', 'full_name': 'CUD', 'type': 'COMMITTED_USAGE_DISCOUNT', 'amount': -10.0::DOUBLE}] AS credits,
            CAST('-9.500000000' AS DECIMAL(38,9)) AS total_credits_exact,
            CAST('90.500000000' AS DECIMAL(38,9)) AS net_cost_exact,
            CAST('100.000000000' AS DECIMAL(38,9)) AS cost_at_list_exact
        """,
    )
    m_bad_cred = write_manifest(
        bad_cred_dir,
        make_gcp_manifest([_gcp_dataset_entry(rel, bad_size, row_count=1)]),
    )
    with pytest.raises(ReconciliationError) as exc_info:
        run_bridge(m_bad_cred, tmp_path / "out_bad_cred")
    assert "credits[]" in str(exc_info.value)


def test_gcp_incomplete_month_coverage_surfaced_and_excluded_from_pass_fail(tmp_path: Path) -> None:
    """GCP_INCOMPLETE_MONTH_COVERAGE months are stamped is_month_complete=false, surfaced in
    Reconciliation Sign-Off Pack checks, and excluded from pass/fail control_totals tie-out."""
    run_dir = tmp_path / "run_gcp_inc"
    out_dir = tmp_path / "out_gcp_inc"
    rel = "datasets/usage_billing/part-000.parquet"

    size = write_parquet_from_sql(
        run_dir / rel,
        """
        SELECT * FROM (
            VALUES
            (
                '202502', '000000-000000-000000', 'SKU-A', 'SVC-A', 'Compute', 'VM',
                'example-proj', 'Example', '123456789012', '',
                TIMESTAMP '2025-02-15 00:00:00', TIMESTAMP '2025-02-15 01:00:00',
                'BRL', 5.0::DOUBLE, 'regular', 1.0::DOUBLE, 'hours',
                CAST('100.000000000' AS DECIMAL(38,9)),
                CAST('0.000000000' AS DECIMAL(38,9)),
                CAST('100.000000000' AS DECIMAL(38,9)),
                CAST('100.000000000' AS DECIMAL(38,9))
            ),
            (
                '202503', '000000-000000-000000', 'SKU-B', 'SVC-A', 'Compute', 'VM',
                'example-proj', 'Example', '123456789012', '',
                TIMESTAMP '2025-03-10 00:00:00', TIMESTAMP '2025-03-10 01:00:00',
                'BRL', 5.0::DOUBLE, 'regular', 1.0::DOUBLE, 'hours',
                CAST('40.000000000' AS DECIMAL(38,9)),
                CAST('0.000000000' AS DECIMAL(38,9)),
                CAST('40.000000000' AS DECIMAL(38,9)),
                CAST('40.000000000' AS DECIMAL(38,9))
            )
        ) AS t(
            invoice_month, billing_account_id, sku_id, service_id, service_description, sku_description,
            project_id, project_name, project_number, project_hierarchy,
            usage_start_time, usage_end_time, currency, currency_conversion_rate, cost_type,
            usage_amount, usage_unit, cost_exact, total_credits_exact, net_cost_exact, cost_at_list_exact
        )
        """,
    )

    limitation = {
        "code": "GCP_INCOMPLETE_MONTH_COVERAGE",
        "severity": "warning",
        "dataset": "usage_billing",
        "message": "Closed month 2025-03 ends at usage date 2025-03-10 (mid-backfill).",
        "doc_anchor": "gcp-incomplete-month-backfill",
    }
    control_totals = {
        "source": "bigquery_preflight_numeric_probe",
        "per_month": [
            {
                "invoice_month": "2025-02",
                "row_count": 1,
                "partial_month_warning": None,
                "by_currency": [
                    {
                        "currency": "BRL",
                        "gross_cost_exact": "100.000000000",
                        "total_credits_exact": "0.000000000",
                        "net_cost_exact": "100.000000000",
                        "cost_at_list_exact": "100.000000000",
                    }
                ],
            },
            {
                "invoice_month": "2025-03",
                "row_count": 1,
                "partial_month_warning": "Closed month 2025-03 truncated at 2025-03-10.",
                "by_currency": [
                    {
                        "currency": "BRL",
                        # Deliberately differs from 40.00 to prove incomplete month is excluded from pass/fail tie-out.
                        "gross_cost_exact": "999.000000000",
                        "total_credits_exact": "0.000000000",
                        "net_cost_exact": "999.000000000",
                        "cost_at_list_exact": "999.000000000",
                    }
                ],
            },
        ],
    }

    manifest = make_gcp_manifest(
        [_gcp_dataset_entry(rel, size, period="2025-03", row_count=2)],
        status="partial",
        start_month="2025-02",
        end_month="2025-03",
        control_totals=control_totals,
        limitations=[limitation],
    )
    m_path = write_manifest(run_dir, manifest)

    result = run_bridge(m_path, out_dir)
    inc_check = next(c for c in result.tie_out_checks if c.name == "gcp_incomplete_month_coverage")
    assert inc_check.status == "warn"
    assert inc_check.details["incomplete_months"] == ["202503"]
    assert inc_check.details["excluded_from_tie_out"] is True

    ct_check = next(c for c in result.tie_out_checks if c.name == "gcp_control_totals_parity")
    assert ct_check.status == "pass"
    assert ct_check.details["excluded_incomplete_months"] == ["202503"]

    by_role = {a.role: a for a in result.outputs}
    with by_role["usage_v1_compat"].path.open("r", encoding="utf-8", newline="") as fh:
        v1_reader = csv.DictReader(fh)
        assert v1_reader.fieldnames == LEGACY_GCP_V1_COLUMNS
        v1_rows = list(v1_reader)
    with by_role["usage_v1_exact_sidecar"].path.open("r", encoding="utf-8", newline="") as fh:
        s_reader = csv.DictReader(fh)
        assert s_reader.fieldnames == GCP_SIDECAR_COLUMNS
        sidecar_rows = list(s_reader)
    assert len(v1_rows) == len(sidecar_rows) == 2
    rows_by_month = {sr["invoice_month"]: (vr, sr) for vr, sr in zip(v1_rows, sidecar_rows)}
    assert rows_by_month["202502"][0]["sku_id"] == "SKU-A"
    assert rows_by_month["202502"][1]["is_month_complete"].lower() == "true"
    assert rows_by_month["202503"][0]["sku_id"] == "SKU-B"
    assert rows_by_month["202503"][1]["is_month_complete"].lower() == "false"

    summary = json.loads(result.summary_path.read_text(encoding="utf-8"))
    assert summary["limitations"] == [limitation]

