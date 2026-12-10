# SPDX-License-Identifier: Apache-2.0
#
# Copyright 2026 Intellibold. All rights reserved.
#
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

"""Contract tests for Azure 65->63 03_azure_ingestion CSV conversion, INT96, DECIMAL(18,10), and anti-double-counting."""

from __future__ import annotations

import csv
import datetime
from decimal import Decimal
from pathlib import Path
from typing import Dict, List

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from ico_bridge import (
    BridgeOptions,
    ManifestValidationError,
    ReconciliationError,
    run_bridge,
)
from conftest import (
    EXPECTED_AZURE_63_COLUMNS,
    SYNTH_BENEFIT_ID,
    SYNTH_METER_ID,
    SYNTH_RESERVATION_ID,
    SYNTH_SUBSCRIPTION_ID,
    make_azure_manifest,
    write_manifest,
    write_parquet_from_sql,
)


def _read_csv_with_header(path: Path) -> tuple[List[str], List[Dict[str, str]]]:
    with path.open("r", encoding="utf-8", newline="") as fh:
        reader = csv.DictReader(fh)
        header = list(reader.fieldnames or [])
        rows = list(reader)
    return header, rows


def _make_dataset(
    name: str,
    rel_path: str,
    size: int,
    *,
    billing_basis: str,
    schema_profile: str,
    row_count: int,
    fmt: str = "parquet",
    compression: str = "snappy",
) -> dict:
    return {
        "name": name,
        "kind": "usage",
        "billing_basis": billing_basis,
        "invoice_reconcilable": billing_basis == "actual",
        "schema_profile": schema_profile,
        "format": fmt,
        "compression": compression,
        "status": "complete",
        "window_covered": {"start_month": "2025-03", "end_month": "2025-03"},
        "row_count": row_count,
        "total_bytes": size,
        "file_count": 1,
        "files": [
            {
                "path": rel_path,
                "period": "2025-03",
                "bytes": size,
                "row_count": row_count,
                "checksum": {"algorithm": "content_md5", "value": "synthetic-md5=="},
            }
        ],
    }


def test_azure_emits_actual_cost_only_by_default_and_isolates_amortized(tmp_path: Path) -> None:
    run_dir = tmp_path / "run"
    rel_actual = "datasets/usage_actual/2025-03/part-000.parquet"
    rel_amort = "datasets/usage_amortized/2025-03/part-000.parquet"

    actual_size = write_parquet_from_sql(
        run_dir / rel_actual,
        f"""
        SELECT * FROM (VALUES
            ('{SYNTH_SUBSCRIPTION_ID}', 'Sub A', TIMESTAMP '2025-03-01 00:00:00', 'Virtual Machines', 'Microsoft.Compute', CAST(100.25 AS DECIMAL(18,6)), CAST(10.0 AS DECIMAL(18,4)), 'USD', '1.0'),
            ('{SYNTH_SUBSCRIPTION_ID}', 'Sub A', TIMESTAMP '2025-03-02 00:00:00', 'Storage', 'Microsoft.Storage', CAST(50.00 AS DECIMAL(18,6)), CAST(20.0 AS DECIMAL(18,4)), 'USD', '1.0')
        ) AS t(SubscriptionId, subscriptionName, date, meterCategory, consumedService, costInBillingCurrency, quantity, billingCurrency, exchangeRatePricingToBilling)
        """,
    )
    amort_size = write_parquet_from_sql(
        run_dir / rel_amort,
        f"""
        SELECT * FROM (VALUES
            ('{SYNTH_SUBSCRIPTION_ID}', 'Sub A', TIMESTAMP '2025-03-01 00:00:00', 'Virtual Machines', 'Microsoft.Compute', CAST(80.00 AS DECIMAL(18,6)), CAST(10.0 AS DECIMAL(18,4)), 'USD', '1.0'),
            ('{SYNTH_SUBSCRIPTION_ID}', 'Sub A', TIMESTAMP '2025-03-02 00:00:00', 'Storage', 'Microsoft.Storage', CAST(40.00 AS DECIMAL(18,6)), CAST(20.0 AS DECIMAL(18,4)), 'USD', '1.0')
        ) AS t(SubscriptionId, subscriptionName, date, meterCategory, consumedService, costInBillingCurrency, quantity, billingCurrency, exchangeRatePricingToBilling)
        """,
    )

    manifest = make_azure_manifest(
        [
            _make_dataset(
                "usage_actual",
                rel_actual,
                actual_size,
                billing_basis="actual",
                schema_profile="azure.export.actual_cost.2021_10_01",
                row_count=2,
            ),
            _make_dataset(
                "usage_amortized",
                rel_amort,
                amort_size,
                billing_basis="amortized",
                schema_profile="azure.export.amortized_cost.2021_10_01",
                row_count=2,
            ),
        ]
    )
    manifest_path = write_manifest(run_dir, manifest)

    # Default run: ActualCost-only CSV, NO amortized file on disk.
    out_default = tmp_path / "out_default"
    res_default = run_bridge(manifest_path, out_default)
    assert len(res_default.outputs) == 1
    actual_csv = out_default / "azure_usage_actual_v1_compat.csv"
    amort_csv = out_default / "azure_usage_amortized_v1_compat.csv"
    assert actual_csv.is_file()
    assert not amort_csv.exists()
    assert res_default.dataset_actions["usage_amortized"] == "skipped_by_default_use_include_amortized"

    header, rows = _read_csv_with_header(actual_csv)
    assert header == EXPECTED_AZURE_63_COLUMNS
    assert len(header) == 63
    assert len(rows) == 2
    assert sum(Decimal(r["Cost"]) for r in rows) == Decimal("150.25")

    # Explicit --include-amortized: emits TWO separate 63-col files, never merged.
    out_both = tmp_path / "out_both"
    res_both = run_bridge(manifest_path, out_both, BridgeOptions(include_amortized=True))
    assert len(res_both.outputs) == 2
    actual_csv2 = out_both / "azure_usage_actual_v1_compat.csv"
    amort_csv2 = out_both / "azure_usage_amortized_v1_compat.csv"
    assert actual_csv2.is_file()
    assert amort_csv2.is_file()

    h_act, r_act = _read_csv_with_header(actual_csv2)
    h_amo, r_amo = _read_csv_with_header(amort_csv2)
    assert h_act == EXPECTED_AZURE_63_COLUMNS
    assert h_amo == EXPECTED_AZURE_63_COLUMNS
    assert sum(Decimal(r["Cost"]) for r in r_act) == Decimal("150.25")
    assert sum(Decimal(r["Cost"]) for r in r_amo) == Decimal("120.00")


def test_azure_int96_timestamps_and_0001_01_01_date_fallback(tmp_path: Path) -> None:
    run_dir = tmp_path / "run"
    rel = "datasets/usage_actual/2025-03/int96.parquet"
    pq_path = run_dir / rel
    pq_path.parent.mkdir(parents=True, exist_ok=True)

    # Write genuine legacy INT96 Parquet timestamps via PyArrow.
    table = pa.table(
        {
            "SubscriptionId": pa.array([SYNTH_SUBSCRIPTION_ID] * 3, type=pa.string()),
            "subscriptionName": pa.array(["Sub Normal", "Sub MinBilling", "Sub BothMin"], type=pa.string()),
            "date": pa.array(
                [
                    datetime.datetime(2025, 3, 15, 0, 0),
                    datetime.datetime(2025, 3, 16, 0, 0),
                    datetime.datetime(2025, 3, 17, 0, 0),
                ],
                type=pa.timestamp("us"),
            ),
            "billingPeriodStartDate": pa.array(
                [
                    datetime.datetime(2025, 3, 1, 0, 0),
                    datetime.datetime(1, 1, 1, 0, 0),  # DateTime.MinValue sentinel
                    datetime.datetime(1, 1, 1, 0, 0),  # DateTime.MinValue sentinel
                ],
                type=pa.timestamp("us"),
            ),
            "billingPeriodEndDate": pa.array(
                [
                    datetime.datetime(2025, 3, 31, 0, 0),
                    datetime.datetime(1, 1, 1, 0, 0),  # DateTime.MinValue sentinel
                    datetime.datetime(1, 1, 1, 0, 0),
                ],
                type=pa.timestamp("us"),
            ),
            "servicePeriodStartDate": pa.array(
                [
                    datetime.datetime(2025, 3, 1, 0, 0),
                    datetime.datetime(2025, 3, 1, 0, 0),
                    datetime.datetime(1, 1, 1, 0, 0),
                ],
                type=pa.timestamp("us"),
            ),
            "servicePeriodEndDate": pa.array(
                [
                    datetime.datetime(2025, 3, 31, 0, 0),
                    datetime.datetime(2025, 3, 31, 0, 0),
                    datetime.datetime(1, 1, 1, 0, 0),
                ],
                type=pa.timestamp("us"),
            ),
            "exchangeRateDate": pa.array(
                [
                    datetime.datetime(2025, 3, 1, 0, 0),
                    datetime.datetime(2025, 3, 1, 0, 0),
                    datetime.datetime(2025, 3, 1, 0, 0),
                ],
                type=pa.timestamp("us"),
            ),
            "costInBillingCurrency": pa.array([Decimal("10.00"), Decimal("20.00"), Decimal("30.00")], type=pa.decimal128(18, 6)),
            "exchangeRatePricingToBilling": pa.array(["5.1234567890", "", "not-a-rate"], type=pa.string()),
        }
    )
    pq.write_table(table, pq_path, compression="snappy", use_deprecated_int96_timestamps=True)

    # Independently confirm the test fixture physically uses INT96 for all 6 date columns.
    rg_meta = pq.ParquetFile(pq_path).metadata.row_group(0)
    for col_idx in range(2, 8):
        assert rg_meta.column(col_idx).physical_type == "INT96"

    manifest = make_azure_manifest(
        [
            _make_dataset(
                "usage_actual",
                rel,
                pq_path.stat().st_size,
                billing_basis="actual",
                schema_profile="azure.export.actual_cost.2021_10_01",
                row_count=3,
            )
        ]
    )
    manifest_path = write_manifest(run_dir, manifest)

    out_dir = tmp_path / "out"
    run_bridge(manifest_path, out_dir)

    header, rows = _read_csv_with_header(out_dir / "azure_usage_actual_v1_compat.csv")
    assert header == EXPECTED_AZURE_63_COLUMNS
    by_sub = {r["SubscriptionName"]: r for r in rows}

    # Normal INT96 row + DECIMAL(18,10) string exchange rate cast
    normal = by_sub["Sub Normal"]
    assert normal["Date"] == "2025-03-15"
    assert normal["BillingPeriodStartDate"] == "2025-03-01"
    assert normal["BillingPeriodEndDate"] == "2025-03-31"
    assert normal["ServicePeriodStartDate"] == "2025-03-01"
    assert normal["ServicePeriodEndDate"] == "2025-03-31"
    assert normal["ExchangeRatePricingToBilling"] == "5.1234567890"
    assert normal["ExchangeRate"] == "5.1234567890"

    # 0001-01-01 billingPeriod falls back to servicePeriod; blank exchange rate -> empty
    min_billing = by_sub["Sub MinBilling"]
    assert min_billing["Date"] == "2025-03-16"
    assert min_billing["BillingPeriodStartDate"] == "2025-03-01"
    assert min_billing["BillingPeriodEndDate"] == "2025-03-31"
    assert min_billing["ExchangeRatePricingToBilling"] == ""
    assert min_billing["ExchangeRate"] == ""

    # Both 0001-01-01 -> empty (never garbage 0001-01-01); malformed exchange rate -> TRY_CAST NULL
    both_min = by_sub["Sub BothMin"]
    assert both_min["BillingPeriodStartDate"] == ""
    assert both_min["BillingPeriodEndDate"] == ""
    assert both_min["ServicePeriodStartDate"] == ""
    assert both_min["ServicePeriodEndDate"] == ""
    assert both_min["ExchangeRatePricingToBilling"] == ""


def test_azure_65_mixed_case_mca_columns_map_to_63_with_derivations_and_null_plan_name(
    tmp_path: Path,
) -> None:
    """Exercise the full live-observed 65 mixed-case MCA 2021-10-01 Parquet wire schema."""
    run_dir = tmp_path / "run"
    rel = "datasets/usage_actual/2025-03/mca65.parquet"
    pq_path = run_dir / rel

    # 65 mixed-case columns matching Azure MCA 2021-10-01 Parquet (60 camelCase + 5 PascalCase
    # outliers: ProductId, ProductName, SubscriptionId, ResourceId, PayGPrice; PlanName absent).
    sql_65 = f"""
        SELECT
            'invoice-001' AS invoiceId,
            'previous-000' AS previousInvoiceId,
            '00000000-0000-0000-0000-000000000000' AS billingAccountId,
            'Synthetic Billing Account' AS billingAccountName,
            'bp-001' AS billingProfileId,
            'Main Billing Profile' AS billingProfileName,
            'is-001' AS invoiceSectionId,
            'Engineering' AS invoiceSectionName,
            '' AS resellerName,
            '' AS resellerMpnId,
            'CC-42' AS costCenter,
            TIMESTAMP '2025-03-01 00:00:00' AS billingPeriodEndDate,
            TIMESTAMP '2025-03-01 00:00:00' AS billingPeriodStartDate,
            TIMESTAMP '2025-03-01 00:00:00' AS servicePeriodEndDate,
            TIMESTAMP '2025-03-01 00:00:00' AS servicePeriodStartDate,
            TIMESTAMP '2025-03-10 00:00:00' AS date,
            'Compute' AS serviceFamily,
            'DZH318Z0BQ34' AS ProductId,
            'Virtual Machines Dsv5 Series' AS ProductName,
            'prod-order-id-1' AS productOrderId,
            'Azure Virtual Machines' AS productOrderName,
            'Microsoft.Compute' AS consumedService,
            '{SYNTH_METER_ID}' AS meterId,
            'D4s v5' AS meterName,
            'Virtual Machines' AS meterCategory,
            'Dsv5 Series' AS meterSubCategory,
            'US East' AS meterRegion,
            '1 Hour' AS unitOfMeasure,
            'eastus' AS resourceLocation,
            'eastus' AS resourceLocationNormalized,
            '{SYNTH_SUBSCRIPTION_ID}' AS SubscriptionId,
            'Prod Subscription' AS subscriptionName,
            '' AS resourceGroupName,
            '/subscriptions/{SYNTH_SUBSCRIPTION_ID}/resourceGroups/rg-from-id/providers/Microsoft.Compute/virtualMachines/vm-derived-01' AS ResourceId,
            '' AS resourceName,
            'Azure' AS publisherType,
            'Microsoft' AS publisherName,
            'Usage' AS chargeType,
            'UsageBased' AS frequency,
            'OnDemand' AS pricingModel,
            '{SYNTH_RESERVATION_ID}' AS reservationId,
            'RI-Compute-01' AS reservationName,
            '{SYNTH_BENEFIT_ID}' AS benefitId,
            'SP-Compute-01' AS benefitName,
            '1Year' AS term,
            CAST(24.0 AS DECIMAL(18,4)) AS quantity,
            CAST(0.192 AS DECIMAL(18,6)) AS unitPrice,
            CAST(0.150 AS DECIMAL(18,6)) AS effectivePrice,
            CAST(0.200 AS DECIMAL(18,6)) AS PayGPrice,
            CAST(3.60 AS DECIMAL(18,6)) AS costInBillingCurrency,
            CAST(3.60 AS DECIMAL(18,6)) AS costInPricingCurrency,
            CAST(3.60 AS DECIMAL(18,6)) AS costInUsd,
            CAST(4.80 AS DECIMAL(18,6)) AS paygCostInBillingCurrency,
            CAST(4.80 AS DECIMAL(18,6)) AS paygCostInUsd,
            'BRL' AS billingCurrency,
            'USD' AS pricingCurrency,
            '5.2500000000' AS exchangeRatePricingToBilling,
            TIMESTAMP '2025-03-01 00:00:00' AS exchangeRateDate,
            true AS isAzureCreditEligible,
            '{{"env":"prod","owner":"finops"}}' AS tags,
            '{{"vCPUs":4}}' AS additionalInfo,
            'info1' AS serviceInfo1,
            'info2' AS serviceInfo2,
            false AS partnerEarnedCreditApplied,
            CAST(0.0 AS DECIMAL(18,4)) AS partnerEarnedCreditRate
        UNION ALL
        SELECT
            'invoice-001', '', '00000000-0000-0000-0000-000000000000', 'Synthetic Billing Account',
            'bp-001', 'Main Billing Profile', 'is-001', 'Engineering', '', '', 'CC-42',
            TIMESTAMP '2025-03-31 00:00:00', TIMESTAMP '2025-03-01 00:00:00',
            TIMESTAMP '2025-03-31 00:00:00', TIMESTAMP '2025-03-01 00:00:00',
            TIMESTAMP '2025-03-11 00:00:00', 'Networking', 'DZH318Z0BQ99', 'Bandwidth',
            'prod-order-id-2', 'Azure Bandwidth', 'Microsoft.Network', '{SYNTH_METER_ID}',
            'Data Transfer Out', '', 'Inter-Region', 'US East', '1 GB', 'eastus', 'eastus',
            '{SYNTH_SUBSCRIPTION_ID}', 'Prod Subscription', 'rg-explicit',
            '/subscriptions/{SYNTH_SUBSCRIPTION_ID}/resourceGroups/rg-explicit/providers/Microsoft.Network/publicIPAddresses/pip-01',
            'pip-explicit', 'Azure', 'Microsoft', 'Usage', 'UsageBased', 'OnDemand',
            '', '', '', '', '', CAST(10.0 AS DECIMAL(18,4)), CAST(0.05 AS DECIMAL(18,6)),
            CAST(0.05 AS DECIMAL(18,6)), CAST(0.08 AS DECIMAL(18,6)), CAST(0.50 AS DECIMAL(18,6)),
            CAST(0.50 AS DECIMAL(18,6)), CAST(0.50 AS DECIMAL(18,6)), CAST(0.80 AS DECIMAL(18,6)),
            CAST(0.80 AS DECIMAL(18,6)), 'BRL', 'USD', '5.2500000000', TIMESTAMP '2025-03-01 00:00:00',
            false, '', '', '', '', false, CAST(0.0 AS DECIMAL(18,4))
    """
    size = write_parquet_from_sql(pq_path, sql_65)
    assert len(pq.read_schema(pq_path).names) == 65
    assert "PlanName" not in pq.read_schema(pq_path).names
    assert "planName" not in pq.read_schema(pq_path).names

    manifest = make_azure_manifest(
        [
            _make_dataset(
                "usage_actual",
                rel,
                size,
                billing_basis="actual",
                schema_profile="azure.export.actual_cost.2021_10_01",
                row_count=2,
            )
        ],
        contract_topology="mca",
        currency_codes=("BRL",),
    )
    manifest_path = write_manifest(run_dir, manifest)

    out_dir = tmp_path / "out"
    result = run_bridge(manifest_path, out_dir)
    assert result.outputs[0].column_count == 63
    assert result.outputs[0].row_count == 2
    assert result.outputs[0].total_cost == "4.100000000"

    header, rows = _read_csv_with_header(out_dir / "azure_usage_actual_v1_compat.csv")
    assert header == EXPECTED_AZURE_63_COLUMNS
    by_date = {r["Date"]: r for r in rows}

    r1 = by_date["2025-03-10"]
    assert r1["SubscriptionId"] == SYNTH_SUBSCRIPTION_ID
    assert r1["ServiceName"] == "Virtual Machines"
    assert r1["ResourceGroup"] == "rg-from-id"  # derived via regex from ResourceId
    assert r1["ResourceName"] == "vm-derived-01"  # derived from ResourceId tail
    assert r1["ResourceType"] == "Microsoft.Compute/virtualMachines"  # derived via regex
    assert r1["MeterSubcategory"] == "Dsv5 Series"  # meterSubCategory -> MeterSubcategory
    assert r1["Product"] == "Virtual Machines Dsv5 Series"  # ProductName -> Product
    assert r1["BillingCurrency"] == "BRL"  # billingCurrency -> BillingCurrency
    assert r1["Cost"] == "3.600000"
    assert r1["CostInUSD"] == "3.600000"  # costInUsd -> CostInUSD
    assert r1["PaygCostInUSD"] == "4.800000"  # paygCostInUsd -> PaygCostInUSD
    assert r1["PayGPrice"] == "0.200000"
    assert r1["MarketPrice"] == "0.200000"  # coalesced from PayGPrice
    assert r1["ExchangeRate"] == "5.2500000000"
    assert r1["ExchangeRatePricingToBilling"] == "5.2500000000"
    assert r1["Kind"] == "modern"  # derived from MCA topology
    assert r1["PlanName"] == ""  # projected NULL on MCA 2021-10-01
    assert r1["OfferId"] == ""  # EA-only
    assert r1["PartNumber"] == ""  # EA-only
    assert r1["BillingProfileId"] == "bp-001"
    assert r1["InvoiceSectionId"] == "is-001"
    assert r1["IsAzureCreditEligible"] == "true"
    assert r1["Tags"] == '{"env":"prod","owner":"finops"}'

    r2 = by_date["2025-03-11"]
    assert r2["ServiceName"] == "Microsoft.Network"  # blank meterCategory falls back to consumedService
    assert r2["ResourceGroup"] == "rg-explicit"
    assert r2["ResourceName"] == "pip-explicit"
    assert r2["ResourceType"] == "Microsoft.Network/publicIPAddresses"
    assert r2["Tags"] == "{}"  # blank tags normalize to {}


def test_azure_legacy_ea_aliases_and_direct_csv_mm_dd_yyyy_dates(tmp_path: Path) -> None:
    # 1. Legacy EA Parquet with older EA column names & unbraced Tags
    run_ea = tmp_path / "run_ea"
    rel_ea = "datasets/usage_actual/2025-03/ea.parquet"
    ea_size = write_parquet_from_sql(
        run_ea / rel_ea,
        f"""
        SELECT
            '{SYNTH_SUBSCRIPTION_ID}' AS SubscriptionGuid,
            'EA Sub' AS SubscriptionName,
            '03/20/2025' AS Date,
            'Storage' AS MeterCategory,
            'Microsoft.Storage' AS ConsumedService,
            CAST(75.5 AS DOUBLE) AS ExtendedCost,
            CAST(100.0 AS DOUBLE) AS ConsumedQuantity,
            'USD' AS BillingCurrency,
            '/subscriptions/{SYNTH_SUBSCRIPTION_ID}/resourceGroups/rg-ea/providers/Microsoft.Storage/storageAccounts/sa01' AS InstanceId,
            CAST(0.755 AS DOUBLE) AS ResourceRate,
            'General Block Blob' AS Product,
            'MS-AZR-0017P' AS OfferId,
            'PART-001' AS PartNumber,
            'EA Account 1' AS AccountName,
            'owner@example.com' AS AccountOwnerId,
            '"env":"staging","tier":"gold"' AS Tags,
            '01/01/0001' AS BillingPeriodStartDate,
            '01/01/0001' AS BillingPeriodEndDate,
            '03/01/2025' AS ServicePeriodStartDate,
            '03/31/2025' AS ServicePeriodEndDate,
            'True' AS IsAzureCreditEligible
        """,
    )
    m_ea = write_manifest(
        run_ea,
        make_azure_manifest(
            [
                _make_dataset(
                    "usage_actual",
                    rel_ea,
                    ea_size,
                    billing_basis="actual",
                    schema_profile="azure.export.actual_cost.2021_10_01",
                    row_count=1,
                )
            ],
            contract_topology="ea",
        ),
    )
    out_ea = tmp_path / "out_ea"
    run_bridge(m_ea, out_ea)
    header, rows = _read_csv_with_header(out_ea / "azure_usage_actual_v1_compat.csv")
    assert header == EXPECTED_AZURE_63_COLUMNS
    row = rows[0]
    assert row["SubscriptionId"] == SYNTH_SUBSCRIPTION_ID
    assert row["Date"] == "2025-03-20"
    assert row["Cost"] == "75.5"
    assert row["UsageQuantity"] == "100.0"
    assert row["EffectivePrice"] == "0.755"
    assert row["ResourceGroup"] == "rg-ea"
    assert row["ResourceName"] == "sa01"
    assert row["ResourceType"] == "Microsoft.Storage/storageAccounts"
    assert row["Product"] == "General Block Blob"
    assert row["OfferId"] == "MS-AZR-0017P"
    assert row["PartNumber"] == "PART-001"
    assert row["AccountName"] == "EA Account 1"
    assert row["AccountOwnerId"] == "owner@example.com"
    assert row["Kind"] == "legacy"
    assert row["Tags"] == '{"env":"staging","tier":"gold"}'
    assert row["BillingPeriodStartDate"] == "2025-03-01"
    assert row["BillingPeriodEndDate"] == "2025-03-31"
    assert row["IsAzureCreditEligible"] == "true"

    # 2. Direct-mode CSV (azure.direct.actual_cost.v2) with MM/DD/YYYY dates & extra direct columns
    run_direct = tmp_path / "run_direct"
    rel_csv = "datasets/usage_actual/2025-03/direct.csv"
    csv_path = run_direct / rel_csv
    csv_path.parent.mkdir(parents=True, exist_ok=True)
    csv_path.write_text(
        "SubscriptionId,subscriptionName,date,meterCategory,consumedService,costInBillingCurrency,"
        "quantity,billingCurrency,exchangeRatePricingToBilling,priceFactors,supplementalChargeDetails\n"
        f"{SYNTH_SUBSCRIPTION_ID},Direct Sub,03/25/2025,SQL Database,Microsoft.Sql,12.34,2,USD,1.0000000000,pf1,sc1\n",
        encoding="utf-8",
    )
    m_direct = write_manifest(
        run_direct,
        make_azure_manifest(
            [
                _make_dataset(
                    "usage_actual",
                    rel_csv,
                    csv_path.stat().st_size,
                    billing_basis="actual",
                    schema_profile="azure.direct.actual_cost.v2",
                    row_count=1,
                    fmt="csv",
                    compression="none",
                )
            ],
            contract_topology="mca",
        ),
    )
    out_direct = tmp_path / "out_direct"
    run_bridge(m_direct, out_direct)
    h_d, r_d = _read_csv_with_header(out_direct / "azure_usage_actual_v1_compat.csv")
    assert h_d == EXPECTED_AZURE_63_COLUMNS
    assert r_d[0]["Date"] == "2025-03-25"
    assert r_d[0]["ServiceName"] == "SQL Database"
    assert r_d[0]["Cost"] == "12.34"
    assert r_d[0]["ExchangeRatePricingToBilling"] == "1.0000000000"


def test_azure_rejects_contradictory_billing_basis_and_row_count_mismatch(tmp_path: Path) -> None:
    run_dir = tmp_path / "run"
    rel = "datasets/usage_actual/2025-03/part-000.parquet"
    size = write_parquet_from_sql(
        run_dir / rel,
        f"SELECT '{SYNTH_SUBSCRIPTION_ID}' AS SubscriptionId, CAST(1.0 AS DOUBLE) AS costInBillingCurrency",
    )

    # Contradictory billing_basis vs schema_profile
    bad_basis = write_manifest(
        run_dir,
        make_azure_manifest(
            [
                _make_dataset(
                    "usage_actual",
                    rel,
                    size,
                    billing_basis="amortized",
                    schema_profile="azure.export.actual_cost.2021_10_01",
                    row_count=1,
                )
            ]
        ),
    )
    with pytest.raises(ManifestValidationError):
        run_bridge(bad_basis, tmp_path / "out1")

    # Declared row_count mismatch
    bad_rows = write_manifest(
        run_dir,
        make_azure_manifest(
            [
                _make_dataset(
                    "usage_actual",
                    rel,
                    size,
                    billing_basis="actual",
                    schema_profile="azure.export.actual_cost.2021_10_01",
                    row_count=99,
                )
            ]
        ),
    )
    with pytest.raises(ReconciliationError):
        run_bridge(bad_rows, tmp_path / "out2")
