# SPDX-License-Identifier: Apache-2.0
#
# Copyright 2026 Intellibold. All rights reserved.
#
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

"""Contract tests for manifest gates, fail-fast schema_profile validation, and file integrity."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from ico_bridge import (
    BridgeIntegrityError,
    BridgeOptions,
    ChannelPartnerGateError,
    ManifestValidationError,
    UnknownSchemaProfileError,
    run_bridge,
)
from conftest import (
    SYNTH_SUBSCRIPTION_ID,
    make_azure_manifest,
    sha256_file,
    write_manifest,
    write_parquet_from_sql,
)


def _minimal_azure_parquet_sql(cost: float = 10.5) -> str:
    return f"""
        SELECT
            '{SYNTH_SUBSCRIPTION_ID}' AS SubscriptionId,
            'Synthetic Sub' AS subscriptionName,
            TIMESTAMP '2025-03-15 00:00:00' AS date,
            'Virtual Machines' AS meterCategory,
            'Microsoft.Compute' AS consumedService,
            'rg-synth' AS resourceGroupName,
            CAST({cost} AS DECIMAL(18,6)) AS costInBillingCurrency,
            CAST(1.0 AS DECIMAL(18,4)) AS quantity,
            'USD' AS billingCurrency,
            '1.0000000000' AS exchangeRatePricingToBilling,
            '/subscriptions/{SYNTH_SUBSCRIPTION_ID}/resourceGroups/rg-synth/providers/Microsoft.Compute/virtualMachines/vm-01' AS ResourceId,
            'Standard_D4s_v5' AS ProductName
    """


def _dataset_entry(
    rel_path: str,
    size: int,
    *,
    name: str = "usage_actual",
    kind: str = "usage",
    billing_basis: str | None = "actual",
    schema_profile: str = "azure.export.actual_cost.2021_10_01",
    fmt: str = "parquet",
    compression: str = "snappy",
    row_count: int = 1,
    checksum_algo: str = "content_md5",
    checksum_value: str = "synthetic-md5==",
) -> dict:
    return {
        "name": name,
        "kind": kind,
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
                "checksum": {
                    "algorithm": checksum_algo,
                    "value": checksum_value,
                },
            }
        ],
    }


def test_unrecognized_schema_profile_fails_fast_before_writing_output(tmp_path: Path) -> None:
    run_dir = tmp_path / "run"
    out_dir = tmp_path / "out"
    rel = "datasets/usage_actual/2025-03/part-000.parquet"
    size = write_parquet_from_sql(run_dir / rel, _minimal_azure_parquet_sql())

    manifest = make_azure_manifest(
        [_dataset_entry(rel, size, schema_profile="azure_cost_export_actual_2021_10_01")]
    )
    manifest_path = write_manifest(run_dir, manifest)

    with pytest.raises(UnknownSchemaProfileError) as exc_info:
        run_bridge(manifest_path, out_dir)

    assert exc_info.value.exit_code == 2
    assert "azure_cost_export_actual_2021_10_01" in str(exc_info.value)
    assert not (out_dir / "azure_usage_actual_v1_compat.csv").exists()


def test_cross_hyperscaler_schema_profile_rejected_fail_fast(tmp_path: Path) -> None:
    run_dir = tmp_path / "run"
    out_dir = tmp_path / "out"
    rel = "datasets/usage_actual/2025-03/part-000.parquet"
    size = write_parquet_from_sql(run_dir / rel, _minimal_azure_parquet_sql())

    manifest = make_azure_manifest(
        [_dataset_entry(rel, size, schema_profile="gcp.billing.detailed.v2")]
    )
    manifest_path = write_manifest(run_dir, manifest)

    with pytest.raises(UnknownSchemaProfileError) as exc_info:
        run_bridge(manifest_path, out_dir)

    assert exc_info.value.exit_code == 2


def test_channel_partner_gate_blocks_without_flag_and_allows_with_banner(tmp_path: Path) -> None:
    run_dir = tmp_path / "run"
    out_dir_blocked = tmp_path / "out_blocked"
    out_dir_allowed = tmp_path / "out_allowed"
    rel = "datasets/usage_actual/2025-03/part-000.parquet"
    size = write_parquet_from_sql(run_dir / rel, _minimal_azure_parquet_sql())

    limitation = {
        "code": "AZURE_CSP_COST_VISIBILITY_RETAIL_ONLY",
        "severity": "critical",
        "dataset": "usage_actual",
        "message": "CSP subscription exposes retail/pro-forma pricing only.",
        "doc_anchor": "azure-csp-cost-visibility-retail-only",
    }
    manifest = make_azure_manifest(
        [_dataset_entry(rel, size)],
        contract_topology="csp",
        is_channel_partner=True,
        commercial_pricing_valid=False,
        limitations=[limitation],
    )
    manifest_path = write_manifest(run_dir, manifest)

    with pytest.raises(ChannelPartnerGateError) as exc_info:
        run_bridge(manifest_path, out_dir_blocked)

    assert exc_info.value.exit_code == 2
    assert "--allow-channel-partner" in str(exc_info.value)
    assert not (out_dir_blocked / "azure_usage_actual_v1_compat.csv").exists()

    result = run_bridge(
        manifest_path,
        out_dir_allowed,
        BridgeOptions(allow_channel_partner=True),
    )
    assert result.commercial_pricing_valid is False
    assert result.channel_partner_acknowledged is True
    assert result.channel_partner_banner is not None
    assert "CHANNEL PARTNER" in result.channel_partner_banner.upper()
    assert result.limitations == (limitation,)
    assert result.summary_path is not None and result.summary_path.is_file()
    summary = json.loads(result.summary_path.read_text(encoding="utf-8"))
    assert summary["commercial_pricing_valid"] is False
    assert summary["limitations"] == [limitation]


def test_orphaned_parquet_file_not_enumerated_in_manifest_is_ignored(tmp_path: Path) -> None:
    run_dir = tmp_path / "run"
    out_dir = tmp_path / "out"
    rel = "datasets/usage_actual/2025-03/part-000.parquet"
    size = write_parquet_from_sql(run_dir / rel, _minimal_azure_parquet_sql(cost=42.0))
    # Orphaned Parquet file placed in the same partition folder must be ignored.
    orphan = run_dir / "datasets/usage_actual/2025-03/orphan-999.parquet"
    write_parquet_from_sql(orphan, _minimal_azure_parquet_sql(cost=999999.0))

    manifest = make_azure_manifest([_dataset_entry(rel, size)])
    manifest_path = write_manifest(run_dir, manifest)

    result = run_bridge(manifest_path, out_dir)
    assert len(result.outputs) == 1
    assert result.outputs[0].row_count == 1
    assert result.outputs[0].total_cost == "42.000000000"


def test_file_bytes_mismatch_fails_with_integrity_error(tmp_path: Path) -> None:
    run_dir = tmp_path / "run"
    out_dir = tmp_path / "out"
    rel = "datasets/usage_actual/2025-03/part-000.parquet"
    size = write_parquet_from_sql(run_dir / rel, _minimal_azure_parquet_sql())

    manifest = make_azure_manifest([_dataset_entry(rel, size + 123)])
    manifest_path = write_manifest(run_dir, manifest)

    with pytest.raises(BridgeIntegrityError) as exc_info:
        run_bridge(manifest_path, out_dir)

    assert exc_info.value.exit_code == 1
    assert "bytes" in str(exc_info.value).lower()


def test_local_sha256_verified_on_small_supplements(tmp_path: Path) -> None:
    run_dir = tmp_path / "run"
    out_dir = tmp_path / "out"
    rel_usage = "datasets/usage_actual/2025-03/part-000.parquet"
    usage_size = write_parquet_from_sql(run_dir / rel_usage, _minimal_azure_parquet_sql())

    rel_supp = "datasets/commitment_inventory/inventory.jsonl"
    supp_path = run_dir / rel_supp
    supp_path.parent.mkdir(parents=True, exist_ok=True)
    supp_path.write_text('{"reservationOrderId":"00000000-0000-0000-0000-000000000000"}\n', encoding="utf-8")
    supp_size = supp_path.stat().st_size
    good_sha = sha256_file(supp_path)

    bad_manifest = make_azure_manifest(
        [
            _dataset_entry(rel_usage, usage_size),
            _dataset_entry(
                rel_supp,
                supp_size,
                name="commitment_inventory",
                kind="commitments",
                billing_basis=None,
                schema_profile="azure.commitment.inventory.v2",
                fmt="jsonl",
                compression="none",
                row_count=1,
                checksum_algo="sha256",
                checksum_value="0" * 64,
            ),
        ]
    )
    bad_manifest_path = write_manifest(run_dir, bad_manifest)
    with pytest.raises(BridgeIntegrityError) as exc_info:
        run_bridge(bad_manifest_path, out_dir)
    assert "sha256" in str(exc_info.value).lower()

    good_manifest = make_azure_manifest(
        [
            _dataset_entry(rel_usage, usage_size),
            _dataset_entry(
                rel_supp,
                supp_size,
                name="commitment_inventory",
                kind="commitments",
                billing_basis=None,
                schema_profile="azure.commitment.inventory.v2",
                fmt="jsonl",
                compression="none",
                row_count=1,
                checksum_algo="sha256",
                checksum_value=good_sha,
            ),
        ]
    )
    good_manifest_path = write_manifest(run_dir, good_manifest)
    result = run_bridge(good_manifest_path, out_dir)
    assert result.dataset_actions["commitment_inventory"] == "validated_auxiliary"


def test_path_traversal_in_manifest_is_rejected(tmp_path: Path) -> None:
    run_dir = tmp_path / "run"
    out_dir = tmp_path / "out"
    escaped = tmp_path / "outside.parquet"
    size = write_parquet_from_sql(escaped, _minimal_azure_parquet_sql())

    manifest = make_azure_manifest([_dataset_entry("../outside.parquet", size)])
    manifest_path = write_manifest(run_dir, manifest)

    with pytest.raises(ManifestValidationError) as exc_info:
        run_bridge(manifest_path, out_dir)
    assert exc_info.value.exit_code == 2


@pytest.mark.parametrize("bad_period", [None, "", "unbilled", "2025-13", "202503"])
def test_null_or_ill_formed_file_period_is_rejected(tmp_path: Path, bad_period: object) -> None:
    run_dir = tmp_path / "run"
    out_dir = tmp_path / "out"
    rel = "datasets/usage_actual/2025-03/part-000.parquet"
    size = write_parquet_from_sql(run_dir / rel, _minimal_azure_parquet_sql())

    ds = _dataset_entry(rel, size)
    ds["files"][0]["period"] = bad_period
    manifest = make_azure_manifest([ds])
    manifest_path = write_manifest(run_dir, manifest)

    with pytest.raises(ManifestValidationError) as exc_info:
        run_bridge(manifest_path, out_dir)
    assert exc_info.value.exit_code == 2
    assert "period" in str(exc_info.value).lower()


@pytest.mark.parametrize(
    "bad_path",
    [
        "/datasets/usage_actual/2025-03/part-000.parquet",
        "../outside.parquet",
        "datasets/usage_actual/../other/part-000.parquet",
        "prefix/run-1/datasets/usage_actual/2025-03/part-000.parquet",
        "datasets/wrong_dataset/2025-03/part-000.parquet",
        "datasets/usage_actual/",
        "datasets\\usage_actual\\2025-03\\part-000.parquet",
    ],
)
def test_file_path_must_be_relative_no_traversal_and_under_datasets_prefix(
    tmp_path: Path, bad_path: str
) -> None:
    run_dir = tmp_path / "run"
    out_dir = tmp_path / "out"
    manifest = make_azure_manifest([_dataset_entry(bad_path, 128)])
    manifest_path = write_manifest(run_dir, manifest)

    with pytest.raises(ManifestValidationError) as exc_info:
        run_bridge(manifest_path, out_dir)
    assert exc_info.value.exit_code == 2
    assert "path" in str(exc_info.value).lower()
