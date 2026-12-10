# SPDX-License-Identifier: Apache-2.0
#
# Copyright 2026 Intellibold. All rights reserved.
#
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

"""Bounded-memory (< 2 GB RAM) multi-million-row streaming test for ico-bridge."""

from __future__ import annotations

import json
import subprocess
import sys
from decimal import Decimal
from pathlib import Path

from conftest import (
    EXPECTED_AZURE_63_COLUMNS,
    SYNTH_SUBSCRIPTION_ID,
    make_azure_manifest,
    write_manifest,
    write_parquet_from_sql,
)

ROW_COUNT = 2_500_000
TWO_GIB_BYTES = 2 * 1024 * 1024 * 1024


def test_streaming_multi_million_row_parquet_stays_under_2gb_ram(tmp_path: Path) -> None:
    """Stream 2.5M synthetic Azure rows through run_bridge in an isolated subprocess under < 2 GiB RSS."""
    run_dir = tmp_path / "run_scale"
    out_dir = tmp_path / "out_scale"
    rel = "datasets/usage_actual/2025-03/part-2500k.parquet"
    pq_path = run_dir / rel

    # Independent closed-form expected Cost:
    # Each row i in [0, 2_500_000) has cost = ((i % 100) + 1) * 0.01
    # Sum of 1..100 is 5050 => per 100 rows = 50.50; 25,000 full blocks => 1,262,500.00.
    expected_total_cost = Decimal("1262500.000000000")

    size = write_parquet_from_sql(
        pq_path,
        f"""
        SELECT
            '{SYNTH_SUBSCRIPTION_ID}' AS SubscriptionId,
            'Synthetic Scale Sub' AS subscriptionName,
            TIMESTAMP '2025-03-01 00:00:00' + INTERVAL (i % 31) DAY AS date,
            'Virtual Machines' AS meterCategory,
            'Microsoft.Compute' AS consumedService,
            'rg-scale-' || (i % 8) AS resourceGroupName,
            CAST(((i % 100) + 1) * 0.01 AS DECIMAL(18,6)) AS costInBillingCurrency,
            CAST(1.0 AS DECIMAL(18,4)) AS quantity,
            'USD' AS billingCurrency,
            '1.0000000000' AS exchangeRatePricingToBilling,
            '/subscriptions/{SYNTH_SUBSCRIPTION_ID}/resourceGroups/rg-scale-' || (i % 8)
                || '/providers/Microsoft.Compute/virtualMachines/vm-' || (i % 1000) AS ResourceId,
            'Standard_D4s_v5' AS ProductName,
            'Dsv5 Series' AS meterSubCategory,
            TIMESTAMP '0001-01-01 00:00:00' AS billingPeriodStartDate,
            TIMESTAMP '0001-01-01 00:00:00' AS billingPeriodEndDate,
            TIMESTAMP '2025-03-01 00:00:00' AS servicePeriodStartDate,
            TIMESTAMP '2025-03-31 00:00:00' AS servicePeriodEndDate,
            true AS isAzureCreditEligible,
            '{{"env":"scale"}}' AS tags
        FROM range({ROW_COUNT}) AS t(i)
        """,
    )

    manifest = make_azure_manifest(
        [
            {
                "name": "usage_actual",
                "kind": "usage",
                "billing_basis": "actual",
                "invoice_reconcilable": True,
                "schema_profile": "azure.export.actual_cost.2021_10_01",
                "format": "parquet",
                "compression": "snappy",
                "status": "complete",
                "window_covered": {"start_month": "2025-03", "end_month": "2025-03"},
                "row_count": ROW_COUNT,
                "total_bytes": size,
                "file_count": 1,
                "files": [
                    {
                        "path": rel,
                        "period": "2025-03",
                        "bytes": size,
                        "row_count": ROW_COUNT,
                        "checksum": {"algorithm": "content_md5", "value": "synthetic-scale=="},
                    }
                ],
            }
        ]
    )
    manifest_path = write_manifest(run_dir, manifest)

    # Execute run_bridge in a fresh child process so peak RSS (ru_maxrss + Linux VmHWM)
    # measures strictly the bridge execution, with DuckDB memory_limit enforced at 512MB.
    probe_script = f"""
import json, platform, resource, sys
from pathlib import Path
from ico_bridge import BridgeOptions, run_bridge

res = run_bridge(
    Path({str(manifest_path)!r}),
    Path({str(out_dir)!r}),
    BridgeOptions(memory_limit="512MB", threads=2),
)
ru = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
# Linux reports ru_maxrss in KiB; macOS reports bytes.
peak_rss_bytes = ru if platform.system() == "Darwin" else ru * 1024

vm_hwm_bytes = None
status_path = Path("/proc/self/status")
if status_path.is_file():
    for line in status_path.read_text(encoding="utf-8").splitlines():
        if line.startswith("VmHWM:"):
            parts = line.split()
            if len(parts) >= 2 and parts[1].isdigit():
                vm_hwm_bytes = int(parts[1]) * 1024

print(json.dumps({{
    "row_count": res.outputs[0].row_count,
    "column_count": res.outputs[0].column_count,
    "total_cost": res.outputs[0].total_cost,
    "peak_rss_bytes": peak_rss_bytes,
    "vm_hwm_bytes": vm_hwm_bytes,
}}))
"""
    proc = subprocess.run(
        [sys.executable, "-c", probe_script],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, f"Subprocess failed:\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"

    metrics = json.loads(proc.stdout.strip().splitlines()[-1])
    assert metrics["row_count"] == ROW_COUNT
    assert metrics["column_count"] == 63
    assert Decimal(metrics["total_cost"]) == expected_total_cost
    assert metrics["peak_rss_bytes"] < TWO_GIB_BYTES, (
        f"Bridge peak RSS exceeded 2 GiB ceiling: {metrics['peak_rss_bytes'] / (1024**2):.1f} MiB"
    )
    if metrics["vm_hwm_bytes"] is not None:
        assert metrics["vm_hwm_bytes"] < TWO_GIB_BYTES, (
            f"Bridge VmHWM exceeded 2 GiB ceiling: {metrics['vm_hwm_bytes'] / (1024**2):.1f} MiB"
        )

    csv_path = out_dir / "azure_usage_actual_v1_compat.csv"
    assert csv_path.is_file()
    with csv_path.open("r", encoding="utf-8") as fh:
        header = fh.readline().rstrip("\r\n").split(",")
    assert header == EXPECTED_AZURE_63_COLUMNS
