# SPDX-License-Identifier: Apache-2.0
#
# Copyright 2026 Intellibold. All rights reserved.
#
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

"""CLI subprocess contract tests and #39 mapping-spec / handler extension-point tests."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import pytest

from ico_bridge import (
    SCHEMA_PROFILES,
    SCHEMA_PROFILES_BY_HYPERSCALER,
    UnsupportedHyperscalerError,
    __version__,
    load_mapping_spec,
    run_bridge,
)
from ico_bridge.handlers import (
    BridgeContext,
    _HANDLERS,
    register_handler,
    registered_hyperscalers,
)
from ico_bridge.models import HyperscalerResult, TieOutCheck
from conftest import (
    EXPECTED_AZURE_63_COLUMNS,
    SYNTH_SUBSCRIPTION_ID,
    make_azure_manifest,
    write_manifest,
    write_parquet_from_sql,
)


def _run_cli(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-m", "ico_bridge", *args],
        capture_output=True,
        text=True,
        check=False,
    )


def test_cli_version_and_end_to_end_exit_codes(tmp_path: Path) -> None:
    ver = _run_cli("--version")
    assert ver.returncode == 0
    assert __version__ in ver.stdout

    run_dir = tmp_path / "run"
    rel = "datasets/usage_actual/2025-03/part-000.parquet"
    size = write_parquet_from_sql(
        run_dir / rel,
        f"SELECT '{SYNTH_SUBSCRIPTION_ID}' AS SubscriptionId, "
        "TIMESTAMP '2025-03-10 00:00:00' AS date, "
        "CAST(25.0 AS DECIMAL(18,6)) AS costInBillingCurrency",
    )
    ds = {
        "name": "usage_actual",
        "kind": "usage",
        "billing_basis": "actual",
        "invoice_reconcilable": True,
        "schema_profile": "azure.export.actual_cost.2021_10_01",
        "format": "parquet",
        "compression": "snappy",
        "status": "complete",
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

    # Normal run -> exit 0
    m_ok = write_manifest(run_dir, make_azure_manifest([ds]))
    out_ok = tmp_path / "out_ok"
    res_ok = _run_cli("--manifest", str(m_ok), "--output-dir", str(out_ok))
    assert res_ok.returncode == 0, res_ok.stderr
    assert (out_ok / "azure_usage_actual_v1_compat.csv").is_file()
    assert (out_ok / "reconciliation_summary.json").is_file()

    # Memory limit >= 2GB rejected -> exit 2
    res_mem = _run_cli(
        "--manifest", str(m_ok), "--output-dir", str(tmp_path / "out_mem"), "--memory-limit", "3GB"
    )
    assert res_mem.returncode == 2

    # Channel Partner manifest -> exit 2 without flag, exit 0 with --allow-channel-partner
    m_cp = write_manifest(
        tmp_path / "run_cp",
        make_azure_manifest(
            [ds],
            contract_topology="csp",
            is_channel_partner=True,
            commercial_pricing_valid=False,
        ),
    )
    # Copy parquet into run_cp
    cp_pq = tmp_path / "run_cp" / rel
    cp_pq.parent.mkdir(parents=True, exist_ok=True)
    cp_pq.write_bytes((run_dir / rel).read_bytes())

    res_cp_block = _run_cli("--manifest", str(m_cp), "--output-dir", str(tmp_path / "out_cp_block"))
    assert res_cp_block.returncode == 2
    assert "--allow-channel-partner" in res_cp_block.stderr

    res_cp_ok = _run_cli(
        "--manifest",
        str(m_cp),
        "--output-dir",
        str(tmp_path / "out_cp_ok"),
        "--allow-channel-partner",
    )
    assert res_cp_ok.returncode == 0, res_cp_ok.stderr

    # Missing file on disk -> exit 1 (integrity error)
    (tmp_path / "run_cp" / rel).unlink()
    res_missing = _run_cli(
        "--manifest",
        str(m_cp),
        "--output-dir",
        str(tmp_path / "out_cp_missing"),
        "--allow-channel-partner",
    )
    assert res_missing.returncode == 1


def test_declarative_mapping_spec_and_vendored_registries_contract() -> None:
    spec = load_mapping_spec()
    assert spec["spec_version"] == "1.0"
    assert spec["manifest_schema_version"] == "2.0"

    azure_spec = spec["hyperscalers"]["azure"]
    cols = azure_spec["target_schemas"]["03_azure_ingestion"]["columns"]
    assert len(cols) == 63
    assert [c["target"] for c in cols] == EXPECTED_AZURE_63_COLUMNS
    assert azure_spec["anti_double_counting"]["separate_output_per_basis"] is True
    assert ["actual", "amortized"] in azure_spec["anti_double_counting"]["exclusive_billing_bases"]

    # Canonical 20 schema_profile IDs vendored inside bridge/ (8 Azure + 6 GCP + 6 AWS).
    assert len(SCHEMA_PROFILES) == 20
    assert len(SCHEMA_PROFILES_BY_HYPERSCALER["azure"]) == 8
    assert len(SCHEMA_PROFILES_BY_HYPERSCALER["gcp"]) == 6
    assert len(SCHEMA_PROFILES_BY_HYPERSCALER["aws"]) == 6

    # Bridge runtime code must remain strictly isolated from collector scripts and tests/ harness.
    src_root = Path(__file__).resolve().parent.parent / "src"
    for py_file in sorted(src_root.rglob("*.py")):
        source = py_file.read_text(encoding="utf-8")
        assert "from tests" not in source and "import tests" not in source, (
            f"{py_file} must not import from root tests/ harness"
        )
        assert "from scripts" not in source and "import scripts" not in source, (
            f"{py_file} must not import from collector scripts/"
        )


def test_empty_azure_dataset_emits_header_only_63_col_csv(tmp_path: Path) -> None:
    run_dir = tmp_path / "run_empty"
    out_dir = tmp_path / "out_empty"
    empty_ds = {
        "name": "usage_actual",
        "kind": "usage",
        "billing_basis": "actual",
        "invoice_reconcilable": True,
        "schema_profile": "azure.export.actual_cost.2021_10_01",
        "format": "parquet",
        "compression": "snappy",
        "status": "empty",
        "window_covered": {"start_month": "2025-03", "end_month": "2025-03"},
        "row_count": 0,
        "total_bytes": 0,
        "file_count": 0,
        "files": [],
    }
    m_path = write_manifest(run_dir, make_azure_manifest([empty_ds]))
    result = run_bridge(m_path, out_dir)
    assert result.outputs[0].row_count == 0
    assert result.outputs[0].column_count == 63
    lines = (out_dir / "azure_usage_actual_v1_compat.csv").read_text(encoding="utf-8").splitlines()
    assert len(lines) == 1
    assert lines[0].split(",") == EXPECTED_AZURE_63_COLUMNS


def test_handler_registry_extension_point_for_gcp_and_aws(tmp_path: Path) -> None:
    """Verify all three built-in handlers register cleanly and custom handlers can override via register_handler()."""
    from ico_bridge.handlers import get_handler, register_builtin_handlers

    register_builtin_handlers()
    assert set(registered_hyperscalers()) >= {"azure", "gcp", "aws"}

    with pytest.raises(UnsupportedHyperscalerError) as exc_info:
        get_handler("unregistered-cloud")
    assert exc_info.value.exit_code == 2

    run_dir = tmp_path / "run_gcp"
    out_dir = tmp_path / "out_gcp"
    rel = "datasets/billing_detailed/2025-03/part-000.parquet"
    size = write_parquet_from_sql(run_dir / rel, "SELECT '202503' AS invoice_month, 10.0 AS cost_exact")
    gcp_manifest = make_azure_manifest(
        [
            {
                "name": "billing_detailed",
                "kind": "usage",
                "billing_basis": "actual",
                "invoice_reconcilable": True,
                "schema_profile": "gcp.billing.detailed.v2",
                "format": "parquet",
                "compression": "snappy",
                "status": "complete",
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
                        "checksum": {"algorithm": "crc32c", "value": "AAAAAA=="},
                    }
                ],
            }
        ],
        hyperscaler="gcp",
    )
    m_path = write_manifest(run_dir, gcp_manifest)

    # Registering a custom handler via register_handler() dispatches through run_bridge cleanly.
    class _StubGcpHandler:
        hyperscaler = "gcp"

        def run(self, ctx: BridgeContext) -> HyperscalerResult:
            return HyperscalerResult(
                outputs=(),
                dataset_actions={"billing_detailed": "stub_validated"},
                tie_out_checks=(
                    TieOutCheck(name="gcp_stub", status="pass", message="dispatched"),
                ),
            )

    original = _HANDLERS.get("gcp")
    register_handler(_StubGcpHandler())
    try:
        result = run_bridge(m_path, out_dir)
        assert result.hyperscaler == "gcp"
        assert result.dataset_actions["billing_detailed"] == "stub_validated"
        summary = json.loads((out_dir / "reconciliation_summary.json").read_text(encoding="utf-8"))
        assert summary["tie_out_checks"][0]["name"] == "gcp_stub"
    finally:
        if original is not None:
            _HANDLERS["gcp"] = original
        else:
            _HANDLERS.pop("gcp", None)
