# SPDX-License-Identifier: Apache-2.0
#
# Copyright 2026 Intellibold. All rights reserved.
#
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

"""Core run_bridge(manifest_path, output_dir, options) seam."""

from __future__ import annotations

import json
import re
import tempfile
from pathlib import Path
from typing import Optional, Union

import duckdb

from ico_bridge.errors import BridgeUsageError
from ico_bridge.handlers import BridgeContext, get_handler
from ico_bridge.manifest import (
    CHANNEL_PARTNER_BANNER,
    load_manifest,
    resolve_and_verify_datasets,
    validate_manifest_and_gates,
)
from ico_bridge.mapping import load_mapping_spec
from ico_bridge.models import BridgeOptions, BridgeResult

_MEMORY_LIMIT_RE = re.compile(r"^\s*(\d+(?:\.\d+)?)\s*(B|KB|KiB|MB|MiB|GB|GiB)\s*$", re.IGNORECASE)
_UNIT_MULTIPLIERS = {
    "b": 1,
    "kb": 1000,
    "kib": 1024,
    "mb": 1000 * 1000,
    "mib": 1024 * 1024,
    "gb": 1000 * 1000 * 1000,
    "gib": 1024 * 1024 * 1024,
}
MAX_MEMORY_LIMIT_BYTES = 2 * 1024 * 1024 * 1024  # Strict < 2 GiB ceiling


def _validate_memory_limit(memory_limit: str) -> str:
    match = _MEMORY_LIMIT_RE.match(memory_limit)
    if not match:
        raise BridgeUsageError(
            f"Invalid memory_limit {memory_limit!r}; expected e.g. '1536MB' or '1GB'."
        )
    amount = float(match.group(1))
    unit = match.group(2).lower()
    total_bytes = int(amount * _UNIT_MULTIPLIERS[unit])
    if total_bytes <= 0 or total_bytes >= MAX_MEMORY_LIMIT_BYTES:
        raise BridgeUsageError(
            f"memory_limit {memory_limit!r} must be strictly > 0 and < 2 GiB "
            f"(received {total_bytes} bytes)."
        )
    return f"{match.group(1)}{match.group(2).upper()}"


def run_bridge(
    manifest_path: Union[str, Path],
    output_dir: Union[str, Path],
    options: Optional[BridgeOptions] = None,
) -> BridgeResult:
    """Execute the operator bridge for a v2 manifest.json into output_dir.

    Enforces:
    1. Manifest v2 structural validation and fail-fast canonical schema_profile dispatch.
    2. Channel Partner gate whenever scope.commercial_pricing_valid is false.
    3. Strict manifest-enumerated file loading (ignoring orphaned files), file.bytes check,
       and local streaming sha256 verification when declared.
    4. Bounded-memory (< 2 GB) DuckDB streaming execution delegated to the registered
       HyperscalerHandler for manifest.hyperscaler.
    """
    opts = options if options is not None else BridgeOptions()
    validated_mem = _validate_memory_limit(opts.memory_limit)
    if opts.threads is not None and opts.threads <= 0:
        raise BridgeUsageError(f"threads must be a positive integer, got {opts.threads!r}.")

    m_path = Path(manifest_path)
    out_dir = Path(output_dir)

    # Ensure built-in handlers are registered before dispatch.
    from ico_bridge.handlers import register_builtin_handlers

    register_builtin_handlers()

    manifest = load_manifest(m_path)
    hyperscaler, is_channel_partner, commercial_pricing_valid = validate_manifest_and_gates(
        manifest, opts
    )
    handler = get_handler(hyperscaler)

    mapping_spec = load_mapping_spec()
    hyperscaler_spec = (mapping_spec.get("hyperscalers") or {}).get(hyperscaler, {})

    resolved_datasets = resolve_and_verify_datasets(manifest, m_path.parent)

    out_dir.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="ico_bridge_tmp_") as spill_dir:
        con = duckdb.connect(database=":memory:")
        try:
            con.execute(f"SET memory_limit = '{validated_mem}'")
            con.execute("SET preserve_insertion_order = false")
            escaped_spill = spill_dir.replace("'", "''")
            con.execute(f"SET temp_directory = '{escaped_spill}'")
            if opts.threads is not None:
                con.execute(f"SET threads = {int(opts.threads)}")

            ctx = BridgeContext(
                manifest=manifest,
                manifest_dir=m_path.parent.resolve(),
                output_dir=out_dir,
                datasets=resolved_datasets,
                hyperscaler_spec=hyperscaler_spec,
                options=opts,
                con=con,
            )
            hs_result = handler.run(ctx)
        finally:
            con.close()

    cp_active = is_channel_partner or (not commercial_pricing_valid)
    cp_banner = CHANNEL_PARTNER_BANNER if cp_active else None
    tool_block = manifest.get("tool") if isinstance(manifest.get("tool"), dict) else {}

    rec_hints = (
        dict(manifest["reconciliation_hints"])
        if isinstance(manifest.get("reconciliation_hints"), dict)
        else None
    )

    summary_path: Optional[Path] = None
    result = BridgeResult(
        hyperscaler=hyperscaler,
        customer_id=str(manifest.get("customer_id", "")),
        run_id=str(tool_block.get("run_id", "")),
        manifest_status=str(manifest.get("status", "")),
        spec_version=str(mapping_spec.get("spec_version", "1.0")),
        commercial_pricing_valid=commercial_pricing_valid,
        is_channel_partner=is_channel_partner,
        channel_partner_acknowledged=cp_active and opts.allow_channel_partner,
        channel_partner_banner=cp_banner,
        outputs=hs_result.outputs,
        dataset_actions=hs_result.dataset_actions,
        tie_out_checks=hs_result.tie_out_checks,
        warnings=hs_result.warnings,
        limitations=tuple(manifest.get("limitations") or ()),
        coverage_gaps=tuple(manifest.get("coverage_gaps") or ()),
        summary_path=None,
        reconciliation_hints=rec_hints,
    )

    if opts.write_summary:
        summary_path = out_dir / "reconciliation_summary.json"
        summary_path.write_text(
            json.dumps(result.to_summary_dict(), indent=2) + "\n",
            encoding="utf-8",
        )
        result = BridgeResult(
            hyperscaler=result.hyperscaler,
            customer_id=result.customer_id,
            run_id=result.run_id,
            manifest_status=result.manifest_status,
            spec_version=result.spec_version,
            commercial_pricing_valid=result.commercial_pricing_valid,
            is_channel_partner=result.is_channel_partner,
            channel_partner_acknowledged=result.channel_partner_acknowledged,
            channel_partner_banner=result.channel_partner_banner,
            outputs=result.outputs,
            dataset_actions=result.dataset_actions,
            tie_out_checks=result.tie_out_checks,
            warnings=result.warnings,
            limitations=result.limitations,
            coverage_gaps=result.coverage_gaps,
            summary_path=summary_path,
            reconciliation_hints=result.reconciliation_hints,
        )

    return result
