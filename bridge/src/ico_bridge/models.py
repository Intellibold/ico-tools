# SPDX-License-Identifier: Apache-2.0
#
# Copyright 2026 Intellibold. All rights reserved.
#
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

"""Public data models for the run_bridge seam and Hyperscaler handler extension point."""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple


@dataclass(frozen=True)
class BridgeOptions:
    """Configuration options passed to run_bridge(manifest_path, output_dir, options)."""

    include_amortized: bool = False
    allow_channel_partner: bool = False
    memory_limit: str = "1536MB"
    threads: Optional[int] = None
    strict: bool = False
    write_summary: bool = True


@dataclass(frozen=True)
class ResolvedFile:
    """A manifest-enumerated data file validated on local disk."""

    relative_path: str
    path: Path
    period: Optional[str]
    expected_bytes: Optional[int]
    actual_bytes: int
    row_count: Optional[int]
    checksum_algorithm: Optional[str]
    checksum_value: Optional[str]
    sha256_verified: bool = False


@dataclass(frozen=True)
class ResolvedDataset:
    """A manifest dataset paired with its strictly manifest-enumerated local files."""

    name: str
    kind: str
    billing_basis: Optional[str]
    invoice_reconcilable: bool
    schema_profile: str
    format: str
    compression: str
    status: str
    declared_row_count: Optional[int]
    files: Tuple[ResolvedFile, ...]
    raw: Dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class OutputArtifact:
    """Describes an output file emitted by the bridge."""

    role: str
    path: Path
    billing_basis: Optional[str]
    schema_profiles: Tuple[str, ...]
    row_count: int
    column_count: int
    total_cost: Optional[str] = None


@dataclass(frozen=True)
class TieOutCheck:
    """A single reconciliation check emitted into the Reconciliation Sign-Off Pack summary."""

    name: str
    status: str  # "pass" | "warn" | "fail" | "skipped"
    message: str
    details: Dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class HyperscalerResult:
    """Return value from a registered HyperscalerHandler."""

    outputs: Tuple[OutputArtifact, ...] = ()
    dataset_actions: Dict[str, str] = field(default_factory=dict)
    tie_out_checks: Tuple[TieOutCheck, ...] = ()
    warnings: Tuple[str, ...] = ()


@dataclass(frozen=True)
class BridgeResult:
    """Structured result returned by run_bridge(manifest_path, output_dir, options)."""

    hyperscaler: str
    customer_id: str
    run_id: str
    manifest_status: str
    spec_version: str
    commercial_pricing_valid: bool
    is_channel_partner: bool
    channel_partner_acknowledged: bool
    channel_partner_banner: Optional[str]
    outputs: Tuple[OutputArtifact, ...]
    dataset_actions: Dict[str, str]
    tie_out_checks: Tuple[TieOutCheck, ...]
    warnings: Tuple[str, ...]
    limitations: Tuple[Dict[str, Any], ...]
    coverage_gaps: Tuple[Dict[str, Any], ...]
    summary_path: Optional[Path] = None
    reconciliation_hints: Optional[Dict[str, Any]] = None

    def _overall_sign_off_status(self) -> str:
        if any(c.status == "fail" for c in self.tie_out_checks):
            return "fail"
        if (
            any(c.status == "warn" for c in self.tie_out_checks)
            or self.channel_partner_banner is not None
            or bool(self.warnings)
            or bool(self.coverage_gaps)
            or any(
                isinstance(lim, dict) and lim.get("severity") in ("warning", "critical")
                for lim in self.limitations
            )
        ):
            return "warn"
        return "pass"

    def to_summary_dict(self) -> Dict[str, Any]:
        """Serialize into a JSON-compatible Reconciliation Sign-Off Pack check summary."""
        serialized_checks = [
            {
                "name": c.name,
                "status": c.status,
                "message": c.message,
                "details": dict(c.details),
            }
            for c in self.tie_out_checks
        ]
        limitations_list = list(self.limitations)
        coverage_gaps_list = list(self.coverage_gaps)
        return {
            "spec_version": self.spec_version,
            "hyperscaler": self.hyperscaler,
            "customer_id": self.customer_id,
            "run_id": self.run_id,
            "manifest_status": self.manifest_status,
            "commercial_pricing_valid": self.commercial_pricing_valid,
            "is_channel_partner": self.is_channel_partner,
            "channel_partner_acknowledged": self.channel_partner_acknowledged,
            "channel_partner_banner": self.channel_partner_banner,
            "outputs": [
                {
                    "role": o.role,
                    "path": str(o.path),
                    "billing_basis": o.billing_basis,
                    "schema_profiles": list(o.schema_profiles),
                    "row_count": o.row_count,
                    "column_count": o.column_count,
                    "total_cost": o.total_cost,
                }
                for o in self.outputs
            ],
            "dataset_actions": dict(self.dataset_actions),
            "tie_out_checks": serialized_checks,
            "warnings": list(self.warnings),
            "limitations": limitations_list,
            "coverage_gaps": coverage_gaps_list,
            "sign_off_pack": {
                "overall_status": self._overall_sign_off_status(),
                "channel_partner_warning": self.channel_partner_banner,
                "tie_out_deltas": serialized_checks,
                "warnings": list(self.warnings),
                "limitations": limitations_list,
                "coverage_gaps": coverage_gaps_list,
                "reconciliation_hints": self.reconciliation_hints,
            },
        }
