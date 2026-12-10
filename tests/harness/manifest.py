# SPDX-License-Identifier: Apache-2.0
#
# Copyright 2026 Intellibold. All rights reserved.
#
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

"""Schema and invariant validator for ico-tools manifest.json (schema_version: '2.0')."""

import re
from pathlib import Path, PurePosixPath
from typing import Any, List, Mapping, Optional

from tests.harness.registries import (
    LIMITATION_REGISTRY,
    SCHEMA_PROFILES,
    SCHEMA_PROFILES_BY_HYPERSCALER,
    VALID_BILLING_BASES,
    VALID_CHECKSUM_ALGORITHMS,
    VALID_COMPRESSIONS,
    VALID_DATASET_KINDS,
    VALID_DATASET_STATUSES,
    VALID_FORMATS,
    VALID_HYPERSCALERS,
    VALID_MANIFEST_STATUSES,
    VALID_MODES,
)

_YYYY_MM_RE = re.compile(r"^\d{4}-(0[1-9]|1[0-2])$")
_ISO_8601_RE = re.compile(
    r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?(Z|[+-]\d{2}:\d{2})$"
)

_REQUIRED_TOP_LEVEL_KEYS = (
    "schema_version",
    "status",
    "customer_id",
    "hyperscaler",
    "tool",
    "scope",
    "requested_window",
    "actual_coverage",
    "datasets",
    "control_totals",
    "limitations",
    "coverage_gaps",
    "reconciliation_hints",
    "handoff",
)


def _is_non_bool_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _check_month(value: Any, path: str, errors: List[str], *, nullable: bool = False) -> None:
    if value is None and nullable:
        return
    if not isinstance(value, str) or not _YYYY_MM_RE.match(value):
        errors.append(f"{path}: expected YYYY-MM string, got {value!r}")


def _check_str(value: Any, path: str, errors: List[str], *, non_empty: bool = False) -> None:
    if not isinstance(value, str) or (non_empty and not value.strip()):
        errors.append(f"{path}: expected {'non-empty ' if non_empty else ''}string, got {value!r}")


def _check_dataset_file_path(
    value: Any,
    dataset_name: Any,
    field_path: str,
    errors: List[str],
) -> None:
    if not isinstance(value, str) or not value.strip():
        errors.append(f"{field_path}: expected non-empty string, got {value!r}")
        return
    if "\\" in value or PurePosixPath(value).is_absolute() or Path(value).is_absolute():
        errors.append(f"{field_path}: must be a relative POSIX path, got {value!r}")
        return
    if ".." in value.split("/"):
        errors.append(f"{field_path}: must not contain '..' path segments, got {value!r}")
        return
    if isinstance(dataset_name, str) and dataset_name.strip():
        expected_prefix = f"datasets/{dataset_name}/"
        if not value.startswith(expected_prefix) or not value[len(expected_prefix) :].strip("/"):
            errors.append(
                f"{field_path}: must start with {expected_prefix!r} and name a file within it, got {value!r}"
            )


def validate_manifest_v2(manifest: Mapping[str, Any]) -> List[str]:
    """Validate a manifest.json v2 dict and return a list of error strings (empty if valid)."""
    errors: List[str] = []
    if not isinstance(manifest, Mapping):
        return ["manifest: expected JSON object"]

    for key in _REQUIRED_TOP_LEVEL_KEYS:
        if key not in manifest:
            errors.append(f"manifest: missing required key '{key}'")

    if manifest.get("schema_version") != "2.0":
        errors.append(f"schema_version: expected '2.0', got {manifest.get('schema_version')!r}")

    if manifest.get("status") not in VALID_MANIFEST_STATUSES:
        errors.append(
            f"status: expected one of {sorted(VALID_MANIFEST_STATUSES)}, got {manifest.get('status')!r}"
        )

    _check_str(manifest.get("customer_id"), "customer_id", errors)

    hyperscaler: Optional[str] = manifest.get("hyperscaler")
    if hyperscaler not in VALID_HYPERSCALERS:
        errors.append(
            f"hyperscaler: expected one of {sorted(VALID_HYPERSCALERS)}, got {hyperscaler!r}"
        )
        hyperscaler = None

    _validate_tool(manifest.get("tool"), errors)
    _validate_scope(manifest.get("scope"), errors)
    _validate_requested_window(manifest.get("requested_window"), errors)
    _validate_actual_coverage(manifest.get("actual_coverage"), errors)
    _validate_datasets(manifest.get("datasets"), hyperscaler, errors)

    control_totals = manifest.get("control_totals")
    if control_totals is not None and not isinstance(control_totals, Mapping):
        errors.append(f"control_totals: expected object or null, got {type(control_totals).__name__}")

    _validate_limitations(manifest.get("limitations"), hyperscaler, errors)
    _validate_coverage_gaps(manifest.get("coverage_gaps"), errors)
    _validate_reconciliation_hints(manifest.get("reconciliation_hints"), errors)
    _validate_handoff(manifest.get("handoff"), errors)

    return errors


def assert_valid_manifest_v2(manifest: Mapping[str, Any]) -> None:
    """Raise AssertionError with all validation errors if manifest is not valid v2."""
    errors = validate_manifest_v2(manifest)
    if errors:
        raise AssertionError("Invalid manifest.json v2:\n- " + "\n- ".join(errors))


def _validate_tool(tool: Any, errors: List[str]) -> None:
    if not isinstance(tool, Mapping):
        errors.append("tool: expected object")
        return
    _check_str(tool.get("name"), "tool.name", errors, non_empty=True)
    _check_str(tool.get("version"), "tool.version", errors, non_empty=True)
    _check_str(tool.get("run_id"), "tool.run_id", errors, non_empty=True)
    if tool.get("mode") not in VALID_MODES:
        errors.append(f"tool.mode: expected one of {sorted(VALID_MODES)}, got {tool.get('mode')!r}")
    if not isinstance(tool.get("dry_run"), bool):
        errors.append(f"tool.dry_run: expected bool, got {tool.get('dry_run')!r}")
    for ts_field in ("started_at", "completed_at"):
        val = tool.get(ts_field)
        if not isinstance(val, str) or not _ISO_8601_RE.match(val):
            errors.append(f"tool.{ts_field}: expected ISO-8601 timestamp, got {val!r}")


def _validate_scope(scope: Any, errors: List[str]) -> None:
    if not isinstance(scope, Mapping):
        errors.append("scope: expected object")
        return
    _check_str(scope.get("contract_topology"), "scope.contract_topology", errors, non_empty=True)
    is_cp = scope.get("is_channel_partner")
    pricing_valid = scope.get("commercial_pricing_valid")
    if not isinstance(is_cp, bool):
        errors.append(f"scope.is_channel_partner: expected bool, got {is_cp!r}")
    if not isinstance(pricing_valid, bool):
        errors.append(f"scope.commercial_pricing_valid: expected bool, got {pricing_valid!r}")
    if is_cp is True and pricing_valid is not False:
        errors.append(
            "scope.commercial_pricing_valid: must be false when scope.is_channel_partner is true"
        )
    currencies = scope.get("currency_codes")
    if not isinstance(currencies, list) or not all(isinstance(c, str) and c for c in currencies):
        errors.append(f"scope.currency_codes: expected list of currency code strings, got {currencies!r}")
    _check_str(scope.get("billing_account_id"), "scope.billing_account_id", errors)


def _validate_requested_window(window: Any, errors: List[str]) -> None:
    if not isinstance(window, Mapping):
        errors.append("requested_window: expected object")
        return
    _check_month(window.get("start_month"), "requested_window.start_month", errors)
    _check_month(window.get("end_month"), "requested_window.end_month", errors)
    months = window.get("months")
    if not _is_non_bool_int(months) or months < 1:
        errors.append(f"requested_window.months: expected positive int, got {months!r}")
    if not isinstance(window.get("include_current_month"), bool):
        errors.append(
            f"requested_window.include_current_month: expected bool, got {window.get('include_current_month')!r}"
        )


def _validate_actual_coverage(coverage: Any, errors: List[str]) -> None:
    if not isinstance(coverage, Mapping):
        errors.append("actual_coverage: expected object")
        return
    _check_month(coverage.get("usage_start_month"), "actual_coverage.usage_start_month", errors, nullable=True)
    _check_month(coverage.get("usage_end_month"), "actual_coverage.usage_end_month", errors, nullable=True)
    for field_name in ("covered_months", "missing_months"):
        vals = coverage.get(field_name)
        if not isinstance(vals, list):
            errors.append(f"actual_coverage.{field_name}: expected list")
            continue
        for idx, item in enumerate(vals):
            _check_month(item, f"actual_coverage.{field_name}[{idx}]", errors)


def _validate_datasets(datasets: Any, hyperscaler: Optional[str], errors: List[str]) -> None:
    if not isinstance(datasets, list):
        errors.append("datasets: expected list")
        return
    allowed_for_hs = (
        frozenset(SCHEMA_PROFILES_BY_HYPERSCALER[hyperscaler]) if hyperscaler else SCHEMA_PROFILES
    )
    for idx, ds in enumerate(datasets):
        prefix = f"datasets[{idx}]"
        if not isinstance(ds, Mapping):
            errors.append(f"{prefix}: expected object")
            continue
        _check_str(ds.get("name"), f"{prefix}.name", errors, non_empty=True)
        if ds.get("kind") not in VALID_DATASET_KINDS:
            errors.append(f"{prefix}.kind: invalid kind {ds.get('kind')!r}")
        basis = ds.get("billing_basis")
        if basis is not None and basis not in VALID_BILLING_BASES:
            errors.append(f"{prefix}.billing_basis: invalid billing_basis {basis!r}")
        if not isinstance(ds.get("invoice_reconcilable"), bool):
            errors.append(f"{prefix}.invoice_reconcilable: expected bool")
        profile = ds.get("schema_profile")
        if profile not in SCHEMA_PROFILES:
            errors.append(f"{prefix}.schema_profile: unknown canonical schema_profile {profile!r}")
        elif profile not in allowed_for_hs:
            errors.append(
                f"{prefix}.schema_profile: {profile!r} does not belong to hyperscaler {hyperscaler!r}"
            )
        if ds.get("format") not in VALID_FORMATS:
            errors.append(f"{prefix}.format: invalid format {ds.get('format')!r}")
        if ds.get("compression") not in VALID_COMPRESSIONS:
            errors.append(f"{prefix}.compression: invalid compression {ds.get('compression')!r}")
        if ds.get("status") not in VALID_DATASET_STATUSES:
            errors.append(f"{prefix}.status: invalid status {ds.get('status')!r}")

        wc = ds.get("window_covered")
        if not isinstance(wc, Mapping):
            errors.append(f"{prefix}.window_covered: expected object")
        else:
            nullable = ds.get("status") in {"empty", "no_data", "skipped", "failed"}
            _check_month(wc.get("start_month"), f"{prefix}.window_covered.start_month", errors, nullable=nullable)
            _check_month(wc.get("end_month"), f"{prefix}.window_covered.end_month", errors, nullable=nullable)

        row_count = ds.get("row_count")
        if row_count is not None and (not _is_non_bool_int(row_count) or row_count < 0):
            errors.append(f"{prefix}.row_count: expected non-negative int or null, got {row_count!r}")
        total_bytes = ds.get("total_bytes")
        if not _is_non_bool_int(total_bytes) or total_bytes < 0:
            errors.append(f"{prefix}.total_bytes: expected non-negative int, got {total_bytes!r}")
        file_count = ds.get("file_count")
        if not _is_non_bool_int(file_count) or file_count < 0:
            errors.append(f"{prefix}.file_count: expected non-negative int, got {file_count!r}")

        files = ds.get("files")
        if not isinstance(files, list):
            errors.append(f"{prefix}.files: expected list")
            continue
        if _is_non_bool_int(file_count) and file_count != len(files):
            errors.append(
                f"{prefix}.file_count: expected {len(files)} matching len(files), got {file_count}"
            )
        for fidx, fobj in enumerate(files):
            fprefix = f"{prefix}.files[{fidx}]"
            if not isinstance(fobj, Mapping):
                errors.append(f"{fprefix}: expected object")
                continue
            _check_dataset_file_path(fobj.get("path"), ds.get("name"), f"{fprefix}.path", errors)
            _check_month(fobj.get("period"), f"{fprefix}.period", errors)
            fbytes = fobj.get("bytes")
            if not _is_non_bool_int(fbytes) or fbytes < 0:
                errors.append(f"{fprefix}.bytes: expected non-negative int, got {fbytes!r}")
            frow = fobj.get("row_count")
            if frow is not None and (not _is_non_bool_int(frow) or frow < 0):
                errors.append(f"{fprefix}.row_count: expected non-negative int or null, got {frow!r}")
            checksum = fobj.get("checksum")
            if not isinstance(checksum, Mapping):
                errors.append(f"{fprefix}.checksum: expected object")
            else:
                if checksum.get("algorithm") not in VALID_CHECKSUM_ALGORITHMS:
                    errors.append(
                        f"{fprefix}.checksum.algorithm: invalid algorithm {checksum.get('algorithm')!r}"
                    )
                _check_str(checksum.get("value"), f"{fprefix}.checksum.value", errors, non_empty=True)


def _validate_limitations(limitations: Any, hyperscaler: Optional[str], errors: List[str]) -> None:
    if not isinstance(limitations, list):
        errors.append("limitations: expected list")
        return
    for idx, item in enumerate(limitations):
        prefix = f"limitations[{idx}]"
        if not isinstance(item, Mapping):
            errors.append(f"{prefix}: expected object")
            continue
        code = item.get("code")
        spec = LIMITATION_REGISTRY.get(code) if isinstance(code, str) else None
        if spec is None:
            errors.append(f"{prefix}.code: unknown canonical limitation code {code!r}")
        else:
            if hyperscaler and spec.hyperscaler != hyperscaler:
                errors.append(
                    f"{prefix}.code: {code!r} belongs to {spec.hyperscaler!r}, not {hyperscaler!r}"
                )
            if item.get("severity") != spec.severity:
                errors.append(
                    f"{prefix}.severity: expected {spec.severity!r} for {code}, got {item.get('severity')!r}"
                )
            if item.get("doc_anchor") != spec.doc_anchor:
                errors.append(
                    f"{prefix}.doc_anchor: expected bare slug {spec.doc_anchor!r} for {code}, got {item.get('doc_anchor')!r}"
                )
        _check_str(item.get("dataset"), f"{prefix}.dataset", errors, non_empty=True)
        _check_str(item.get("message"), f"{prefix}.message", errors, non_empty=True)


def _validate_coverage_gaps(gaps: Any, errors: List[str]) -> None:
    if not isinstance(gaps, list):
        errors.append("coverage_gaps: expected list")
        return
    for idx, gap in enumerate(gaps):
        prefix = f"coverage_gaps[{idx}]"
        if not isinstance(gap, Mapping):
            errors.append(f"{prefix}: expected object")
            continue
        _check_str(gap.get("dataset"), f"{prefix}.dataset", errors, non_empty=True)
        missing = gap.get("missing_months")
        if not isinstance(missing, list):
            errors.append(f"{prefix}.missing_months: expected list")
        else:
            for midx, mval in enumerate(missing):
                _check_month(mval, f"{prefix}.missing_months[{midx}]", errors)
        _check_str(gap.get("reason_code"), f"{prefix}.reason_code", errors, non_empty=True)
        if not isinstance(gap.get("backfillable"), bool):
            errors.append(f"{prefix}.backfillable: expected bool")
        _check_str(gap.get("remediation"), f"{prefix}.remediation", errors, non_empty=True)


def _validate_reconciliation_hints(hints: Any, errors: List[str]) -> None:
    if not isinstance(hints, Mapping):
        errors.append("reconciliation_hints: expected object")
        return
    _check_str(hints.get("invoice_tie_dataset"), "reconciliation_hints.invoice_tie_dataset", errors)
    _check_str(hints.get("invoice_tie_formula"), "reconciliation_hints.invoice_tie_formula", errors)
    for field_name in ("anti_double_count_rules", "notes"):
        vals = hints.get(field_name)
        if not isinstance(vals, list) or not all(isinstance(v, str) for v in vals):
            errors.append(f"reconciliation_hints.{field_name}: expected list of strings")


def _validate_handoff(handoff: Any, errors: List[str]) -> None:
    if not isinstance(handoff, Mapping):
        errors.append("handoff: expected object")
        return
    _check_str(handoff.get("destination_uri"), "handoff.destination_uri", errors)
    artifacts = handoff.get("artifacts")
    if not isinstance(artifacts, list) or not all(isinstance(a, str) for a in artifacts):
        errors.append("handoff.artifacts: expected list of strings")
    if handoff.get("cleanup_not_performed") is not True:
        errors.append(
            f"handoff.cleanup_not_performed: must be true (zero auto-deletion contract), got {handoff.get('cleanup_not_performed')!r}"
        )
