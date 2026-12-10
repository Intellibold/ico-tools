# SPDX-License-Identifier: Apache-2.0
#
# Copyright 2026 Intellibold. All rights reserved.
#
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

"""Azure bridge handler: 65->63 03_azure_ingestion CSV conversion with ActualCost/AmortizedCost isolation."""

from __future__ import annotations

from typing import Any, Dict, List, Optional, Sequence

import duckdb

from ico_bridge.errors import BridgeIntegrityError, ManifestValidationError, ReconciliationError
from ico_bridge.handlers import BridgeContext
from ico_bridge.handlers.sql_helpers import (
    ColumnInfo,
    RelationSchema,
    build_reader_sql,
    describe_relation,
    format_decimal_9,
    quote_ident,
    quote_str,
)
from ico_bridge.models import HyperscalerResult, OutputArtifact, TieOutCheck


def _varchar_coalesce(matches: Sequence[ColumnInfo]) -> str:
    if not matches:
        return "CAST(NULL AS VARCHAR)"
    exprs = [f"NULLIF(CAST({quote_ident(col.name)} AS VARCHAR), '')" for col in matches]
    return exprs[0] if len(exprs) == 1 else f"COALESCE({', '.join(exprs)})"


def _numeric_coalesce(matches: Sequence[ColumnInfo], fallback_type: str = "DOUBLE") -> str:
    if not matches:
        return f"CAST(NULL AS {fallback_type})"
    exprs: List[str] = []
    for col in matches:
        q = quote_ident(col.name)
        if col.is_numeric:
            exprs.append(q)
        else:
            exprs.append(f"TRY_CAST(NULLIF(trim(CAST({q} AS VARCHAR)), '') AS {fallback_type})")
    return exprs[0] if len(exprs) == 1 else f"COALESCE({', '.join(exprs)})"


def _decimal_coalesce(
    matches: Sequence[ColumnInfo],
    precision: int,
    scale: int,
) -> str:
    target_sql = f"DECIMAL({precision},{scale})"
    if not matches:
        return f"CAST(NULL AS {target_sql})"
    exprs: List[str] = []
    for col in matches:
        q = quote_ident(col.name)
        if col.is_numeric:
            exprs.append(f"TRY_CAST({q} AS {target_sql})")
        else:
            exprs.append(f"TRY_CAST(NULLIF(trim(CAST({q} AS VARCHAR)), '') AS {target_sql})")
    return exprs[0] if len(exprs) == 1 else f"COALESCE({', '.join(exprs)})"


def _date_iso_single(col: ColumnInfo, sentinel_cutoff: str) -> str:
    q = quote_ident(col.name)
    cutoff_lit = quote_str(sentinel_cutoff)
    if col.is_temporal:
        return (
            f"CASE WHEN {q} IS NULL THEN NULL "
            f"WHEN CAST({q} AS DATE) <= DATE {cutoff_lit} THEN NULL "
            f"ELSE strftime(CAST({q} AS DATE), '%Y-%m-%d') END"
        )
    return (
        f"CASE "
        f"WHEN {q} IS NULL OR trim(CAST({q} AS VARCHAR)) = '' THEN NULL "
        f"WHEN TRY_CAST({q} AS DATE) IS NOT NULL THEN "
        f"CASE WHEN TRY_CAST({q} AS DATE) <= DATE {cutoff_lit} THEN NULL "
        f"ELSE strftime(TRY_CAST({q} AS DATE), '%Y-%m-%d') END "
        f"WHEN TRY_STRPTIME(trim(CAST({q} AS VARCHAR)), '%m/%d/%Y') IS NOT NULL THEN "
        f"CASE WHEN CAST(TRY_STRPTIME(trim(CAST({q} AS VARCHAR)), '%m/%d/%Y') AS DATE) <= DATE {cutoff_lit} THEN NULL "
        f"ELSE strftime(CAST(TRY_STRPTIME(trim(CAST({q} AS VARCHAR)), '%m/%d/%Y') AS DATE), '%Y-%m-%d') END "
        f"WHEN TRY_CAST(substr(trim(CAST({q} AS VARCHAR)), 1, 10) AS DATE) IS NOT NULL THEN "
        f"CASE WHEN TRY_CAST(substr(trim(CAST({q} AS VARCHAR)), 1, 10) AS DATE) <= DATE {cutoff_lit} THEN NULL "
        f"ELSE strftime(TRY_CAST(substr(trim(CAST({q} AS VARCHAR)), 1, 10) AS DATE), '%Y-%m-%d') END "
        f"ELSE NULL END"
    )


def _date_iso_coalesce(
    matches: Sequence[ColumnInfo],
    sentinel_cutoff: str,
) -> str:
    if not matches:
        return "CAST(NULL AS VARCHAR)"
    exprs = [_date_iso_single(col, sentinel_cutoff) for col in matches]
    return exprs[0] if len(exprs) == 1 else f"COALESCE({', '.join(exprs)})"


def _default_azure_kind(
    manifest: Dict[str, Any],
    schema: RelationSchema,
) -> str:
    topology = str((manifest.get("scope") or {}).get("contract_topology", "")).strip().lower()
    if any(tok in topology for tok in ("mca", "mpa", "csp", "modern")):
        return "modern"
    if any(tok in topology for tok in ("ea", "mosp", "payg", "legacy")):
        return "legacy"
    if "billingprofileid" in schema or "invoicesectionid" in schema:
        return "modern"
    return "legacy"


def _build_azure_projection_sql(
    columns_spec: Sequence[Dict[str, Any]],
    schema: RelationSchema,
    manifest: Dict[str, Any],
    sentinel_cutoff: str,
) -> str:
    """Compile the declarative 63-column 03_azure_ingestion spec into DuckDB SELECT expressions."""
    # Pre-resolve shared base expressions referenced by derived fields.
    resource_id_spec = next(c for c in columns_spec if c["target"] == "ResourceId")
    resource_id_expr = _varchar_coalesce(schema.find_matching_columns(resource_id_spec["sources"]))

    meter_cat_spec = next(c for c in columns_spec if c["target"] == "MeterCategory")
    meter_cat_expr = _varchar_coalesce(schema.find_matching_columns(meter_cat_spec["sources"]))

    consumed_spec = next(c for c in columns_spec if c["target"] == "ConsumedService")
    consumed_expr = _varchar_coalesce(schema.find_matching_columns(consumed_spec["sources"]))

    default_kind = _default_azure_kind(manifest, schema)

    select_items: List[str] = []
    for col_spec in columns_spec:
        target = str(col_spec["target"])
        sources = col_spec.get("sources", ())
        transform = str(col_spec.get("transform", "direct"))
        logical_type = str(col_spec.get("type", "VARCHAR"))
        matches = schema.find_matching_columns(sources)

        if transform == "direct":
            if logical_type == "DOUBLE":
                expr = _numeric_coalesce(matches, fallback_type="DOUBLE")
            else:
                expr = _varchar_coalesce(matches)
        elif transform == "nullable_string":
            expr = _varchar_coalesce(matches)
        elif transform == "decimal":
            precision = int(col_spec.get("precision", 18))
            scale = int(col_spec.get("scale", 10))
            expr = _decimal_coalesce(matches, precision, scale)
        elif transform == "date_iso":
            expr = _date_iso_coalesce(matches, sentinel_cutoff)
        elif transform == "date_iso_fallback":
            fb_matches = schema.find_matching_columns(col_spec.get("fallback_sources", ()))
            primary_expr = _date_iso_coalesce(matches, sentinel_cutoff)
            fb_expr = _date_iso_coalesce(fb_matches, sentinel_cutoff)
            if not matches and not fb_matches:
                expr = "CAST(NULL AS VARCHAR)"
            elif not fb_matches:
                expr = primary_expr
            elif not matches:
                expr = fb_expr
            else:
                expr = f"COALESCE({primary_expr}, {fb_expr})"
        elif transform == "boolean":
            if not matches:
                expr = "CAST(NULL AS BOOLEAN)"
            else:
                bool_parts: List[str] = []
                for col in matches:
                    q = quote_ident(col.name)
                    if col.duck_type.upper() == "BOOLEAN":
                        bool_parts.append(q)
                    else:
                        bool_parts.append(
                            f"TRY_CAST(NULLIF(trim(CAST({q} AS VARCHAR)), '') AS BOOLEAN)"
                        )
                expr = bool_parts[0] if len(bool_parts) == 1 else f"COALESCE({', '.join(bool_parts)})"
        elif transform == "tags_json":
            raw_tags = _varchar_coalesce(matches)
            expr = (
                f"CASE "
                f"WHEN ({raw_tags}) IS NULL OR trim({raw_tags}) = '' THEN '{{}}' "
                f"WHEN left(trim({raw_tags}), 1) = '{{' AND right(trim({raw_tags}), 1) = '}}' "
                f"THEN trim({raw_tags}) "
                f"ELSE '{{' || trim({raw_tags}) || '}}' END"
            )
        elif transform == "derive_service_name":
            expr = (
                f"COALESCE("
                f"NULLIF(trim({meter_cat_expr}), ''), "
                f"NULLIF(trim({consumed_expr}), '')"
                f")"
            )
        elif transform == "derive_resource_group":
            raw_rg = _varchar_coalesce(matches)
            extracted = (
                f"NULLIF(regexp_extract(COALESCE({resource_id_expr}, ''), "
                f"'(?i)/resourceGroups/([^/]+)/', 1), '')"
            )
            expr = f"COALESCE(NULLIF(trim({raw_rg}), ''), {extracted})"
        elif transform == "derive_resource_name":
            raw_rn = _varchar_coalesce(matches)
            extracted = (
                f"NULLIF(regexp_extract(COALESCE({resource_id_expr}, ''), '[^/]+$'), '')"
            )
            expr = f"COALESCE(NULLIF(trim({raw_rn}), ''), {extracted})"
        elif transform == "derive_resource_type":
            raw_rt = _varchar_coalesce(matches)
            extracted = (
                f"NULLIF(regexp_extract(COALESCE({resource_id_expr}, ''), "
                f"'(?i)/providers/([^/]+/[^/]+)/', 1), '')"
            )
            expr = f"COALESCE(NULLIF(trim({raw_rt}), ''), {extracted})"
        elif transform == "derive_kind":
            raw_kind = _varchar_coalesce(matches)
            expr = f"COALESCE(NULLIF(trim({raw_kind}), ''), {quote_str(default_kind)})"
        else:
            raise ManifestValidationError(
                f"Unsupported declarative mapping transform {transform!r} for column {target!r}."
            )

        select_items.append(f"{expr} AS {quote_ident(target)}")

    return ",\n    ".join(select_items)


class AzureBridgeHandler:
    """Azure operator bridge handler implementing the 63-column 03_azure_ingestion CSV contract."""

    hyperscaler: str = "azure"

    def run(self, ctx: BridgeContext) -> HyperscalerResult:
        spec = ctx.hyperscaler_spec
        expected_basis_by_profile: Dict[str, str] = spec.get("profile_expected_billing_basis", {})
        auxiliary_profiles = set(spec.get("auxiliary_profiles", ()))
        outputs_spec: Dict[str, Dict[str, Any]] = spec["outputs"]
        wire_norm = spec.get("wire_normalizations", {})
        sentinel_cutoff = str(wire_norm.get("sentinel_date_cutoff", "0001-01-05"))

        # Validate billing_basis consistency against schema_profile (anti-double-counting guardrail).
        for ds in ctx.datasets:
            expected_basis = expected_basis_by_profile.get(ds.schema_profile)
            if expected_basis is not None and ds.billing_basis is not None:
                if ds.billing_basis != expected_basis:
                    raise ManifestValidationError(
                        f"Dataset {ds.name!r} has schema_profile {ds.schema_profile!r} "
                        f"(expected billing_basis={expected_basis!r}) but declares "
                        f"billing_basis={ds.billing_basis!r}."
                    )

        dataset_actions: Dict[str, str] = {}
        outputs: List[OutputArtifact] = []
        tie_out_checks: List[TieOutCheck] = []
        warnings: List[str] = []

        # Track auxiliary datasets (already verified for bytes and local sha256 by runner).
        for ds in ctx.datasets:
            if ds.schema_profile in auxiliary_profiles:
                dataset_actions[ds.name] = "validated_auxiliary"

        for role, out_cfg in outputs_spec.items():
            target_profiles = set(out_cfg["profiles"])
            opt_in_flag: Optional[str] = out_cfg.get("opt_in_flag")
            matching_ds = [ds for ds in ctx.datasets if ds.schema_profile in target_profiles]

            if not matching_ds:
                continue

            if opt_in_flag == "include_amortized" and not ctx.options.include_amortized:
                for ds in matching_ds:
                    dataset_actions[ds.name] = "skipped_by_default_use_include_amortized"
                tie_out_checks.append(
                    TieOutCheck(
                        name=f"anti_double_count_{role}",
                        status="pass",
                        message=(
                            "AmortizedCost dataset isolated and excluded from default ActualCost output "
                            "(pass --include-amortized to emit a separate amortized CSV)."
                        ),
                        details={"datasets": [ds.name for ds in matching_ds]},
                    )
                )
                continue

            schema_name = str(out_cfg["target_schema"])
            schema_cfg = spec["target_schemas"][schema_name]
            columns_spec = schema_cfg["columns"]
            expected_col_count = int(schema_cfg["column_count"])
            if len(columns_spec) != expected_col_count:
                raise ManifestValidationError(
                    f"Mapping spec {schema_name!r} declares column_count={expected_col_count} "
                    f"but defines {len(columns_spec)} columns."
                )

            out_path = ctx.output_dir / str(out_cfg["filename"])
            non_empty_ds = [ds for ds in matching_ds if ds.files]
            profiles_used = tuple(sorted({ds.schema_profile for ds in matching_ds}))

            if not non_empty_ds:
                # Emit header-only 63-column CSV for empty/pre-inception datasets.
                header_line = ",".join(str(c["target"]) for c in columns_spec) + "\n"
                out_path.write_text(header_line, encoding="utf-8")
                row_count = 0
                total_cost_str = "0.000000000"
            else:
                relation_sql = build_reader_sql(non_empty_ds, hyperscaler="azure")
                schema = describe_relation(ctx.con, relation_sql, context="Azure input")
                projection_sql = _build_azure_projection_sql(
                    columns_spec,
                    schema,
                    ctx.manifest,
                    sentinel_cutoff,
                )
                query_sql = f"SELECT\n    {projection_sql}\nFROM {relation_sql}"
                escaped_out = quote_str(str(out_path))
                try:
                    ctx.con.execute(
                        f"COPY ({query_sql}) TO {escaped_out} (HEADER, FORMAT CSV, NULL '')"
                    )
                    stats_row = ctx.con.execute(
                        f'SELECT COUNT(*), SUM(TRY_CAST("Cost" AS DECIMAL(38,9))) '
                        f"FROM ({query_sql}) AS projected"
                    ).fetchone()
                except duckdb.Error as exc:
                    raise BridgeIntegrityError(
                        f"DuckDB failed while streaming Azure dataset {role!r}: {exc}"
                    ) from exc

                row_count = int(stats_row[0]) if stats_row and stats_row[0] is not None else 0
                total_cost_str = format_decimal_9(stats_row[1] if stats_row else None)

            # Row-count tie-out when declared in manifest.
            declared_rows_list = [
                ds.declared_row_count
                for ds in matching_ds
                if ds.declared_row_count is not None and ds.declared_row_count > 0
            ]
            if declared_rows_list and len(declared_rows_list) == len(matching_ds):
                declared_total = sum(declared_rows_list)
                if row_count != declared_total:
                    raise ReconciliationError(
                        f"Row-count mismatch for {role}: manifest declared {declared_total} rows, "
                        f"emitted {row_count} rows."
                    )
                tie_out_checks.append(
                    TieOutCheck(
                        name=f"row_count_parity_{role}",
                        status="pass",
                        message=f"{role} emitted {row_count} rows matching manifest declaration.",
                        details={
                            "declared_rows": declared_total,
                            "emitted_rows": row_count,
                            "total_cost": total_cost_str,
                        },
                    )
                )
            else:
                tie_out_checks.append(
                    TieOutCheck(
                        name=f"emitted_summary_{role}",
                        status="pass",
                        message=f"{role} emitted {row_count} rows (total Cost={total_cost_str}).",
                        details={
                            "emitted_rows": row_count,
                            "total_cost": total_cost_str,
                        },
                    )
                )

            for ds in matching_ds:
                dataset_actions[ds.name] = f"emitted:{out_path.name}"

            outputs.append(
                OutputArtifact(
                    role=role,
                    path=out_path,
                    billing_basis=str(out_cfg["billing_basis"]),
                    schema_profiles=profiles_used,
                    row_count=row_count,
                    column_count=expected_col_count,
                    total_cost=total_cost_str,
                )
            )

        return HyperscalerResult(
            outputs=tuple(outputs),
            dataset_actions=dataset_actions,
            tie_out_checks=tuple(tie_out_checks),
            warnings=tuple(warnings),
        )
