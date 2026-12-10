# SPDX-License-Identifier: Apache-2.0
#
# Copyright 2026 Intellibold. All rights reserved.
#
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

"""GCP bridge handler: invoice.month-filtered v1-compatible CSV backed by DECIMAL(38,9) *_exact columns."""

from __future__ import annotations

from decimal import Decimal
import re
from typing import Any, Dict, List, Optional, Sequence, Set, Tuple

import duckdb

from ico_bridge.errors import BridgeIntegrityError, ManifestValidationError, ReconciliationError
from ico_bridge.handlers import BridgeContext
from ico_bridge.models import HyperscalerResult, OutputArtifact, ResolvedDataset, TieOutCheck

_ZERO = Decimal("0")
_MONTH_TOKEN_RE = re.compile(r"\b(20\d{2})-?(0[1-9]|1[0-2])\b")


def _quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _quote_str(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _format_decimal_9(value: Any) -> str:
    if value is None:
        return "0.000000000"
    dec = value if isinstance(value, Decimal) else Decimal(str(value))
    return f"{dec:.9f}"


def _to_decimal(value: Any) -> Decimal:
    if value is None:
        return _ZERO
    return value if isinstance(value, Decimal) else Decimal(str(value))


def _norm_yyyymm(month_str: Optional[str]) -> Optional[str]:
    if not month_str or not isinstance(month_str, str):
        return None
    cleaned = month_str.strip().replace("-", "")
    if len(cleaned) == 6 and cleaned.isdigit():
        return cleaned
    return None


def _build_reader_sql(datasets: Sequence[ResolvedDataset]) -> str:
    by_format: Dict[str, List[str]] = {}
    for ds in datasets:
        for rf in ds.files:
            by_format.setdefault(ds.format, []).append(str(rf.path))

    parts: List[str] = []
    for fmt, paths in by_format.items():
        list_literal = "[" + ", ".join(_quote_str(p) for p in paths) + "]"
        if fmt == "parquet":
            parts.append(f"SELECT * FROM read_parquet({list_literal}, union_by_name=true)")
        elif fmt == "csv":
            parts.append(
                f"SELECT * FROM read_csv({list_literal}, header=true, union_by_name=true, auto_detect=true)"
            )
        elif fmt == "jsonl":
            parts.append(
                f"SELECT * FROM read_json_auto({list_literal}, union_by_name=true)"
            )
        else:
            raise ManifestValidationError(f"Unsupported GCP dataset format: {fmt!r}")

    if len(parts) == 1:
        return f"({parts[0]})"
    return "(" + " UNION ALL BY NAME ".join(parts) + ")"


def _describe_relation(
    con: duckdb.DuckDBPyConnection,
    relation_sql: str,
) -> Dict[str, Tuple[str, str]]:
    try:
        rows = con.execute(f"DESCRIBE SELECT * FROM {relation_sql}").fetchall()
    except duckdb.Error as exc:
        raise BridgeIntegrityError(f"Failed to inspect GCP input files with DuckDB: {exc}") from exc
    col_map: Dict[str, Tuple[str, str]] = {}
    for row in rows:
        actual_name = str(row[0])
        duck_type = str(row[1])
        col_map.setdefault(actual_name.lower(), (actual_name, duck_type))
    return col_map


def _has_struct(col_map: Dict[str, Tuple[str, str]], col: str) -> bool:
    entry = col_map.get(col.lower())
    return entry is not None and entry[1].upper().startswith("STRUCT")


def _has_list(col_map: Dict[str, Tuple[str, str]], col: str) -> bool:
    entry = col_map.get(col.lower())
    return entry is not None and (entry[1].upper().endswith("[]") or "LIST" in entry[1].upper())


def _struct_or_flat(
    col_map: Dict[str, Tuple[str, str]],
    struct_col: str,
    field: str,
    flat_aliases: Sequence[str],
    cast_type: str = "VARCHAR",
) -> str:
    if _has_struct(col_map, struct_col):
        actual = col_map[struct_col.lower()][0]
        return f"CAST({_quote_ident(actual)}.{_quote_ident(field)} AS {cast_type})"
    for alias in flat_aliases:
        if alias.lower() in col_map:
            actual = col_map[alias.lower()][0]
            return f"CAST({_quote_ident(actual)} AS {cast_type})"
    return f"CAST(NULL AS {cast_type})"


def _flat_col(
    col_map: Dict[str, Tuple[str, str]],
    aliases: Sequence[str],
    cast_type: str = "VARCHAR",
) -> str:
    for alias in aliases:
        if alias.lower() in col_map:
            actual = col_map[alias.lower()][0]
            return f"CAST({_quote_ident(actual)} AS {cast_type})"
    return f"CAST(NULL AS {cast_type})"


def _extract_incomplete_months(manifest: Dict[str, Any], code: str) -> Set[str]:
    """Collect YYYYMM months flagged by GCP_INCOMPLETE_MONTH_COVERAGE or partial_month_warning."""
    incomplete: Set[str] = set()

    control_totals = manifest.get("control_totals")
    if isinstance(control_totals, dict):
        per_month = control_totals.get("per_month")
        if isinstance(per_month, list):
            for entry in per_month:
                if isinstance(entry, dict) and entry.get("partial_month_warning"):
                    ym = _norm_yyyymm(str(entry.get("invoice_month", "")))
                    if ym:
                        incomplete.add(ym)

    for lim in manifest.get("limitations") or ():
        if not isinstance(lim, dict) or lim.get("code") != code:
            continue
        months_field = lim.get("months")
        if isinstance(months_field, list):
            for m in months_field:
                ym = _norm_yyyymm(str(m))
                if ym:
                    incomplete.add(ym)
        msg = str(lim.get("message", ""))
        for year, month in _MONTH_TOKEN_RE.findall(msg):
            incomplete.add(f"{year}{month}")

    return incomplete


def _extract_expected_control_totals(
    manifest: Dict[str, Any],
) -> List[Dict[str, Any]]:
    """Normalize manifest.control_totals into a list of per-(invoice_month, currency) expectations."""
    ct = manifest.get("control_totals")
    if not isinstance(ct, dict):
        return []

    rows: List[Dict[str, Any]] = []
    per_month = ct.get("per_month")
    if isinstance(per_month, list):
        for m_entry in per_month:
            if not isinstance(m_entry, dict):
                continue
            ym = _norm_yyyymm(str(m_entry.get("invoice_month", "")))
            if not ym:
                continue
            by_cur = m_entry.get("by_currency")
            if isinstance(by_cur, list):
                for c_entry in by_cur:
                    if not isinstance(c_entry, dict):
                        continue
                    rows.append(
                        {
                            "invoice_month": ym,
                            "currency": str(c_entry.get("currency", "")).strip().upper(),
                            "gross_cost_exact": c_entry.get("gross_cost_exact"),
                            "total_credits_exact": c_entry.get("total_credits_exact"),
                            "net_cost_exact": c_entry.get("net_cost_exact"),
                            "cost_at_list_exact": c_entry.get("cost_at_list_exact"),
                        }
                    )
            elif "gross_cost_exact" in m_entry or "cost_exact" in m_entry:
                rows.append(
                    {
                        "invoice_month": ym,
                        "currency": str(m_entry.get("currency", "")).strip().upper(),
                        "gross_cost_exact": m_entry.get("gross_cost_exact", m_entry.get("cost_exact")),
                        "total_credits_exact": m_entry.get("total_credits_exact"),
                        "net_cost_exact": m_entry.get("net_cost_exact"),
                        "cost_at_list_exact": m_entry.get("cost_at_list_exact"),
                    }
                )
    return rows


class GcpBridgeHandler:
    """GCP operator bridge handler enforcing invoice.month filtering, DECIMAL(38,9) parity, and BRL gating."""

    hyperscaler: str = "gcp"

    def run(self, ctx: BridgeContext) -> HyperscalerResult:
        spec = ctx.hyperscaler_spec
        expected_basis_by_profile: Dict[str, str] = spec.get("profile_expected_billing_basis", {})
        auxiliary_profiles = set(spec.get("auxiliary_profiles", ()))
        outputs_spec: Dict[str, Dict[str, Any]] = spec["outputs"]
        wire_norm = spec.get("wire_normalizations", {})
        brl_code = str(wire_norm.get("brl_currency_code", "BRL")).upper()
        incomplete_code = str(
            wire_norm.get("incomplete_month_limitation_code", "GCP_INCOMPLETE_MONTH_COVERAGE")
        )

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

        for ds in ctx.datasets:
            if ds.schema_profile in auxiliary_profiles:
                dataset_actions[ds.name] = "validated_auxiliary"

        incomplete_months = _extract_incomplete_months(ctx.manifest, incomplete_code)
        if incomplete_months:
            sorted_inc = sorted(incomplete_months)
            msg = (
                f"{incomplete_code}: incomplete closed calendar month(s) detected "
                f"({', '.join(sorted_inc)}) — stamped is_month_complete=false and excluded "
                f"from pass/fail control_totals tie-out."
            )
            warnings.append(msg)
            tie_out_checks.append(
                TieOutCheck(
                    name="gcp_incomplete_month_coverage",
                    status="warn",
                    message=msg,
                    details={
                        "limitation_code": incomplete_code,
                        "incomplete_months": sorted_inc,
                        "excluded_from_tie_out": True,
                    },
                )
            )

        req_window = ctx.manifest.get("requested_window") or {}
        window_start_ym = _norm_yyyymm(req_window.get("start_month"))
        window_end_ym = _norm_yyyymm(req_window.get("end_month"))

        out_cfg = outputs_spec["usage_v1_compat"]
        target_profiles = set(out_cfg["profiles"])
        matching_ds = [ds for ds in ctx.datasets if ds.schema_profile in target_profiles]

        if not matching_ds:
            return HyperscalerResult(
                outputs=tuple(outputs),
                dataset_actions=dataset_actions,
                tie_out_checks=tuple(tie_out_checks),
                warnings=tuple(warnings),
            )

        schema_name = str(out_cfg["target_schema"])
        schema_cfg = spec["target_schemas"][schema_name]
        expected_columns: List[str] = list(schema_cfg["columns"])
        expected_col_count = int(schema_cfg["column_count"])
        out_path = ctx.output_dir / str(out_cfg["filename"])

        sidecar_cfg = outputs_spec["usage_v1_exact_sidecar"]
        sidecar_schema_cfg = spec["target_schemas"][str(sidecar_cfg["target_schema"])]
        sidecar_columns: List[str] = list(sidecar_schema_cfg["columns"])
        sidecar_col_count = int(sidecar_schema_cfg["column_count"])
        sidecar_path = ctx.output_dir / str(sidecar_cfg["filename"])

        non_empty_ds = [ds for ds in matching_ds if ds.files]
        profiles_used = tuple(sorted({ds.schema_profile for ds in matching_ds}))

        if not non_empty_ds:
            out_path.write_text(",".join(expected_columns) + "\n", encoding="utf-8")
            sidecar_path.write_text(",".join(sidecar_columns) + "\n", encoding="utf-8")
            for ds in matching_ds:
                dataset_actions[ds.name] = f"emitted:{out_path.name}"
            outputs.append(
                OutputArtifact(
                    role="usage_v1_compat",
                    path=out_path,
                    billing_basis=str(out_cfg["billing_basis"]),
                    schema_profiles=profiles_used,
                    row_count=0,
                    column_count=expected_col_count,
                    total_cost="0.000000000",
                )
            )
            outputs.append(
                OutputArtifact(
                    role="usage_v1_exact_sidecar",
                    path=sidecar_path,
                    billing_basis=str(sidecar_cfg["billing_basis"]),
                    schema_profiles=profiles_used,
                    row_count=0,
                    column_count=sidecar_col_count,
                    total_cost="0.000000000",
                )
            )
            return HyperscalerResult(
                outputs=tuple(outputs),
                dataset_actions=dataset_actions,
                tie_out_checks=tuple(tie_out_checks),
                warnings=tuple(warnings),
            )

        relation_sql = _build_reader_sql(non_empty_ds)
        col_map = _describe_relation(ctx.con, relation_sql)

        # Require invoice.month / invoice_month and exact DECIMAL(38,9) columns.
        if _has_struct(col_map, "invoice"):
            raw_inv_month = f"replace(trim(CAST({_quote_ident(col_map['invoice'][0])}.\"month\" AS VARCHAR)), '-', '')"
        elif "invoice_month" in col_map:
            raw_inv_month = f"replace(trim(CAST({_quote_ident(col_map['invoice_month'][0])} AS VARCHAR)), '-', '')"
        else:
            raise ManifestValidationError(
                "GCP billing dataset is missing required invoice.month / invoice_month column."
            )

        for req_exact in ("cost_exact", "total_credits_exact", "net_cost_exact"):
            if req_exact not in col_map:
                raise ManifestValidationError(
                    f"GCP billing dataset is missing required DECIMAL(38,9) column {req_exact!r}."
                )

        cost_exact_expr = f"CAST({_quote_ident(col_map['cost_exact'][0])} AS DECIMAL(38,9))"
        credits_exact_expr = f"CAST({_quote_ident(col_map['total_credits_exact'][0])} AS DECIMAL(38,9))"
        net_exact_expr = f"CAST({_quote_ident(col_map['net_cost_exact'][0])} AS DECIMAL(38,9))"
        if "cost_at_list_exact" in col_map:
            list_exact_expr = f"CAST({_quote_ident(col_map['cost_at_list_exact'][0])} AS DECIMAL(38,9))"
        else:
            list_exact_expr = "CAST(NULL AS DECIMAL(38,9))"

        currency_expr = _flat_col(col_map, ("currency",), "VARCHAR")
        conv_rate_expr = _flat_col(col_map, ("currency_conversion_rate", "conversion_rate"), "DECIMAL(38,9)")

        # Build invoice.month WHERE filter (strictly by invoice.month, NEVER DATE(usage_start_time)).
        where_clauses = [f"{raw_inv_month} IS NOT NULL", f"{raw_inv_month} != ''"]
        if window_start_ym:
            where_clauses.append(f"{raw_inv_month} >= {_quote_str(window_start_ym)}")
        if window_end_ym:
            where_clauses.append(f"{raw_inv_month} <= {_quote_str(window_end_ym)}")
        where_sql = " AND ".join(where_clauses)

        # Project hierarchy from project.labels struct list or flat column.
        if _has_struct(col_map, "project") and "labels" in col_map["project"][1].lower():
            proj_actual = _quote_ident(col_map["project"][0])
            project_hierarchy_expr = (
                f"CASE WHEN {proj_actual}.labels IS NULL OR len({proj_actual}.labels) = 0 THEN '' "
                f"ELSE list_aggr(list_transform({proj_actual}.labels, lambda l: COALESCE(l.\"key\", '') || '=' || COALESCE(l.\"value\", '')), 'string_agg', ' | ') END"
            )
        else:
            project_hierarchy_expr = _flat_col(col_map, ("project_hierarchy",), "VARCHAR")

        # Credits metadata fields from nested credits[] array or flat columns.
        has_credits_array = _has_list(col_map, "credits")
        if has_credits_array:
            cred_actual = _quote_ident(col_map["credits"][0])
            credit_type_expr = (
                f"list_aggr(list_distinct(list_filter(list_transform({cred_actual}, lambda c: CAST(c.type AS VARCHAR)), lambda x: x IS NOT NULL)), 'string_agg', ', ')"
            )
            credit_id_expr = (
                f"list_aggr(list_distinct(list_filter(list_transform({cred_actual}, lambda c: CAST(c.id AS VARCHAR)), lambda x: x IS NOT NULL)), 'string_agg', ', ')"
            )
            credit_name_expr = (
                f"list_aggr(list_distinct(list_filter(list_transform({cred_actual}, lambda c: CAST(c.name AS VARCHAR)), lambda x: x IS NOT NULL)), 'string_agg', ', ')"
            )
            credit_full_name_expr = (
                f"list_aggr(list_distinct(list_filter(list_transform({cred_actual}, lambda c: CAST(c.full_name AS VARCHAR)), lambda x: x IS NOT NULL)), 'string_agg', ', ')"
            )
        else:
            credit_type_expr = _flat_col(col_map, ("credit_type", "credit_types"), "VARCHAR")
            credit_id_expr = _flat_col(col_map, ("credit_id",), "VARCHAR")
            credit_name_expr = _flat_col(col_map, ("credit_name",), "VARCHAR")
            credit_full_name_expr = _flat_col(col_map, ("credit_full_name",), "VARCHAR")

        usage_start_expr = _flat_col(col_map, ("usage_start_time",), "TIMESTAMP")
        usage_end_expr = _flat_col(col_map, ("usage_end_time",), "TIMESTAMP")

        if incomplete_months:
            inc_list = ", ".join(_quote_str(m) for m in sorted(incomplete_months))
            is_complete_expr = f"CASE WHEN {raw_inv_month} IN ({inc_list}) THEN FALSE ELSE TRUE END"
        else:
            is_complete_expr = "TRUE"

        cost_brl_expr = (
            f"CASE WHEN upper(trim({currency_expr})) = {_quote_str(brl_code)} "
            f"THEN {cost_exact_expr} ELSE NULL END"
        )
        cost_usd_expr = (
            f"CASE WHEN {conv_rate_expr} IS NOT NULL AND {conv_rate_expr} != 0 "
            f"THEN CAST({cost_exact_expr} / {conv_rate_expr} AS DECIMAL(38,9)) ELSE NULL END"
        )

        staged_select_sql = f"""
SELECT
    row_number() OVER () AS row_index,
    {_struct_or_flat(col_map, 'sku', 'id', ('sku_id',))} AS sku_id,
    {_flat_col(col_map, ('billing_account_id',))} AS billing_account_id,
    {_struct_or_flat(col_map, 'project', 'name', ('project_name',))} AS project_name,
    {_struct_or_flat(col_map, 'project', 'id', ('project_id',))} AS project_id,
    {_struct_or_flat(col_map, 'project', 'number', ('project_number',))} AS project_number,
    {project_hierarchy_expr} AS project_hierarchy,
    {_struct_or_flat(col_map, 'service', 'description', ('service_description',))} AS service_description,
    {_struct_or_flat(col_map, 'service', 'id', ('service_id',))} AS service_id,
    {_struct_or_flat(col_map, 'sku', 'description', ('sku_description',))} AS sku_description,
    {currency_expr} AS currency,
    {_flat_col(col_map, ('cost_type',))} AS cost_type,
    {usage_start_expr} AS usage_start_time,
    {usage_end_expr} AS usage_end_time,
    {_struct_or_flat(col_map, 'usage', 'amount', ('usage_amount',), 'DOUBLE')} AS usage_amount,
    {_struct_or_flat(col_map, 'usage', 'unit', ('usage_unit',))} AS usage_unit,
    {cost_brl_expr} AS cost_brl,
    {conv_rate_expr} AS conversion_rate,
    {cost_usd_expr} AS cost_usd,
    EXTRACT(MONTH FROM {usage_start_expr}) AS month_start,
    EXTRACT(YEAR FROM {usage_start_expr}) AS year_start,
    EXTRACT(DAY FROM {usage_start_expr}) AS day_start,
    EXTRACT(MONTH FROM {usage_end_expr}) AS month_end,
    EXTRACT(YEAR FROM {usage_end_expr}) AS year_end,
    EXTRACT(DAY FROM {usage_end_expr}) AS day_end,
    strftime({usage_start_expr}, '%Y%m') AS billing_period_start,
    strftime({usage_end_expr}, '%Y%m') AS billing_period_end,
    {credits_exact_expr} AS total_credits,
    {credit_type_expr} AS credit_type,
    {credit_id_expr} AS credit_id,
    {credit_name_expr} AS credit_name,
    {credit_full_name_expr} AS credit_full_name,
    {raw_inv_month} AS invoice_month,
    {cost_exact_expr} AS cost_exact,
    {credits_exact_expr} AS total_credits_exact,
    {net_exact_expr} AS net_cost_exact,
    {list_exact_expr} AS cost_at_list_exact,
    {is_complete_expr} AS is_month_complete
FROM {relation_sql} AS src
WHERE {where_sql}
"""

        # 1. Reconcile BRL currency gate on filtered rows.
        try:
            currency_rows = ctx.con.execute(
                f"SELECT DISTINCT upper(trim({currency_expr})) FROM {relation_sql} AS src WHERE {where_sql}"
            ).fetchall()
        except duckdb.Error as exc:
            raise BridgeIntegrityError(f"DuckDB failed checking GCP currencies: {exc}") from exc

        currencies_present = sorted({str(r[0]) for r in currency_rows if r[0] is not None and str(r[0]) != ""})
        non_brl = [c for c in currencies_present if c != brl_code]
        if non_brl:
            warn_msg = (
                f"GCP non-BRL currency detected ({', '.join(non_brl)}): "
                f"cost_brl is strictly gated to NULL for non-BRL rows; use cost_exact + currency."
            )
            warnings.append(warn_msg)
            tie_out_checks.append(
                TieOutCheck(
                    name="gcp_brl_currency_gate",
                    status="warn",
                    message=warn_msg,
                    details={
                        "currencies_present": currencies_present,
                        "non_brl_currencies": non_brl,
                    },
                )
            )
        else:
            tie_out_checks.append(
                TieOutCheck(
                    name="gcp_brl_currency_gate",
                    status="pass",
                    message="All GCP billing rows are BRL; cost_brl equals cost_exact.",
                    details={"currencies_present": currencies_present, "non_brl_currencies": []},
                )
            )

        # 2. Reconcile exploded credits[].amount (DOUBLE -> DECIMAL(38,9)) vs total_credits_exact
        #    and net_cost_exact == cost_exact + total_credits_exact.
        try:
            net_row = ctx.con.execute(
                f"""
                SELECT
                    COUNT(*),
                    SUM({cost_exact_expr}),
                    SUM({credits_exact_expr}),
                    SUM({net_exact_expr}),
                    SUM({cost_exact_expr} + {credits_exact_expr} - {net_exact_expr})
                FROM {relation_sql} AS src
                WHERE {where_sql}
                """
            ).fetchone()
        except duckdb.Error as exc:
            raise BridgeIntegrityError(f"DuckDB failed computing GCP exact totals: {exc}") from exc

        emitted_rows = int(net_row[0]) if net_row and net_row[0] is not None else 0
        total_cost_dec = _to_decimal(net_row[1] if net_row else None)
        total_credits_dec = _to_decimal(net_row[2] if net_row else None)
        total_net_dec = _to_decimal(net_row[3] if net_row else None)
        net_identity_delta = _to_decimal(net_row[4] if net_row else None)

        if net_identity_delta != _ZERO:
            raise ReconciliationError(
                f"GCP net_cost_exact parity failed: SUM(cost_exact + total_credits_exact - net_cost_exact) "
                f"= {_format_decimal_9(net_identity_delta)} (expected 0.000000000)."
            )

        if has_credits_array:
            cred_actual = _quote_ident(col_map["credits"][0])
            try:
                exploded_row = ctx.con.execute(
                    f"""
                    SELECT
                        COALESCE(SUM(CAST(c.amount AS DECIMAL(38,9))), CAST(0 AS DECIMAL(38,9)))
                    FROM (
                        SELECT unnest({cred_actual}) AS c
                        FROM {relation_sql} AS src
                        WHERE {where_sql} AND {cred_actual} IS NOT NULL AND len({cred_actual}) > 0
                    ) AS exploded
                    """
                ).fetchone()
            except duckdb.Error as exc:
                raise BridgeIntegrityError(f"DuckDB failed exploding GCP credits[]: {exc}") from exc

            exploded_credits_dec = _to_decimal(exploded_row[0] if exploded_row else None)
            credits_delta = exploded_credits_dec - total_credits_dec
            if credits_delta != _ZERO:
                raise ReconciliationError(
                    f"GCP credits[] explosion parity failed: exploded SUM(CAST(c.amount AS DECIMAL(38,9)))="
                    f"{_format_decimal_9(exploded_credits_dec)} vs total_credits_exact="
                    f"{_format_decimal_9(total_credits_dec)} (delta={_format_decimal_9(credits_delta)})."
                )
            tie_out_checks.append(
                TieOutCheck(
                    name="gcp_credits_explosion_parity",
                    status="pass",
                    message=(
                        f"Exploded credits[].amount matches total_credits_exact with 0.000000000 delta "
                        f"({_format_decimal_9(total_credits_dec)})."
                    ),
                    details={
                        "exploded_credits_total": _format_decimal_9(exploded_credits_dec),
                        "total_credits_exact": _format_decimal_9(total_credits_dec),
                        "delta": _format_decimal_9(credits_delta),
                    },
                )
            )

        # 3. Monthly control_totals tie-out (0.00 exact diff; incomplete months excluded from pass/fail).
        expected_ct_rows = _extract_expected_control_totals(ctx.manifest)
        if expected_ct_rows:
            try:
                actual_monthly_rows = ctx.con.execute(
                    f"""
                    SELECT
                        {raw_inv_month} AS invoice_month,
                        upper(trim({currency_expr})) AS currency,
                        SUM({cost_exact_expr}) AS gross_cost_exact,
                        SUM({credits_exact_expr}) AS total_credits_exact,
                        SUM({net_exact_expr}) AS net_cost_exact,
                        SUM({list_exact_expr}) AS cost_at_list_exact
                    FROM {relation_sql} AS src
                    WHERE {where_sql}
                    GROUP BY 1, 2
                    """
                ).fetchall()
            except duckdb.Error as exc:
                raise BridgeIntegrityError(f"DuckDB failed computing GCP monthly control totals: {exc}") from exc

            actual_by_key: Dict[Tuple[str, str], Dict[str, Optional[Decimal]]] = {}
            for r in actual_monthly_rows:
                key = (str(r[0]), str(r[1] or ""))
                actual_by_key[key] = {
                    "gross_cost_exact": _to_decimal(r[2]),
                    "total_credits_exact": _to_decimal(r[3]),
                    "net_cost_exact": _to_decimal(r[4]),
                    "cost_at_list_exact": _to_decimal(r[5]) if r[5] is not None else None,
                }

            compared_months: List[Dict[str, Any]] = []
            excluded_months: List[str] = []
            mismatches: List[str] = []

            for exp in expected_ct_rows:
                ym = exp["invoice_month"]
                cur = exp["currency"]
                if ym in incomplete_months:
                    if ym not in excluded_months:
                        excluded_months.append(ym)
                    continue

                actual = actual_by_key.get((ym, cur))
                if actual is None:
                    mismatches.append(f"{ym}/{cur}: missing in exported billing rows")
                    continue

                month_detail: Dict[str, Any] = {
                    "invoice_month": ym,
                    "currency": cur,
                    "deltas": {},
                }
                for field in ("gross_cost_exact", "total_credits_exact", "net_cost_exact", "cost_at_list_exact"):
                    exp_val = exp.get(field)
                    if exp_val is None:
                        continue
                    exp_dec = _to_decimal(exp_val)
                    act_dec = actual.get(field)
                    if act_dec is None:
                        mismatches.append(f"{ym}/{cur} {field}: expected {_format_decimal_9(exp_dec)}, got NULL")
                        continue
                    delta = act_dec - exp_dec
                    month_detail["deltas"][field] = _format_decimal_9(delta)
                    if delta != _ZERO:
                        mismatches.append(
                            f"{ym}/{cur} {field}: actual={_format_decimal_9(act_dec)} vs "
                            f"control_total={_format_decimal_9(exp_dec)} (delta={_format_decimal_9(delta)})"
                        )
                compared_months.append(month_detail)

            if mismatches:
                raise ReconciliationError(
                    "GCP control_totals parity failed: " + "; ".join(mismatches)
                )

            tie_out_checks.append(
                TieOutCheck(
                    name="gcp_control_totals_parity",
                    status="pass",
                    message=(
                        f"Verified {len(compared_months)} complete GCP month/currency slice(s) "
                        f"against manifest.control_totals with 0.000000000 delta."
                    ),
                    details={
                        "compared": compared_months,
                        "excluded_incomplete_months": sorted(excluded_months),
                    },
                )
            )

        # 4. Stream drop-in legacy v1 CSV (31 exact columns) + row-aligned exact sidecar CSV.
        v1_cols_sql = ", ".join(_quote_ident(col) for col in expected_columns)
        sidecar_cols_sql = ", ".join(_quote_ident(col) for col in sidecar_columns)
        escaped_out = _quote_str(str(out_path))
        escaped_sidecar = _quote_str(str(sidecar_path))
        try:
            ctx.con.execute(f"CREATE OR REPLACE TEMP TABLE _gcp_v1_staged AS {staged_select_sql}")
            try:
                ctx.con.execute(
                    f"COPY (SELECT {v1_cols_sql} FROM _gcp_v1_staged ORDER BY row_index) "
                    f"TO {escaped_out} (HEADER, FORMAT CSV, NULL '')"
                )
                ctx.con.execute(
                    f"COPY (SELECT {sidecar_cols_sql} FROM _gcp_v1_staged ORDER BY row_index) "
                    f"TO {escaped_sidecar} (HEADER, FORMAT CSV, NULL '')"
                )
            finally:
                ctx.con.execute("DROP TABLE IF EXISTS _gcp_v1_staged")
        except duckdb.Error as exc:
            raise BridgeIntegrityError(f"DuckDB failed writing GCP v1 CSV and exact sidecar: {exc}") from exc

        tie_out_checks.append(
            TieOutCheck(
                name="gcp_invoice_month_filter",
                status="pass",
                message=(
                    f"Emitted {emitted_rows} invoice.month-filtered GCP row(s) "
                    f"(net_cost_exact={_format_decimal_9(total_net_dec)})."
                ),
                details={
                    "window_start_month": window_start_ym,
                    "window_end_month": window_end_ym,
                    "emitted_rows": emitted_rows,
                    "gross_cost_exact": _format_decimal_9(total_cost_dec),
                    "total_credits_exact": _format_decimal_9(total_credits_dec),
                    "net_cost_exact": _format_decimal_9(total_net_dec),
                },
            )
        )

        for ds in matching_ds:
            dataset_actions[ds.name] = f"emitted:{out_path.name}"

        outputs.append(
            OutputArtifact(
                role="usage_v1_compat",
                path=out_path,
                billing_basis=str(out_cfg["billing_basis"]),
                schema_profiles=profiles_used,
                row_count=emitted_rows,
                column_count=expected_col_count,
                total_cost=_format_decimal_9(total_net_dec),
            )
        )
        outputs.append(
            OutputArtifact(
                role="usage_v1_exact_sidecar",
                path=sidecar_path,
                billing_basis=str(sidecar_cfg["billing_basis"]),
                schema_profiles=profiles_used,
                row_count=emitted_rows,
                column_count=sidecar_col_count,
                total_cost=_format_decimal_9(total_net_dec),
            )
        )

        return HyperscalerResult(
            outputs=tuple(outputs),
            dataset_actions=dataset_actions,
            tie_out_checks=tuple(tie_out_checks),
            warnings=tuple(warnings),
        )
