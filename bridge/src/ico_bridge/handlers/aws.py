# SPDX-License-Identifier: Apache-2.0
#
# Copyright 2026 Intellibold. All rights reserved.
#
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

"""AWS bridge handler: CUR 2.0 Parquet validation, String->DECIMAL/TIMESTAMP casts,
anti-double-counting checks, invoice_summaries tie-out, and Cost Explorer isolation."""

from __future__ import annotations

from decimal import Decimal
import gzip
import json
from typing import Any, Dict, List, Optional, Sequence, Tuple

import duckdb

from ico_bridge.errors import BridgeIntegrityError, ManifestValidationError, ReconciliationError
from ico_bridge.handlers import BridgeContext
from ico_bridge.handlers.sql_helpers import (
    ZERO,
    RelationSchema,
    build_reader_sql,
    describe_relation,
    format_decimal_9,
    quote_ident,
    quote_str,
    to_decimal,
)
from ico_bridge.models import HyperscalerResult, ResolvedDataset, TieOutCheck

_CUR_COLUMN_ALIASES: Dict[str, Tuple[str, ...]] = {
    "billing_period": ("billing_period", "billingPeriod"),
    "bill_billing_period_start_date": (
        "bill_billing_period_start_date",
        "bill/BillingPeriodStartDate",
    ),
    "bill_invoice_id": ("bill_invoice_id", "bill/InvoiceId"),
    "line_item_line_item_type": ("line_item_line_item_type", "lineItem/LineItemType"),
    "line_item_currency_code": ("line_item_currency_code", "lineItem/CurrencyCode"),
    "line_item_unblended_cost": ("line_item_unblended_cost", "lineItem/UnblendedCost"),
    "line_item_net_unblended_cost": (
        "line_item_net_unblended_cost",
        "lineItem/NetUnblendedCost",
    ),
    "reservation_effective_cost": (
        "reservation_effective_cost",
        "reservation/EffectiveCost",
    ),
    "savings_plan_savings_plan_effective_cost": (
        "savings_plan_savings_plan_effective_cost",
        "savingsPlan/SavingsPlanEffectiveCost",
    ),
    "reservation_unused_recurring_fee": (
        "reservation_unused_recurring_fee",
        "reservation/UnusedRecurringFee",
    ),
    "reservation_unused_amortized_upfront_fee_for_billing_period": (
        "reservation_unused_amortized_upfront_fee_for_billing_period",
        "reservation/UnusedAmortizedUpfrontFeeForBillingPeriod",
    ),
}


def _find_cur_column_name(schema: RelationSchema, logical_name: str) -> Optional[str]:
    """Return the actual DuckDB column name matching a logical CUR column or its legacy alias."""
    candidates = _CUR_COLUMN_ALIASES.get(logical_name, (logical_name,))
    for cand in candidates:
        actual = schema.actual_name(cand)
        if actual is not None:
            return actual
    return None


def _load_invoice_summaries(
    invoicing_datasets: Sequence[ResolvedDataset],
    manifest: Dict[str, Any],
) -> List[Dict[str, Any]]:
    """Extract normalized (billing_period, invoice_id, currency, total_amount) entries
    from aws.invoicing.summaries.v2 files or manifest.control_totals."""
    records: List[Dict[str, Any]] = []
    seen_keys: set[Tuple[str, str]] = set()

    for ds in invoicing_datasets:
        for rf in ds.files:
            raw_bytes = rf.path.read_bytes()
            if ds.compression == "gzip" or rf.path.suffix == ".gz":
                text = gzip.decompress(raw_bytes).decode("utf-8")
            else:
                text = raw_bytes.decode("utf-8")
            for line in text.splitlines():
                stripped = line.strip()
                if not stripped:
                    continue
                try:
                    obj = json.loads(stripped)
                except json.JSONDecodeError as exc:
                    raise BridgeIntegrityError(
                        f"Invalid JSONL in {rf.relative_path}: {exc}"
                    ) from exc
                period = str(obj.get("requested_month") or rf.period or "").strip()
                summary = obj.get("summary") if isinstance(obj.get("summary"), dict) else obj
                inv_id = summary.get("InvoiceId") or summary.get("invoice_id")
                base = summary.get("BaseCurrencyAmount") or {}
                currency = str(
                    base.get("CurrencyCode") or summary.get("base_currency") or "USD"
                ).strip().upper()
                total_raw = base.get("TotalAmount")
                if total_raw is None:
                    total_raw = summary.get("total_amount")
                if inv_id and total_raw is not None:
                    key = (period, str(inv_id))
                    if key not in seen_keys:
                        seen_keys.add(key)
                        records.append(
                            {
                                "billing_period": period,
                                "invoice_id": str(inv_id),
                                "currency": currency,
                                "total_amount": to_decimal(total_raw),
                            }
                        )

    if not records and isinstance(manifest.get("control_totals"), dict):
        for period, entries in manifest["control_totals"].items():
            if not isinstance(entries, list):
                continue
            for entry in entries:
                if not isinstance(entry, dict):
                    continue
                inv_id = entry.get("invoice_id")
                total_raw = entry.get("total_amount")
                currency = str(entry.get("base_currency") or "USD").strip().upper()
                if inv_id and total_raw is not None:
                    key = (str(period), str(inv_id))
                    if key not in seen_keys:
                        seen_keys.add(key)
                        records.append(
                            {
                                "billing_period": str(period),
                                "invoice_id": str(inv_id),
                                "currency": currency,
                                "total_amount": to_decimal(total_raw),
                            }
                        )

    return records


class AwsBridgeHandler:
    """AWS operator bridge handler for CUR 2.0 / Legacy CUR validation and Invoice tie-out."""

    hyperscaler: str = "aws"

    def run(self, ctx: BridgeContext) -> HyperscalerResult:
        spec = ctx.hyperscaler_spec
        cur_profiles = set(spec.get("cur_profiles", ("aws.cur2.v1", "aws.cur_legacy.v1")))
        invoicing_profiles = set(spec.get("invoicing_profiles", ("aws.invoicing.summaries.v2",)))
        directional_profiles = set(
            spec.get("directional_profiles", ("aws.ce.monthly_fallback.v2", "aws.ce.commitments_13m.v2"))
        )
        auxiliary_profiles = set(spec.get("auxiliary_profiles", ("aws.commitment.inventory.v2",)))
        wire_norm = spec.get("wire_normalizations", {})
        str_decimal_cols: List[str] = list(wire_norm.get("string_decimal_38_9_columns", ()))
        str_timestamp_cols: List[str] = list(wire_norm.get("string_timestamp_columns", ()))
        manual_compat_code = str(
            wire_norm.get("manual_discount_compat_limitation_code", "AWS_CUR_MANUAL_DISCOUNT_COMPAT")
        )
        anti_dc = spec.get("anti_double_counting", {})
        standalone_discounts: List[str] = list(
            anti_dc.get(
                "standalone_discount_line_item_types",
                ("EdpDiscount", "PrivateRateDiscount", "BundledDiscount", "SppDiscount", "DistributorDiscount"),
            )
        )
        cash_commit_types: List[str] = list(
            anti_dc.get(
                "cash_commitment_fee_line_item_types",
                ("RIFee", "Fee", "SavingsPlanRecurringFee", "SavingsPlanUpfrontFee", "SavingsPlanNegation"),
            )
        )
        tie_invariants = spec.get("tie_out_invariants", {})
        rel_tol = Decimal(str(tie_invariants.get("relative_tolerance_ratio", "0.0001")))
        abs_tol_by_cur: Dict[str, Decimal] = {
            k.upper(): Decimal(str(v))
            for k, v in (tie_invariants.get("absolute_tolerance_by_currency") or {"DEFAULT": "0.05", "BRL": "0.10"}).items()
        }

        dataset_actions: Dict[str, str] = {}
        tie_out_checks: List[TieOutCheck] = []
        warnings: List[str] = []

        # 1. Enforce directional Cost Explorer isolation (invoice_reconcilable MUST be false).
        directional_ds = [ds for ds in ctx.datasets if ds.schema_profile in directional_profiles]
        for ds in directional_ds:
            if ds.invoice_reconcilable:
                raise ManifestValidationError(
                    f"Directional Cost Explorer dataset {ds.name!r} ({ds.schema_profile}) "
                    f"must declare invoice_reconcilable=false."
                )
            dataset_actions[ds.name] = "isolated_directional_non_reconcilable"

        if directional_ds:
            ce_msg = (
                "Directional Cost Explorer dataset(s) isolated from legal Invoice tie-out "
                f"(invoice_reconcilable=false): {', '.join(ds.name for ds in directional_ds)}."
            )
            warnings.append(ce_msg)
            tie_out_checks.append(
                TieOutCheck(
                    name="aws_ce_directional_isolation",
                    status="warn",
                    message=ce_msg,
                    details={
                        "datasets": [ds.name for ds in directional_ds],
                        "schema_profiles": sorted({ds.schema_profile for ds in directional_ds}),
                        "invoice_reconcilable": False,
                    },
                )
            )

        # 2. Track auxiliary and invoicing datasets.
        invoicing_ds = [ds for ds in ctx.datasets if ds.schema_profile in invoicing_profiles]
        for ds in invoicing_ds:
            dataset_actions[ds.name] = "loaded_invoice_summaries"
        for ds in ctx.datasets:
            if ds.schema_profile in auxiliary_profiles:
                dataset_actions[ds.name] = "validated_auxiliary"

        # 3. Warn loudly on AWS_CUR_MANUAL_DISCOUNT_COMPAT limitation.
        compat_limitations = [
            lim
            for lim in (ctx.manifest.get("limitations") or ())
            if isinstance(lim, dict) and lim.get("code") == manual_compat_code
        ]
        if compat_limitations:
            compat_msg = (
                f"{manual_compat_code}: CUR 2.0 export has INCLUDE_MANUAL_DISCOUNT_COMPATIBILITY=TRUE, "
                f"which drops 'discount' and 'discount_total_discount' columns."
            )
            warnings.append(compat_msg)
            tie_out_checks.append(
                TieOutCheck(
                    name="aws_cur_manual_discount_compat",
                    status="warn",
                    message=compat_msg,
                    details={
                        "limitation_code": manual_compat_code,
                        "omitted_columns": ["discount", "discount_total_discount"],
                    },
                )
            )

        # 4. Validate CUR 2.0 / Legacy CUR Parquet without materializing a legacy CSV.
        cur_ds = [ds for ds in ctx.datasets if ds.schema_profile in cur_profiles]
        non_empty_cur = [ds for ds in cur_ds if ds.files]
        invoice_summaries = _load_invoice_summaries(invoicing_ds, ctx.manifest)

        if not non_empty_cur:
            for ds in cur_ds:
                dataset_actions[ds.name] = "validated_cur_empty"
            if invoice_summaries:
                tie_out_checks.append(
                    TieOutCheck(
                        name="aws_invoice_summaries_tie_out",
                        status="skipped",
                        message="No non-empty CUR 2.0 / Legacy CUR dataset present; Invoice tie-out skipped.",
                        details={"invoice_summaries_count": len(invoice_summaries)},
                    )
                )
            return HyperscalerResult(
                outputs=(),
                dataset_actions=dataset_actions,
                tie_out_checks=tuple(tie_out_checks),
                warnings=tuple(warnings),
            )

        for ds in cur_ds:
            dataset_actions[ds.name] = "validated_cur_parquet"

        relation_sql = build_reader_sql(non_empty_cur, hyperscaler="aws")
        schema = describe_relation(ctx.con, relation_sql, context="AWS CUR")

        # 4a. Validate String -> DECIMAL(38,9) casts.
        validated_decimals: Dict[str, Dict[str, Any]] = {}
        dec_failures: List[str] = []
        for col in str_decimal_cols:
            actual = schema.actual_name(col)
            if actual is None:
                continue
            q = quote_ident(actual)
            try:
                row = ctx.con.execute(
                    f"""
                    SELECT
                        COUNT(*) FILTER (WHERE {q} IS NOT NULL AND trim(CAST({q} AS VARCHAR)) != ''),
                        COUNT(*) FILTER (
                            WHERE {q} IS NOT NULL
                              AND trim(CAST({q} AS VARCHAR)) != ''
                              AND TRY_CAST(trim(CAST({q} AS VARCHAR)) AS DECIMAL(38,9)) IS NULL
                        ),
                        COALESCE(
                            SUM(TRY_CAST(NULLIF(trim(CAST({q} AS VARCHAR)), '') AS DECIMAL(38,9))),
                            CAST(0 AS DECIMAL(38,9))
                        )
                    FROM {relation_sql}
                    """
                ).fetchone()
            except duckdb.Error as exc:
                raise BridgeIntegrityError(f"DuckDB failed casting AWS column {actual!r} to DECIMAL(38,9): {exc}") from exc

            non_empty = int(row[0]) if row and row[0] is not None else 0
            failed = int(row[1]) if row and row[1] is not None else 0
            col_sum = format_decimal_9(row[2] if row else None)
            if failed > 0:
                dec_failures.append(f"{actual} ({failed} uncastable value(s))")
            validated_decimals[col] = {
                "non_empty_count": non_empty,
                "failed_count": failed,
                "sum": col_sum,
            }

        if dec_failures:
            raise ReconciliationError(
                "AWS CUR 2.0 String->DECIMAL(38,9) cast failed for: " + ", ".join(dec_failures)
            )
        tie_out_checks.append(
            TieOutCheck(
                name="aws_cur2_string_decimal_casts",
                status="pass",
                message=f"Validated {len(validated_decimals)} AWS CUR String->DECIMAL(38,9) column(s).",
                details={"validated_columns": validated_decimals},
            )
        )

        # 4b. Validate String -> TIMESTAMP casts (all 4 RI/SP dates).
        validated_timestamps: Dict[str, Dict[str, Any]] = {}
        ts_failures: List[str] = []
        for col in str_timestamp_cols:
            actual = schema.actual_name(col)
            if actual is None:
                continue
            q = quote_ident(actual)
            try:
                row = ctx.con.execute(
                    f"""
                    SELECT
                        COUNT(*) FILTER (WHERE {q} IS NOT NULL AND trim(CAST({q} AS VARCHAR)) != ''),
                        COUNT(*) FILTER (
                            WHERE {q} IS NOT NULL
                              AND trim(CAST({q} AS VARCHAR)) != ''
                              AND TRY_CAST(trim(CAST({q} AS VARCHAR)) AS TIMESTAMP) IS NULL
                        )
                    FROM {relation_sql}
                    """
                ).fetchone()
            except duckdb.Error as exc:
                raise BridgeIntegrityError(f"DuckDB failed casting AWS column {actual!r} to TIMESTAMP: {exc}") from exc

            non_empty = int(row[0]) if row and row[0] is not None else 0
            failed = int(row[1]) if row and row[1] is not None else 0
            if failed > 0:
                ts_failures.append(f"{actual} ({failed} uncastable value(s))")
            validated_timestamps[col] = {
                "non_null_count": non_empty,
                "failed_count": failed,
            }

        if ts_failures:
            raise ReconciliationError(
                "AWS CUR 2.0 String->TIMESTAMP cast failed for: " + ", ".join(ts_failures)
            )
        tie_out_checks.append(
            TieOutCheck(
                name="aws_cur2_string_timestamp_casts",
                status="pass",
                message=f"Validated {len(validated_timestamps)} AWS CUR String->TIMESTAMP column(s).",
                details={"validated_columns": validated_timestamps},
            )
        )

        # 4c. Anti-double-counting checks (unblended vs net_unblended; RIFee/SP fees vs amortized covered usage).
        unblended_col = _find_cur_column_name(schema, "line_item_unblended_cost")
        if unblended_col is None:
            raise ManifestValidationError(
                "AWS CUR dataset is missing required line_item_unblended_cost column."
            )
        net_col = _find_cur_column_name(schema, "line_item_net_unblended_cost")
        type_col = _find_cur_column_name(schema, "line_item_line_item_type")

        q_unblended = f"CAST({quote_ident(unblended_col)} AS DECIMAL(38,9))"
        q_net = f"CAST({quote_ident(net_col)} AS DECIMAL(38,9))" if net_col else "CAST(NULL AS DECIMAL(38,9))"
        q_type = f"CAST({quote_ident(type_col)} AS VARCHAR)" if type_col else "CAST('' AS VARCHAR)"

        disc_list_sql = ", ".join(quote_str(t) for t in standalone_discounts)
        commit_list_sql = ", ".join(quote_str(t) for t in cash_commit_types)

        try:
            dc_row = ctx.con.execute(
                f"""
                SELECT
                    COALESCE(SUM({q_unblended}), CAST(0 AS DECIMAL(38,9))),
                    COALESCE(
                        SUM(CASE WHEN {q_type} IN ({disc_list_sql}) THEN {q_unblended} ELSE CAST(0 AS DECIMAL(38,9)) END),
                        CAST(0 AS DECIMAL(38,9))
                    ),
                    COALESCE(
                        SUM(CASE WHEN {q_type} NOT IN ({disc_list_sql}) THEN COALESCE({q_net}, CAST(0 AS DECIMAL(38,9))) ELSE CAST(0 AS DECIMAL(38,9)) END),
                        CAST(0 AS DECIMAL(38,9))
                    ),
                    COALESCE(
                        SUM(CASE WHEN {q_type} IN ({commit_list_sql}) THEN {q_unblended} ELSE CAST(0 AS DECIMAL(38,9)) END),
                        CAST(0 AS DECIMAL(38,9))
                    ),
                    COALESCE(
                        SUM(CASE WHEN {q_type} IN ('SavingsPlanCoveredUsage', 'SavingsPlanNegation') THEN {q_unblended} ELSE CAST(0 AS DECIMAL(38,9)) END),
                        CAST(0 AS DECIMAL(38,9))
                    ),
                    COUNT(*) FILTER (WHERE {q_type} IN ({disc_list_sql})),
                    COALESCE(
                        SUM(CASE WHEN {q_type} IN ({disc_list_sql}) THEN COALESCE({q_net}, CAST(0 AS DECIMAL(38,9))) ELSE CAST(0 AS DECIMAL(38,9)) END),
                        CAST(0 AS DECIMAL(38,9))
                    ),
                    COALESCE(
                        SUM(CASE WHEN {q_type} = 'DiscountedUsage' THEN {q_unblended} ELSE CAST(0 AS DECIMAL(38,9)) END),
                        CAST(0 AS DECIMAL(38,9))
                    )
                FROM {relation_sql}
                """
            ).fetchone()
        except duckdb.Error as exc:
            raise BridgeIntegrityError(f"DuckDB failed AWS anti-double-counting checks: {exc}") from exc

        cash_unblended = to_decimal(dc_row[0] if dc_row else None)
        standalone_disc_total = to_decimal(dc_row[1] if dc_row else None)
        net_excl_disc = to_decimal(dc_row[2] if dc_row else None)
        cash_commit_fees = to_decimal(dc_row[3] if dc_row else None)
        sp_negation_net = to_decimal(dc_row[4] if dc_row else None)
        standalone_disc_count = int(dc_row[5]) if dc_row and dc_row[5] is not None else 0
        standalone_disc_net_total = to_decimal(dc_row[6] if dc_row else None)
        discounted_usage_unblended = to_decimal(dc_row[7] if dc_row else None)

        base_abs_tol = abs_tol_by_cur.get("DEFAULT", Decimal("0.05"))
        unblended_violations: List[str] = []
        if net_col is not None:
            if standalone_disc_count > 0:
                if abs(standalone_disc_net_total) > base_abs_tol:
                    unblended_violations.append(
                        f"standalone discount row(s) carry non-zero line_item_net_unblended_cost "
                        f"({format_decimal_9(standalone_disc_net_total)}), which double-counts discounts "
                        f"against net usage rows"
                    )
                unblended_vs_net_delta = abs(cash_unblended - net_excl_disc)
                unblended_rel_thresh = abs(cash_unblended) * rel_tol
                if unblended_vs_net_delta > base_abs_tol and (
                    cash_unblended == ZERO or unblended_vs_net_delta > unblended_rel_thresh
                ):
                    unblended_violations.append(
                        f"cash line_item_unblended_cost ({format_decimal_9(cash_unblended)}) does not "
                        f"reconcile with line_item_net_unblended_cost excluding standalone discounts "
                        f"({format_decimal_9(net_excl_disc)}, delta={format_decimal_9(cash_unblended - net_excl_disc)})"
                    )
            elif cash_unblended >= ZERO and net_excl_disc > cash_unblended + base_abs_tol:
                unblended_violations.append(
                    f"line_item_net_unblended_cost ({format_decimal_9(net_excl_disc)}) exceeds gross "
                    f"line_item_unblended_cost ({format_decimal_9(cash_unblended)})"
                )

        if unblended_violations:
            raise ReconciliationError(
                "AWS anti-double-counting check (unblended vs net_unblended) failed: "
                + "; ".join(unblended_violations)
            )

        tie_out_checks.append(
            TieOutCheck(
                name="aws_anti_double_count_unblended_vs_net",
                status="pass",
                message=(
                    f"Verified line_item_unblended_cost ({format_decimal_9(cash_unblended)}) vs "
                    f"line_item_net_unblended_cost excl. standalone discounts "
                    f"({format_decimal_9(net_excl_disc)})."
                ),
                details={
                    "cash_unblended_total": format_decimal_9(cash_unblended),
                    "standalone_discount_unblended_total": format_decimal_9(standalone_disc_total),
                    "standalone_discount_net_total": format_decimal_9(standalone_disc_net_total),
                    "standalone_discount_row_count": standalone_disc_count,
                    "net_unblended_excl_standalone_discounts": format_decimal_9(net_excl_disc),
                    "has_net_unblended_column": net_col is not None,
                },
            )
        )

        ri_eff_col = _find_cur_column_name(schema, "reservation_effective_cost")
        sp_eff_col = _find_cur_column_name(schema, "savings_plan_savings_plan_effective_cost")
        ri_eff_expr = (
            f"CASE WHEN {q_type} = 'DiscountedUsage' THEN COALESCE(CAST({quote_ident(ri_eff_col)} AS DECIMAL(38,9)), CAST(0 AS DECIMAL(38,9))) ELSE CAST(0 AS DECIMAL(38,9)) END"
            if ri_eff_col
            else "CAST(0 AS DECIMAL(38,9))"
        )
        sp_eff_expr = (
            f"CASE WHEN {q_type} = 'SavingsPlanCoveredUsage' THEN COALESCE(CAST({quote_ident(sp_eff_col)} AS DECIMAL(38,9)), CAST(0 AS DECIMAL(38,9))) ELSE CAST(0 AS DECIMAL(38,9)) END"
            if sp_eff_col
            else "CAST(0 AS DECIMAL(38,9))"
        )
        try:
            amort_row = ctx.con.execute(
                f"SELECT COALESCE(SUM({ri_eff_expr} + {sp_eff_expr}), CAST(0 AS DECIMAL(38,9))) FROM {relation_sql}"
            ).fetchone()
        except duckdb.Error as exc:
            raise BridgeIntegrityError(f"DuckDB failed AWS amortized commitment check: {exc}") from exc

        amort_covered_total = to_decimal(amort_row[0] if amort_row else None)
        commit_violations: List[str] = []
        if abs(sp_negation_net) > base_abs_tol:
            commit_violations.append(
                f"SavingsPlanCoveredUsage + SavingsPlanNegation unblended net is "
                f"{format_decimal_9(sp_negation_net)} (expected 0 within tolerance {base_abs_tol}); "
                f"missing or unbalanced SavingsPlanNegation double-counts Savings Plans alongside SavingsPlanRecurringFee"
            )
        if abs(discounted_usage_unblended) > base_abs_tol:
            commit_violations.append(
                f"DiscountedUsage rows carry non-zero line_item_unblended_cost "
                f"({format_decimal_9(discounted_usage_unblended)}); Reserved Instance covered usage must be 0 "
                f"in cash unblended basis to avoid double-counting alongside RIFee"
            )

        if commit_violations:
            raise ReconciliationError(
                "AWS anti-double-counting check (commitments) failed: " + "; ".join(commit_violations)
            )

        tie_out_checks.append(
            TieOutCheck(
                name="aws_anti_double_count_commitments",
                status="pass",
                message=(
                    f"Verified cash commitment fees ({format_decimal_9(cash_commit_fees)}) isolated from "
                    f"amortized covered usage ({format_decimal_9(amort_covered_total)}) with zero SP negation "
                    f"and DiscountedUsage cash drift."
                ),
                details={
                    "cash_commitment_fees_total": format_decimal_9(cash_commit_fees),
                    "amortized_covered_usage_total": format_decimal_9(amort_covered_total),
                    "sp_negation_net_check": format_decimal_9(sp_negation_net),
                    "discounted_usage_unblended_check": format_decimal_9(discounted_usage_unblended),
                },
            )
        )

        # 4d. Tie out (billing_period, bill_invoice_id) against invoice_summaries.
        inv_id_col = _find_cur_column_name(schema, "bill_invoice_id")
        if invoice_summaries and inv_id_col is not None:
            bp_col = _find_cur_column_name(schema, "billing_period")
            bp_start_col = _find_cur_column_name(schema, "bill_billing_period_start_date")
            if bp_col is not None:
                bp_expr = f"trim(CAST({quote_ident(bp_col)} AS VARCHAR))"
            elif bp_start_col is not None:
                bp_expr = f"strftime(TRY_CAST({quote_ident(bp_start_col)} AS TIMESTAMP), '%Y-%m')"
            else:
                default_period = non_empty_cur[0].files[0].period or ""
                bp_expr = quote_str(default_period)

            q_inv_id = f"trim(CAST({quote_ident(inv_id_col)} AS VARCHAR))"
            try:
                cur_inv_rows = ctx.con.execute(
                    f"""
                    SELECT
                        {bp_expr} AS billing_period,
                        {q_inv_id} AS bill_invoice_id,
                        COALESCE(SUM({q_unblended}), CAST(0 AS DECIMAL(38,9))) AS cur_total
                    FROM {relation_sql}
                    WHERE {q_inv_id} IS NOT NULL AND {q_inv_id} != ''
                    GROUP BY 1, 2
                    """
                ).fetchall()
            except duckdb.Error as exc:
                raise BridgeIntegrityError(f"DuckDB failed AWS invoice tie-out aggregation: {exc}") from exc

            cur_by_key: Dict[Tuple[str, str], Decimal] = {
                (str(r[0]), str(r[1])): to_decimal(r[2]) for r in cur_inv_rows
            }

            invoice_results: List[Dict[str, Any]] = []
            tie_failures: List[str] = []
            for inv in invoice_summaries:
                key = (inv["billing_period"], inv["invoice_id"])
                inv_total: Decimal = inv["total_amount"]
                cur_code: str = inv["currency"]
                cur_total = cur_by_key.get(key)
                if cur_total is None:
                    tie_failures.append(
                        f"{key[0]}/{key[1]}: invoice present in invoice_summaries "
                        f"({format_decimal_9(inv_total)} {cur_code}) but missing in CUR"
                    )
                    continue

                delta = cur_total - inv_total
                abs_delta = abs(delta)
                abs_thresh = abs_tol_by_cur.get(cur_code, abs_tol_by_cur.get("DEFAULT", Decimal("0.05")))
                rel_thresh = abs(inv_total) * rel_tol
                within_tol = abs_delta <= abs_thresh or (inv_total != ZERO and abs_delta <= rel_thresh)
                pct_delta = (
                    (abs_delta / abs(inv_total)) * Decimal("100")
                    if inv_total != ZERO
                    else ZERO
                )
                entry_result = {
                    "billing_period": key[0],
                    "bill_invoice_id": key[1],
                    "currency": cur_code,
                    "cur_total": format_decimal_9(cur_total),
                    "invoice_total": format_decimal_9(inv_total),
                    "delta": format_decimal_9(delta),
                    "pct_delta": f"{pct_delta:.6f}%",
                    "within_tolerance": within_tol,
                }
                invoice_results.append(entry_result)
                if not within_tol:
                    tie_failures.append(
                        f"{key[0]}/{key[1]} ({cur_code}): CUR={format_decimal_9(cur_total)} vs "
                        f"Invoice={format_decimal_9(inv_total)} (delta={format_decimal_9(delta)}, "
                        f"{pct_delta:.6f}%; exceeds <=0.01% and <={abs_thresh} {cur_code})"
                    )

            if tie_failures:
                raise ReconciliationError(
                    "AWS invoice_summaries tie-out failed: " + "; ".join(tie_failures)
                )

            tie_out_checks.append(
                TieOutCheck(
                    name="aws_invoice_summaries_tie_out",
                    status="pass",
                    message=(
                        f"Tied out {len(invoice_results)} AWS Invoice(s) against invoice_summaries "
                        f"within <=0.01% or <=$0.05/R$0.10 tolerance."
                    ),
                    details={"invoices": invoice_results},
                )
            )
        else:
            tie_out_checks.append(
                TieOutCheck(
                    name="aws_invoice_summaries_tie_out",
                    status="skipped",
                    message="No invoice_summaries available (or bill_invoice_id absent); Invoice tie-out skipped.",
                    details={"invoice_summaries_count": len(invoice_summaries)},
                )
            )

        return HyperscalerResult(
            outputs=(),
            dataset_actions=dataset_actions,
            tie_out_checks=tuple(tie_out_checks),
            warnings=tuple(warnings),
        )
