<!--
SPDX-License-Identifier: Apache-2.0

Copyright 2026 Intellibold. All rights reserved.

Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.
-->

# `manifest.json` Schema Reference (`schema_version: "2.0"`)

Every `ico-tools` v2 collector writes a self-describing `manifest.json` (`schema_version: "2.0"`) at the root of its run directory (`<dest>/<run_id>/manifest.json` in storage mode, or `<out>/manifest.json` in direct mode).

## Uniform Staging Layout

```text
<dest>/<run_id>/
  manifest.json            # Unified v2 extraction manifest (this specification)
  checkpoint.json          # Remote resumability state for --resume <dest>/<run_id>
  handoff.txt              # Copy-pasteable transfer and post-transfer cleanup commands
  backfill_checklist.txt   # Present when manual Hyperscaler backfill is required
  export.log               # Execution log
  datasets/
    <dataset_name>/...     # Monthly-partitioned Parquet (Snappy) or companion files
```

## Canonical JSON Shape

```json
{
  "schema_version": "2.0",
  "status": "complete | partial | blocked | dry_run",
  "customer_id": "string",
  "hyperscaler": "azure | gcp | aws",
  "tool": {
    "name": "string",
    "version": "2.0.0",
    "run_id": "string",
    "mode": "storage | direct",
    "dry_run": false,
    "started_at": "ISO-8601",
    "completed_at": "ISO-8601"
  },
  "scope": {
    "contract_topology": "string",
    "is_channel_partner": false,
    "commercial_pricing_valid": true,
    "currency_codes": ["USD"],
    "billing_account_id": "string"
  },
  "requested_window": {
    "start_month": "YYYY-MM",
    "end_month": "YYYY-MM",
    "months": 36,
    "include_current_month": false
  },
  "actual_coverage": {
    "usage_start_month": "YYYY-MM | null",
    "usage_end_month": "YYYY-MM | null",
    "covered_months": ["YYYY-MM"],
    "missing_months": ["YYYY-MM"]
  },
  "datasets": [
    {
      "name": "string",
      "kind": "usage | commitments | pricing | invoicing",
      "billing_basis": "actual | amortized | invoice | catalog | directional | null",
      "invoice_reconcilable": true,
      "schema_profile": "<hyperscaler>.<dataset>.<variant>.v<N>",
      "format": "parquet | csv | jsonl",
      "compression": "snappy | gzip | none",
      "status": "complete | partial | empty | no_data | skipped | failed",
      "window_covered": {
        "start_month": "YYYY-MM",
        "end_month": "YYYY-MM"
      },
      "row_count": 0,
      "total_bytes": 0,
      "file_count": 0,
      "files": [
        {
          "path": "string",
          "period": "YYYY-MM",
          "bytes": 0,
          "row_count": 0,
          "checksum": {
            "algorithm": "content_md5 | crc32c | sha256_full_object | sha256_composite | etag | sha256",
            "value": "string"
          }
        }
      ]
    }
  ],
  "control_totals": "object | null",
  "limitations": [
    {
      "code": "<HYPERSCALER>_<SNAKE_CASE>",
      "severity": "info | warning | critical",
      "dataset": "string",
      "message": "string",
      "doc_anchor": "<kebab-case-slug>"
    }
  ],
  "coverage_gaps": [
    {
      "dataset": "string",
      "missing_months": ["YYYY-MM"],
      "reason_code": "string",
      "backfillable": true,
      "remediation": "string"
    }
  ],
  "reconciliation_hints": {
    "invoice_tie_dataset": "string",
    "invoice_tie_formula": "string",
    "anti_double_count_rules": ["string"],
    "notes": ["string"]
  },
  "handoff": {
    "destination_uri": "string",
    "artifacts": ["string"],
    "cleanup_not_performed": true
  }
}
```

## Contract Invariants

1. **Channel Partner pricing validity:** Whenever `scope.is_channel_partner` is `true`, `scope.commercial_pricing_valid` MUST be `false` and a corresponding `critical` limitation (`AZURE_CSP_COST_VISIBILITY_RETAIL_ONLY`, `GCP_CHANNEL_PARTNER_RESELLER`, or `AWS_CHANNEL_PARTNER_PRO_FORMA`) MUST be recorded in `limitations[]`.
2. **Zero auto-deletion:** `handoff.cleanup_not_performed` MUST always be `true`. Collectors never delete exported **Customer** billing data automatically.
3. **Inline file inventory & zero-download checksums:** `datasets[].file_count` MUST equal `len(datasets[].files)`. Checksums use zero-download native object-store metadata (`content_md5` on Azure Blob, `crc32c` on GCS, `sha256_full_object` / `sha256_composite` / `etag` on S3) or local `sha256` for small generated metadata files.
4. **Canonical limitations & anchors:** Every `limitations[].code`, `severity`, and bare kebab-case `doc_anchor` (without leading `#`) MUST match the canonical 33-code / 34-anchor registry in [LIMITATIONS.md](LIMITATIONS.md) and `tests/harness/registries.py`.
5. **Orthogonal `schema_profile` IDs:** Wire format lives strictly in `datasets[].format` (`parquet`, `csv`, `jsonl`), while `datasets[].schema_profile` identifies the logical column schema and must belong to the manifest's `hyperscaler`.

## Canonical `schema_profile` Registry (20 IDs)

### Microsoft Azure (8)

| `schema_profile` | Kind | Typical `billing_basis` | Description |
|---|---|---|---|
| `azure.export.actual_cost.2021_10_01` | `usage` | `actual` | `Microsoft.CostManagement/exports` `ActualCost` (`dataVersion=2021-10-01`) |
| `azure.export.amortized_cost.2021_10_01` | `usage` | `amortized` | `Microsoft.CostManagement/exports` `AmortizedCost` (`dataVersion=2021-10-01`) |
| `azure.direct.actual_cost.v2` | `usage` | `actual` | Direct-mode `ActualCost` download (<= 13m / 100 MB) |
| `azure.direct.amortized_cost.v2` | `usage` | `amortized` | Direct-mode `AmortizedCost` download (<= 13m / 100 MB) |
| `azure.export.reservation_transactions.2023_05_01` | `commitments` | `actual` | `ReservationTransactions` CSV export (`dataVersion=2023-05-01`) |
| `azure.export.price_sheet.2023_05_01` | `pricing` | `catalog` | `PriceSheet` Parquet export (`dataVersion=2023-05-01`) |
| `azure.commitment.inventory.v2` | `commitments` | `null` | Tenant-scoped Reservation & Savings Plan inventory |
| `azure.commitment.utilization.v2` | `commitments` | `amortized` | Reservation & Savings Plan utilization (13-month API window) |

### Google Cloud Platform (6)

| `schema_profile` | Kind | Typical `billing_basis` | Description |
|---|---|---|---|
| `gcp.billing.detailed.v2` | `usage` | `actual` | BigQuery `gcp_billing_export_resource_v1_*` (`invoice.month`, `*_exact` `DECIMAL(38,9)`) |
| `gcp.billing.standard.v2` | `usage` | `actual` | BigQuery `gcp_billing_export_v1_*` (`invoice.month`, `*_exact` `DECIMAL(38,9)`) |
| `gcp.cud.analysis.v2` | `commitments` | `amortized` | BigQuery CUD analysis export |
| `gcp.cud.subscriptions.v2` | `commitments` | `null` | Analytics Hub `cud_subscriptions_export` linked dataset (365-day TTL) |
| `gcp.pricing.export.v2` | `pricing` | `catalog` | BigQuery `cloud_pricing_export` SKU pricing snapshots |
| `gcp.compute.commitments.v2` | `commitments` | `null` | Best-effort Compute Engine regional commitments inventory |

### Amazon Web Services (6)

| `schema_profile` | Kind | Typical `billing_basis` | Description |
|---|---|---|---|
| `aws.cur2.v1` | `usage` | `actual` | AWS Data Exports CUR 2.0 Parquet snapshot (`*-Manifest.json` resolved) |
| `aws.cur_legacy.v1` | `usage` | `actual` | Legacy AWS Cost and Usage Report snapshot |
| `aws.commitment.inventory.v2` | `commitments` | `null` | Global Savings Plans + parallel enabled-region EC2/RDS RI inventory |
| `aws.invoicing.summaries.v2` | `invoicing` | `invoice` | Free 36-month `invoicing:ListInvoiceSummaries` legal **Invoice** & FX totals |
| `aws.ce.monthly_fallback.v2` | `usage` | `directional` | Opt-in Cost Explorer monthly fallback (`invoice_reconcilable: false`) |
| `aws.ce.commitments_13m.v2` | `commitments` | `directional` | Opt-in Cost Explorer 13-month RI/SP utilization & coverage (`invoice_reconcilable: false`) |
