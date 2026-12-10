# Intellibold Billing Extraction Tools

[![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)
[![SPDX](https://img.shields.io/badge/SPDX-Apache--2.0-blue.svg)](LICENSE)

Customer-facing tools and scripts used to extract cloud billing and usage data for FinOps, cloud cost optimization, and commercial analysis workflows.

> **License:** Apache License 2.0  
> **SPDX-License-Identifier:** Apache-2.0

## Overview

This repository contains zero-`pip`, single-file **Customer**-facing control-plane scripts that extract up to 36 complete calendar months of granular, **Invoice**-reconcilable **Billing Exports**, commitment economics, and pricing data across **Microsoft Azure**, **Google Cloud Platform**, and **Amazon Web Services**.

The tools are intended to be executed by the **Customer** in the **Customer**'s own cloud tenant, subscription, account, billing account, project, or Cloud Shell environment. Unless explicitly configured by the **Customer**, these tools do not transmit **Customer** billing data to Intellibold or to any third party.

### v2 Storage-First Architecture

`ico-tools` v2 standardizes all three **Hyperscaler** collectors on a storage-first Cloud Shell control plane:

- **Server-side Parquet (Snappy) staging:** Collectors orchestrate native server-side exports directly into **Customer**-owned BYO object storage (`<dest>/<run_id>/`), keeping Cloud Shell `$HOME` usage below `50 MB` and supporting `--resume <dest>/<run_id>` via remote `checkpoint.json`.
- **Minimal, auditable IAM footprint:** Zero bucket/container-creation code and zero automatic deletion of **Customer** billing data (`handoff.cleanup_not_performed: true`).
- **Pre-flight-guarded direct fallback:** Small read-only environments can run `--mode direct` strictly below hard Cloud Shell ceilings (`13m` / `100 MB` Azure, `500k rows` / `400 MB` GCP, `500 MB` + `2×` free disk AWS).
- **Unified `manifest.json` (`schema_version: "2.0"`):** Every run emits a self-describing manifest with inline file inventories, zero-download cloud checksums, canonical `schema_profile` IDs, `coverage_gaps[]`, and `limitations[]`.
- **Explicit Channel Partner & legal safeguards:** Detecting non-contracted/pro-forma **Channel Partner** topologies requires explicit confirmation (or `--allow-channel-partner`), stamps `commercial_pricing_valid: false`, and emits a `critical` limitation. `--non-interactive` never implicitly waives `--skip-disclaimer`.

### Documentation

- [LIMITATIONS.md](LIMITATIONS.md) — **Customer**-facing reference for all 33 canonical `<HYPERSCALER>_*` limitation codes and 34 `doc_anchor` targets (why they occur and how to remediate or backfill).
- [MANIFEST_SCHEMA.md](MANIFEST_SCHEMA.md) — Public `manifest.json` (`schema_version: "2.0"`) contract and canonical 20-ID `schema_profile` registry.
- [TESTING.md](TESTING.md) — Tier 1 local/CI verification commands, shared test harness extension contract, and Tier 2 manual Cloud Shell verification checklist.

### Legacy v1 Fallback (`v1.0.0`)

In-flight legacy v1 **Engagements** that require the pre-v2 scripts (`scripts/azure_collect.sh` and `scripts/gcp_collect.sh` with legacy positional arguments) can pin to the immutable annotated tag [`v1.0.0`](../../releases/tag/v1.0.0) (commit `72a1795`):

```bash
git clone --branch v1.0.0 --depth 1 https://github.com/radiare-innovation/ico-tools.git
```

## Google Cloud Platform (`scripts/gcp_collect.sh`)

`scripts/gcp_collect.sh` (`v2.0.0`) is a single-file, zero-`pip` control-plane collector for GCP Cloud Shell and local terminals (`bash`, `python3` `3.9+` stdlib, authenticated `gcloud` + `bq` CLI).

### Key Capabilities

- **Direct paginated BigQuery REST discovery:** Uses `gcloud auth print-access-token` + paginated BigQuery REST (`pageToken`) to discover Detailed/Standard **Billing Export** tables, `cloud_pricing_export`, and Analytics Hub `LINKED` datasets (`cud_subscriptions_export`, native FOCUS) across 100–500+ datasets without looped `bq` subprocesses.
- **BYO GCS staging validation & server-side Parquet:** Enforces BigQuery-to-GCS location co-location, verifies uniform bucket-level access and public access prevention, fails fast on Bucket Retention Lock, warns on Soft Delete (`GCP_GCS_SOFT_DELETE_ENABLED`), and runs server-side `EXPORT DATA` (`PARQUET` + `SNAPPY`) preserving nested `STRUCT`/`ARRAY` fields and `DECIMAL(38,9)` `*_exact` columns.
- **Invoice-accurate SQL & 3-stage pre-flight:** Filters strictly by `invoice.month` across all `cost_type` values, prunes `_PARTITIONDATE` from observed Stage 2 `MIN/MAX(DATE(_PARTITIONTIME))` bounds (+ `OR _PARTITIONTIME IS NULL`), flags truncated closed months (`GCP_INCOMPLETE_MONTH_COVERAGE`), emits monthly `NUMERIC` `control_totals`, and indexes multi-shard `part-*.parquet` files with zero-download `crc32c` checksums.
- **Resumability & direct fallback:** Supports `--resume gs://<bucket>[/prefix]/<run_id>` via remote `checkpoint.json` and a pre-flight-guarded direct `.csv.gz` fallback (`<= 500,000 rows` and `<= 400 MB` uncompressed CSV).

### Quick Start

```bash
# Check version or help
bash scripts/gcp_collect.sh --version
bash scripts/gcp_collect.sh --help

# Guided interactive storage-mode run (36 complete calendar months)
bash scripts/gcp_collect.sh --dest gs://example-staging-bucket/ico-export

# Non-interactive dry-run pre-flight check (writes no billing data)
bash scripts/gcp_collect.sh \
  --dry-run --non-interactive --skip-disclaimer \
  --project example-billing-project \
  --billing-account 012345-6789AB-CDEF01 \
  --dataset billing_export \
  --dest gs://example-staging-bucket/ico-export \
  --out ./gcp_dry_run.json

# Resume an interrupted Cloud Shell run from remote checkpoint.json
bash scripts/gcp_collect.sh --resume gs://example-staging-bucket/ico-export/<run_id>
```

### GCP-Specific Flags

- `--billing-account ID` — Billing Account ID (`XXXXXX-XXXXXX-XXXXXX`; auto-discovered).
- `--project ID` — BigQuery hosting project ID (auto-discovered from active `gcloud` config).
- `--dataset NAME` — Primary BigQuery billing dataset ID (rejects table names with exit `2`).
- `--location LOC` — Override auto-detected BigQuery dataset location.
- `--extra-tables PROJ.DS.TBL,...` — Additional historical BigQuery billing tables stitched via `UNION ALL`.
- `--pricing-months monthly|latest|none` — `cloud_pricing_export` snapshot cadence (default: `monthly`).
- `--skip-compute-commitments` — Skip best-effort `gcloud compute commitments list` inventory.

## Customer data and privacy position

These tools may process commercially sensitive information, including cloud spend, resource usage, billing account metadata, invoice data, pricing data, discounts, commitments, reservation usage, savings plan usage, account identifiers, subscription identifiers, project identifiers, and resource metadata.

Customers are responsible for:

- Reviewing the scripts, queries, and configuration before execution.
- Running the tools only in approved environments.
- Supplying credentials with the minimum permissions required.
- Validating where output files are written.
- Removing or redacting sensitive data before sharing outputs externally.
- Confirming that use complies with internal policies, cloud provider agreements, and applicable laws.

Intellibold does not receive customer billing data unless the customer explicitly chooses to share generated output files or configures the tools to transmit data to an Intellibold-managed destination.

## Security guidance

Before running any script or query in this repository:

1. Review the source code.
2. Confirm the requested cloud permissions.
3. Use least-privilege credentials.
4. Prefer temporary or federated credentials over long-lived secrets.
5. Store output files securely.
6. Do not commit credentials, tokens, billing exports, invoices, or customer data.
7. Do not publish screenshots that reveal customer account identifiers or billing data.

For vulnerability reporting, see [SECURITY.md](SECURITY.md).

## License

This project is licensed under the Apache License, Version 2.0. See [LICENSE](LICENSE).

The Apache License 2.0 allows use, modification, distribution, private use, and commercial use, subject to the conditions in the license. It also includes an express patent license from contributors.

## Notices

See [NOTICE](NOTICE) for attribution and project notices.

## Third-party dependencies

Third-party libraries, SDKs, tools, cloud provider samples, and generated artifacts may be subject to their own licenses. See [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md).

## Contributions

Contributions are welcome under the terms described in [CONTRIBUTING.md](CONTRIBUTING.md). By submitting a contribution, you agree that your contribution is provided under the Apache License 2.0 unless Intellibold has agreed otherwise in writing.

## Disclaimer

These tools are provided as-is, without warranties or service-level commitments. See [DISCLAIMER.md](DISCLAIMER.md).

## Trademark notice

Intellibold names, logos, product names, service names, and related marks are trademarks or trade names of Intellibold or its affiliates. The Apache License 2.0 does not grant trademark rights.
