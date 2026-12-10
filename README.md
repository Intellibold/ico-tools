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

---

## Optional Operator-Side Bridge CLI (`bridge/` — Strictly Separated from Zero-`pip` Collectors)

> **Zero-`pip` collector guarantee:** The **Customer**-facing collectors in `scripts/` remain 100% standalone `bash` + stdlib `python3` scripts with **zero `pip install` requirements** and never import or depend on `bridge/`.

`bridge/` provides an isolated, optional Python `3.11+` + DuckDB operator-side CLI (`ico-bridge`) for **Intellibold** delivery engineers running on local workstations or CI runners to convert downloaded v2 Parquet + `manifest.json` outputs into drop-in legacy v1 CSVs and generate a local **Reconciliation Sign-Off Pack** verification summary (`reconciliation_summary.json`) under a strict `< 2 GB` RAM ceiling:

- **Microsoft Azure:** Emits `ActualCost`-only 63-column `03_azure_ingestion` CSV by default (`--include-amortized` writes a separate amortized CSV), handles `INT96` timestamps and `0001-01-01` date fallbacks, casts string exchange rates to `DECIMAL(18,10)`, and alias-coalesces mixed-case 65→63 columns.
- **Google Cloud Platform:** Emits `invoice.month`-filtered v1-compatible CSV backed strictly by `DECIMAL(38,9)` `*_exact` columns, gates `cost_brl` strictly to `currency = 'BRL'` with a loud non-BRL warning, reconciles exploded `credits[].amount` against `total_credits_exact` and monthly `manifest.control_totals` (`0.00` diff), and surfaces `GCP_INCOMPLETE_MONTH_COVERAGE` months explicitly (excluded from pass/fail tie-out).
- **Amazon Web Services:** Validates CUR 2.0 / Legacy CUR Parquet without materializing a legacy CSV, explicitly casts all 5 `String`-typed rate columns, RI unit/count fields, and `savings_plan_amortized_upfront_commitment_for_billing_period` to `DECIMAL(38,9)` and all 4 `String`-typed RI/SP dates to `TIMESTAMP`, enforces unblended vs. net-unblended and commitment anti-double-counting checks, ties out `(billing_period, bill_invoice_id)` against `invoice_summaries` (`<= 0.01%` or `<= $0.05 / R$ 0.10`), warns on `AWS_CUR_MANUAL_DISCOUNT_COMPAT`, and isolates directional Cost Explorer runs (`aws.ce.monthly_fallback.v2`) from **Invoice** tie-out.
- **Reconciliation Sign-Off Pack Summary:** Writes `reconciliation_summary.json` surfacing tie-out deltas, `limitations[]`, `coverage_gaps[]`, and **Channel Partner** warnings verbatim across Azure, GCP, and AWS.

See [bridge/README.md](bridge/README.md) for installation (`pip install -e ./bridge`), usage, and `pytest` verification instructions.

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
