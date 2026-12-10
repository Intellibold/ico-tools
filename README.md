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

### Amazon Web Services (`scripts/aws_collect.sh`)

Extracts up to 36 complete calendar months of AWS **Billing Exports** (CUR 2.0 via `bcm-data-exports` or Legacy CUR) from AWS CloudShell or a local workstation with zero `pip` dependencies:

- **Control-plane pinning & topology detection:** Pins billing, Organizations, Data Exports, Invoicing, Savings Plans, and Cost Explorer calls to `us-east-1`; classifies `org_management`, `org_member`, `standalone_direct`, `billing_transfer`, and `channel_partner_pro_forma` (requiring confirmation or `--allow-channel-partner` on pro-forma **Channel Partner** views).
- **Manifest-first server-side snapshot:** Resolves files strictly from each period's active `*-Manifest.json` (excluding orphaned `CREATE_NEW_REPORT` objects), server-side copies `< 5 GB` objects via `aws s3api copy-object --checksum-algorithm SHA256` with unencoded Hive `BILLING_PERIOD=YYYY-MM` keys, branches `>= 5 GB` objects to multipart `aws s3 cp`, and supports `--resume` via remote `checkpoint.json`.
- **Zero-cost defaults & opt-in Cost Explorer:** Collects free 36-month `invoicing:ListInvoiceSummaries` (`control_totals`) and free global Savings Plans + enabled-region EC2/RDS RI inventories by default while making **zero paid Cost Explorer calls** unless `--fallback-cost-explorer` or `--include-ce-commitments` is explicitly passed.

```bash
# Dry-run discovery and BYO S3 pre-flight
bash scripts/aws_collect.sh --dry-run --dest s3://example-bucket/staging --months 36

# Non-interactive 36-month storage-mode snapshot
bash scripts/aws_collect.sh --dest s3://example-bucket/staging --months 36 \
  --non-interactive --skip-disclaimer --skip-acl-review

# Resume an interrupted run from remote checkpoint.json
bash scripts/aws_collect.sh --resume s3://example-bucket/staging/<run_id> \
  --non-interactive --skip-disclaimer --skip-acl-review
```

### Legacy v1 Fallback (`v1.0.0`)

In-flight legacy v1 **Engagements** that require the pre-v2 scripts (`scripts/azure_collect.sh` and `scripts/gcp_collect.sh` with legacy positional arguments) can pin to the immutable annotated tag [`v1.0.0`](../../releases/tag/v1.0.0) (commit `72a1795`):

```bash
git clone --branch v1.0.0 --depth 1 https://github.com/radiare-innovation/ico-tools.git
```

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
