<!--
SPDX-License-Identifier: Apache-2.0

Copyright 2026 Intellibold. All rights reserved.

Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.
-->

# Hyperscaler Billing Extraction Limitations Reference

This document is the canonical reference for `limitations[].code` and `limitations[].doc_anchor` entries emitted in `manifest.json` (`schema_version: "2.0"`) by the `ico-tools` v2 collectors.

Each entry explains why a **Hyperscaler** billing, retention, API, or permission constraint occurs and provides actionable **Customer** remediation or backfill steps. Expected **Hyperscaler** historical ceilings cause collectors to extract all available data, record `manifest.status: "partial"`, and exit `0` by default (pass `--strict` to exit `2` when complete coverage is required).

---

## Cross-Hyperscaler Rules

<a id="cloud-shell-limits"></a>
### Cloud Shell Quotas and Idle Timeouts

- **Applies to:** All **Hyperscalers** (Azure Cloud Shell, GCP Cloud Shell, AWS CloudShell)
- **Why it happens:** Browser Cloud Shells enforce strict `$HOME` storage ceilings (`1 GB` on AWS CloudShell, `5 GB` on Azure and GCP Cloud Shell) and idle or non-interactive session timeouts (`20–40 minutes`). Downloading 36 months of raw **Billing Exports** directly into `$HOME` causes disk exhaustion, silent truncation, or unresumable failures.
- **Remediation / Backfill:** Run in `--mode storage` (the default for large runs) so server-side Parquet (Snappy) exports land directly in **Customer**-owned BYO object storage while keeping `$HOME` usage below `50 MB`. If a browser tab closes or a Cloud Shell session disconnects mid-run, resume from the remote `checkpoint.json` with `--resume <dest>/<run_id>` so completed months are skipped without duplicate exports.

<a id="direct-mode-ceilings"></a>
### Direct-Mode Pre-Flight Ceilings

- **Applies to:** All **Hyperscalers** when running `--mode direct` or `--mode auto` without `--dest`
- **Why it happens:** Direct local download mode writes `.csv.gz` or `.jsonl.gz` files into the local working directory. To prevent Cloud Shell disk exhaustion and silent API truncation, collectors enforce hard pre-flight ceilings (`13 months` / `100 MB` on Azure, `500,000 rows` / `400 MB` on GCP, `500 MB` + `2×` free local disk on AWS) and exit `2` when exceeded.
- **Remediation / Backfill:** Provision a **Customer**-owned BYO staging container or bucket using the copy-pasteable commands printed by `--dry-run`, then re-run with `--mode storage --dest <uri>`. On a local workstation with sufficient disk (where API lookback limits allow), `--force-direct` overrides the local size gate.

<a id="channel-partner-pricing-validity"></a>
### Channel Partner Pricing Validity Gate

- **Applies to:** All **Hyperscalers** (`AZURE_CSP_COST_VISIBILITY_RETAIL_ONLY`, `GCP_CHANNEL_PARTNER_RESELLER`, `AWS_CHANNEL_PARTNER_PRO_FORMA`)
- **Why it happens:** When a **Customer** purchases cloud services through a **Channel Partner** (CSP, Reseller, or pro-forma billing intermediary), **Hyperscaler** billing APIs and exports frequently show retail list rates, partner-masked rates, or pro-forma estimates rather than the **Customer**'s contracted net rates.
- **Remediation / Backfill:** Collectors pause for explicit confirmation (or require `--allow-channel-partner` in `--non-interactive` mode), stamp `scope.is_channel_partner: true` and `scope.commercial_pricing_valid: false`, and emit a `critical` limitation. Obtain authoritative **Invoices** and net pricing statements directly from the **Channel Partner** for financial tie-out.

<a id="pdf-invoice-boundary"></a>
### Official PDF Invoice Boundary

- **Applies to:** All **Hyperscalers**
- **Why it happens:** Official periodic PDF **Invoices** (which carry final taxes, credits, wire totals, and legal billing adjustments) are exposed through separate portal workflows or restricted financial endpoints rather than bulk **Billing Export** APIs.
- **Remediation / Backfill:** Download official monthly PDF **Invoices** for the target 36-month window from each **Hyperscaler**'s billing console (or from the **Channel Partner** portal where applicable) and include them alongside the extracted `<dest>/<run_id>/` snapshot for **Invoice** reconciliation.

---

## Microsoft Azure

<a id="azure-csp-cost-visibility-retail-only"></a>
### Azure CSP Cost Visibility Reflects Retail Rates Only

- **Code:** `AZURE_CSP_COST_VISIBILITY_RETAIL_ONLY`
- **Severity:** `critical`
- **Dataset:** `usage_actual`, `usage_amortized`, `price_sheet`
- **Why it happens:** Under a Cloud Solution Provider (CSP) **Channel Partner** agreement, Azure Cost Management displays Pay-As-You-Go retail rates (when partner cost visibility is enabled) rather than the **Customer**'s contracted partner invoice rates.
- **Remediation / Backfill:** Confirm execution explicitly (or pass `--allow-channel-partner`), and collect authoritative monthly **Invoices** and rate schedules directly from the CSP **Channel Partner**. See [Channel Partner Pricing Validity Gate](#channel-partner-pricing-validity).

<a id="azure-read-only-13m-2gb-limit"></a>
### Azure Direct Read-Only API 13-Month and 2 GB Limit

- **Code:** `AZURE_READ_ONLY_13M_AND_2GB_LIMIT`
- **Severity:** `warning`
- **Dataset:** `usage_actual`, `usage_amortized`
- **Why it happens:** Azure's direct cost download APIs (`usageDetails` / `generateCostDetailsReport`) cap historical lookback at 13 months and reject single-report downloads exceeding 2 GB.
- **Remediation / Backfill:** Switch to `--mode storage --dest <blob-container-uri>` so the collector uses `Microsoft.CostManagement/exports` (`api-version=2025-03-01`) to export up to 36 months of monthly-partitioned Parquet (Snappy) directly to **Customer**-owned Azure Blob Storage.

<a id="azure-commitment-api-13m-cliff"></a>
### Azure Commitment Utilization API 13-Month Lookback Cliff

- **Code:** `AZURE_COMMITMENT_API_13M_CLIFF`
- **Severity:** `info`
- **Dataset:** `commitment_utilization`
- **Why it happens:** Azure's dedicated Reservation and Savings Plan utilization APIs retain only the most recent 13 months of daily utilization records.
- **Remediation / Backfill:** No backfill API exists beyond 13 months. Use the companion 36-month `usage_amortized` (`AmortizedCost`) **Billing Export** dataset to reconstruct commitment coverage and effective amortization for months 14–36.

<a id="azure-mca-pricesheet-13m-limit"></a>
### Azure MCA Price Sheet 13-Month Retention Limit

- **Code:** `AZURE_MCA_PRICESHEET_13M_LIMIT`
- **Severity:** `info`
- **Dataset:** `price_sheet`
- **Why it happens:** On Microsoft Customer Agreement (MCA) billing profiles, Azure Cost Management serves `PriceSheet` exports only for the most recent 13 billing periods.
- **Remediation / Backfill:** The collector exports all available MCA `PriceSheet` snapshots (default `--price-sheet-months annual`: latest plus `-12m`). For older historical rate validation, refer to archived **Customer** contract rate cards or prior **Invoices**.

<a id="azure-ea-ri-pricesheet-current-only"></a>
### Azure EA Reservation Price Sheet Current-Month Only

- **Code:** `AZURE_EA_RI_PRICESHEET_CURRENT_ONLY`
- **Severity:** `info`
- **Dataset:** `price_sheet`
- **Why it happens:** On Enterprise Agreement (EA) enrollments, Azure returns Reservation pricing entries only in the current billing period's `PriceSheet`, not in historical monthly snapshots.
- **Remediation / Backfill:** Use the current-month `price_sheet` export alongside `reservation_transactions` (which retains up to 7 years of purchase history) to verify historical Reservation purchase amounts.

<a id="azure-pricesheet-snapshot-cadence"></a>
### Azure Price Sheet Sampled at Annual Snapshot Cadence

- **Code:** `AZURE_PRICESHEET_SNAPSHOT_CADENCE`
- **Severity:** `info`
- **Dataset:** `price_sheet`
- **Why it happens:** Exporting every monthly `PriceSheet` across 36 months produces ~4–8 GB of ~99%-duplicate meter catalog rows. By default, `--price-sheet-months annual` exports only the latest month plus `-12m` (and `-24m` on EA).
- **Remediation / Backfill:** If a mid-year contract amendment or currency change occurred, re-run with `--price-sheet-months all` to capture every available monthly `PriceSheet` snapshot.

<a id="azure-missing-tenant-commitment-rbac"></a>
### Missing Tenant-Root RBAC for Azure Commitment APIs

- **Code:** `AZURE_MISSING_TENANT_COMMITMENT_RBAC`
- **Severity:** `warning`
- **Dataset:** `commitment_inventory`, `commitment_utilization`
- **Why it happens:** Listing tenant-scoped Azure Reservations and Savings Plans requires `Reservations Reader` and `Savings Plan Reader` at the tenant root (`/providers/Microsoft.Capacity` and `/providers/Microsoft.BillingBenefits`). A `403 AuthorizationFailed` response degrades commitment inventory gracefully rather than aborting usage exports.
- **Remediation / Backfill:** Assign `Reservations Reader` and `Savings Plan Reader` (read-only) to the executing principal at the tenant root scope and re-run with `--resume <dest>/<run_id>` to populate commitment datasets.

<a id="azure-rp-not-registered"></a>
### `Microsoft.CostManagementExports` Resource Provider Not Registered

- **Code:** `AZURE_RP_NOT_REGISTERED`
- **Severity:** `warning`
- **Dataset:** `usage_actual`, `usage_amortized`, `reservation_transactions`, `price_sheet`
- **Why it happens:** The destination Azure subscription has not registered the `Microsoft.CostManagementExports` Resource Provider, or registration is still propagating across Azure Resource Manager caches.
- **Remediation / Backfill:** Register the provider on the destination subscription using `az provider register --namespace Microsoft.CostManagementExports --subscription <subscription-id>`, wait until `registrationState` is `Registered`, and re-run the collector.

<a id="azure-pre-inception-empty-months"></a>
### Azure Pre-Inception Empty Export Months

- **Code:** `AZURE_PRE_INCEPTION_EMPTY_MONTHS`
- **Severity:** `info`
- **Dataset:** `usage_actual`, `usage_amortized`
- **Why it happens:** One or more early months in the requested 36-month window preceded the subscription or billing profile's first recorded spend, so Azure completed the export with 0 rows.
- **Remediation / Backfill:** No backfill is required. `actual_coverage.usage_start_month` reflects the first calendar month containing non-zero usage rows; verify whether an older Azure Billing Account or subscription held earlier spend.

---

## Google Cloud Platform

<a id="gcp-bq-backfill-limits"></a>
### GCP BigQuery Billing Export Backfill Ceilings (Multi-Region & Single-Region)

- **Code:** `GCP_BQ_MULTI_REGION_BACKFILL_LIMIT`, `GCP_BQ_SINGLE_REGION_ZERO_BACKFILL`
- **Severity:** `warning`
- **Dataset:** `billing_detailed`, `billing_standard`
- **Why it happens:** Google Cloud does not retroactively populate 36 months of history when a BigQuery **Billing Export** is newly enabled. Multi-region (`US`, `EU`) datasets backfill at most the current and previous calendar month (`GCP_BQ_MULTI_REGION_BACKFILL_LIMIT`), while single-region datasets receive zero historical backfill prior to enablement (`GCP_BQ_SINGLE_REGION_ZERO_BACKFILL`).
- **Remediation / Backfill:** If an older BigQuery billing dataset exists from a prior export configuration, pass `--extra-tables project.dataset.table,...` to stitch historical tables into one continuous export. Otherwise, retain all available BigQuery months and supplement earlier periods with Cloud Billing console **Invoices**.

<a id="gcp-incomplete-month-backfill"></a>
### GCP Closed Calendar Month Has Incomplete Usage Coverage

- **Code:** `GCP_INCOMPLETE_MONTH_COVERAGE`
- **Severity:** `warning`
- **Dataset:** `billing_detailed`, `billing_standard`
- **Why it happens:** A closed calendar month's maximum observed `usage_start_time` date is earlier than `month_end - 1 day`, typically because BigQuery export enablement occurred mid-month, a 5-day multi-region backfill is still in progress, or an export outage interrupted ingestion.
- **Remediation / Backfill:** If the export was enabled within the last 5 days, wait for Google Cloud's backfill job to finish and re-run the collector. For mid-month enablement or historical gaps, pass `--extra-tables` if an earlier table exists, or reconcile that month directly against the PDF **Invoice**.

<a id="gcp-channel-partner-reseller"></a>
### GCP Channel Partner / Reseller Billing Account

- **Code:** `GCP_CHANNEL_PARTNER_RESELLER`
- **Severity:** `critical`
- **Dataset:** `billing_detailed`, `billing_standard`, `pricing`
- **Why it happens:** The target Cloud Billing account is managed by a Google Cloud **Channel Partner** (Reseller). Reseller-managed BigQuery exports may reflect partner-configured or list pricing rather than final **Customer** contracted net rates.
- **Remediation / Backfill:** Confirm execution explicitly (or pass `--allow-channel-partner`), and obtain authoritative monthly **Invoices** and discount schedules directly from the Google Cloud **Channel Partner**. See [Channel Partner Pricing Validity Gate](#channel-partner-pricing-validity).

<a id="gcp-pricing-zero-backfill"></a>
### GCP Cloud Pricing Export Not Available or Zero Backfill

- **Code:** `GCP_PRICING_EXPORT_NOT_AVAILABLE`
- **Severity:** `warning`
- **Dataset:** `pricing`
- **Why it happens:** The `cloud_pricing_export` BigQuery table was not found in the discovered billing datasets, or was only recently enabled. Google Cloud provides zero historical backfill for `cloud_pricing_export`—rows begin only on the date the export is enabled.
- **Remediation / Backfill:** Enable the Pricing export in Cloud Billing → Billing export → Pricing (pointing to the same BigQuery dataset) so daily SKU pricing snapshots accumulate going forward. Use `list_price` fields already embedded in `billing_detailed` for historical months where available.

<a id="gcp-cud-subscriptions-ttl"></a>
### GCP CUD Subscriptions Linked Dataset 365-Day Retention TTL

- **Code:** `GCP_CUD_SUBSCRIPTIONS_TTL`
- **Severity:** `info`
- **Dataset:** `cud_subscriptions`
- **Why it happens:** Google's managed Analytics Hub `LINKED` dataset for `cud_subscriptions_export` enforces an automatic 365-day partition expiration TTL.
- **Remediation / Backfill:** No retroactive backfill is available beyond 365 days in the linked dataset. Combine the 365-day `cud_subscriptions` snapshot with `billing_detailed` credit rows (`credits[]`) and `compute_commitments` for multi-year CUD analysis.

<a id="gcp-cost-at-list-floor"></a>
### GCP `cost_at_list` Historical Availability Floor

- **Code:** `GCP_COST_AT_LIST_HISTORICAL_FLOOR`
- **Severity:** `info`
- **Dataset:** `billing_detailed`, `billing_standard`
- **Why it happens:** Older historical BigQuery **Billing Export** partitions predate Google Cloud's rollout of the `cost_at_list` column, so `cost_at_list` is `NULL` on early rows.
- **Remediation / Backfill:** No action is required on extraction. Downstream analysis should treat `NULL` `cost_at_list` values on early partitions as unavailable rather than zero list spend.

<a id="gcp-gcs-soft-delete"></a>
### Destination GCS Bucket Has Soft Delete Enabled

- **Code:** `GCP_GCS_SOFT_DELETE_ENABLED`
- **Severity:** `warning`
- **Dataset:** `billing_detailed`, `billing_standard`, `cud_analysis`, `cud_subscriptions`, `pricing`
- **Why it happens:** The **Customer**-owned BYO Google Cloud Storage staging bucket has GCS Soft Delete retention enabled, which retains deleted objects for the configured retention window after the **Customer** later cleans up the staging prefix.
- **Remediation / Backfill:** Extraction proceeds normally because the collector never deletes **Customer** data. When decommissioning the staging bucket or prefix after handoff, account for the Soft Delete retention window (or disable Soft Delete on the dedicated staging bucket if required by internal data-retention policy).

<a id="gcp-pdf-invoices"></a>
### No Public GCP API for Official PDF Invoices

- **Code:** `GCP_NO_PDF_INVOICE_API`
- **Severity:** `info`
- **Dataset:** `invoicing`
- **Why it happens:** Google Cloud does not provide a public REST or `gcloud` API to download official monthly PDF **Invoices** from Cloud Billing.
- **Remediation / Backfill:** Download monthly PDF **Invoices** manually from the Google Cloud Console (Billing → Documents) for the target window. See [Official PDF Invoice Boundary](#pdf-invoice-boundary).

<a id="gcp-focus-ttl-limit"></a>
### GCP Native FOCUS Linked Dataset 720-Day Retention TTL

- **Code:** `GCP_FOCUS_TTL_LIMIT`
- **Severity:** `info`
- **Dataset:** `billing_detailed`
- **Why it happens:** Google Cloud's native FOCUS Analytics Hub `LINKED` dataset enforces an automatic 720-day (~24-month) TTL, which cannot cover a full 36-month window.
- **Remediation / Backfill:** The collector exports the native BigQuery `gcp_billing_export_resource_v1_*` (`billing_detailed`) table rather than the 720-day FOCUS linked view so all 36 months of retained billing data are preserved.

---

## Amazon Web Services

<a id="aws-channel-partner"></a>
### AWS Channel Partner / Billing Conductor Pro-Forma View

- **Code:** `AWS_CHANNEL_PARTNER_PRO_FORMA`
- **Severity:** `critical`
- **Dataset:** `cur2`, `cur_legacy`, `invoice_summaries`
- **Why it happens:** The account is configured with AWS Billing Conductor pro-forma pricing or operates under an AWS Solution Provider / **Channel Partner** payer account, so exported cost columns do not represent direct AWS contracted net rates.
- **Remediation / Backfill:** Confirm execution explicitly (or pass `--allow-channel-partner`), and obtain authoritative monthly **Invoices** and net pricing schedules from the AWS **Channel Partner**. See [Channel Partner Pricing Validity Gate](#channel-partner-pricing-validity).

<a id="aws-org-member"></a>
### Running in an AWS Organizations Member Account

- **Code:** `AWS_ORG_MEMBER_ACCOUNT`
- **Severity:** `warning`
- **Dataset:** `cur2`, `cur_legacy`, `commitment_inventory`, `invoice_summaries`
- **Why it happens:** The collector was executed in an AWS Organizations member (linked) account rather than the Organization Management (payer) account. Consolidated CUR 2.0 exports, organization-wide Savings Plans/Reserved Instances, and consolidated **Invoice** summaries are normally authoritative only from the Management account.
- **Remediation / Backfill:** Re-run the collector from the AWS Organizations Management account (or a delegated Billing Transfer account with full organization scope) for complete 36-month consolidated coverage.

<a id="aws-billing-transfer"></a>
### AWS Billing Transfer / Custom Billing View Scope

- **Code:** `AWS_BILLING_TRANSFER_VIEW`
- **Severity:** `info`
- **Dataset:** `cur2`
- **Why it happens:** The discovered CUR 2.0 Data Export references a `BILLING_VIEW_ARN` (AWS Billing Transfer or custom Billing View), which scopes exported usage to the accounts and timeframe granted by that view.
- **Remediation / Backfill:** Verify that the Billing View covers all in-scope AWS accounts and the full 36-month period; if earlier months predate the Billing Transfer agreement, collect the prior payer account's CUR separately.

<a id="aws-cur-backfill"></a>
### Missing AWS CUR Export, Pending Initial Delivery, or Missing Historical Months

- **Code:** `AWS_NO_CUR_EXPORT`, `AWS_CUR_INITIAL_DELIVERY_PENDING`, `AWS_CUR_MISSING_MONTHS`
- **Severity:** `warning`
- **Dataset:** `cur2`, `cur_legacy`
- **Why it happens:** Either no CUR 2.0 or Legacy CUR export exists in the account (`AWS_NO_CUR_EXPORT`), a newly created export has not yet completed its ~24-hour initial S3 delivery (`AWS_CUR_INITIAL_DELIVERY_PENDING`), or the existing CUR bucket is missing one or more historical `BILLING_PERIOD=YYYY-MM` partitions (`AWS_CUR_MISSING_MONTHS`). AWS does not automatically backfill historical CUR months without a Support request.
- **Remediation / Backfill:** Follow the generated `backfill_checklist.txt` in `<dest>/<run_id>/`: create a Parquet CUR 2.0 export (with `INCLUDE_RESOURCES=TRUE` and `INCLUDE_MANUAL_DISCOUNT_COMPATIBILITY=FALSE`) in the Management account, open an AWS Billing Support case requesting up to 36 months of historical CUR backfill, and re-run the collector once AWS populates the missing periods.

<a id="aws-cur-include-resources"></a>
### AWS CUR 2.0 Export Missing Resource IDs (`INCLUDE_RESOURCES=FALSE`)

- **Code:** `AWS_CUR_NO_RESOURCES`
- **Severity:** `warning`
- **Dataset:** `cur2`
- **Why it happens:** The existing AWS Data Exports CUR 2.0 definition was created with `INCLUDE_RESOURCES=FALSE`, omitting `line_item_resource_id` and per-resource granularity.
- **Remediation / Backfill:** Create a new CUR 2.0 export with `INCLUDE_RESOURCES=TRUE`, request an AWS Billing Support historical backfill if resource-level optimization analysis is required, and re-run the collector against the new export.

<a id="aws-cur-manual-discount-compat"></a>
### AWS CUR 2.0 Manual Discount Compatibility Enabled

- **Code:** `AWS_CUR_MANUAL_DISCOUNT_COMPAT`
- **Severity:** `warning`
- **Dataset:** `cur2`
- **Why it happens:** The existing CUR 2.0 export has `INCLUDE_MANUAL_DISCOUNT_COMPATIBILITY=TRUE`, which causes AWS to omit the `discount` and `discount_total_discount` columns from the Parquet schema.
- **Remediation / Backfill:** Either reconcile discounts via `line_item_line_item_type` (`EdpDiscount`, `PrivateRateDiscount`, `BundledDiscount`) or create a new CUR 2.0 export with `INCLUDE_MANUAL_DISCOUNT_COMPATIBILITY=FALSE` and request historical backfill.

<a id="aws-no-private-rate-card"></a>
### No AWS API for Private Contract Rate Cards

- **Code:** `AWS_NO_PRIVATE_RATE_CARD_API`
- **Severity:** `info`
- **Dataset:** `pricing`
- **Why it happens:** AWS Price List APIs return public On-Demand and Reservation catalog rates only; AWS does not expose a programmatic API to export private Enterprise Discount Program (EDP) / Private Pricing Addendum (PPA) rate cards.
- **Remediation / Backfill:** Effective private rates are derived from CUR 2.0 (`pricing_public_on_demand_cost`, `line_item_unblended_cost`, `line_item_net_unblended_cost`, and discount columns) and validated against the **Customer**'s executed AWS PPA/EDP contract documents.

<a id="aws-ri-account-scoped"></a>
### AWS EC2/RDS Reserved Instance Describe Calls Are Account-Scoped

- **Code:** `AWS_RI_DESCRIBE_ACCOUNT_SCOPED`
- **Severity:** `info`
- **Dataset:** `commitment_inventory`
- **Why it happens:** `ec2:DescribeReservedInstances` and `rds:DescribeReservedDBInstances` return only Reserved Instances owned by the executing AWS account in each queried region—not RIs purchased directly inside child member accounts.
- **Remediation / Backfill:** CUR 2.0 captures RI usage and amortization across all consolidated accounts (`reservation_*` columns). If member accounts hold significant standalone RIs and full inventory metadata is needed, run `DescribeReservedInstances` in those member accounts or inspect AWS Cost Management → Reservations in the Management console.

<a id="aws-invoicing-api"></a>
### AWS Invoicing API Access Denied (`invoicing:ListInvoiceSummaries`)

- **Code:** `AWS_INVOICING_API_ACCESS_DENIED`
- **Severity:** `info`
- **Dataset:** `invoice_summaries`
- **Why it happens:** The executing IAM principal lacks the free `invoicing:ListInvoiceSummaries` permission (or `--skip-invoice-summaries` was passed), so legal **Invoice** and FX `control_totals` could not be fetched programmatically.
- **Remediation / Backfill:** Grant read-only `invoicing:ListInvoiceSummaries` in `us-east-1` and re-run with `--resume <dest>/<run_id>`, or download monthly PDF **Invoices** from the AWS Billing and Cost Management console.

<a id="aws-ce-fallback"></a>
### AWS Cost Explorer Fallback Is Directional Only

- **Code:** `AWS_CE_DIRECTIONAL_ONLY`
- **Severity:** `warning`
- **Dataset:** `ce_monthly_fallback`
- **Why it happens:** `--fallback-cost-explorer` was explicitly enabled (paid API at `$0.01`/page). Cost Explorer aggregates spend without line-item **Invoice** granularity, so the dataset is stamped `invoice_reconcilable: false`.
- **Remediation / Backfill:** Use Cost Explorer fallback only for directional sizing while awaiting a CUR 2.0 backfill. Once CUR 2.0 is populated, re-run without `--fallback-cost-explorer` for **Invoice**-reconcilable extraction.

<a id="aws-ce-multiyear"></a>
### AWS Cost Explorer Multi-Year Data Not Enabled (Clamped to 13 Months)

- **Code:** `AWS_CE_MULTIYEAR_NOT_ENABLED`
- **Severity:** `warning`
- **Dataset:** `ce_monthly_fallback`
- **Why it happens:** The AWS account has not enabled Cost Explorer multi-year (38-month) historical data, causing requests beyond 13–14 months to return `ValidationException`. The collector automatically clamps the Cost Explorer window to 13 months.
- **Remediation / Backfill:** Prefer setting up and backfilling a CUR 2.0 export (which is free of per-page Cost Explorer API charges and **Invoice**-reconcilable). If directional Cost Explorer history is still desired, enable multi-year data in AWS Billing Preferences.

<a id="aws-ce-commitments-13m"></a>
### AWS Cost Explorer Commitment APIs Capped at 13 Months

- **Code:** `AWS_CE_COMMITMENTS_13M_CAP`
- **Severity:** `warning`
- **Dataset:** `ce_commitments_13m`
- **Why it happens:** When `--include-ce-commitments` is opted in, AWS Cost Explorer Savings Plans and Reserved Instance utilization/coverage endpoints enforce a hard 13-month lookback ceiling.
- **Remediation / Backfill:** No Cost Explorer API extends beyond 13 months. Use 36-month CUR 2.0 `savings_plan_*` and `reservation_*` columns for full multi-year commitment reconstruction.
