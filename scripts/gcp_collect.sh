#!/usr/bin/env bash
# gcp_collect.sh — Export GCP billing data from BigQuery for Fabric ingestion.
#
# ── QUICK START ──────────────────────────────────────────────────────────────
#
#   bash gcp_collect.sh [--skip-disclaimer] [--skip-acl-review] \
#       <billing_account_id> <bq_project_id> [dataset] [days_back] [customer_id]
#
# ── FLAGS ────────────────────────────────────────────────────────────────────
#
#   --skip-disclaimer   Skip the contract disclaimer confirmation (non-interactive runs)
#   --skip-acl-review   Skip the IAM role review confirmation
#   --location=<region> Override auto-detected BigQuery dataset location
#                       (e.g. --location=southamerica-east1). The dataset's
#                       location is auto-detected by default; use this only if
#                       detection fails or you need to force a specific region.
#
# ── FINDING YOUR VALUES ──────────────────────────────────────────────────────
#
#   billing_account_id
#     GCP Console → Billing → select your account → look for "Billing account ID"
#     Format: XXXXXX-XXXXXX-XXXXXX   e.g. 01A46A-6EE3F8-DD359A
#
#   bq_project_id   ← PROJECT ID, not the display name
#     The project that HOSTS your BigQuery billing export dataset.
#     Project IDs are lowercase with hyphens:  my-project-12345
#     They are NOT the display name ("My Project 44899" will fail).
#
#     How to find it:
#       gcloud config get-value project          # currently active project
#       gcloud projects list                     # list all projects you can see
#       bq ls                                    # list datasets in current project
#
#   bq_dataset
#     The BigQuery dataset where billing export is configured (default: billing_export).
#     GCP Console → Billing → Billing export → BigQuery export → Dataset name
#
# ── EXAMPLES ─────────────────────────────────────────────────────────────────
#
#   bash gcp_collect.sh 01A46A-6EE3F8-DD359A my-project-12345
#   bash gcp_collect.sh 01A46A-6EE3F8-DD359A my-project-12345 cloud_billing_data 90 acme
#   # Non-interactive (CI):
#   bash gcp_collect.sh --skip-disclaimer --skip-acl-review \
#       01A46A-6EE3F8-DD359A my-project-12345 cloud_billing_data 90 acme
#
# ── PREREQUISITES ─────────────────────────────────────────────────────────────
#
#   1. Authenticated:  gcloud auth login   (or already signed in via Cloud Shell)
#   2. BQ billing export enabled:
#      GCP Console → Billing → Billing export → BigQuery export → Enable
#   3. gcloud / bq CLI available (pre-installed in GCP Cloud Shell and VS Code
#      devcontainer with gcloud extension; install via https://cloud.google.com/sdk)
#
# ── OUTPUT ───────────────────────────────────────────────────────────────────
#
#   ./gcp_export_YYYYMMDD_HHMMSS/
#     manifest.json
#     gcp_usage.csv
#     gcp_cud_analysis.csv
#     gcp_pricing.csv       (only if cloud_pricing_export table exists in dataset)
#   gcp_billing_YYYYMMDD_HHMMSS.tar.gz   ← upload this bundle to Fabric OneLake
#
# ─────────────────────────────────────────────────────────────────────────────

set -euo pipefail

# ── Argument parsing ──────────────────────────────────────────────────────────
#
# NOTE FOR VS CODE / DEVCONTAINER USERS
# ──────────────────────────────────────
# This script works outside GCP Cloud Shell as long as the gcloud SDK is
# installed and configured. Before running, do:
#
#   gcloud auth login                                # authenticate
#   gcloud config set project <bq_project_id>        # set active project
#   gcloud services enable bigquery.googleapis.com   # enable BQ API if needed
#
# The bq_project_id must be the project that HOSTS your billing export dataset,
# not necessarily your workload project.
#

usage() {
    echo "Usage: $0 [--skip-disclaimer] [--skip-acl-review] [--location=<region>] <billing_account_id> <bq_project_id> [bq_dataset] [days_back] [customer_id]"
    echo ""
    echo "  billing_account_id  e.g. 01A46A-6EE3F8-DD359A"
    echo "  bq_project_id       PROJECT ID (not name) e.g. my-project-12345"
    echo "                      → run: gcloud config get-value project"
    echo "  bq_dataset          default: billing_export"
    echo "  days_back           default: 90"
    echo "  customer_id         default: customer"
    echo "  --location          BigQuery dataset location, auto-detected by default"
    echo "                      (e.g. --location=southamerica-east1)"
    exit 1
}

# ── Flag parsing (strip flags out of "$@", leaving positional args intact) ───

SKIP_DISCLAIMER=false
SKIP_ACL_REVIEW=false
BQ_LOCATION_OVERRIDE=""
POSITIONAL=()
for arg in "$@"; do
    case "$arg" in
        --skip-disclaimer) SKIP_DISCLAIMER=true ;;
        --skip-acl-review) SKIP_ACL_REVIEW=true ;;
        --location=*) BQ_LOCATION_OVERRIDE="${arg#*=}" ;;
        *) POSITIONAL+=("$arg") ;;
    esac
done
set -- "${POSITIONAL[@]+"${POSITIONAL[@]}"}"

if [[ $# -lt 1 ]]; then
    echo "ERROR: billing_account_id is required."
    echo ""
    usage
fi
if [[ $# -lt 2 ]]; then
    echo "ERROR: bq_project_id is required."
    echo ""
    usage
fi

BILLING_ACCOUNT_ID="$1"
BQ_PROJECT="$2"
BQ_DATASET="${3:-billing_export}"
DAYS_BACK="${4:-90}"
CUSTOMER_ID="${5:-customer}"

# ── Confirmation helper ────────────────────────────────────────────────────────

confirm_or_exit() {
    local prompt="$1"
    local reply=""
    read -r -p "${prompt} [yes/N]: " reply || true
    case "${reply,,}" in
        yes|y) return 0 ;;
        *) echo "Aborted."; exit 1 ;;
    esac
}

# ── Validate billing_account_id ──────────────────────────────────────────────
# Must be exactly XXXXXX-XXXXXX-XXXXXX (three 6-char alphanumeric groups).
# A common mistake is dropping the leading zero (e.g. 1A46A vs 01A46A).

if [[ ! "${BILLING_ACCOUNT_ID}" =~ ^[A-Z0-9]{6}-[A-Z0-9]{6}-[A-Z0-9]{6}$ ]]; then
    echo ""
    echo "┌─────────────────────────────────────────────────────────────────┐"
    echo "  ERROR: billing_account_id format invalid: '${BILLING_ACCOUNT_ID}'"
    echo ""
    echo "  Expected format: XXXXXX-XXXXXX-XXXXXX  (three 6-character groups)"
    echo "  Each group must be exactly 6 alphanumeric characters."
    echo ""
    echo "  Common mistake: dropping a leading zero."
    echo "    Wrong : 1A46A-6EE3F8-DD359A   (first group has 5 chars)"
    echo "    Right : 01A46A-6EE3F8-DD359A  (first group has 6 chars)"
    echo ""
    echo "  Find your billing account ID:"
    echo "    GCP Console → Billing → select account → 'Billing account ID'"
    echo "└─────────────────────────────────────────────────────────────────┘"
    exit 1
fi

# ── Validate project ID ───────────────────────────────────────────────────────
# Project IDs cannot contain spaces. A space means the user passed the display
# name instead of the ID (e.g. "My Project 44899" vs "my-project-12345").

if [[ "${BQ_PROJECT}" == *" "* ]]; then
    echo ""
    echo "┌─────────────────────────────────────────────────────────────────┐"
    echo "  ERROR: bq_project_id contains spaces: '${BQ_PROJECT}'"
    echo ""
    echo "  You passed the project DISPLAY NAME, not the project ID."
    echo "  GCP project IDs are lowercase with hyphens and no spaces."
    echo ""
    echo "  To find your project ID, run one of:"
    echo "    gcloud config get-value project"
    echo "    gcloud projects list"
    echo ""
    echo "  Example:"
    echo "    Display name : My Project 44899"
    echo "    Project ID   : my-project-44899"
    echo "└─────────────────────────────────────────────────────────────────┘"
    exit 1
fi

# ── Validate dataset argument ─────────────────────────────────────────────────
# A common mix-up: the BigQuery Console prominently shows the export TABLE name
# (auto-generated as gcp_billing_export_v1_<account> /
# gcp_billing_export_resource_v1_<account>), which looks like it could be "the
# dataset". bq_dataset must be the DATASET that CONTAINS that table (e.g.
# "billing_export"), not the table itself.

if [[ "${BQ_DATASET}" == gcp_billing_export_v1_* || "${BQ_DATASET}" == gcp_billing_export_resource_v1_* ]]; then
    echo ""
    echo "┌─────────────────────────────────────────────────────────────────┐"
    echo "  ERROR: bq_dataset looks like a TABLE name, not a dataset: '${BQ_DATASET}'"
    echo ""
    echo "  gcp_billing_export_v1_*/gcp_billing_export_resource_v1_* is the"
    echo "  auto-generated TABLE inside your billing export dataset — not the"
    echo "  dataset itself. Pass the dataset that CONTAINS that table instead"
    echo "  (often named 'billing_export', but you may have named it differently)."
    echo ""
    echo "  To find it, run:"
    echo "    bq ls ${BQ_PROJECT}:"
    echo "  and look for the dataset whose table list includes '${BQ_DATASET}'."
    echo "└─────────────────────────────────────────────────────────────────┘"
    exit 1
fi

# ── Setup ─────────────────────────────────────────────────────────────────────

# How often _run_bq_inner prints a heartbeat while a bq query is in flight.
PROGRESS_INTERVAL_SECONDS=15

EXPORT_DATE=$(date +%Y%m%d_%H%M%S)
OUTPUT_DIR="./gcp_export_${EXPORT_DATE}"
BUNDLE="gcp_billing_${EXPORT_DATE}.tar.gz"

BQ_ACCOUNT="${BILLING_ACCOUNT_ID//-/_}"
USAGE_TABLE="${BQ_PROJECT}.${BQ_DATASET}.gcp_billing_export_v1_${BQ_ACCOUNT}"
RESOURCE_TABLE="${BQ_PROJECT}.${BQ_DATASET}.gcp_billing_export_resource_v1_${BQ_ACCOUNT}"

START_DATE=$(date -d "-${DAYS_BACK} days" +%Y-%m-%d 2>/dev/null \
          || date -v "-${DAYS_BACK}d" +%Y-%m-%d)

mkdir -p "${OUTPUT_DIR}"

# ── Logging setup ─────────────────────────────────────────────────────────────
LOG_FILE="${OUTPUT_DIR}/export.log"
exec > >(tee -a "${LOG_FILE}") 2>&1
echo "[$(date -u +"%Y-%m-%dT%H:%M:%SZ")] gcp_collect.sh started"
echo "  billing_account_id : ${BILLING_ACCOUNT_ID}"
echo "  bq_project_id      : ${BQ_PROJECT}"
echo "  bq_dataset         : ${BQ_DATASET}"
echo "  days_back          : ${DAYS_BACK}"
echo "  start_date         : ${START_DATE}"
echo "  output_dir         : ${OUTPUT_DIR}"
echo ""

# ── Disclaimer (per the Intellibold services contract) ───────────────────────

if [[ "${SKIP_DISCLAIMER}" != true ]]; then
    echo ""
    echo "This script is provided by Intellibold Tecnologia Ltda. as a data-collection"
    echo "utility under the Contrato de Prestação de Serviços in force with your"
    echo "organization. As set out in Clause 1.2 of that agreement, cloud hosting and"
    echo "computing services remain governed exclusively by the terms of their"
    echo "respective providers (Google/GCP) — Intellibold has no oversight, control,"
    echo "or responsibility over those services, their SLAs, or the accuracy/"
    echo "availability of the billing data they expose via the gcloud/bq CLI/APIs"
    echo "queried below."
    echo ""
    echo "This script is supplied AS-IS, with no warranty of completeness, accuracy,"
    echo "or fitness for a particular purpose, and Intellibold's liability in"
    echo "connection with its use remains governed and capped per Clause 10.11 of the"
    echo "contract (no indirect/consequential damages; aggregate liability limited to"
    echo "50% of amounts paid). Per Clause 6.1(a)/(c), it is the CONTRATANTE's"
    echo "responsibility to provide the environment and access needed and to control"
    echo "the quality of the data made available. This script only performs"
    echo "read-only gcloud/bq CLI/REST queries (no writes/deletes) using whatever"
    echo "identity is already authenticated in this shell."
    echo ""
    confirm_or_exit "Type 'yes' to continue"
else
    echo "(Disclaimer acknowledgment skipped via --skip-disclaimer)"
fi

# ── Pre-flight checks ─────────────────────────────────────────────────────────

preflight_checks() {
    local errors=0

    echo "Running pre-flight checks…"

    # 1. gcloud CLI present — check this FIRST. Every check below shells out to
    # gcloud/bq via a bare `var=$(...)` assignment; under `set -euo pipefail`,
    # a "command not found" (exit 127) inside that pipeline propagates straight
    # to `set -e` and kills the script right here with no error printed. Bail
    # out with a clear message instead of silently dying mid-check.
    if ! command -v gcloud &>/dev/null; then
        echo "  ✗ gcloud CLI not found. Install the Google Cloud SDK:"
        echo "  curl https://sdk.cloud.google.com | bash"
        (( errors++ )) || true
        echo ""
        echo "  ${errors} pre-flight check(s) failed. Fix the issues above and re-run."
        exit 1
    else
        echo "  ✓ gcloud CLI: $(gcloud version 2>/dev/null | head -1)"
    fi

    # 2. bq CLI present
    if ! command -v bq &>/dev/null; then
        echo "  ✗ bq CLI not found. Install the Google Cloud SDK:"
        echo "    https://cloud.google.com/sdk/docs/install"
        (( errors++ )) || true
    else
        echo "  ✓ bq CLI: $(bq version 2>/dev/null | head -1)"
    fi

    # 3. gcloud authenticated
    local active_account
    active_account=$(gcloud auth list --filter=status:ACTIVE \
                       --format="value(account)" 2>/dev/null | head -1) || true
    if [[ -z "${active_account}" ]]; then
        echo "  ✗ Not authenticated."
        echo "    Fix: gcloud auth login"
        (( errors++ )) || true
    else
        echo "  ✓ Authenticated as: ${active_account}"
    fi

    # 4. gcloud active project set
    local active_project
    active_project=$(gcloud config get-value project 2>/dev/null) || true
    if [[ -z "${active_project}" || "${active_project}" == "(unset)" ]]; then
        echo "  ✗ No active gcloud project configured."
        echo "    Fix: gcloud config set project ${BQ_PROJECT}"
        (( errors++ )) || true
    elif [[ "${active_project}" != "${BQ_PROJECT}" ]]; then
        echo "  ⚠ Active project (${active_project}) differs from bq_project_id (${BQ_PROJECT})."
        echo "    bq will use --project_id=${BQ_PROJECT} explicitly — this is fine."
        echo "    Or align them: gcloud config set project ${BQ_PROJECT}"
    else
        echo "  ✓ Active project: ${active_project}"
    fi

    # 5. Cloud Shell VM region (informational — helps diagnose slow bq
    # query/download performance caused by cross-region network hops between
    # the Cloud Shell VM and the BigQuery dataset location).
    local shell_region=""
    if [[ "${CLOUD_SHELL:-false}" == "true" ]]; then
        local shell_zone
        shell_zone=$(curl -s -m 2 -H "Metadata-Flavor: Google" \
            "http://metadata.google.internal/computeMetadata/v1/instance/zone" 2>/dev/null \
            | awk -F/ '{print $NF}') || true
        if [[ -n "${shell_zone}" ]]; then
            shell_region="${shell_zone%-*}"
            echo "  ℹ Cloud Shell VM zone   : ${shell_zone}  (region: ${shell_region})"
        else
            echo "  ⚠ Running in Cloud Shell but could not query VM metadata for zone."
        fi
    else
        echo "  ℹ Not running in GCP Cloud Shell (\$CLOUD_SHELL unset) — skipping VM-region check."
    fi

    # 6. BigQuery dataset location. Drives every subsequent bq query/show
    # call (see LOCATION_ARGS after preflight_checks) — `bq query` defaults
    # its job location to "US" when --location is omitted, so if the dataset
    # lives elsewhere every query fails with "was not found in location US".
    # `bq show` on a dataset resolves via the datasets.get REST API (no job,
    # no location needed) and reports the dataset's true location in its JSON.
    BQ_LOCATION="${BQ_LOCATION_OVERRIDE}"
    if [[ -n "${BQ_LOCATION}" ]]; then
        echo "  ℹ BQ dataset location   : ${BQ_LOCATION}  (explicit --location override)"
    else
        BQ_LOCATION=$(bq show --format=prettyjson "${BQ_PROJECT}:${BQ_DATASET}" 2>/dev/null \
            | python3 -c "import json,sys; print(json.load(sys.stdin).get('location',''))" 2>/dev/null) || true
        if [[ -n "${BQ_LOCATION}" ]]; then
            echo "  ℹ BQ dataset location   : ${BQ_LOCATION}  (auto-detected)"
        else
            echo "  ⚠ Could not auto-detect dataset location — falling back to bq CLI default (US)."
            echo "    If queries fail with \"was not found in location US\", re-run with:"
            echo "      --location=<region>   e.g. --location=southamerica-east1"
        fi
    fi

    if [[ -n "${shell_region}" && -n "${BQ_LOCATION}" ]]; then
        local shell_region_lc="${shell_region,,}"
        local bq_location_lc="${BQ_LOCATION,,}"
        if [[ "${shell_region_lc}" == "${bq_location_lc}"* || "${bq_location_lc}" == "${shell_region_lc}"* ]]; then
            echo "  ✓ Cloud Shell and BQ dataset appear co-located — no cross-region penalty expected."
        else
            echo "  ⚠ Cloud Shell VM (${shell_region}) and BQ dataset (${BQ_LOCATION}) are in different regions."
            echo "    Cross-region traffic can slow down large bq query exports."
        fi
    fi

    if [[ ${errors} -gt 0 ]]; then
        echo ""
        echo "  ${errors} pre-flight check(s) failed. Fix the issues above and re-run."
        exit 1
    fi

    echo "  All checks passed."
    echo ""
}

preflight_checks

# ── BigQuery dataset location ─────────────────────────────────────────────────
# Detected during preflight_checks (step 6 above), which also compares it
# against the Cloud Shell VM region (step 5). BQ_LOCATION drives every
# subsequent bq query/show call via LOCATION_ARGS.

LOCATION_ARGS=()
[[ -n "${BQ_LOCATION}" ]] && LOCATION_ARGS=(--location="${BQ_LOCATION}")

echo "╔══════════════════════════════════════════════════╗"
echo "  GCP Billing Data Collection"
echo "  Billing Account : ${BILLING_ACCOUNT_ID}"
echo "  BQ Project ID   : ${BQ_PROJECT}"
echo "  BQ Dataset      : ${BQ_DATASET}"
echo "  BQ Location     : ${BQ_LOCATION:-<bq default: US>}"
echo "  Date range      : ${START_DATE} → today"
echo "  Output dir      : ${OUTPUT_DIR}"
echo "╚══════════════════════════════════════════════════╝"

# ── Access review: current identity's IAM roles ───────────────────────────────

ACTIVE_ACCOUNT=$(gcloud auth list --filter=status:ACTIVE \
                   --format="value(account)" 2>/dev/null | head -1) || true

echo ""
echo "IAM roles for ${ACTIVE_ACCOUNT} on project ${BQ_PROJECT}:"
gcloud projects get-iam-policy "${BQ_PROJECT}" \
    --flatten="bindings[].members" \
    --filter="bindings.members:user:${ACTIVE_ACCOUNT}" \
    --format="table(bindings.role)" \
    || echo "  ⚠ Could not list IAM roles (insufficient permission or API limitation) — continuing."

if [[ "${SKIP_ACL_REVIEW}" != true ]]; then
    echo ""
    confirm_or_exit "Review the IAM roles above. Type 'yes' to continue"
else
    echo "(IAM role review skipped via --skip-acl-review)"
fi

# ── Helper: run a bq query and write clean CSV, or exit with a clear error ────
#
# bq writes error messages to stdout (not stderr), so a plain redirect like
#   bq query ... > output.csv
# silently saves the error text into the CSV and the script continues.
# This wrapper captures output, checks for error markers, then either writes
# the CSV or prints the error and aborts.

# _run_bq_inner <out_file> <description> <optional:true|false> [bq args...]
# Shared implementation — call via run_bq or run_bq_optional.
_run_bq_inner() {
    local out_file="$1"
    local description="$2"
    local optional="$3"
    shift 3
    local tmp tmp_err
    tmp=$(mktemp)
    tmp_err=$(mktemp)

    echo "  [$(date -u +"%H:%M:%SZ")] Running query: ${description}…"

    # Redirect stdout (CSV data) and stderr (progress lines, errors) separately.
    # bq writes "Waiting on bqjob_..." progress to stderr — mixing them with 2>&1
    # causes those lines to appear in the CSV and become column headers.
    #
    # Run in the background with a heartbeat printer alongside it, so long
    # exports (millions of rows) aren't silent for minutes at a time. bq's
    # own "Waiting on bqjob_…" spinner assumes a TTY and typically goes quiet
    # once stderr is a file — this heartbeat is independent of whatever bq
    # itself chooses to print. Bytes/rows-so-far are best-effort: bq's CSV
    # formatter may buffer the whole result and only write ${tmp} at the
    # very end, in which case those read 0 until completion — the
    # elapsed-time tick is what's guaranteed to be meaningful either way.
    #
    # NOTE: the heartbeat runs as a separate background loop that we `kill`
    # once the real job finishes, rather than polling `kill -0 "${bq_pid}"`
    # directly — a backgrounded process stays a zombie (kill -0 keeps
    # succeeding) until reaped by `wait`, so a kill-0 poll loop would always
    # sleep one extra full interval even on queries that finish instantly.
    local start_ts=${SECONDS}
    bq query "${LOCATION_ARGS[@]+"${LOCATION_ARGS[@]}"}" "$@" > "${tmp}" 2>"${tmp_err}" &
    local bq_pid=$!

    (
        while true; do
            sleep "${PROGRESS_INTERVAL_SECONDS}"
            elapsed=$(( SECONDS - start_ts ))
            bytes_so_far=$(wc -c < "${tmp}" 2>/dev/null || echo 0)
            rows_so_far=$(wc -l < "${tmp}" 2>/dev/null || echo 0)
            echo "    ⏳ [${description}] still running… ${elapsed}s elapsed, ${bytes_so_far} bytes / ~${rows_so_far} rows written so far"
        done
    ) &
    local hb_pid=$!

    local bq_exit=0
    wait "${bq_pid}" || bq_exit=$?

    kill "${hb_pid}" 2>/dev/null || true
    wait "${hb_pid}" 2>/dev/null || true

    if [[ ${bq_exit} -ne 0 ]]; then
        echo ""
        echo "  ✗ bq query failed for: ${description}"
        echo "  ─────────────────────────────────────────"
        cat "${tmp_err}"
        [[ -s "${tmp}" ]] && cat "${tmp}"   # stdout may also contain error detail
        echo "  ─────────────────────────────────────────"
        rm -f "${tmp}" "${tmp_err}"
        if [[ "${optional}" == "true" ]]; then
            echo "  ⚠ ${description} is optional — writing marker and continuing."
            echo "# export_failed: ${description}" > "${out_file}"
            return 0
        fi
        echo ""
        echo "  Common causes:"
        echo "    • Wrong project ID   → run: gcloud config get-value project"
        echo "    • Wrong dataset name → run: bq ls ${BQ_PROJECT}:"
        echo "    • Billing export not configured → Console → Billing → Billing export"
        echo "    • Not authenticated  → run: gcloud auth login"
        exit 1
    fi
    rm -f "${tmp_err}"

    # bq can exit 0 but still write an error line as the first row of stdout
    local first_line
    first_line=$(head -1 "${tmp}")
    if echo "${first_line}" | grep -qiE "^(BigQuery error|Error|ERROR:|FAILED)"; then
        echo ""
        echo "  ✗ bq returned an error for: ${description}"
        echo "  ─────────────────────────────────────────"
        cat "${tmp}"
        echo "  ─────────────────────────────────────────"
        rm -f "${tmp}"
        if [[ "${optional}" == "true" ]]; then
            echo "  ⚠ ${description} is optional — writing marker and continuing."
            echo "# export_failed: ${description}" > "${out_file}"
            return 0
        fi
        exit 1
    fi

    mv "${tmp}" "${out_file}"

    local file_bytes rows
    file_bytes=$(wc -c < "${out_file}")
    rows=$(( $(wc -l < "${out_file}") - 1 ))   # subtract header row

    if [[ ${file_bytes} -eq 0 ]]; then
        if [[ "${optional}" == "true" ]]; then
            echo "  ⚠ ${description}: 0 bytes — writing marker and continuing."
            echo "# export_empty: ${description}" > "${out_file}"
            return 0
        fi
        echo "  ✗ ${description}: output file is 0 bytes — bq produced no output"
        exit 1
    elif [[ ${rows} -le 0 ]]; then
        echo "  ⚠ ${description}: 0 data rows (header only) — no CUDs in this date range (${START_DATE} → today)"
    else
        echo "  ✓ [$(date -u +"%H:%M:%SZ")] ${rows} rows → $(basename "${out_file}") (${file_bytes} bytes) in $(( SECONDS - start_ts ))s"
    fi
}

# Required export — exits the script on any failure.
run_bq() {
    _run_bq_inner "$1" "$2" "false" "${@:3}"
}

# Optional export — writes a marker file and continues on failure or 0 rows.
run_bq_optional() {
    _run_bq_inner "$1" "$2" "true" "${@:3}"
}

# ── 1. Detect which export table exists ──────────────────────────────────────

echo ""
if bq show --format=prettyjson "${LOCATION_ARGS[@]+"${LOCATION_ARGS[@]}"}" \
   "${BQ_PROJECT}:${BQ_DATASET}.gcp_billing_export_resource_v1_${BQ_ACCOUNT}" \
   > /dev/null 2>&1; then
    ACTIVE_TABLE="${RESOURCE_TABLE}"
    echo "Using resource-level export table (most detailed)."
else
    ACTIVE_TABLE="${USAGE_TABLE}"
    echo "Using standard export table."
    echo "  Tip: enable resource-level export for SKU-level detail:"
    echo "    Console → Billing → Billing export → Detailed usage cost"
fi

# ── 2. Usage export ───────────────────────────────────────────────────────────

echo ""
echo "[1/3] Exporting usage data…"

run_bq "${OUTPUT_DIR}/gcp_usage.csv" "usage" \
  --use_legacy_sql=false \
  --format=csv \
  --max_rows=10000000 \
  --project_id="${BQ_PROJECT}" \
  "
SELECT
  sku.id                                          AS sku_id,
  billing_account_id,
  project.name                                    AS project_name,
  project.id                                      AS project_id,
  CAST(project.number AS STRING)                  AS project_number,
  ARRAY_TO_STRING(
    ARRAY(SELECT CONCAT(l.key,'=',l.value)
          FROM UNNEST(project.labels) l), ' | ')  AS project_hierarchy,
  service.description                             AS service_description,
  service.id                                      AS service_id,
  sku.description                                 AS sku_description,
  currency,
  cost_type,
  usage_start_time,
  usage_end_time,
  usage.amount                                    AS usage_amount,
  usage.unit                                      AS usage_unit,
  cost                                            AS cost_brl,
  currency_conversion_rate                        AS conversion_rate,
  SAFE_DIVIDE(cost, currency_conversion_rate)     AS cost_usd,
  EXTRACT(MONTH FROM usage_start_time)            AS month_start,
  EXTRACT(YEAR  FROM usage_start_time)            AS year_start,
  EXTRACT(DAY   FROM usage_start_time)            AS day_start,
  EXTRACT(MONTH FROM usage_end_time)              AS month_end,
  EXTRACT(YEAR  FROM usage_end_time)              AS year_end,
  EXTRACT(DAY   FROM usage_end_time)              AS day_end,
  FORMAT_TIMESTAMP('%Y%m', usage_start_time)      AS billing_period_start,
  FORMAT_TIMESTAMP('%Y%m', usage_end_time)        AS billing_period_end,
  COALESCE(
    (SELECT SUM(c.amount) FROM UNNEST(credits) c), 0) AS total_credits,
  (SELECT STRING_AGG(DISTINCT c.type,      ', ') FROM UNNEST(credits) c) AS credit_type,
  (SELECT STRING_AGG(DISTINCT c.id,        ', ') FROM UNNEST(credits) c) AS credit_id,
  (SELECT STRING_AGG(DISTINCT c.name,      ', ') FROM UNNEST(credits) c) AS credit_name,
  (SELECT STRING_AGG(DISTINCT c.full_name, ', ') FROM UNNEST(credits) c) AS credit_full_name
FROM \`${ACTIVE_TABLE}\`
WHERE DATE(usage_start_time) >= '${START_DATE}'
ORDER BY usage_start_time
"

# ── 3. CUD analysis export ────────────────────────────────────────────────────

echo ""
echo "[2/3] Exporting CUD analysis…"

run_bq_optional "${OUTPUT_DIR}/gcp_cud_analysis.csv" "CUD analysis" \
  --use_legacy_sql=false \
  --format=csv \
  --max_rows=10000000 \
  --project_id="${BQ_PROJECT}" \
  "
SELECT
  CAST(DATE(usage_start_time) AS STRING)         AS start_time,
  CAST(DATE(usage_end_time)   AS STRING)         AS end_time,
  service.id                                      AS service_id,
  sku.id                                          AS sku_id,
  sku.description                                 AS sku_description,
  '' AS consumption_model_id,
  '' AS consumption_model_description,
  project.id                                      AS project,
  location.region                                 AS region,
  usage.amount                                    AS total_usage_amount,
  0.0                                             AS covered_usage_amount,
  usage.unit                                      AS usage_unit,
  cost                                            AS total_cost_on_demand,
  cost + COALESCE(
    (SELECT SUM(c.amount) FROM UNNEST(credits) c), 0)  AS net_cost,
  0.0                                             AS covered_cost_on_demand,
  COALESCE(
    (SELECT SUM(c.amount) FROM UNNEST(credits) c), 0)  AS credit,
  COALESCE(
    (SELECT SUM(c.amount) FROM UNNEST(credits) c
     WHERE c.type = 'COMMITTED_USAGE_DISCOUNT'), 0)    AS resource_based_cud_credit,
  COALESCE(
    (SELECT SUM(c.amount) FROM UNNEST(credits) c
     WHERE c.type = 'COMMITTED_USAGE_DISCOUNT_DOLLAR_BASE'), 0) AS spending_based_cud_credit,
  COALESCE(
    (SELECT SUM(c.amount) FROM UNNEST(credits) c), 0)  AS savings
FROM \`${ACTIVE_TABLE}\`
WHERE DATE(usage_start_time) >= '${START_DATE}'
  AND EXISTS (
    SELECT 1 FROM UNNEST(credits) c
    WHERE c.type LIKE '%COMMITTED_USAGE%'
  )
ORDER BY usage_start_time
"

# ── 4. Pricing export (optional) ──────────────────────────────────────────────

echo ""
echo "[3/3] Exporting pricing data…"

if bq show --format=prettyjson "${LOCATION_ARGS[@]+"${LOCATION_ARGS[@]}"}" \
   "${BQ_PROJECT}:${BQ_DATASET}.cloud_pricing_export" \
   > /dev/null 2>&1; then

    PRICING_TABLE="${BQ_PROJECT}.${BQ_DATASET}.cloud_pricing_export"

    run_bq_optional "${OUTPUT_DIR}/gcp_pricing.csv" "pricing" \
      --use_legacy_sql=false \
      --format=csv \
      --max_rows=2000000 \
      --project_id="${BQ_PROJECT}" \
      "
    SELECT
      service.description                                         AS google_service,
      service.description                                         AS service_description,
      service.id                                                  AS service_id,
      sku.id                                                      AS sku_id,
      sku.description                                             AS sku_description,
      '' AS consumption_model_description,
      '' AS consumption_model_id,
      product_taxonomy[SAFE_OFFSET(0)]                            AS product_taxonomy,
      geo_taxonomy.type                                           AS geo_taxonomy_type,
      ARRAY_TO_STRING(geo_taxonomy.regions, ',')                  AS geo_taxonomy_regions,
      list_price.aggregation_info.aggregation_level               AS aggregation_level,
      list_price.aggregation_info.aggregation_interval            AS aggregation_interval,
      pricing_unit                                                AS unit,
      pricing_unit_description                                    AS unit_description,
      ltr.start_usage_amount                                      AS tiered_usage_start,
      ltr.usd_amount                                              AS list_price_usd,
      COALESCE(
        (SELECT btr.usd_amount
         FROM UNNEST(billing_account_price.tiered_rates) btr
         WHERE btr.start_usage_amount = ltr.start_usage_amount
         LIMIT 1),
        ltr.usd_amount
      )                                                           AS contract_price_usd,
      currency_conversion_rate                                    AS conversion_rate_to_usd
    FROM \`${PRICING_TABLE}\`,
      UNNEST(list_price.tiered_rates) AS ltr
    WHERE export_time = (
      SELECT MAX(export_time) FROM \`${PRICING_TABLE}\`
    )
    "

else
    echo "  ⚠ cloud_pricing_export table not found in ${BQ_DATASET} — skipping."
    echo "    To enable: Console → Billing → Billing export → Pricing export → Enable"
    echo "    Alternatively, download the pricing CSV manually:"
    echo "      Console → Billing → Pricing → Export pricing"
    # Write a single-line marker so the ingestion pipeline can detect and skip
    # this file cleanly instead of receiving a 0-byte file that triggers EmptyDataError.
    echo "# pricing_export_not_available" > "${OUTPUT_DIR}/gcp_pricing.csv"
fi

# ── 5. Write manifest ─────────────────────────────────────────────────────────

EXPORT_TS=$(date -u +"%Y-%m-%dT%H:%M:%SZ")

# Collect per-file row counts for the manifest
usage_rows=$(( $(wc -l < "${OUTPUT_DIR}/gcp_usage.csv") - 1 ))
cud_rows=$(( $(wc -l < "${OUTPUT_DIR}/gcp_cud_analysis.csv") - 1 ))
pricing_rows=$(( $(wc -l < "${OUTPUT_DIR}/gcp_pricing.csv") - 1 ))

cat > "${OUTPUT_DIR}/manifest.json" << MANIFEST
{
  "export_timestamp":    "${EXPORT_TS}",
  "customer_id":         "${CUSTOMER_ID}",
  "billing_account_id":  "${BILLING_ACCOUNT_ID}",
  "bq_project_id":       "${BQ_PROJECT}",
  "bq_dataset":          "${BQ_DATASET}",
  "bq_location":         "${BQ_LOCATION}",
  "start_date":          "${START_DATE}",
  "days_back":           ${DAYS_BACK},
  "files": [
    "gcp_usage.csv",
    "gcp_cud_analysis.csv",
    "gcp_pricing.csv"
  ],
  "row_counts": {
    "gcp_usage.csv":        ${usage_rows},
    "gcp_cud_analysis.csv": ${cud_rows},
    "gcp_pricing.csv":      ${pricing_rows}
  },
  "log_file": "export.log"
}
MANIFEST

echo "[$(date -u +"%H:%M:%SZ")] Manifest written — row counts: usage=${usage_rows}, cud=${cud_rows}, pricing=${pricing_rows}"

# ── 6. Bundle ─────────────────────────────────────────────────────────────────

# Flush log before bundling so export.log is complete inside the archive
sync
COPYFILE_DISABLE=1 tar czf "${BUNDLE}" "${OUTPUT_DIR}"
BUNDLE_SIZE=$(du -sh "${BUNDLE}" | cut -f1)

echo ""
echo "╔══════════════════════════════════════════════════╗"
echo "  Export complete!"
echo "  Bundle : ${BUNDLE}  (${BUNDLE_SIZE})"
echo ""
echo "  In GCP Cloud Shell — download:"
echo "    cloudshell download \$(pwd)/${BUNDLE}"
echo ""
echo "  Outside Cloud Shell — copy to GCS first:"
echo "    gsutil cp ${BUNDLE} gs://your-bucket/"
echo ""
echo "  Then upload to Fabric OneLake:"
echo "    Files/uploads/gcp/${CUSTOMER_ID}/"
echo "╚══════════════════════════════════════════════════╝"
