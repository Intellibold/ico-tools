#!/usr/bin/env bash
# azure_collect.sh — Run in Azure Cloud Shell to export billing data for Fabric ingestion.
#
# USAGE:
#   bash azure_collect.sh [--skip-disclaimer] [--skip-acl-review] \
#       [subscription_id_or_all] [days_back] [customer_id] [storage_export_container]
#
# FLAGS:
#   --skip-disclaimer   Skip the contract disclaimer confirmation (non-interactive runs)
#   --skip-acl-review   Skip the role-assignment review confirmation
#
# EXAMPLES:
#   bash azure_collect.sh                                         # all subscriptions, 90 days
#   bash azure_collect.sh all 90 intellibold
#   bash azure_collect.sh xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx 90 intellibold
#   # With pre-configured Cost Management export in Storage:
#   bash azure_collect.sh all 90 intellibold "mystorageacct:mycontainer/exports"
#   # Non-interactive (CI):
#   bash azure_collect.sh --skip-disclaimer --skip-acl-review all 90 intellibold
#
# PREREQUISITES:
#   - Run in Azure Cloud Shell (bash), already authenticated.
#   - Role: Billing Reader + Reader on subscriptions.
#   - For large exports (> 50k rows): pre-configure a Cost Management Export
#     in the portal → Cost Management → Exports and pass the storage container.
#
# OUTPUT:
#   ./azure_export_YYYYMMDD_HHMMSS/
#     manifest.json
#     azure_usage_<subscription>.csv       (one per subscription or merged)
#     azure_pricing.csv
#     azure_reservations.csv
#   azure_billing_YYYYMMDD_HHMMSS.tar.gz  ← download this file

set -euo pipefail

# ── Flag parsing (strip flags out of "$@", leaving positional args intact) ───

SKIP_DISCLAIMER=false
SKIP_ACL_REVIEW=false
POSITIONAL=()
for arg in "$@"; do
    case "$arg" in
        --skip-disclaimer) SKIP_DISCLAIMER=true ;;
        --skip-acl-review) SKIP_ACL_REVIEW=true ;;
        *) POSITIONAL+=("$arg") ;;
    esac
done
set -- "${POSITIONAL[@]+"${POSITIONAL[@]}"}"

SUBSCRIPTION_FILTER="${1:-all}"
DAYS_BACK="${2:-90}"
CUSTOMER_ID="${3:-customer}"
STORAGE_EXPORT="${4:-}"   # format: "storageaccount:container/prefix"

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

EXPORT_DATE=$(date +%Y%m%d_%H%M%S)
OUTPUT_DIR="./azure_export_${EXPORT_DATE}"
BUNDLE="azure_billing_${EXPORT_DATE}.tar.gz"

END_DATE=$(date +%Y-%m-%d)
START_DATE=$(date -d "-${DAYS_BACK} days" +%Y-%m-%d 2>/dev/null \
          || date -v "-${DAYS_BACK}d" +%Y-%m-%d)

mkdir -p "${OUTPUT_DIR}"

echo "╔══════════════════════════════════════════════════╗"
echo "  Azure Billing Data Collection"
echo "  Customer       : ${CUSTOMER_ID}"
echo "  Subscriptions  : ${SUBSCRIPTION_FILTER}"
echo "  Date range     : ${START_DATE} → ${END_DATE}"
echo "  Output dir     : ${OUTPUT_DIR}"
echo "╚══════════════════════════════════════════════════╝"

# ── Disclaimer (per the Intellibold services contract) ───────────────────────

if [[ "${SKIP_DISCLAIMER}" != true ]]; then
    echo ""
    echo "This script is provided by Intellibold Tecnologia Ltda. as a data-collection"
    echo "utility under the Contrato de Prestação de Serviços in force with your"
    echo "organization. As set out in Clause 1.2 of that agreement, cloud hosting and"
    echo "computing services remain governed exclusively by the terms of their"
    echo "respective providers (Microsoft/Azure) — Intellibold has no oversight,"
    echo "control, or responsibility over those services, their SLAs, or the"
    echo "accuracy/availability of the billing data they expose via the Azure CLI/APIs"
    echo "queried below."
    echo ""
    echo "This script is supplied AS-IS, with no warranty of completeness, accuracy,"
    echo "or fitness for a particular purpose, and Intellibold's liability in"
    echo "connection with its use remains governed and capped per Clause 10.11 of the"
    echo "contract (no indirect/consequential damages; aggregate liability limited to"
    echo "50% of amounts paid). Per Clause 6.1(a)/(c), it is the CONTRATANTE's"
    echo "responsibility to provide the environment and access needed and to control"
    echo "the quality of the data made available. This script only performs"
    echo "read-only Azure CLI/REST queries (no writes/deletes) using whatever"
    echo "identity is already authenticated in this shell."
    echo ""
    confirm_or_exit "Type 'yes' to continue"
else
    echo "(Disclaimer acknowledgment skipped via --skip-disclaimer)"
fi

# Verify authentication
SIGNED_IN=$(az account show --query user.name -o tsv 2>/dev/null \
  || { echo "ERROR: Not signed in. Run 'az login' first."; exit 1; })
echo "Signed in as: ${SIGNED_IN}"

# ── Access review: current identity's role assignments ───────────────────────

echo ""
echo "Role assignments for ${SIGNED_IN}:"
az role assignment list --assignee "${SIGNED_IN}" --all --output table \
    || echo "  ⚠ Could not list role assignments (insufficient permission or API limitation) — continuing."

if [[ "${SKIP_ACL_REVIEW}" != true ]]; then
    echo ""
    confirm_or_exit "Review the role assignments above. Type 'yes' to continue"
else
    echo "(Role-assignment review skipped via --skip-acl-review)"
fi


# ── Resolve subscription list ─────────────────────────────────────────────────

if [[ "${SUBSCRIPTION_FILTER}" == "all" ]]; then
    SUBSCRIPTIONS=$(az account list --query "[?state=='Enabled'].id" -o tsv)
else
    SUBSCRIPTIONS="${SUBSCRIPTION_FILTER}"
fi

SUB_COUNT=$(echo "${SUBSCRIPTIONS}" | wc -l | tr -d ' ')
echo "Subscriptions to export: ${SUB_COUNT}"

# ── 1. Cost / Usage data ──────────────────────────────────────────────────────

echo ""
echo "[1/3] Exporting cost and usage data…"

USAGE_OUT="${OUTPUT_DIR}/azure_usage.csv"
HEADER_WRITTEN=false

for SUB_ID in ${SUBSCRIPTIONS}; do
    SUB_NAME=$(az account show --subscription "${SUB_ID}" --query name -o tsv 2>/dev/null \
               || echo "${SUB_ID}")
    echo "  Subscription: ${SUB_NAME} (${SUB_ID})"

    SCOPE="/subscriptions/${SUB_ID}"

    python3 - <<PYEOF
import subprocess, json, csv, sys, os

scope      = "${SCOPE}"
start_date = "${START_DATE}"
end_date   = "${END_DATE}"
sub_id     = "${SUB_ID}"
sub_name   = "${SUB_NAME}"
out_file   = "${USAGE_OUT}"
header_written = "${HEADER_WRITTEN}" == "true"

import re as _re

result = subprocess.run(
    ["az", "consumption", "usage", "list",
     "--start-date", start_date,
     "--end-date",   end_date,
     "--subscription", sub_id,
     "--include-additional-properties",
     "--include-meter-details",
     "--output", "json"],
    capture_output=True, text=True
)

if result.returncode != 0:
    stderr = result.stderr
    if "AuthorizationFailed" in stderr or "usageDetails/read" in stderr:
        print("    ⚠ Skipping: personal/MSA subscriptions do not support the Consumption API.", file=sys.stderr)
        print("    Export manually: Portal → Cost Management → Cost analysis → Download → Usage Details CSV", file=sys.stderr)
    else:
        print(f"    ⚠ Query failed: {stderr[:300]}", file=sys.stderr)
    sys.exit(0)  # skip this sub but continue

items = json.loads(result.stdout)

rows = []

fieldnames = [
    "SubscriptionId", "SubscriptionName",
    "Date", "ServiceName", "ResourceGroup", "MeterCategory",
    "Cost", "UsageQuantity", "BillingCurrency",
    "BillingAccountId", "BillingAccountName",
    "ResourceLocation", "ResourceId", "ResourceName", "ResourceType",
    "MeterId", "MeterName", "MeterSubcategory",
    "UnitOfMeasure", "EffectivePrice", "UnitPrice",
    "Tags", "ReservationId", "ReservationName"
]

for item in items:
    p = item.get("properties", item)  # some CLI versions flatten properties
    m = p.get("meterDetails") or {}
    instance_id = p.get("instanceId", "") or ""
    rg_match = _re.search(r'/resourceGroups/([^/]+)/', instance_id, _re.IGNORECASE)
    rows.append({
        "SubscriptionId":   sub_id,
        "SubscriptionName": sub_name,
        "Date":             (p.get("usageStart") or "")[:10],
        "ServiceName":      m.get("serviceName",    p.get("consumedService", "")),
        "ResourceGroup":    rg_match.group(1) if rg_match else "",
        "MeterCategory":    m.get("meterCategory",  ""),
        "Cost":             p.get("pretaxCost",      0),
        "UsageQuantity":    p.get("usageQuantity",   0),
        "BillingCurrency":  p.get("currency",        ""),
        "BillingAccountId": p.get("billingAccountId", ""),
        "BillingAccountName": "",
        "ResourceLocation": p.get("instanceLocation", ""),
        "ResourceId":       instance_id,
        "ResourceName":     p.get("instanceName",   ""),
        "ResourceType":     "",
        "MeterId":          p.get("meterId",         ""),
        "MeterName":        m.get("meterName",       ""),
        "MeterSubcategory": m.get("meterSubCategory", ""),
        "UnitOfMeasure":    m.get("unit",            ""),
        "EffectivePrice":   "",
        "UnitPrice":        "",
        "Tags":             json.dumps(p.get("tags") or {}),
        "ReservationId":    "",
        "ReservationName":  "",
    })

write_header = not header_written and not os.path.exists(out_file)
with open(out_file, "a", newline="") as f:
    writer = csv.DictWriter(f, fieldnames=fieldnames, extrasaction="ignore")
    if write_header:
        writer.writeheader()
    writer.writerows(rows)

print(f"    ✓ {len(rows):,} rows")
PYEOF

    HEADER_WRITTEN=true
done

USAGE_ROWS=$(wc -l < "${USAGE_OUT}" 2>/dev/null || echo 0)
echo "  Total usage rows: ${USAGE_ROWS}"

# ── 1b. Large export via Storage Account (if configured) ─────────────────────

if [[ -n "${STORAGE_EXPORT}" ]]; then
    echo ""
    echo "[1b] Downloading Cost Management export from Storage…"
    STORAGE_ACCOUNT=$(echo "${STORAGE_EXPORT}" | cut -d: -f1)
    CONTAINER_PATH=$(echo  "${STORAGE_EXPORT}" | cut -d: -f2)

    # Find the most recent export blob(s)
    BLOBS=$(az storage blob list \
        --account-name "${STORAGE_ACCOUNT}" \
        --container-name "${CONTAINER_PATH%%/*}" \
        --prefix "${CONTAINER_PATH#*/}" \
        --query "[?ends_with(name,'.csv')].name" -o tsv 2>/dev/null \
        | sort -r | head -10)

    if [[ -n "${BLOBS}" ]]; then
        mkdir -p "${OUTPUT_DIR}/storage_exports"
        for BLOB in ${BLOBS}; do
            BLOB_FILE="${OUTPUT_DIR}/storage_exports/$(basename "${BLOB}")"
            az storage blob download \
                --account-name "${STORAGE_ACCOUNT}" \
                --container-name "${CONTAINER_PATH%%/*}" \
                --name "${BLOB}" \
                --file "${BLOB_FILE}" --quiet
            echo "  ✓ Downloaded: $(basename "${BLOB}")"
        done
        echo "  Storage exports saved to ${OUTPUT_DIR}/storage_exports/"
        echo "  These override the query-based azure_usage.csv — upload both to OneLake."
    else
        echo "  ⚠ No CSV blobs found at ${STORAGE_EXPORT}"
    fi
fi

# ── 2. Reservations utilization ───────────────────────────────────────────────

echo ""
echo "[2/3] Exporting reservations utilization…"

RESERVATIONS_OUT="${OUTPUT_DIR}/azure_reservations.csv"

python3 - <<PYEOF
import subprocess, json, csv, sys

out_file = "${RESERVATIONS_OUT}"
start    = "${START_DATE}"
end      = "${END_DATE}"

fieldnames = [
    "ReservationOrderId", "ReservationId", "DisplayName",
    "SkuName", "Term", "Scope", "Region",
    "UsageDate", "MinUtilization", "AvgUtilization", "MaxUtilization",
    "ReservedHours", "UsedHours",
    "OnDemandCost", "ReservationCost", "NetSavings", "Currency"
]

rows = []

# List all reservation orders first — az consumption reservation summary list
# requires --reservation-order-id and errors without it.
orders_result = subprocess.run(
    ["az", "rest", "--method", "GET",
     "--url", "https://management.azure.com/providers/Microsoft.Capacity/reservationOrders?api-version=2022-11-01"],
    capture_output=True, text=True
)

order_ids = []
if orders_result.returncode == 0:
    order_ids = [o["name"] for o in json.loads(orders_result.stdout).get("value", [])]

if not order_ids:
    print("  ⚠ No reservation orders found — skipping reservations export.", file=sys.stderr)
else:
    for order_id in order_ids:
        result = subprocess.run(
            ["az", "consumption", "reservation", "summary", "list",
             "--grain", "daily",
             "--reservation-order-id", order_id,
             "--start-date", start,
             "--end-date",   end,
             "--output", "json"],
            capture_output=True, text=True
        )
        if result.returncode != 0:
            print(f"  ⚠ Skipping order {order_id}: {result.stderr[:120]}", file=sys.stderr)
            continue
        for item in json.loads(result.stdout):
            rows.append({
                "ReservationOrderId": item.get("reservationOrderId", ""),
                "ReservationId":      item.get("reservationId",      ""),
                "DisplayName":        item.get("name",               ""),
                "SkuName":            item.get("skuName",            ""),
                "Term":               "",
                "Scope":              "",
                "Region":             "",
                "UsageDate":          item.get("usageDate",          "")[:10],
                "MinUtilization":     item.get("minUtilizationPercentage", 0),
                "AvgUtilization":     item.get("avgUtilizationPercentage", 0),
                "MaxUtilization":     item.get("maxUtilizationPercentage", 0),
                "ReservedHours":      item.get("reservedHours",       0),
                "UsedHours":          item.get("usedHours",           0),
                "OnDemandCost":       item.get("onDemandCost",        0),
                "ReservationCost":    item.get("reservationCost",     0),
                "NetSavings":         item.get("netSavings",          0),
                "Currency":           item.get("currency",            ""),
            })
    print(f"  ✓ {len(rows)} reservation utilization rows across {len(order_ids)} order(s)")

with open(out_file, "w", newline="") as f:
    writer = csv.DictWriter(f, fieldnames=fieldnames)
    writer.writeheader()
    writer.writerows(rows)
PYEOF

# ── 3. Pricing (Azure Retail Prices API) ─────────────────────────────────────

echo ""
echo "[3/3] Exporting Azure Retail Prices…"

PRICING_OUT="${OUTPUT_DIR}/azure_pricing.csv"

python3 - <<PYEOF
import urllib.request, json, csv, sys, time

# Azure Retail Prices REST API — no auth required
import urllib.parse
BASE_URL = "https://prices.azure.com/api/retail/prices?api-version=2023-01-01-preview"
# Limit to relevant service families to keep the file manageable.
_filter_expr = ("serviceName eq 'Virtual Machines'"
                " or serviceName eq 'Storage'"
                " or serviceName eq 'SQL Database'"
                " or serviceName eq 'Kubernetes Service'")
FILTER = "&\$filter=" + urllib.parse.quote(_filter_expr)  # \$ prevents bash expansion
out_file = "${PRICING_OUT}"

fieldnames = [
    "serviceId", "serviceName", "serviceFamily",
    "skuId", "skuName", "productId", "productName",
    "meterId", "meterName",
    "unitOfMeasure", "retailPrice", "unitPrice",
    "currencyCode", "tierMinimumUnits",
    "armRegionName", "location",
    "effectiveStartDate", "priceType"
]

rows  = []
url   = BASE_URL + FILTER
pages = 0

try:
    while url and pages < 20:  # cap at 20 pages (~20k rows) in the collect script
        req  = urllib.request.Request(url, headers={"Accept": "application/json"})
        resp = urllib.request.urlopen(req, timeout=30)
        data = json.loads(resp.read())

        for item in data.get("Items", []):
            rows.append({
                "serviceId":          item.get("serviceId",          ""),
                "serviceName":        item.get("serviceName",        ""),
                "serviceFamily":      item.get("serviceFamily",      ""),
                "skuId":              item.get("skuId",              ""),
                "skuName":            item.get("skuName",            ""),
                "productId":          item.get("productId",          ""),
                "productName":        item.get("productName",        ""),
                "meterId":            item.get("meterId",            ""),
                "meterName":          item.get("meterName",          ""),
                "unitOfMeasure":      item.get("unitOfMeasure",      ""),
                "retailPrice":        item.get("retailPrice",         0),
                "unitPrice":          item.get("unitPrice",           0),
                "currencyCode":       item.get("currencyCode",       ""),
                "tierMinimumUnits":   item.get("tierMinimumUnits",    0),
                "armRegionName":      item.get("armRegionName",      ""),
                "location":           item.get("location",           ""),
                "effectiveStartDate": item.get("effectiveStartDate", ""),
                "priceType":          item.get("priceType",          ""),
            })

        url = data.get("NextPageLink")
        pages += 1
        if url:
            time.sleep(0.2)  # gentle rate limiting

    print(f"  ✓ {len(rows):,} pricing rows ({pages} pages)")

except Exception as e:
    print(f"  ⚠ Pricing export failed: {e}", file=sys.stderr)
    print("    You can download pricing manually from: https://prices.azure.com/")

with open(out_file, "w", newline="") as f:
    writer = csv.DictWriter(f, fieldnames=fieldnames)
    writer.writeheader()
    writer.writerows(rows)
PYEOF

# ── 4. Write manifest ─────────────────────────────────────────────────────────

EXPORT_TS=$(date -u +"%Y-%m-%dT%H:%M:%SZ")
cat > "${OUTPUT_DIR}/manifest.json" << MANIFEST
{
  "export_timestamp":    "${EXPORT_TS}",
  "customer_id":         "${CUSTOMER_ID}",
  "subscription_filter": "${SUBSCRIPTION_FILTER}",
  "start_date":          "${START_DATE}",
  "end_date":            "${END_DATE}",
  "days_back":           ${DAYS_BACK},
  "files": [
    "azure_usage.csv",
    "azure_reservations.csv",
    "azure_pricing.csv"
  ]
}
MANIFEST

# ── 5. Bundle ─────────────────────────────────────────────────────────────────

COPYFILE_DISABLE=1 tar czf "${BUNDLE}" "${OUTPUT_DIR}"
BUNDLE_SIZE=$(du -sh "${BUNDLE}" | cut -f1)

echo ""
echo "╔══════════════════════════════════════════════════╗"
echo "  Export complete!"
echo "  Bundle : ${BUNDLE}  (${BUNDLE_SIZE})"
echo ""
echo "  To download from Azure Cloud Shell:"
echo "    Click the upload/download icon → Download"
echo "    File path: \$(pwd)/${BUNDLE}"
echo ""
echo "  For large subscriptions (> 50k rows), configure a"
echo "  Cost Management Export in the portal and re-run with:"
echo "    bash azure_collect.sh all 90 ${CUSTOMER_ID} \"storageacct:container/prefix\""
echo ""
echo "  Then upload to Fabric OneLake:"
echo "    Files/uploads/azure/${CUSTOMER_ID}/"
echo "╚══════════════════════════════════════════════════╝"
