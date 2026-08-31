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
#     azure_usage.csv          (all subscriptions merged, legacy + modern schema)
#     azure_reservations.csv
#   azure_billing_YYYYMMDD_HHMMSS.tar.gz  ← download this file
#
# NOTE: retail pricing is NOT collected here — the Retail Prices API is public
# and unauthenticated and its list prices are identical for every customer.
# Use scripts/azure_pricing_collect.sh (run once, not per customer).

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
#
# Queries the Consumption usageDetails REST API directly via `az rest`.
# `az consumption usage list` is deliberately NOT used: the CLI command reads
# the response through an outdated output transformer built for the pre-2019
# schema (pretaxCost / usageQuantity / usageStart). Modern API versions renamed
# those fields (cost / quantity / date), so the transformer emits "None" for
# every cost, quantity and date — a structurally valid but unusable export.
# The REST API returns two row schemas — kind "legacy" (EA / pay-as-you-go)
# and kind "modern" (MCA) — and both are normalised into one wide CSV below.

echo ""
echo "[1/2] Exporting cost and usage data…"

USAGE_OUT="${OUTPUT_DIR}/azure_usage.csv"

for SUB_ID in ${SUBSCRIPTIONS}; do
    SUB_NAME=$(az account show --subscription "${SUB_ID}" --query name -o tsv 2>/dev/null \
               || echo "${SUB_ID}")
    echo "  Subscription: ${SUB_NAME} (${SUB_ID})"

    SUB_ID="${SUB_ID}" SUB_NAME="${SUB_NAME}" USAGE_OUT="${USAGE_OUT}" \
    START_DATE="${START_DATE}" END_DATE="${END_DATE}" \
    python3 - <<'PYEOF'
import subprocess, json, csv, sys, os, re, time
import urllib.parse

sub_id     = os.environ["SUB_ID"]
sub_name   = os.environ["SUB_NAME"]
out_file   = os.environ["USAGE_OUT"]
start_date = os.environ["START_DATE"]
end_date   = os.environ["END_DATE"]

# Original 24 columns first (03_azure_ingestion compatibility), then the
# extended field set. Ingestion drops unknown columns harmlessly, so
# over-collecting here is free on the Fabric side.
FIELDNAMES = [
    "SubscriptionId", "SubscriptionName",
    "Date", "ServiceName", "ResourceGroup", "MeterCategory",
    "Cost", "UsageQuantity", "BillingCurrency",
    "BillingAccountId", "BillingAccountName",
    "ResourceLocation", "ResourceId", "ResourceName", "ResourceType",
    "MeterId", "MeterName", "MeterSubcategory",
    "UnitOfMeasure", "EffectivePrice", "UnitPrice",
    "Tags", "ReservationId", "ReservationName",
    # extended columns
    "Kind", "ChargeType", "PricingModel", "Frequency",
    "PayGPrice", "MarketPrice",
    "CostInUSD", "PaygCostInBillingCurrency", "PaygCostInUSD",
    "ExchangeRate", "ExchangeRatePricingToBilling",
    "BenefitId", "BenefitName", "Term", "PlanName",
    "Product", "ProductOrderName", "OfferId", "PartNumber",
    "BillingProfileId", "BillingProfileName",
    "InvoiceSectionId", "InvoiceSectionName", "InvoiceId",
    "CostCenter", "AccountName", "AccountOwnerId",
    "BillingPeriodStartDate", "BillingPeriodEndDate",
    "ServicePeriodStartDate", "ServicePeriodEndDate",
    "IsAzureCreditEligible", "PublisherType", "PublisherName",
    "ConsumedService", "ServiceFamily",
    "AdditionalInfo", "ServiceInfo1", "ServiceInfo2",
]


def az_rest(url, attempts=4):
    """GET via az rest with throttling retries. Returns parsed JSON or None."""
    for i in range(attempts):
        r = subprocess.run(["az", "rest", "--method", "GET", "--url", url],
                           capture_output=True, text=True)
        if r.returncode == 0:
            return json.loads(r.stdout)
        err = r.stderr or ""
        if "AuthorizationFailed" in err or "usageDetails/read" in err:
            print("    ⚠ Skipping: no permission to read usage details on this subscription.", file=sys.stderr)
            print("      Export manually: Portal → Cost Management → Cost analysis → Download CSV", file=sys.stderr)
            return None
        if i < attempts - 1 and ("429" in err or "TooManyRequests" in err or "throttl" in err.lower()):
            wait = 15 * (i + 1)
            print(f"    … throttled, retrying in {wait}s", file=sys.stderr)
            time.sleep(wait)
            continue
        print(f"    ⚠ Query failed: {err[:300]}", file=sys.stderr)
        return None
    return None


def _first(d, *keys):
    """First present, non-empty value among keys (0 / 0.0 / False count as present)."""
    for k in keys:
        v = d.get(k)
        if v is not None and v != "":
            return v
    return ""


def _date10(v):
    """First 10 chars of a date value; the API's unset marker (DateTime.MinValue,
    "0001-01-01…") becomes an empty field instead of a garbage date."""
    s = str(v)[:10]
    return "" if s.startswith("0001-01-01") else s


def build_row(item):
    p = item.get("properties", item)
    m = p.get("meterDetails") or {}
    resource_id = str(_first(p, "resourceId", "instanceId", "instanceName"))

    rg = _first(p, "resourceGroup")
    if not rg:
        mt = re.search(r"/resourceGroups/([^/]+)/", resource_id, re.IGNORECASE)
        rg = mt.group(1) if mt else ""
    mt = re.search(r"/providers/([^/]+/[^/]+)/", resource_id, re.IGNORECASE)
    resource_type = mt.group(1) if mt else ""

    meter_category = _first(p, "meterCategory") or m.get("meterCategory") or ""
    consumed       = _first(p, "consumedService")

    add_info = p.get("additionalInfo")
    if isinstance(add_info, (dict, list)):
        add_info = json.dumps(add_info)

    return {
        "SubscriptionId":     _first(p, "subscriptionId", "subscriptionGuid") or sub_id,
        "SubscriptionName":   _first(p, "subscriptionName") or sub_name,
        "Date":               str(_first(p, "date", "usageStart"))[:10],
        # meterCategory ("Virtual Machines") reads better than the raw
        # resource-provider namespace ("Microsoft.Compute"); keep both.
        "ServiceName":        meter_category or consumed,
        "ResourceGroup":      rg,
        "MeterCategory":      meter_category,
        "Cost":               _first(p, "cost", "costInBillingCurrency", "pretaxCost"),
        "UsageQuantity":      _first(p, "quantity", "usageQuantity"),
        "BillingCurrency":    _first(p, "billingCurrency", "billingCurrencyCode", "currency"),
        "BillingAccountId":   _first(p, "billingAccountId"),
        "BillingAccountName": _first(p, "billingAccountName"),
        "ResourceLocation":   _first(p, "resourceLocation", "resourceLocationNormalized", "instanceLocation"),
        "ResourceId":         resource_id,
        "ResourceName":       _first(p, "resourceName") or resource_id.rsplit("/", 1)[-1],
        "ResourceType":       resource_type,
        "MeterId":            _first(p, "meterId"),
        "MeterName":          m.get("meterName") or _first(p, "meterName"),
        "MeterSubcategory":   m.get("meterSubCategory") or _first(p, "meterSubCategory"),
        "UnitOfMeasure":      m.get("unitOfMeasure") or m.get("unit") or _first(p, "unitOfMeasure"),
        "EffectivePrice":     _first(p, "effectivePrice"),
        "UnitPrice":          _first(p, "unitPrice"),
        "Tags":               json.dumps(item.get("tags") or p.get("tags") or {}),
        "ReservationId":      _first(p, "reservationId"),
        "ReservationName":    _first(p, "reservationName"),
        # extended
        "Kind":               item.get("kind", ""),
        "ChargeType":         _first(p, "chargeType"),
        "PricingModel":       _first(p, "pricingModel"),
        "Frequency":          _first(p, "frequency"),
        "PayGPrice":          _first(p, "payGPrice"),
        "MarketPrice":        _first(p, "marketPrice"),
        "CostInUSD":          _first(p, "costInUSD"),
        "PaygCostInBillingCurrency": _first(p, "paygCostInBillingCurrency"),
        "PaygCostInUSD":      _first(p, "paygCostInUSD"),
        "ExchangeRate":       _first(p, "exchangeRate"),
        "ExchangeRatePricingToBilling": _first(p, "exchangeRatePricingToBilling"),
        "BenefitId":          _first(p, "benefitId"),
        "BenefitName":        _first(p, "benefitName"),
        "Term":               _first(p, "term"),
        "PlanName":           _first(p, "planName"),
        "Product":            _first(p, "product", "productName"),
        "ProductOrderName":   _first(p, "productOrderName"),
        "OfferId":            _first(p, "offerId"),
        "PartNumber":         _first(p, "partNumber"),
        "BillingProfileId":   _first(p, "billingProfileId"),
        "BillingProfileName": _first(p, "billingProfileName"),
        "InvoiceSectionId":   _first(p, "invoiceSectionId", "invoiceSection"),
        "InvoiceSectionName": _first(p, "invoiceSectionName"),
        "InvoiceId":          _first(p, "invoiceId"),
        "CostCenter":         _first(p, "costCenter"),
        "AccountName":        _first(p, "accountName"),
        "AccountOwnerId":     _first(p, "accountOwnerId"),
        # modern rows at subscription scope often carry DateTime.MinValue in
        # billingPeriod* — the real period lives in servicePeriod* (fallback)
        "BillingPeriodStartDate": _date10(_first(p, "billingPeriodStartDate"))
                                  or _date10(_first(p, "servicePeriodStartDate")),
        "BillingPeriodEndDate":   _date10(_first(p, "billingPeriodEndDate"))
                                  or _date10(_first(p, "servicePeriodEndDate")),
        "ServicePeriodStartDate": _date10(_first(p, "servicePeriodStartDate")),
        "ServicePeriodEndDate":   _date10(_first(p, "servicePeriodEndDate")),
        "IsAzureCreditEligible": _first(p, "isAzureCreditEligible"),
        "PublisherType":      _first(p, "publisherType"),
        "PublisherName":      _first(p, "publisherName"),
        "ConsumedService":    consumed,
        "ServiceFamily":      m.get("serviceFamily") or _first(p, "serviceFamily"),
        "AdditionalInfo":     add_info or "",
        "ServiceInfo1":       _first(p, "serviceInfo1"),
        "ServiceInfo2":       _first(p, "serviceInfo2"),
    }


filter_expr = (f"properties/usageStart ge '{start_date}' "
               f"and properties/usageEnd le '{end_date}'")
url = ("https://management.azure.com/subscriptions/" + sub_id
       + "/providers/Microsoft.Consumption/usageDetails"
       + "?api-version=2024-08-01"
       + "&$expand=meterDetails,additionalInfo"
       + "&$top=1000"
       + "&$filter=" + urllib.parse.quote(filter_expr))

total = pages = 0
# Header is decided from the output file itself, never from loop state: a
# failed first subscription must not suppress the header for later ones.
write_header = not os.path.exists(out_file) or os.path.getsize(out_file) == 0

with open(out_file, "a", newline="") as f:
    writer = csv.DictWriter(f, fieldnames=FIELDNAMES, extrasaction="ignore")
    if write_header:
        writer.writeheader()
    while url:
        data = az_rest(url)
        if data is None:
            break
        for item in data.get("value", []):
            writer.writerow(build_row(item))
            total += 1
        pages += 1
        if pages % 25 == 0:
            print(f"    … {total:,} rows so far ({pages} pages)", file=sys.stderr)
        url = data.get("nextLink")

print(f"    ✓ {total:,} rows")
PYEOF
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
echo "[2/2] Exporting reservations utilization…"

RESERVATIONS_OUT="${OUTPUT_DIR}/azure_reservations.csv"

# Utilization comes from the Consumption reservationSummaries REST API via
# `az rest` (the `az consumption reservation summary list` CLI wrapper has the
# same stale-transformer problem as `az consumption usage list`). Note the
# summaries API carries NO cost fields — the old OnDemandCost / ReservationCost /
# NetSavings columns were reading keys that don't exist and were always 0;
# real reservation savings come from amortized usage rows (ChargeType /
# PricingModel in azure_usage.csv). Term / Scope / Region / ExpiryDate are
# joined in from the Microsoft.Capacity reservationOrders APIs.
RESERVATIONS_OUT="${RESERVATIONS_OUT}" START_DATE="${START_DATE}" END_DATE="${END_DATE}" \
python3 - <<'PYEOF'
import subprocess, json, csv, sys, os, time
import urllib.parse

out_file = os.environ["RESERVATIONS_OUT"]
start    = os.environ["START_DATE"]
end      = os.environ["END_DATE"]

fieldnames = [
    "ReservationOrderId", "ReservationId", "DisplayName",
    "SkuName", "Kind", "Term", "BillingPlan", "Scope", "Region",
    "Quantity", "ExpiryDate", "Renew", "ProvisioningState",
    "UsageDate", "MinUtilization", "AvgUtilization", "MaxUtilization",
    "UtilizedPercentage", "ReservedHours", "UsedHours",
    "PurchasedQuantity", "RemainingQuantity",
    "TotalReservedQuantity", "UsedQuantity",
]


def az_rest(url, attempts=3):
    for i in range(attempts):
        r = subprocess.run(["az", "rest", "--method", "GET", "--url", url],
                           capture_output=True, text=True)
        if r.returncode == 0:
            return json.loads(r.stdout)
        err = r.stderr or ""
        if i < attempts - 1 and ("429" in err or "TooManyRequests" in err):
            time.sleep(15 * (i + 1))
            continue
        print(f"  ⚠ Query failed: {err[:200]}", file=sys.stderr)
        return None
    return None


rows = []

orders = az_rest("https://management.azure.com/providers/Microsoft.Capacity"
                 "/reservationOrders?api-version=2022-11-01")
order_list = (orders or {}).get("value", [])

if not order_list:
    print("  ⚠ No reservation orders found — skipping reservations export.", file=sys.stderr)
else:
    order_meta = {}   # order_id  → {term, billing_plan, display_name, expiry}
    res_meta   = {}   # reservation_id → {scope, region, quantity, expiry, renew, …}

    for order in order_list:
        oid   = order.get("name", "")
        oprop = order.get("properties", {})
        order_meta[oid] = {
            "term":         oprop.get("term", ""),
            "billing_plan": oprop.get("billingPlan", ""),
            "expiry":       str(oprop.get("expiryDateTime") or oprop.get("expiryDate") or "")[:10],
        }
        # Per-reservation metadata (scope, region, quantity, renew, expiry)
        res_list = az_rest(f"https://management.azure.com/providers/Microsoft.Capacity"
                           f"/reservationOrders/{oid}/reservations?api-version=2022-11-01")
        for res in (res_list or {}).get("value", []):
            rid   = res.get("name", "").split("/")[-1]
            rprop = res.get("properties", {})
            res_meta[rid] = {
                "display_name": rprop.get("displayName", ""),
                "scope":        rprop.get("appliedScopeType", ""),
                "region":       res.get("location", ""),
                "sku":          (res.get("sku") or {}).get("name", ""),
                "quantity":     rprop.get("quantity", ""),
                "expiry":       str(rprop.get("expiryDateTime") or rprop.get("expiryDate") or "")[:10],
                "renew":        rprop.get("renew", ""),
                "provisioning": rprop.get("provisioningState", ""),
            }

    for oid in order_meta:
        filt = f"properties/usageDate ge {start} AND properties/usageDate le {end}"
        url  = (f"https://management.azure.com/providers/Microsoft.Capacity"
                f"/reservationorders/{oid}/providers/Microsoft.Consumption/reservationSummaries"
                f"?grain=daily&api-version=2024-08-01"
                f"&$filter=" + urllib.parse.quote(filt))
        data = az_rest(url)
        if data is None:
            print(f"  ⚠ Skipping order {oid}: summaries query failed", file=sys.stderr)
            continue
        for item in data.get("value", []):
            sp  = item.get("properties", {})
            rid = sp.get("reservationId", "")
            rm  = res_meta.get(rid, {})
            om  = order_meta.get(oid, {})
            rows.append({
                "ReservationOrderId":    sp.get("reservationOrderId", oid),
                "ReservationId":         rid,
                "DisplayName":           rm.get("display_name", ""),
                "SkuName":               sp.get("skuName", "") or rm.get("sku", ""),
                "Kind":                  sp.get("kind", ""),
                "Term":                  om.get("term", ""),
                "BillingPlan":           om.get("billing_plan", ""),
                "Scope":                 rm.get("scope", ""),
                "Region":                rm.get("region", ""),
                "Quantity":              rm.get("quantity", ""),
                "ExpiryDate":            rm.get("expiry", "") or om.get("expiry", ""),
                "Renew":                 rm.get("renew", ""),
                "ProvisioningState":     rm.get("provisioning", ""),
                "UsageDate":             str(sp.get("usageDate", ""))[:10],
                "MinUtilization":        sp.get("minUtilizationPercentage", ""),
                "AvgUtilization":        sp.get("avgUtilizationPercentage", ""),
                "MaxUtilization":        sp.get("maxUtilizationPercentage", ""),
                "UtilizedPercentage":    sp.get("utilizedPercentage", ""),
                "ReservedHours":         sp.get("reservedHours", ""),
                "UsedHours":             sp.get("usedHours", ""),
                "PurchasedQuantity":     sp.get("purchasedQuantity", ""),
                "RemainingQuantity":     sp.get("remainingQuantity", ""),
                "TotalReservedQuantity": sp.get("totalReservedQuantity", ""),
                "UsedQuantity":          sp.get("usedQuantity", ""),
            })
    print(f"  ✓ {len(rows)} reservation utilization rows across {len(order_list)} order(s)")

with open(out_file, "w", newline="") as f:
    writer = csv.DictWriter(f, fieldnames=fieldnames)
    writer.writeheader()
    writer.writerows(rows)
PYEOF

# ── Pricing: moved to azure_pricing_collect.sh ───────────────────────────────
# The Retail Prices API is public and unauthenticated — list prices are the
# same for every customer, so they are no longer exported per customer here.
# Run scripts/azure_pricing_collect.sh separately when a refresh is needed.

# ── 3. Write manifest ─────────────────────────────────────────────────────────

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
    "azure_reservations.csv"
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
echo "╚══════════════════════════════════════════════════╝"
