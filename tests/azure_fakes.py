# SPDX-License-Identifier: Apache-2.0
#
# Copyright 2026 Intellibold. All rights reserved.
#
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

"""Reusable in-memory Azure boundary fake for Tier 1 collector seam tests."""

import contextlib
import datetime as dt
import io
import json
import urllib.parse
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

from tests.harness import CmdResult, FakeRuntime, HttpResponse, load_embedded_python

REPO_ROOT = Path(__file__).resolve().parent.parent
AZURE_SCRIPT = REPO_ROOT / "scripts" / "azure_collect.sh"

# Synthetic allowlisted identifiers (verified against tests/harness/privacy.py)
TENANT_ID = "11111111-1111-1111-1111-111111111111"
SUB_ID = "00000000-0000-0000-0000-000000000000"
SUB_ID_2 = "22222222-2222-2222-2222-222222222222"
PRINCIPAL_ID = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
BA_MCA_ID = "12345678-1234-1234-1234-123456789012"
BA_M365_ID = "deadbeef-dead-beef-dead-beefdeadbeef"
BP_AZURE_ID = "BP-AZURE-001"
BP_M365_ID = "BP-M365-001"
SA_NAME = "examplestaging"
CONTAINER_NAME = "ico-exports"
DEST_URI = f"https://{SA_NAME}.blob.core.windows.net/{CONTAINER_NAME}"

# Fixed UTC reference date: 2026-12-10T12:00:00Z
DEFAULT_NOW_EPOCH = dt.datetime(2026, 12, 10, 12, 0, 0, tzinfo=dt.timezone.utc).timestamp()


def run_azure_main(argv: Sequence[str], runtime: FakeRuntime) -> Tuple[int, str, str]:
    mod = load_embedded_python(AZURE_SCRIPT)
    stdout_buf = io.StringIO()
    stderr_buf = io.StringIO()
    with contextlib.redirect_stdout(stdout_buf), contextlib.redirect_stderr(stderr_buf):
        rc = mod.main(list(argv), runtime)
    return rc, stdout_buf.getvalue(), stderr_buf.getvalue()


class FakeAzureBackend:
    """Deterministic in-memory fake for Azure CLI (`az`) and HTTP endpoints."""

    def __init__(
        self,
        *,
        signed_in_user: str = "admin@example.com",
        tenant_id: str = TENANT_ID,
        subscriptions: Optional[List[Dict[str, Any]]] = None,
        billing_accounts: Optional[List[Dict[str, Any]]] = None,
        billing_profiles: Optional[Dict[str, List[Dict[str, Any]]]] = None,
        billing_subscriptions: Optional[Dict[str, List[Dict[str, Any]]]] = None,
        invoices: Optional[Dict[str, List[Dict[str, Any]]]] = None,
        subscription_quotas: Optional[Dict[str, str]] = None,
        storage_accounts: Optional[List[Dict[str, Any]]] = None,
        containers: Optional[Dict[str, bool]] = None,
        rp_state: str = "Registered",
        data_plane_403: bool = False,
        reservation_orders: Optional[List[Dict[str, Any]]] = None,
        reservations: Optional[List[Dict[str, Any]]] = None,
        savings_plan_orders: Optional[List[Dict[str, Any]]] = None,
        savings_plans: Optional[List[Dict[str, Any]]] = None,
        commitment_403: bool = False,
        reservation_summaries: Optional[List[Dict[str, Any]]] = None,
        benefit_utilization: Optional[List[Dict[str, Any]]] = None,
        export_put_hook: Optional[Callable[[str, Dict[str, Any]], Any]] = None,
        export_run_hook: Optional[Callable[[str, str, Dict[str, Any]], Any]] = None,
        run_history_hook: Optional[Callable[[str, int], Optional[List[Dict[str, Any]]]]] = None,
        empty_months: Optional[Sequence[str]] = None,
        data_not_available_months: Optional[Sequence[str]] = None,
        failed_months: Optional[Sequence[str]] = None,
        timeout_months: Optional[Sequence[str]] = None,
        corrupt_manifest_months: Optional[Sequence[str]] = None,
        missing_row_count_months: Optional[Sequence[str]] = None,
        use_blob_path_field: bool = False,
        direct_http_handler: Optional[Callable[..., HttpResponse]] = None,
    ) -> None:
        self.signed_in_user = signed_in_user
        self.tenant_id = tenant_id
        self.subscriptions = (
            subscriptions
            if subscriptions is not None
            else [{"id": SUB_ID, "name": "Prod-Sub", "state": "Enabled", "tenantId": tenant_id}]
        )
        self.billing_accounts = (
            billing_accounts
            if billing_accounts is not None
            else [
                {
                    "id": f"/providers/Microsoft.Billing/billingAccounts/{BA_MCA_ID}",
                    "name": BA_MCA_ID,
                    "properties": {
                        "agreementType": "MicrosoftCustomerAgreement",
                        "accountType": "Enterprise",
                        "displayName": "Example MCA Account",
                    },
                }
            ]
        )
        self.billing_profiles = (
            billing_profiles
            if billing_profiles is not None
            else {
                BA_MCA_ID: [
                    {
                        "id": f"/providers/Microsoft.Billing/billingAccounts/{BA_MCA_ID}/billingProfiles/{BP_AZURE_ID}",
                        "name": BP_AZURE_ID,
                        "properties": {"displayName": "Azure Production", "currency": "USD"},
                    }
                ]
            }
        )
        self.billing_subscriptions = (
            billing_subscriptions
            if billing_subscriptions is not None
            else {
                BA_MCA_ID: [
                    {
                        "name": SUB_ID,
                        "properties": {
                            "billingProfileId": f"/providers/Microsoft.Billing/billingAccounts/{BA_MCA_ID}/billingProfiles/{BP_AZURE_ID}"
                        },
                    }
                ]
            }
        )
        self.invoices = (
            invoices
            if invoices is not None
            else {
                BP_AZURE_ID: [
                    {"properties": {"invoicePeriodStartDate": "2024-01-01T00:00:00Z"}},
                    {"properties": {"invoicePeriodStartDate": "2026-11-01T00:00:00Z"}},
                ]
            }
        )
        self.subscription_quotas = subscription_quotas or {SUB_ID: "EnterpriseAgreement_2014-09-01"}
        self.storage_accounts = (
            storage_accounts
            if storage_accounts is not None
            else [
                {
                    "name": SA_NAME,
                    "id": f"/subscriptions/{SUB_ID}/resourceGroups/rg-ico-staging/providers/Microsoft.Storage/storageAccounts/{SA_NAME}",
                    "resourceGroup": "rg-ico-staging",
                    "location": "eastus",
                    "minimumTlsVersion": "TLS1_2",
                    "allowBlobPublicAccess": False,
                    "networkRuleSet": {"defaultAction": "Allow", "bypass": "AzureServices"},
                }
            ]
        )
        self.containers = containers if containers is not None else {CONTAINER_NAME: True}
        self.rp_state = rp_state
        self.data_plane_403 = data_plane_403
        self.reservation_orders = reservation_orders if reservation_orders is not None else []
        self.reservations = reservations if reservations is not None else []
        self.savings_plan_orders = savings_plan_orders if savings_plan_orders is not None else []
        self.savings_plans = savings_plans if savings_plans is not None else []
        self.commitment_403 = commitment_403
        self.reservation_summaries = reservation_summaries if reservation_summaries is not None else []
        self.benefit_utilization = benefit_utilization if benefit_utilization is not None else []
        self.export_put_hook = export_put_hook
        self.export_run_hook = export_run_hook
        self.run_history_hook = run_history_hook
        self.empty_months = set(empty_months or [])
        self.data_not_available_months = set(data_not_available_months or [])
        self.failed_months = set(failed_months or [])
        self.timeout_months = set(timeout_months or [])
        self.corrupt_manifest_months = set(corrupt_manifest_months or [])
        self.missing_row_count_months = set(missing_row_count_months or [])
        self.use_blob_path_field = use_blob_path_field
        self.direct_http_handler = direct_http_handler

        # Recorded state
        self.blobs: Dict[str, bytes] = {}
        self.blob_meta: Dict[str, Dict[str, Any]] = {}
        self.exports: Dict[str, Dict[str, Any]] = {}
        self.export_puts: List[Tuple[str, Dict[str, Any]]] = []
        self.export_runs: List[Tuple[str, str, Dict[str, Any]]] = []
        self.export_deletes: List[str] = []
        self.poll_counts: Dict[str, int] = {}
        self.queued_runs: Dict[str, Dict[str, Dict[str, Any]]] = {}

    def make_runtime(
        self,
        *,
        tty: bool = False,
        prompt_responses: Optional[Sequence[str]] = None,
        now_epoch: float = DEFAULT_NOW_EPOCH,
        disk_free_bytes: int = 10 * 1024 * 1024 * 1024,
        env: Optional[Dict[str, str]] = None,
    ) -> FakeRuntime:
        return FakeRuntime(
            cmd_handler=self.handle_cmd,
            http_handler=self.handle_http,
            now_epoch=now_epoch,
            tty=tty,
            prompt_responses=prompt_responses,
            disk_free_bytes=disk_free_bytes,
            env=env,
        )

    def handle_http(
        self,
        method: str,
        url: str,
        *,
        headers: Optional[Dict[str, str]] = None,
        body: Optional[bytes] = None,
        timeout: Optional[float] = None,
    ) -> HttpResponse:
        if self.direct_http_handler is not None and (
            "generateCostDetailsReport" in url
            or "/operations/" in url
            or "/ops/" in url
            or not url.startswith("https://management.azure.com")
        ):
            return self.direct_http_handler(method, url, headers=headers, body=body, timeout=timeout)
        if url.startswith("https://management.azure.com"):
            auth = ""
            if headers:
                for k, v in headers.items():
                    if k.lower() == "authorization":
                        auth = v
                        break
            if not auth.startswith("Bearer "):
                return HttpResponse(401, b'{"error":{"code":"AuthenticationFailed","message":"Missing bearer token"}}')
            parsed_body = json.loads(body.decode("utf-8")) if body else None
            return self._handle_arm_http(method.upper(), url, parsed_body)
        if self.direct_http_handler is not None:
            return self.direct_http_handler(method, url, headers=headers, body=body, timeout=timeout)
        return HttpResponse(404, b'{"error":"unexpected http call"}')

    def _flag_val(self, cmd: Sequence[str], flag: str) -> Optional[str]:
        for idx, tok in enumerate(cmd):
            if tok == flag and idx + 1 < len(cmd):
                return cmd[idx + 1]
        return None

    def handle_cmd(
        self,
        cmd: Sequence[str],
        *,
        input: Optional[str] = None,
        env: Optional[Dict[str, str]] = None,
        cwd: Optional[str] = None,
        timeout: Optional[float] = None,
    ) -> CmdResult:
        if not cmd or cmd[0] != "az":
            return CmdResult(1, "", f"Unexpected command: {cmd!r}")

        sub = cmd[1:4]
        if sub[:2] == ("account", "show"):
            return CmdResult(
                0,
                json.dumps(
                    {
                        "id": self.subscriptions[0]["id"] if self.subscriptions else SUB_ID,
                        "tenantId": self.tenant_id,
                        "user": {"name": self.signed_in_user},
                    }
                ),
            )
        if sub[:2] == ("account", "list"):
            return CmdResult(0, json.dumps(self.subscriptions))
        if sub[:2] == ("account", "get-access-token"):
            return CmdResult(0, json.dumps({"accessToken": "synthetic-test-token"}))
        if sub[:2] == ("role", "assignment"):
            if len(cmd) > 3 and cmd[3] == "list":
                return CmdResult(0, "Principal  Role\nadmin@example.com  Contributor\n")
            if len(cmd) > 3 and cmd[3] == "create":
                raise AssertionError(f"Collector must never invoke mutating IAM command: {cmd!r}")
        if sub[:2] == ("provider", "show"):
            return CmdResult(0, json.dumps({"registrationState": self.rp_state}))
        if sub[:3] == ("storage", "account", "list"):
            return CmdResult(0, json.dumps(self.storage_accounts))
        if sub[:3] == ("storage", "container", "exists"):
            cname = self._flag_val(cmd, "--name") or ""
            auth_mode = self._flag_val(cmd, "--auth-mode")
            if self.data_plane_403 and auth_mode == "login":
                return CmdResult(
                    1,
                    "",
                    "ERROR: You do not have the required permissions needed to perform this operation. "
                    "ErrorCode: AuthorizationPermissionMismatch (403 Forbidden)",
                )
            return CmdResult(0, json.dumps({"exists": bool(self.containers.get(cname, False))}))
        if sub[:3] == ("storage", "account", "keys"):
            return CmdResult(0, json.dumps([]))
        if sub[:3] == ("storage", "blob", "upload"):
            name = self._flag_val(cmd, "--name") or ""
            fpath = self._flag_val(cmd, "--file") or ""
            data = Path(fpath).read_bytes()
            self.blobs[name] = data
            self.blob_meta[name] = {
                "name": name,
                "properties": {
                    "contentLength": len(data),
                    "contentSettings": {"contentMd5": "1B2M2Y8AsgTpgAmY7PhCfg=="},
                    "etag": '"0x8DC000000000001"',
                    "lastModified": "2026-12-10T12:00:00+00:00",
                },
            }
            return CmdResult(0, "")
        if sub[:3] == ("storage", "blob", "download"):
            name = self._flag_val(cmd, "--name") or ""
            fpath = self._flag_val(cmd, "--file") or ""
            if name not in self.blobs:
                return CmdResult(1, "", f"BlobNotFound: {name}")
            Path(fpath).write_bytes(self.blobs[name])
            return CmdResult(0, "")
        if sub[:3] == ("storage", "blob", "show"):
            name = self._flag_val(cmd, "--name") or ""
            if name not in self.blob_meta:
                return CmdResult(1, "", f"BlobNotFound: {name}")
            return CmdResult(0, json.dumps(self.blob_meta[name]))
        if sub[:3] == ("storage", "blob", "list"):
            prefix = self._flag_val(cmd, "--prefix") or ""
            matches = [meta for k, meta in sorted(self.blob_meta.items()) if k.startswith(prefix)]
            return CmdResult(0, json.dumps(matches))
        if cmd[1] == "rest":
            method = (self._flag_val(cmd, "--method") or "GET").upper()
            url = self._flag_val(cmd, "--url") or ""
            body_raw = self._flag_val(cmd, "--body")
            body = json.loads(body_raw) if body_raw else None
            return self._handle_rest(method, url, body)
        return CmdResult(1, "", f"Unhandled az command: {cmd!r}")

    def _stage_export_output(self, export_name: str, ym: str, start_d: str, end_d: str, exec_id: str) -> None:
        exp = self.exports[export_name]
        props = exp["properties"]
        root_folder = props["deliveryInfo"]["destination"]["rootFolderPath"]
        fmt = props["format"]
        comp = props["compressionMode"]
        ext = "snappy.parquet" if fmt == "Parquet" else ("csv.gz" if comp == "gzip" else "csv")
        s_comp = start_d.replace("-", "")
        e_comp = end_d.replace("-", "")
        folder = f"{root_folder}/{export_name}/{s_comp}-{e_comp}/{exec_id}"
        data_blob = f"{folder}/part_0_0001.{ext}"
        manifest_blob = f"{folder}/manifest.json"
        row_count = 0 if ym in self.empty_months else 42
        byte_count = 128 if row_count == 0 else 4096

        self.blobs[data_blob] = b"PAR1" + b"\x00" * (byte_count - 4)
        self.blob_meta[data_blob] = {
            "name": data_blob,
            "properties": {
                "contentLength": byte_count,
                "contentSettings": {"contentMd5": "XrY7u+Ae7tCTyyK7j1rNww=="},
                "etag": '"0x8DC000000000002"',
                "lastModified": "2026-12-10T12:05:00+00:00",
            },
        }
        blob_key = "blobPath" if self.use_blob_path_field else "blobName"
        blob_entry: Dict[str, Any] = {
            blob_key: data_blob,
            "byteCount": byte_count,
        }
        native_manifest: Dict[str, Any] = {
            "manifestVersion": "2024-04-01",
            "byteCount": byte_count,
            "blobCount": 1,
            "exportConfig": {
                "exportName": export_name,
                "dataVersion": props["definition"]["dataSet"]["configuration"]["dataVersion"],
                "type": props["definition"]["type"],
            },
            "blobs": [blob_entry],
            "runInfo": {"executionId": exec_id, "status": "Completed"},
        }
        if ym not in self.missing_row_count_months:
            blob_entry["dataRowCount"] = row_count
            native_manifest["dataRowCount"] = row_count
        if ym in self.corrupt_manifest_months:
            mbytes = b"{not-valid-json"
        else:
            mbytes = json.dumps(native_manifest).encode("utf-8")
        self.blobs[manifest_blob] = mbytes
        self.blob_meta[manifest_blob] = {
            "name": manifest_blob,
            "properties": {
                "contentLength": len(mbytes),
                "contentSettings": {"contentMd5": "1B2M2Y8AsgTpgAmY7PhCfg=="},
                "etag": '"0x8DC000000000003"',
                "lastModified": "2026-12-10T12:05:01+00:00",
            },
        }

    def _handle_arm_http(self, method: str, url: str, body: Optional[Dict[str, Any]]) -> HttpResponse:
        res = self._handle_rest(method, url, body)
        if isinstance(res, HttpResponse):
            return res
        if res.returncode == 0:
            return HttpResponse(200, (res.stdout or "{}").encode("utf-8"))
        err = res.stderr or res.stdout or ""
        status = 500
        if "404" in err or "NotFound" in err:
            status = 404
        elif "403" in err or "Forbidden" in err or "AuthorizationFailed" in err:
            status = 403
        elif "400" in err or "BadRequest" in err:
            status = 400
        elif "429" in err or "TooManyRequests" in err:
            status = 429
        elif "503" in err:
            status = 503
        return HttpResponse(status, err.encode("utf-8"))

    def _handle_rest(self, method: str, url: str, body: Optional[Dict[str, Any]]) -> Any:
        parsed = urllib.parse.urlparse(url)
        path = parsed.path

        if path == "/providers/Microsoft.Billing/billingAccounts":
            return CmdResult(0, json.dumps({"value": self.billing_accounts}))
        if "/billingAccounts/" in path and path.endswith("/billingSubscriptions"):
            ba = path.split("/billingAccounts/")[1].split("/")[0]
            return CmdResult(0, json.dumps({"value": self.billing_subscriptions.get(ba, [])}))
        if "/billingAccounts/" in path and path.endswith("/billingProfiles"):
            ba = path.split("/billingAccounts/")[1].split("/")[0]
            return CmdResult(0, json.dumps({"value": self.billing_profiles.get(ba, [])}))
        if "/billingProfiles/" in path and path.endswith("/invoices"):
            bp = path.split("/billingProfiles/")[1].split("/")[0]
            return CmdResult(0, json.dumps({"value": self.invoices.get(bp, [])}))
        if path.startswith("/subscriptions/") and path.count("/") == 2:
            sid = path.split("/subscriptions/")[1]
            return CmdResult(
                0,
                json.dumps(
                    {"subscriptionId": sid, "subscriptionPolicies": {"quotaId": self.subscription_quotas.get(sid, "")}}
                ),
            )

        # Cost Management Exports endpoints
        if "/providers/Microsoft.CostManagement/exports/" in path:
            tail = path.split("/providers/Microsoft.CostManagement/exports/")[1]
            if tail.endswith("/run") and method == "POST":
                exp_name = tail[: -len("/run")]
                tp = (body or {}).get("timePeriod") or {}
                start_d = str(tp.get("from", ""))[:10]
                end_d = str(tp.get("to", ""))[:10]
                ym = start_d[:7]
                if self.export_run_hook is not None:
                    hook_res = self.export_run_hook(exp_name, ym, body or {})
                    if hook_res is not None:
                        return hook_res
                self.export_runs.append((exp_name, ym, body or {}))
                exec_id = f"exec-{exp_name}-{ym}"
                if ym in self.failed_months:
                    run_status = "Failed"
                elif ym in self.timeout_months:
                    run_status = "Timeout"
                elif ym in self.data_not_available_months:
                    run_status = "DataNotAvailable"
                else:
                    run_status = "Completed"
                self.queued_runs.setdefault(exp_name, {})[ym] = {
                    "name": exec_id,
                    "properties": {
                        "status": run_status,
                        "startDate": f"{start_d}T00:00:00Z",
                        "endDate": f"{end_d}T23:59:59Z",
                        "submittedTime": "2026-12-10T12:01:00Z",
                        "error": {"message": f"Simulated {run_status}"} if run_status in ("Failed", "Timeout") else None,
                    },
                }
                if run_status == "Completed":
                    self._stage_export_output(exp_name, ym, start_d, end_d, exec_id)
                return CmdResult(0, "{}")
            if tail.endswith("/runHistory") and method == "GET":
                exp_name = tail[: -len("/runHistory")]
                self.poll_counts[exp_name] = self.poll_counts.get(exp_name, 0) + 1
                if self.run_history_hook is not None:
                    custom = self.run_history_hook(exp_name, self.poll_counts[exp_name])
                    if custom is not None:
                        return CmdResult(0, json.dumps({"value": custom}))
                return CmdResult(0, json.dumps({"value": list(self.queued_runs.get(exp_name, {}).values())}))
            exp_name = tail
            if method == "GET":
                if exp_name in self.exports:
                    return CmdResult(0, json.dumps(self.exports[exp_name]))
                return CmdResult(1, "", "ResourceNotFound (404)")
            if method == "PUT":
                if self.export_put_hook is not None:
                    hook_res = self.export_put_hook(exp_name, body or {})
                    if hook_res is not None:
                        return hook_res
                self.export_puts.append((exp_name, body or {}))
                stored = dict(body or {})
                stored["eTag"] = '"etag-v1"'
                stored["identity"] = {"type": "SystemAssigned", "principalId": PRINCIPAL_ID}
                self.exports[exp_name] = stored
                return CmdResult(0, json.dumps(stored))
            if method == "DELETE":
                self.export_deletes.append(exp_name)
                self.exports.pop(exp_name, None)
                return CmdResult(0, "{}")

        # Commitment inventory & utilization
        if path == "/providers/Microsoft.Capacity/reservationOrders":
            if self.commitment_403:
                return CmdResult(1, "", "ERROR: (AuthorizationFailed) 403 Forbidden on Microsoft.Capacity")
            return CmdResult(0, json.dumps({"value": self.reservation_orders}))
        if path == "/providers/Microsoft.Capacity/reservations":
            if self.commitment_403:
                return CmdResult(1, "", "ERROR: (AuthorizationFailed) 403 Forbidden on Microsoft.Capacity")
            return CmdResult(0, json.dumps({"value": self.reservations}))
        if path == "/providers/Microsoft.BillingBenefits/savingsPlanOrders":
            if self.commitment_403:
                return CmdResult(1, "", "ERROR: (AuthorizationFailed) 403 Forbidden on Microsoft.BillingBenefits")
            return CmdResult(0, json.dumps({"value": self.savings_plan_orders}))
        if path == "/providers/Microsoft.BillingBenefits/savingsPlans":
            if self.commitment_403:
                return CmdResult(1, "", "ERROR: (AuthorizationFailed) 403 Forbidden on Microsoft.BillingBenefits")
            return CmdResult(0, json.dumps({"value": self.savings_plans}))
        if path.endswith("/providers/Microsoft.Consumption/reservationSummaries"):
            return CmdResult(0, json.dumps({"value": self.reservation_summaries}))
        if path.endswith("/providers/Microsoft.CostManagement/benefitUtilizationSummaries"):
            return CmdResult(0, json.dumps({"value": self.benefit_utilization}))

        return CmdResult(1, "", f"Unhandled REST {method} {url}")
