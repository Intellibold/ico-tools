#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
#
# Copyright 2026 Intellibold. All rights reserved.
#
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.
#
# azure_collect.sh — ico-tools v2 Microsoft Azure 36-Month Billing Export Collector
#
# Zero-pip, single-file control-plane orchestrator safe for Azure Cloud Shell
# (5 GB $HOME, 20-min idle timeout, non-root).
#
# Runtime requirements: bash, stdlib python3 (3.9+), authenticated Azure CLI (az).

set -euo pipefail

export AZCOPY_LOG_LOCATION="${AZCOPY_LOG_LOCATION:-/tmp}"
export AZCOPY_JOB_PLAN_LOCATION="${AZCOPY_JOB_PLAN_LOCATION:-/tmp}"

if ! command -v python3 >/dev/null 2>&1; then
  echo "ERROR: python3 is required." >&2
  exit 1
fi

# Pass script arguments into embedded stdlib Python via fd 3 so stdin (fd 0)
# remains attached to the TTY for interactive discovery and confirmation prompts.
exec python3 /dev/fd/3 "$@" 3<<'PYEOF'
# --- BEGIN EMBEDDED PYTHON ---
import calendar
import csv
import datetime as dt
import email.utils
import gzip
import hashlib
import io
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

TOOL_NAME = "azure_collect.sh"
TOOL_VERSION = "2.0.0"
EXPORTS_API_VERSION = "2025-03-01"
BILLING_API_VERSION = "2024-04-01"
CAPACITY_API_VERSION = "2022-11-01"
BENEFITS_API_VERSION = "2022-11-01"
CONSUMPTION_API_VERSION = "2024-08-01"
ARM_BASE = "https://management.azure.com"

STORAGE_BLOB_DATA_CONTRIBUTOR_ROLE = "Storage Blob Data Contributor"

DIRECT_MAX_MONTHS = 13
DIRECT_MAX_BYTES = 100 * 1024 * 1024  # 100 MB Cloud Shell conservative ceiling
WAVE_SIZE_MONTHS = 12

# Canonical Azure limitations registry (severity, doc_anchor) matching LIMITATIONS.md
AZURE_LIMITATIONS: Dict[str, Tuple[str, str]] = {
    "AZURE_CSP_COST_VISIBILITY_RETAIL_ONLY": ("critical", "azure-csp-cost-visibility-retail-only"),
    "AZURE_READ_ONLY_13M_AND_2GB_LIMIT": ("warning", "azure-read-only-13m-2gb-limit"),
    "AZURE_COMMITMENT_API_13M_CLIFF": ("info", "azure-commitment-api-13m-cliff"),
    "AZURE_MCA_PRICESHEET_13M_LIMIT": ("info", "azure-mca-pricesheet-13m-limit"),
    "AZURE_EA_RI_PRICESHEET_CURRENT_ONLY": ("info", "azure-ea-ri-pricesheet-current-only"),
    "AZURE_PRICESHEET_SNAPSHOT_CADENCE": ("info", "azure-pricesheet-snapshot-cadence"),
    "AZURE_MISSING_TENANT_COMMITMENT_RBAC": ("warning", "azure-missing-tenant-commitment-rbac"),
    "AZURE_RP_NOT_REGISTERED": ("warning", "azure-rp-not-registered"),
    "AZURE_PRE_INCEPTION_EMPTY_MONTHS": ("info", "azure-pre-inception-empty-months"),
}

RECONCILIATION_HINTS: Dict[str, Any] = {
    "invoice_tie_dataset": "usage_actual",
    "invoice_tie_formula": (
        "SUM(CostInBillingCurrency) grouped by InvoiceId / BillingPeriod "
        "(tax-exclusive; tie taxes and credits against official PDF Invoices)"
    ),
    "anti_double_count_rules": [
        "NEVER sum usage_actual (ActualCost) and usage_amortized (AmortizedCost) together — they represent two views of the same spend.",
        "Use usage_actual exclusively for cash Invoice tie-out; use usage_amortized for effective unit rates and months 14-36 RI/SP utilization & UnusedReservation/UnusedSavingsPlan waste.",
        "Do not combine reservation_transactions purchase rows with amortized daily usage rows.",
    ],
    "notes": [
        "Azure Billing Exports are tax-exclusive; reconcile taxes and credits against official PDF Invoices.",
        "Transform native Parquet exports downstream keyed on each dataset's schema_profile.",
    ],
}


class _CliExit(Exception):
    def __init__(self, code: int) -> None:
        super().__init__(code)
        self.code = int(code)


class CmdResult:
    def __init__(self, returncode: int = 0, stdout: str = "", stderr: str = "") -> None:
        self.returncode = returncode
        self.stdout = stdout
        self.stderr = stderr


class HttpResponse:
    def __init__(
        self,
        status: int = 200,
        body: bytes = b"",
        headers: Optional[Mapping[str, str]] = None,
    ) -> None:
        self.status = status
        self.body = body
        self.headers: Dict[str, str] = dict(headers) if headers else {}

    @property
    def text(self) -> str:
        return self.body.decode("utf-8", errors="replace")

    def json(self) -> Any:
        return json.loads(self.text)


class RealRuntime:
    """Thin production adapter wrapping subprocess, urllib, clock, TTY, env, and disk checks."""

    def __init__(self) -> None:
        self.env: Dict[str, str] = dict(os.environ)

    def run_cmd(
        self,
        cmd: Sequence[str],
        *,
        input: Optional[str] = None,
        env: Optional[Mapping[str, str]] = None,
        cwd: Optional[str] = None,
        timeout: Optional[float] = None,
    ) -> CmdResult:
        try:
            proc = subprocess.run(
                list(cmd),
                input=input,
                env=dict(env) if env is not None else None,
                cwd=cwd,
                capture_output=True,
                text=True,
                timeout=timeout,
            )
            return CmdResult(proc.returncode, proc.stdout, proc.stderr)
        except FileNotFoundError:
            return CmdResult(127, "", f"Command not found: {cmd[0]}")

    def http_request(
        self,
        method: str,
        url: str,
        *,
        headers: Optional[Mapping[str, str]] = None,
        body: Optional[bytes] = None,
        timeout: Optional[float] = None,
    ) -> HttpResponse:
        req = urllib.request.Request(
            url,
            data=body,
            headers=dict(headers) if headers else {},
            method=method,
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout or 60) as resp:
                resp_headers = dict(resp.headers.items()) if resp.headers else {}
                return HttpResponse(resp.status, resp.read(), resp_headers)
        except urllib.error.HTTPError as exc:
            err_headers = dict(exc.headers.items()) if exc.headers else {}
            err_body = exc.read() if hasattr(exc, "read") else b""
            return HttpResponse(exc.code, err_body, err_headers)
        except urllib.error.URLError as exc:
            return HttpResponse(0, str(exc.reason).encode("utf-8"), {})

    def now(self) -> float:
        return time.time()

    def utc_now(self) -> dt.datetime:
        return dt.datetime.now(dt.timezone.utc)

    def sleep(self, seconds: float) -> None:
        time.sleep(seconds)

    def is_tty(self) -> bool:
        return bool(sys.stdin.isatty())

    def prompt(self, message: str = "") -> str:
        return input(message)

    def getenv(self, key: str, default: Optional[str] = None) -> Optional[str]:
        return os.environ.get(key, default)

    def disk_free(self, path: str) -> int:
        return int(shutil.disk_usage(path).free)


class RunContext:
    """Per-run execution state and runtime-backed Azure CLI/REST helpers."""

    def __init__(self, runtime: Any, verbose: bool = False) -> None:
        self.rt = runtime
        self.verbose = verbose
        self.log_lines: List[str] = []
        self._arm_token: Optional[str] = None

    def utc_iso(self) -> str:
        return self.rt.utc_now().strftime("%Y-%m-%dT%H:%M:%SZ")

    def log(self, msg: str = "", err: bool = False) -> None:
        ts = self.rt.utc_now().strftime("%H:%M:%S")
        line = f"[{ts}] {msg}" if msg else ""
        self.log_lines.append(line)
        stream = sys.stderr if err else sys.stdout
        print(msg, file=stream, flush=True)

    def debug(self, msg: str) -> None:
        if self.verbose:
            self.log(f"  [verbose] {msg}")

    def heartbeat(self, msg: str) -> None:
        self.log(f"  ... {msg}")

    def confirm_prompt(self, prompt_text: str) -> bool:
        try:
            reply = self.rt.prompt(f"{prompt_text} [yes/N]: ").strip().lower()
        except EOFError:
            return False
        return reply in ("yes", "y")

    def run_cmd(self, cmd: Sequence[str], timeout: float = 180) -> Any:
        return self.rt.run_cmd(list(cmd), timeout=timeout)

    def az_json(self, args: Sequence[str], allow_fail: bool = False) -> Tuple[Any, str]:
        r = self.run_cmd(["az"] + list(args) + ["-o", "json"])
        if r.returncode != 0:
            err_msg = (r.stderr or r.stdout or "").strip()
            if allow_fail:
                return None, err_msg
            raise RuntimeError(f"az {' '.join(args[:4])} failed: {err_msg[:400]}")
        txt = (r.stdout or "").strip()
        return (json.loads(txt) if txt else {}), ""

    def get_arm_token(self, force_refresh: bool = False) -> Tuple[Optional[str], Optional[str]]:
        if self._arm_token and not force_refresh:
            return self._arm_token, None
        tok_data, terr = self.az_json(["account", "get-access-token", "--resource", ARM_BASE], allow_fail=True)
        if not tok_data or not tok_data.get("accessToken"):
            return None, f"Failed to acquire ARM access token: {terr}"
        self._arm_token = str(tok_data["accessToken"])
        return self._arm_token, None

    def extract_retry_after(self, err_text: str, default_wait: int) -> int:
        for pat in (
            r"x-ms-ratelimit-microsoft\.costmanagement-qpu-retry-after['\":\s=]+(\d+)",
            r"Retry-After['\":\s=]+(\d+)",
            r"retry after (\d+) second",
        ):
            m = re.search(pat, err_text, re.IGNORECASE)
            if m:
                return max(1, min(180, int(m.group(1))))
        return default_wait

    def extract_retry_after_from_headers(
        self,
        headers: Optional[Mapping[str, str]],
        err_text: str,
        default_wait: int,
    ) -> int:
        for hdr_name in ("x-ms-ratelimit-microsoft.costmanagement-qpu-retry-after", "Retry-After"):
            raw_val = _header_ci(headers, hdr_name)
            if not raw_val:
                continue
            val = raw_val.strip()
            if val.isdigit():
                return max(1, min(180, int(val)))
            try:
                parsed_dt = email.utils.parsedate_to_datetime(val)
                if parsed_dt is not None:
                    if parsed_dt.tzinfo is None:
                        parsed_dt = parsed_dt.replace(tzinfo=dt.timezone.utc)
                    delta = int((parsed_dt - self.rt.utc_now()).total_seconds())
                    return max(1, min(180, delta))
            except (TypeError, ValueError):
                pass
        return self.extract_retry_after(err_text, default_wait)

    def az_rest(
        self,
        method: str,
        url: str,
        body: Optional[Dict[str, Any]] = None,
        attempts: int = 5,
    ) -> Tuple[Any, Optional[str]]:
        """Call Azure ARM REST directly via runtime.http_request with real HTTP Retry-After headers."""
        token, terr = self.get_arm_token()
        if not token:
            return None, terr
        payload: Optional[bytes] = json.dumps(body).encode("utf-8") if body is not None else None
        last_err = ""
        for i in range(attempts):
            headers: Dict[str, str] = {
                "Authorization": f"Bearer {token}",
                "Accept": "application/json",
            }
            if payload is not None:
                headers["Content-Type"] = "application/json"
            self.debug(f"{method} {url}")
            resp = self.rt.http_request(method, url, headers=headers, body=payload, timeout=240)
            if 200 <= resp.status < 300:
                txt = (resp.text or "").strip()
                return (json.loads(txt) if txt else {}), None

            err = (resp.text or "").strip()
            last_err = f"HTTP {resp.status}: {err}" if err else f"HTTP {resp.status}"
            err_lower = err.lower()

            # Refresh bearer token once on 401
            if resp.status == 401 and i < attempts - 1:
                refreshed, rerr = self.get_arm_token(force_refresh=True)
                if refreshed:
                    token = refreshed
                    continue
                return None, rerr or last_err

            # Retry transient HTTP 400 RP-cache lag after RP registration
            if resp.status == 400 and "rp not registered" in err_lower and i < attempts - 1:
                wait = 10 * (i + 1)
                self.heartbeat(f"Transient RP registration cache lag on {method} — retrying in {wait}s")
                self.rt.sleep(wait)
                continue

            # Retry 429 / QPU throttling or transient 5xx / transport errors using real HTTP headers
            if resp.status in (0, 429, 500, 502, 503, 504) and i < attempts - 1:
                wait = self.extract_retry_after_from_headers(resp.headers, err, 15 * (i + 1))
                tail = url.split("?")[0].rsplit("/", 1)[-1]
                self.heartbeat(f"Throttled/transient HTTP {resp.status} on {method} {tail} — retrying in {wait}s")
                self.rt.sleep(wait)
                continue

            # Non-retryable client/auth error
            if resp.status in (400, 401, 403, 404):
                return None, last_err
            break
        return None, last_err

    def az_rest_paged(self, url: str) -> Tuple[List[Dict[str, Any]], Optional[str]]:
        items: List[Dict[str, Any]] = []
        cur: Optional[str] = url
        while cur:
            data, err = self.az_rest("GET", cur)
            if err:
                return items, err
            if isinstance(data, Mapping):
                items.extend(data.get("value", []))
                cur = data.get("nextLink")
            else:
                cur = None
        return items, None


def add_limitation(
    limitations: List[Dict[str, str]],
    code: str,
    dataset: str,
    message: str,
) -> None:
    severity, doc_anchor = AZURE_LIMITATIONS[code]
    for existing in limitations:
        if existing["code"] == code and existing["dataset"] == dataset:
            return
    limitations.append(
        {
            "code": code,
            "severity": severity,
            "dataset": dataset,
            "message": message,
            "doc_anchor": doc_anchor,
        }
    )


USAGE = (
    f"{TOOL_NAME} ({TOOL_VERSION}) — Microsoft Azure 36-Month Billing Export Collector\n\n"
    f"Usage:\n"
    f"  bash {TOOL_NAME} [OPTIONS]\n\n"
    "Window options:\n"
    "  --months N                  Complete calendar months to export (default: 36)\n"
    "  --start-month YYYY-MM       Explicit start month (inclusive)\n"
    "  --end-month YYYY-MM         Explicit end month (inclusive)\n"
    "  --include-current-month     Include the current open (partial) calendar month\n\n"
    "Destination & mode options:\n"
    "  --mode auto|storage|direct  Execution mode (default: auto)\n"
    "  --dest URI                  BYO Azure Blob destination:\n"
    "                              https://<acct>.blob.core.windows.net/<container>[/prefix]\n"
    "                              or <acct>:<container>[/prefix]\n"
    "  --scope ARM_SCOPE           Explicit ARM scope (Billing Account, Billing Profile,\n"
    "                              Invoice Section, or Subscription). Auto-discovered if omitted.\n"
    "  --run-id ID                 Explicit run identifier (default: UTC timestamp)\n"
    "  --resume DEST/RUN_ID        Resume an interrupted storage-mode run from remote checkpoint.json\n"
    "  --force-direct              Override Cloud Shell size gate on local workstations (<=13m still enforced)\n"
    "  --out PATH                  Local output directory (direct mode) or dry-run report path\n\n"
    "Control & governance options:\n"
    "  --customer-id ID            Customer identifier recorded in manifest.json\n"
    "  --dry-run                   Read-only discovery + pre-flight checks (writes no billing data)\n"
    "  --non-interactive           Disable prompts (requires explicit --skip-disclaimer)\n"
    "  --skip-disclaimer           Acknowledge Intellibold services-contract disclaimer\n"
    "  --skip-acl-review           Skip printing/confirming current identity role assignments\n"
    "  --allow-channel-partner     Allow proceeding on detected Channel Partner (CSP/MPA) topology\n"
    "  --strict                    Exit 2 if any coverage gap or non-complete status occurs\n"
    "  --keep-exports              Keep temporary Cost Management export definitions after completion\n"
    "  --price-sheet-months MODE   PriceSheet cadence: annual (default: latest + -12m MCA / -12m,-24m EA),\n"
    "                              latest (1 mo), all (up to 13m MCA / 25m EA), or none\n"
    "  --trigger-only              Queue monthly exports into checkpoint.json and exit immediately\n"
    "  --max-poll-seconds N        Total poll timeout in seconds per wave (default: 1800)\n"
    "  --verbose                   Print verbose diagnostic details\n"
    "  --version                   Print tool name and version and exit\n"
    "  -h, --help                  Show this help text\n\n"
    "Exit codes:\n"
    "  0  Success (complete, partial, or dry-run ready unless --strict)\n"
    "  1  Runtime, authentication, or missing hard prerequisite error\n"
    "  2  Invalid CLI usage, legacy positional args, disclaimer/Channel Partner/direct gate, or --strict\n"
)


def parse_ym(s: Optional[str]) -> Tuple[int, int]:
    m = re.fullmatch(r"(\d{4})-(\d{2})", s or "")
    if not m:
        print(f"ERROR: Invalid YYYY-MM month: {s!r}", file=sys.stderr)
        raise _CliExit(2)
    y, mo = int(m.group(1)), int(m.group(2))
    if not (1 <= mo <= 12):
        print(f"ERROR: Invalid month number in {s!r}", file=sys.stderr)
        raise _CliExit(2)
    return y, mo


def shift_ym(y: int, mo: int, delta_months: int) -> Tuple[int, int]:
    idx = y * 12 + (mo - 1) + delta_months
    return idx // 12, (idx % 12) + 1


def iter_months(start_ym: Tuple[int, int], end_ym: Tuple[int, int]) -> List[str]:
    sy, sm = start_ym
    ey, em = end_ym
    cur = sy * 12 + (sm - 1)
    end = ey * 12 + (em - 1)
    res: List[str] = []
    while cur <= end:
        y, m = cur // 12, (cur % 12) + 1
        res.append(f"{y:04d}-{m:02d}")
        cur += 1
    return res


def month_bounds(ym_str: str, today_utc: dt.date) -> Tuple[str, str]:
    y, m = parse_ym(ym_str)
    last_day = calendar.monthrange(y, m)[1]
    start_d = dt.date(y, m, 1)
    end_d = dt.date(y, m, last_day)
    if y == today_utc.year and m == today_utc.month and today_utc < end_d:
        end_d = today_utc
    return start_d.isoformat(), end_d.isoformat()


def parse_args(argv: Sequence[str]) -> Dict[str, Any]:
    opts: Dict[str, Any] = {
        "months": 36,
        "months_explicit": False,
        "start_month": None,
        "end_month": None,
        "include_current_month": False,
        "mode": "auto",
        "dest": None,
        "scope": None,
        "run_id": None,
        "resume": None,
        "force_direct": False,
        "out": None,
        "customer_id": "customer",
        "dry_run": False,
        "non_interactive": False,
        "skip_disclaimer": False,
        "skip_acl_review": False,
        "allow_channel_partner": False,
        "strict": False,
        "keep_exports": False,
        "price_sheet_months": "annual",
        "trigger_only": False,
        "max_poll_seconds": 1800,
        "verbose": False,
    }
    bool_flags = {
        "--include-current-month": "include_current_month",
        "--force-direct": "force_direct",
        "--dry-run": "dry_run",
        "--non-interactive": "non_interactive",
        "--skip-disclaimer": "skip_disclaimer",
        "--skip-acl-review": "skip_acl_review",
        "--allow-channel-partner": "allow_channel_partner",
        "--strict": "strict",
        "--keep-exports": "keep_exports",
        "--trigger-only": "trigger_only",
        "--verbose": "verbose",
    }
    val_flags = {
        "--months": "months",
        "--start-month": "start_month",
        "--end-month": "end_month",
        "--mode": "mode",
        "--dest": "dest",
        "--scope": "scope",
        "--run-id": "run_id",
        "--resume": "resume",
        "--out": "out",
        "--customer-id": "customer_id",
        "--price-sheet-months": "price_sheet_months",
        "--max-poll-seconds": "max_poll_seconds",
    }
    positional: List[str] = []
    i = 0
    while i < len(argv):
        a = argv[i]
        if a in ("-h", "--help"):
            print(USAGE)
            raise _CliExit(0)
        if a == "--version":
            print(f"{TOOL_NAME} {TOOL_VERSION}")
            raise _CliExit(0)
        if a.startswith("--"):
            if "=" in a:
                flag, val = a.split("=", 1)
                has_inline = True
            else:
                flag, val = a, None
                has_inline = False

            if flag in bool_flags:
                if has_inline and val is not None:
                    opts[bool_flags[flag]] = val.lower() in ("1", "true", "yes")
                else:
                    opts[bool_flags[flag]] = True
            elif flag in val_flags:
                if not has_inline:
                    if i + 1 >= len(argv):
                        print(f"ERROR: {flag} requires a value.", file=sys.stderr)
                        raise _CliExit(2)
                    i += 1
                    val = argv[i]
                key = val_flags[flag]
                if key in ("months", "max_poll_seconds"):
                    try:
                        parsed_int = int(val)  # type: ignore[arg-type]
                    except (TypeError, ValueError):
                        print(f"ERROR: {flag} must be an integer, got {val!r}.", file=sys.stderr)
                        raise _CliExit(2)
                    if parsed_int < 1:
                        print(f"ERROR: {flag} must be >= 1, got {parsed_int}.", file=sys.stderr)
                        raise _CliExit(2)
                    opts[key] = parsed_int
                    if key == "months":
                        opts["months_explicit"] = True
                else:
                    opts[key] = val
            else:
                print(f"ERROR: Unknown flag: {flag}", file=sys.stderr)
                raise _CliExit(2)
        else:
            positional.append(a)
        i += 1

    if positional:
        sub_arg = positional[0] if len(positional) >= 1 else "all"
        days_arg = positional[1] if len(positional) >= 2 else "90"
        cust_arg = positional[2] if len(positional) >= 3 else opts["customer_id"]
        dest_arg = positional[3] if len(positional) >= 4 else ""
        try:
            approx_months = max(1, round(int(days_arg) / 30))
        except ValueError:
            approx_months = 36
        translated = [
            f"bash {TOOL_NAME}",
            f"--months {approx_months}",
            f"--customer-id {cust_arg}",
        ]
        if sub_arg != "all":
            translated.append(f"--scope /subscriptions/{sub_arg}")
        if dest_arg:
            translated.append(f"--dest {dest_arg}")
        if opts["skip_disclaimer"]:
            translated.append("--skip-disclaimer")
        if opts["skip_acl_review"]:
            translated.append("--skip-acl-review")
        print(
            "ERROR: Legacy v1 positional arguments are no longer supported in ico-tools v2.",
            file=sys.stderr,
        )
        print("Use unified long flags instead. Equivalent command:", file=sys.stderr)
        print(f"  {' '.join(translated)}", file=sys.stderr)
        raise _CliExit(2)

    if opts["mode"] not in ("auto", "storage", "direct"):
        print(
            f"ERROR: --mode must be auto, storage, or direct (got {opts['mode']!r}).",
            file=sys.stderr,
        )
        raise _CliExit(2)

    if opts["price_sheet_months"] not in ("annual", "latest", "all", "none"):
        print(
            "ERROR: --price-sheet-months must be annual, latest, all, or none "
            f"(got {opts['price_sheet_months']!r}).",
            file=sys.stderr,
        )
        raise _CliExit(2)

    if opts["non_interactive"] and not opts["skip_disclaimer"]:
        print(
            "ERROR: --non-interactive requires explicit --skip-disclaimer to acknowledge the "
            "Intellibold services-contract terms.",
            file=sys.stderr,
        )
        raise _CliExit(2)

    return opts


def resolve_window(opts: Mapping[str, Any], today: dt.date) -> Dict[str, Any]:
    cur_ym = (today.year, today.month)
    prev_ym = shift_ym(today.year, today.month, -1)

    if opts["start_month"] and opts["end_month"]:
        s_ym = parse_ym(opts["start_month"])
        e_ym = parse_ym(opts["end_month"])
    elif opts["start_month"]:
        s_ym = parse_ym(opts["start_month"])
        e_ym = cur_ym if opts["include_current_month"] else prev_ym
    elif opts["end_month"]:
        e_ym = parse_ym(opts["end_month"])
        s_ym = shift_ym(e_ym[0], e_ym[1], -(opts["months"] - 1))
    else:
        e_ym = cur_ym if opts["include_current_month"] else prev_ym
        complete_end = prev_ym
        s_ym = shift_ym(complete_end[0], complete_end[1], -(opts["months"] - 1))

    months = iter_months(s_ym, e_ym)
    if not months:
        print("ERROR: --start-month must be <= --end-month.", file=sys.stderr)
        raise _CliExit(2)
    return {
        "start_month": months[0],
        "end_month": months[-1],
        "months": len(months),
        "month_list": months,
        "include_current_month": bool(opts["include_current_month"]),
        "today_utc": today,
    }


# ── Destination URI Parsing & BYO Pre-Flight Validation ────────────────────────

def parse_dest_uri(dest_str: Optional[str]) -> Optional[Dict[str, str]]:
    if not dest_str:
        return None
    s = dest_str.strip().rstrip("/")
    m = re.fullmatch(r"https://([a-z0-9]{3,24})\.blob\.core\.windows\.net/([a-z0-9-]+)(?:/(.+))?", s)
    if m:
        pref = (m.group(3) or "").strip("/")
        return {
            "account": m.group(1),
            "container": m.group(2),
            "prefix": pref,
            "uri": f"https://{m.group(1)}.blob.core.windows.net/{m.group(2)}" + (f"/{pref}" if pref else ""),
        }
    m2 = re.fullmatch(r"([a-z0-9]{3,24}):([a-z0-9-]+)(?:/(.+))?", s)
    if m2:
        pref = (m2.group(3) or "").strip("/")
        return {
            "account": m2.group(1),
            "container": m2.group(2),
            "prefix": pref,
            "uri": f"https://{m2.group(1)}.blob.core.windows.net/{m2.group(2)}" + (f"/{pref}" if pref else ""),
        }
    print(
        f"ERROR: Invalid --dest URI {dest_str!r}. Expected "
        "https://<storageAccount>.blob.core.windows.net/<container>[/prefix] or <storageAccount>:<container>[/prefix]",
        file=sys.stderr,
    )
    raise _CliExit(2)


def print_byo_provisioning_commands(ctx: RunContext, location: str = "eastus") -> None:
    ctx.log("")
    ctx.log("  BYO Azure Storage staging provisioning commands (least-privilege):")
    ctx.log("    RG=rg-ico-staging")
    ctx.log(f"    LOC={location}")
    ctx.log("    SA=icostaging$(openssl rand -hex 4)")
    ctx.log("    CONTAINER=ico-exports")
    ctx.log("    az provider register --namespace Microsoft.CostManagementExports --wait")
    ctx.log('    az group create --name "$RG" --location "$LOC"')
    ctx.log('    az storage account create --name "$SA" --resource-group "$RG" --location "$LOC" \\')
    ctx.log("      --sku Standard_LRS --kind StorageV2 --min-tls-version TLS1_2 \\")
    ctx.log("      --allow-blob-public-access false --https-only true --bypass AzureServices")
    ctx.log('    SA_ID=$(az storage account show --name "$SA" --resource-group "$RG" --query id -o tsv)')
    ctx.log("    USER_OID=$(az ad signed-in-user show --query id -o tsv)")
    ctx.log('    az role assignment create --assignee-object-id "$USER_OID" --assignee-principal-type User \\')
    ctx.log('      --role "Storage Blob Data Contributor" --scope "$SA_ID"')
    ctx.log('    az storage container create --account-name "$SA" --name "$CONTAINER" --auth-mode login')
    ctx.log('    # Then re-run with: --dest "https://${SA}.blob.core.windows.net/${CONTAINER}"')
    ctx.log("")


def validate_byo_dest(
    ctx: RunContext,
    dest_info: Mapping[str, str],
    current_tenant_id: str,
    subscriptions: Sequence[Mapping[str, Any]],
) -> Dict[str, Any]:
    """Strict BYO validation: zero resource creation; checks same-tenant, TLS, firewall bypass, RP, container."""
    acct_name = dest_info["account"]
    container = dest_info["container"]
    found: Optional[Dict[str, Any]] = None
    for sub in subscriptions:
        sid = sub["id"]
        accts, _ = ctx.az_json(["storage", "account", "list", "--subscription", sid], allow_fail=True)
        if not accts or not isinstance(accts, list):
            continue
        for sa in accts:
            if str(sa.get("name", "")).lower() == acct_name.lower():
                found = dict(sa)
                found["_subscription_id"] = sid
                found["_tenant_id"] = sub.get("tenantId")
                break
        if found:
            break

    if not found:
        return {
            "ok": False,
            "error": (
                f"Storage account '{acct_name}' not found in any accessible subscription of the current Entra tenant "
                f"({current_tenant_id}). Cost Management SystemAssigned managed identities require a same-tenant Storage Account."
            ),
        }

    warnings: List[str] = []
    sa_id = found["id"]
    loc = found.get("location", "eastus")
    tls = found.get("minimumTlsVersion", "")
    if tls != "TLS1_2":
        warnings.append(f"minimumTlsVersion is {tls!r} (recommend TLS1_2)")
    if found.get("allowBlobPublicAccess") is True:
        warnings.append("allowBlobPublicAccess is true (recommend false for Billing Exports)")
    net = found.get("networkRuleSet") or {}
    default_action = net.get("defaultAction", "Allow")
    bypass = net.get("bypass", "") or ""
    if default_action != "Allow" and "AzureServices" not in bypass:
        return {
            "ok": False,
            "error": (
                f"Storage account '{acct_name}' has networkRuleSet.defaultAction={default_action} without "
                "bypass=AzureServices. Enable 'Allow Azure services on the trusted services list' for Cost Management Exports."
            ),
        }

    rp_data, _ = ctx.az_json(
        [
            "provider",
            "show",
            "--namespace",
            "Microsoft.CostManagementExports",
            "--subscription",
            found["_subscription_id"],
        ],
        allow_fail=True,
    )
    rp_state = (rp_data or {}).get("registrationState", "Unknown")
    if rp_state != "Registered":
        return {
            "ok": False,
            "rp_not_registered": True,
            "error": (
                f"Resource provider 'Microsoft.CostManagementExports' is '{rp_state}' on destination subscription "
                f"{found['_subscription_id']}. Register it first: "
                f"az provider register --namespace Microsoft.CostManagementExports --subscription {found['_subscription_id']} --wait"
            ),
        }

    role_grant_cmd = (
        'USER_OID=$(az ad signed-in-user show --query id -o tsv) && '
        'az role assignment create --assignee-object-id "$USER_OID" '
        '--assignee-principal-type User '
        f'--role "{STORAGE_BLOB_DATA_CONTRIBUTOR_ROLE}" '
        f'--scope "{sa_id}"'
    )
    exists_data, err = ctx.az_json(
        ["storage", "container", "exists", "--account-name", acct_name, "--name", container, "--auth-mode", "login"],
        allow_fail=True,
    )
    if not exists_data or not exists_data.get("exists"):
        err_lower = (err or "").lower()
        is_rbac_err = any(
            tok in err_lower
            for tok in (
                "authorizationpermissionmismatch",
                "authorizationfailure",
                "403",
                "forbidden",
                "required permissions",
                "rbac",
            )
        )
        if not is_rbac_err:
            key_data, _ = ctx.az_json(
                [
                    "storage",
                    "account",
                    "keys",
                    "list",
                    "--account-name",
                    acct_name,
                    "--resource-group",
                    found["resourceGroup"],
                ],
                allow_fail=True,
            )
            if key_data and isinstance(key_data, list):
                key_exists, _ = ctx.az_json(
                    [
                        "storage",
                        "container",
                        "exists",
                        "--account-name",
                        acct_name,
                        "--name",
                        container,
                        "--account-key",
                        key_data[0]["value"],
                    ],
                    allow_fail=True,
                )
                if key_exists and key_exists.get("exists"):
                    is_rbac_err = True
        if is_rbac_err:
            return {
                "ok": False,
                "missing_data_plane_rbac": True,
                "role_grant_cmd": role_grant_cmd,
                "error": (
                    f"Signed-in identity lacks data-plane '{STORAGE_BLOB_DATA_CONTRIBUTOR_ROLE}' RBAC on "
                    f"storage account '{acct_name}' (container '{container}', required for --auth-mode login). "
                    f"Have a Customer admin run:\n  {role_grant_cmd}"
                ),
            }
        return {
            "ok": False,
            "error": (
                f"Container '{container}' does not exist in storage account '{acct_name}' (or inaccessible via --auth-mode login). "
                f"Detail: {err[:220]}"
            ),
        }

    return {
        "ok": True,
        "account": acct_name,
        "container": container,
        "prefix": dest_info["prefix"],
        "uri": dest_info["uri"],
        "resource_id": sa_id,
        "resource_group": found["resourceGroup"],
        "subscription_id": found["_subscription_id"],
        "tenant_id": found["_tenant_id"],
        "location": loc,
        "auth_mode": "login",
        "warnings": warnings,
    }


# ── Azure Blob Helpers (--auth-mode login) ─────────────────────────────────────

def blob_upload_bytes(
    ctx: RunContext,
    dest_ctx: Mapping[str, Any],
    blob_path: str,
    raw_bytes: bytes,
    content_type: str = "application/octet-stream",
) -> None:
    with tempfile.NamedTemporaryFile(delete=False) as tf:
        tf.write(raw_bytes)
        tmp_path = tf.name
    try:
        r = ctx.run_cmd(
            [
                "az",
                "storage",
                "blob",
                "upload",
                "--account-name",
                dest_ctx["account"],
                "--container-name",
                dest_ctx["container"],
                "--name",
                blob_path,
                "--file",
                tmp_path,
                "--overwrite",
                "true",
                "--content-type",
                content_type,
                "--auth-mode",
                "login",
                "--only-show-errors",
                "-o",
                "none",
            ]
        )
        if r.returncode != 0:
            raise RuntimeError(f"Blob upload failed for {blob_path}: {(r.stderr or r.stdout)[:300]}")
    finally:
        if os.path.exists(tmp_path):
            os.unlink(tmp_path)


def blob_download_bytes(
    ctx: RunContext,
    dest_ctx: Mapping[str, Any],
    blob_path: str,
) -> Tuple[Optional[bytes], Optional[str]]:
    with tempfile.NamedTemporaryFile(delete=False) as tf:
        tmp_path = tf.name
    try:
        r = ctx.run_cmd(
            [
                "az",
                "storage",
                "blob",
                "download",
                "--account-name",
                dest_ctx["account"],
                "--container-name",
                dest_ctx["container"],
                "--name",
                blob_path,
                "--file",
                tmp_path,
                "--auth-mode",
                "login",
                "--only-show-errors",
                "-o",
                "none",
            ]
        )
        if r.returncode != 0:
            return None, (r.stderr or r.stdout)[:300]
        with open(tmp_path, "rb") as f:
            return f.read(), None
    finally:
        if os.path.exists(tmp_path):
            os.unlink(tmp_path)


def blob_show(ctx: RunContext, dest_ctx: Mapping[str, Any], blob_path: str) -> Tuple[Any, str]:
    return ctx.az_json(
        [
            "storage",
            "blob",
            "show",
            "--account-name",
            dest_ctx["account"],
            "--container-name",
            dest_ctx["container"],
            "--name",
            blob_path,
            "--auth-mode",
            "login",
            "--only-show-errors",
        ],
        allow_fail=True,
    )


def blob_list(ctx: RunContext, dest_ctx: Mapping[str, Any], prefix: str) -> Tuple[List[Dict[str, Any]], str]:
    data, err = ctx.az_json(
        [
            "storage",
            "blob",
            "list",
            "--account-name",
            dest_ctx["account"],
            "--container-name",
            dest_ctx["container"],
            "--prefix",
            prefix,
            "--auth-mode",
            "login",
            "--only-show-errors",
        ],
        allow_fail=True,
    )
    return (data if isinstance(data, list) else []), err


# ── Cost Management Exports Orchestration (Storage Mode) ───────────────────────

def ensure_export_definition(
    ctx: RunContext,
    scope: str,
    export_name: str,
    spec: Mapping[str, Any],
    dest_ctx: Mapping[str, Any],
    root_folder_path: str,
    today_utc: dt.date,
) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
    """Create or update a reusable inactive Cost Management Export definition."""
    url = f"{ARM_BASE}{scope}/providers/Microsoft.CostManagement/exports/{export_name}?api-version={EXPORTS_API_VERSION}"
    existing, _ = ctx.az_rest("GET", url, attempts=2)
    dataset_type = spec["azure_type"]
    data_version = spec["data_version"]
    fmt = spec["azure_format"]
    comp = spec["azure_compression"]

    data_set: Dict[str, Any] = {"configuration": {"dataVersion": data_version}}
    if spec.get("granularity"):
        data_set["granularity"] = spec["granularity"]

    definition: Dict[str, Any] = {
        "type": dataset_type,
        "timeframe": spec["timeframe"],
        "dataSet": data_set,
    }
    if spec["timeframe"] == "Custom":
        s_d, e_d = month_bounds(spec["months"][-1], today_utc)
        definition["timePeriod"] = {"from": f"{s_d}T00:00:00Z", "to": f"{e_d}T23:59:59Z"}

    schedule: Dict[str, Any] = {"status": "Inactive"}
    if spec.get("recurrence"):
        schedule["recurrence"] = spec["recurrence"]

    body: Dict[str, Any] = {
        "identity": {"type": "SystemAssigned"},
        "location": dest_ctx["location"],
        "properties": {
            "format": fmt,
            "compressionMode": comp,
            "dataOverwriteBehavior": "OverwritePreviousReport",
            "partitionData": True,
            "exportDescription": f"ICO v2 {dataset_type} historical backfill ({fmt}/{comp})",
            "definition": definition,
            "deliveryInfo": {
                "destination": {
                    "type": "AzureBlob",
                    "resourceId": dest_ctx["resource_id"],
                    "container": dest_ctx["container"],
                    "rootFolderPath": root_folder_path,
                }
            },
            "schedule": schedule,
        },
    }
    if existing and isinstance(existing, Mapping) and existing.get("eTag"):
        body["eTag"] = existing["eTag"]

    resp, err = ctx.az_rest("PUT", url, body=body, attempts=4)
    if err:
        return None, err

    principal_id = ((resp or {}).get("identity") or {}).get("principalId")
    rbac_note = (
        f"managed identity {principal_id} (zero IAM mutations performed)"
        if principal_id
        else "none"
    )
    return {"export": resp, "principal_id": principal_id, "rbac_note": rbac_note}, None


def delete_export_definition(ctx: RunContext, scope: str, export_name: str) -> Optional[str]:
    url = f"{ARM_BASE}{scope}/providers/Microsoft.CostManagement/exports/{export_name}?api-version={EXPORTS_API_VERSION}"
    _, err = ctx.az_rest("DELETE", url, attempts=2)
    return err


def trigger_export_month(
    ctx: RunContext,
    scope: str,
    export_name: str,
    ym_str: str,
    today_utc: dt.date,
) -> Dict[str, Any]:
    """Queue one calendar-month historical run via POST .../run without blocking for completion."""
    s_date, e_date = month_bounds(ym_str, today_utc)
    run_url = f"{ARM_BASE}{scope}/providers/Microsoft.CostManagement/exports/{export_name}/run?api-version={EXPORTS_API_VERSION}"
    run_body = {
        "timePeriod": {
            "from": f"{s_date}T00:00:00Z",
            "to": f"{e_date}T23:59:59Z",
        }
    }
    _, err = ctx.az_rest("POST", run_url, body=run_body, attempts=5)
    if err:
        return {"ok": False, "error": err, "start": s_date, "end": e_date}
    return {"ok": True, "start": s_date, "end": e_date, "submitted_at": ctx.utc_iso()}


def poll_export_run_history(
    ctx: RunContext,
    scope: str,
    export_name: str,
) -> Tuple[Optional[Dict[str, Dict[str, Any]]], Optional[str]]:
    """Fetch runHistory indexed by YYYY-MM (startDate[:7]), preferring newest submittedTime per month."""
    hist_url = f"{ARM_BASE}{scope}/providers/Microsoft.CostManagement/exports/{export_name}/runHistory?api-version={EXPORTS_API_VERSION}"
    hdata, herr = ctx.az_rest("GET", hist_url, attempts=3)
    if herr or not isinstance(hdata, Mapping):
        return None, herr or "Empty runHistory response"
    by_ym: Dict[str, Dict[str, Any]] = {}
    for r in hdata.get("value", []):
        props = r.get("properties") or {}
        sd = str(props.get("startDate") or "")[:10]
        ed = str(props.get("endDate") or "")[:10]
        ym = sd[:7]
        if not ym:
            continue
        sub_t = props.get("submittedTime") or ""
        prev = by_ym.get(ym)
        if not prev or sub_t >= prev.get("submitted_time", ""):
            by_ym[ym] = {
                "status": props.get("status", "Unknown"),
                "execution_id": r.get("name"),
                "file_name": props.get("fileName"),
                "submitted_time": sub_t,
                "processing_start": props.get("processingStartTime"),
                "processing_end": props.get("processingEndTime"),
                "error": props.get("error"),
                "start": sd,
                "end": ed,
            }
    return by_ym, None


def _is_non_bool_int(val: Any) -> bool:
    return isinstance(val, int) and not isinstance(val, bool)


def _to_run_relative_path(blob_name: str, run_prefix: str, container: str = "") -> str:
    path = blob_name.lstrip("/")
    if container and path.startswith(f"{container}/"):
        path = path[len(container) + 1 :]
    norm_prefix = run_prefix.strip("/")
    if norm_prefix and path.startswith(f"{norm_prefix}/"):
        path = path[len(norm_prefix) + 1 :]
    return path


def inspect_azure_export_manifest(
    ctx: RunContext,
    dest_ctx: Mapping[str, Any],
    root_folder_path: str,
    run_prefix: str,
    export_name: str,
    ym_str: str,
    run_result: Mapping[str, Any],
) -> Dict[str, Any]:
    """Locate Azure's native manifest.json and index blobs with zero-download content_md5.

    Returns ``ok: False`` if the native manifest is missing, unreadable, or lacks ``dataRowCount``
    so the month is marked failed/retryable rather than misclassified as EmptyData.
    """
    s_compact = str(run_result["start"]).replace("-", "")
    e_compact = str(run_result["end"]).replace("-", "")
    period_prefix = f"{root_folder_path}/{export_name}/{s_compact}-{e_compact}/"
    blobs, _ = blob_list(ctx, dest_ctx, period_prefix)
    if not blobs:
        blobs, _ = blob_list(ctx, dest_ctx, f"{root_folder_path}/{export_name}/")

    manifest_blobs = [b for b in blobs if str(b.get("name", "")).endswith("manifest.json")]
    exec_id = run_result.get("execution_id") or ""
    chosen_manifest: Optional[str] = None
    if manifest_blobs:
        for mb in manifest_blobs:
            if exec_id and exec_id in mb["name"]:
                chosen_manifest = mb["name"]
                break
        if not chosen_manifest:
            manifest_blobs.sort(key=lambda b: (b.get("properties") or {}).get("lastModified", ""), reverse=True)
            chosen_manifest = manifest_blobs[0]["name"]

    if not chosen_manifest:
        return {
            "ok": False,
            "error": f"Native Azure export manifest.json not found under {period_prefix}",
            "files": [],
            "total_bytes": 0,
            "total_rows": 0,
            "native_manifest_path": None,
        }

    raw, err = blob_download_bytes(ctx, dest_ctx, chosen_manifest)
    if err or not raw:
        return {
            "ok": False,
            "error": f"Unable to download native export manifest {chosen_manifest}: {err or 'empty body'}",
            "files": [],
            "total_bytes": 0,
            "total_rows": 0,
            "native_manifest_path": chosen_manifest,
        }

    try:
        native_manifest = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, ValueError) as exc:
        return {
            "ok": False,
            "error": f"Unreadable native export manifest {chosen_manifest}: {exc}",
            "files": [],
            "total_bytes": 0,
            "total_rows": 0,
            "native_manifest_path": chosen_manifest,
        }

    if not isinstance(native_manifest, Mapping):
        return {
            "ok": False,
            "error": f"Native export manifest {chosen_manifest} is not a JSON object",
            "files": [],
            "total_bytes": 0,
            "total_rows": 0,
            "native_manifest_path": chosen_manifest,
        }

    files: List[Dict[str, Any]] = []
    total_rows = 0
    saw_row_count = False
    total_bytes = 0
    container_name = str(dest_ctx.get("container") or "")
    rel_manifest_path = _to_run_relative_path(chosen_manifest, run_prefix, container_name)

    for entry in native_manifest.get("blobs", []):
        if not isinstance(entry, Mapping):
            continue
        raw_bpath = (entry.get("blobName") or entry.get("blobPath") or "").lstrip("/")
        if container_name and raw_bpath.startswith(f"{container_name}/"):
            container_bpath = raw_bpath[len(container_name) + 1 :]
        else:
            container_bpath = raw_bpath
        rel_bpath = _to_run_relative_path(raw_bpath, run_prefix, container_name)
        bbytes = int(entry.get("byteCount") or 0)
        brows = entry.get("dataRowCount")
        bshow, _ = blob_show(ctx, dest_ctx, container_bpath)
        md5 = (((bshow or {}).get("properties") or {}).get("contentSettings") or {}).get("contentMd5")
        etag = ((bshow or {}).get("properties") or {}).get("etag")
        checksum = (
            {"algorithm": "content_md5", "value": md5}
            if md5
            else {"algorithm": "etag", "value": (etag or "unavailable").strip('"') or "unavailable"}
        )
        files.append(
            {
                "path": rel_bpath,
                "period": ym_str,
                "bytes": bbytes,
                "row_count": brows if _is_non_bool_int(brows) else None,
                "checksum": checksum,
                "azure_manifest_path": rel_manifest_path,
            }
        )
        total_bytes += bbytes
        if _is_non_bool_int(brows):
            total_rows += brows
            saw_row_count = True

    top_rows = native_manifest.get("dataRowCount")
    if not saw_row_count and _is_non_bool_int(top_rows):
        total_rows = int(top_rows)
        saw_row_count = True

    if not saw_row_count:
        return {
            "ok": False,
            "error": f"Native export manifest {chosen_manifest} lacks dataRowCount",
            "files": [],
            "total_bytes": 0,
            "total_rows": 0,
            "native_manifest_path": chosen_manifest,
        }

    return {
        "ok": True,
        "files": files,
        "total_bytes": total_bytes,
        "total_rows": total_rows,
        "native_manifest_path": rel_manifest_path,
        "native_manifest_version": native_manifest.get("manifestVersion"),
        "native_data_version": (native_manifest.get("exportConfig") or {}).get("dataVersion"),
    }


def _select_price_sheet_months(
    window: Mapping[str, Any],
    contract_topology: str,
    ps_mode: str,
) -> Tuple[List[str], List[str], int, str]:
    ps_cap = 25 if contract_topology == "ea" else 13
    today_utc: dt.date = window["today_utc"]
    cur_ym = (today_utc.year, today_utc.month)
    prev_ym = shift_ym(today_utc.year, today_utc.month, -1)
    anchor_end = cur_ym if window["include_current_month"] else prev_ym
    cutoff_ym_tuple = shift_ym(anchor_end[0], anchor_end[1], -(ps_cap - 1))
    cutoff_ym = f"{cutoff_ym_tuple[0]:04d}-{cutoff_ym_tuple[1]:02d}"
    eligible_ps = [m for m in window["month_list"] if m >= cutoff_ym]
    if not eligible_ps:
        return [], eligible_ps, ps_cap, cutoff_ym
    if ps_mode == "latest":
        return [eligible_ps[-1]], eligible_ps, ps_cap, cutoff_ym
    if ps_mode == "annual":
        latest_ym = eligible_ps[-1]
        ly, lm = parse_ym(latest_ym)
        anchors = [latest_ym]
        for back in (12, 24):
            ay, am = shift_ym(ly, lm, -back)
            cand = f"{ay:04d}-{am:02d}"
            if cand in eligible_ps:
                anchors.append(cand)
        return sorted(set(anchors)), eligible_ps, ps_cap, cutoff_ym
    return list(eligible_ps), eligible_ps, ps_cap, cutoff_ym


def _header_ci(headers: Optional[Mapping[str, str]], name: str) -> Optional[str]:
    if not headers:
        return None
    target = name.lower()
    for k, v in headers.items():
        if k.lower() == target:
            return v
    return None


# ── Commitment Inventory & Recent Utilization APIs ─────────────────────────────

def collect_commitments(
    ctx: RunContext,
    scope: str,
    window: Mapping[str, Any],
    dest_ctx: Optional[Mapping[str, Any]],
    run_prefix: str,
    local_out_dir: str,
    limitations: List[Dict[str, str]],
) -> List[Dict[str, Any]]:
    datasets: List[Dict[str, Any]] = []

    ro_items, ro_err = ctx.az_rest_paged(
        f"{ARM_BASE}/providers/Microsoft.Capacity/reservationOrders?api-version={CAPACITY_API_VERSION}"
    )
    res_items, _ = ctx.az_rest_paged(
        f"{ARM_BASE}/providers/Microsoft.Capacity/reservations?api-version={CAPACITY_API_VERSION}"
    )
    spo_items, spo_err = ctx.az_rest_paged(
        f"{ARM_BASE}/providers/Microsoft.BillingBenefits/savingsPlanOrders?api-version={BENEFITS_API_VERSION}"
    )
    sp_items, _ = ctx.az_rest_paged(
        f"{ARM_BASE}/providers/Microsoft.BillingBenefits/savingsPlans?api-version={BENEFITS_API_VERSION}"
    )

    rbac_missing: List[str] = []
    if ro_err and ("AuthorizationFailed" in ro_err or "403" in ro_err):
        rbac_missing.append("Reservations Reader on /providers/Microsoft.Capacity")
    if spo_err and ("AuthorizationFailed" in spo_err or "403" in spo_err):
        rbac_missing.append("Savings Plan Reader on /providers/Microsoft.BillingBenefits")

    if rbac_missing:
        add_limitation(
            limitations,
            "AZURE_MISSING_TENANT_COMMITMENT_RBAC",
            "commitment_inventory",
            (
                "Tenant-root commitment inventory APIs returned 403 AuthorizationFailed. "
                f"Missing: {'; '.join(rbac_missing)}. Grant read roles at tenant root or rely on "
                "AmortizedCost + ReservationTransactions exports."
            ),
        )

    inv_records: List[Dict[str, Any]] = []
    for x in ro_items:
        inv_records.append({"record_type": "reservation_order", "data": x})
    for x in res_items:
        inv_records.append({"record_type": "reservation", "data": x})
    for x in spo_items:
        inv_records.append({"record_type": "savings_plan_order", "data": x})
    for x in sp_items:
        inv_records.append({"record_type": "savings_plan", "data": x})

    buf = io.BytesIO()
    with gzip.GzipFile(fileobj=buf, mode="wb", mtime=0) as gz:
        for rec in inv_records:
            gz.write((json.dumps(rec) + "\n").encode("utf-8"))
    inv_bytes = buf.getvalue()
    inv_sha = hashlib.sha256(inv_bytes).hexdigest()
    as_of_month = window["today_utc"].strftime("%Y-%m")
    rel_inv = "datasets/commitment_inventory/commitment_inventory.jsonl.gz"

    if dest_ctx is not None:
        blob_upload_bytes(ctx, dest_ctx, f"{run_prefix}/{rel_inv}", inv_bytes, "application/gzip")
    else:
        local_p = os.path.join(local_out_dir, "datasets", "commitment_inventory", "commitment_inventory.jsonl.gz")
        os.makedirs(os.path.dirname(local_p), exist_ok=True)
        with open(local_p, "wb") as f:
            f.write(inv_bytes)

    datasets.append(
        {
            "name": "commitment_inventory",
            "kind": "commitments",
            "billing_basis": None,
            "invoice_reconcilable": False,
            "schema_profile": "azure.commitment.inventory.v2",
            "format": "jsonl",
            "compression": "gzip",
            "status": "partial" if rbac_missing else "complete",
            "window_covered": {
                "start_month": window["start_month"],
                "end_month": window["end_month"],
            },
            "row_count": len(inv_records),
            "total_bytes": len(inv_bytes),
            "file_count": 1,
            "files": [
                {
                    "path": rel_inv,
                    "period": as_of_month,
                    "bytes": len(inv_bytes),
                    "row_count": len(inv_records),
                    "checksum": {"algorithm": "sha256", "value": inv_sha},
                }
            ],
        }
    )

    if window["months"] > 13:
        add_limitation(
            limitations,
            "AZURE_COMMITMENT_API_13M_CLIFF",
            "commitment_utilization",
            (
                "Azure reservationSummaries and benefitUtilizationSummaries cap at a rolling 13-month lookback. "
                "Months 14-36 Reservation and Savings Plan utilization and unused commitment waste must be "
                "reconstructed from usage_amortized (AmortizedCost) + reservation_transactions."
            ),
        )

    util_rows: List[Dict[str, Any]] = []
    recent_months: List[str] = list(window["month_list"][-13:])
    if ro_items:
        for order in ro_items:
            oid = order.get("name", "")
            for ym in recent_months:
                s_d, e_d = month_bounds(ym, window["today_utc"])
                filt = f"properties/UsageDate ge '{s_d}' and properties/UsageDate le '{e_d}'"
                u_url = (
                    f"{ARM_BASE}/providers/Microsoft.Capacity/reservationorders/{oid}"
                    f"/providers/Microsoft.Consumption/reservationSummaries"
                    f"?grain=daily&api-version={CONSUMPTION_API_VERSION}&$filter={urllib.parse.quote(filt)}"
                )
                u_items, _ = ctx.az_rest_paged(u_url)
                for item in u_items:
                    p = item.get("properties") or {}
                    util_rows.append(
                        {
                            "BenefitType": "Reservation",
                            "OrderId": p.get("reservationOrderId", oid),
                            "BenefitId": p.get("reservationId", ""),
                            "UsageDate": str(p.get("usageDate", ""))[:10],
                            "SkuName": p.get("skuName", ""),
                            "MinUtilization": p.get("minUtilizationPercentage", ""),
                            "AvgUtilization": p.get("avgUtilizationPercentage", ""),
                            "MaxUtilization": p.get("maxUtilizationPercentage", ""),
                            "UtilizedPercentage": p.get("utilizedPercentage", ""),
                            "ReservedHours": p.get("reservedHours", ""),
                            "UsedHours": p.get("usedHours", ""),
                        }
                    )

    if spo_items:
        for ym in recent_months:
            s_d, e_d = month_bounds(ym, window["today_utc"])
            filt = f"properties/usageDate ge {s_d} and properties/usageDate le {e_d}"
            b_url = (
                f"{ARM_BASE}{scope}/providers/Microsoft.CostManagement/benefitUtilizationSummaries"
                f"?api-version={EXPORTS_API_VERSION}&grainParameter=Daily&$filter={urllib.parse.quote(filt)}"
            )
            b_items, _ = ctx.az_rest_paged(b_url)
            for item in b_items:
                p = item.get("properties") or {}
                util_rows.append(
                    {
                        "BenefitType": "SavingsPlan",
                        "OrderId": p.get("benefitOrderId", ""),
                        "BenefitId": p.get("benefitId", ""),
                        "UsageDate": str(p.get("usageDate", ""))[:10],
                        "SkuName": p.get("armSkuName", ""),
                        "MinUtilization": p.get("minUtilizationPercentage", ""),
                        "AvgUtilization": p.get("avgUtilizationPercentage", ""),
                        "MaxUtilization": p.get("maxUtilizationPercentage", ""),
                        "UtilizedPercentage": p.get("avgUtilizationPercentage", ""),
                        "ReservedHours": "",
                        "UsedHours": "",
                    }
                )

    csv_buf = io.StringIO()
    cols = [
        "BenefitType",
        "OrderId",
        "BenefitId",
        "UsageDate",
        "SkuName",
        "MinUtilization",
        "AvgUtilization",
        "MaxUtilization",
        "UtilizedPercentage",
        "ReservedHours",
        "UsedHours",
    ]
    w = csv.DictWriter(csv_buf, fieldnames=cols)
    w.writeheader()
    w.writerows(util_rows)
    util_bytes = gzip.compress(csv_buf.getvalue().encode("utf-8"), mtime=0)
    util_sha = hashlib.sha256(util_bytes).hexdigest()
    rel_util = "datasets/commitment_utilization/commitment_utilization.csv.gz"
    if dest_ctx is not None:
        blob_upload_bytes(ctx, dest_ctx, f"{run_prefix}/{rel_util}", util_bytes, "application/gzip")
    else:
        local_p = os.path.join(local_out_dir, "datasets", "commitment_utilization", "commitment_utilization.csv.gz")
        os.makedirs(os.path.dirname(local_p), exist_ok=True)
        with open(local_p, "wb") as f:
            f.write(util_bytes)

    if not ro_items and not spo_items and not rbac_missing:
        util_status = "no_data"
    elif rbac_missing or window["months"] > 13:
        util_status = "partial"
    else:
        util_status = "complete"

    datasets.append(
        {
            "name": "commitment_utilization",
            "kind": "commitments",
            "billing_basis": "amortized",
            "invoice_reconcilable": False,
            "schema_profile": "azure.commitment.utilization.v2",
            "format": "csv",
            "compression": "gzip",
            "status": util_status,
            "window_covered": {
                "start_month": recent_months[0] if (recent_months and util_status != "no_data") else None,
                "end_month": recent_months[-1] if (recent_months and util_status != "no_data") else None,
            },
            "row_count": len(util_rows),
            "total_bytes": len(util_bytes),
            "file_count": 1,
            "files": [
                {
                    "path": rel_util,
                    "period": as_of_month,
                    "bytes": len(util_bytes),
                    "row_count": len(util_rows),
                    "checksum": {"algorithm": "sha256", "value": util_sha},
                }
            ],
        }
    )

    return datasets


# ── Direct Fallback Mode (generateCostDetailsReport, <=13m) ────────────────────

def run_direct_cost_details_month(
    ctx: RunContext,
    scope: str,
    metric: str,
    ym_str: str,
    today_utc: dt.date,
    local_out_dir: str,
) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
    s_date, e_date = month_bounds(ym_str, today_utc)
    token, terr = ctx.get_arm_token()
    if not token:
        return None, terr
    url = f"{ARM_BASE}{scope}/providers/Microsoft.CostManagement/generateCostDetailsReport?api-version={EXPORTS_API_VERSION}"
    payload = json.dumps({"metric": metric, "timePeriod": {"start": s_date, "end": e_date}}).encode("utf-8")
    headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}

    loc: Optional[str] = None
    for attempt in range(4):
        resp = ctx.rt.http_request("POST", url, headers=headers, body=payload, timeout=60)
        if resp.status == 204:
            return {"status": "NoData", "files": [], "bytes": 0, "rows": 0}, None
        if 200 <= resp.status < 300:
            loc = _header_ci(resp.headers, "Location") or _header_ci(resp.headers, "Azure-AsyncOperation")
            break
        if resp.status in (429, 500, 502, 503, 504) and attempt < 3:
            ra_str = (
                _header_ci(resp.headers, "x-ms-ratelimit-microsoft.costmanagement-qpu-retry-after")
                or _header_ci(resp.headers, "Retry-After")
            )
            try:
                wait = max(1, min(180, int(ra_str))) if ra_str else 20 * (attempt + 1)
            except ValueError:
                wait = 20 * (attempt + 1)
            ctx.heartbeat(f"generateCostDetailsReport {metric} [{ym_str}] HTTP {resp.status} — retrying in {wait}s")
            ctx.rt.sleep(wait)
            continue
        return None, f"HTTP {resp.status}: {resp.text[:300]}"

    if not loc:
        return {"status": "NoData", "files": [], "bytes": 0, "rows": 0}, None

    manifest_data: Optional[Dict[str, Any]] = None
    for _ in range(60):
        ctx.rt.sleep(6)
        presp = ctx.rt.http_request("GET", loc, headers={"Authorization": f"Bearer {token}"}, timeout=60)
        if presp.status == 204:
            return {"status": "NoData", "files": [], "bytes": 0, "rows": 0}, None
        if presp.status == 202:
            continue
        if presp.status in (429, 500, 502, 503, 504):
            continue
        if presp.status < 200 or presp.status >= 300:
            return None, f"Poll HTTP {presp.status}: {presp.text[:240]}"
        pdata = json.loads(presp.text or "{}")
        st = str(pdata.get("status") or "").lower()
        if st == "completed":
            manifest_data = pdata.get("manifest") or {}
            break
        if st in ("failed", "nodatafound"):
            return {"status": pdata.get("status"), "files": [], "bytes": 0, "rows": 0}, None

    if not manifest_data:
        return None, "generateCostDetailsReport timed out waiting for completion"

    ds_name = "usage_actual" if metric == "ActualCost" else "usage_amortized"
    files: List[Dict[str, Any]] = []
    total_bytes = 0
    total_rows = 0
    for idx, blob in enumerate(manifest_data.get("blobs", [])):
        blink = blob.get("blobLink")
        if not blink:
            continue
        dresp = ctx.rt.http_request("GET", blink, timeout=180)
        if dresp.status < 200 or dresp.status >= 300:
            return None, f"Blob download HTTP {dresp.status} for {blink}"
        raw_csv = dresp.body
        row_cnt = max(0, raw_csv.count(b"\n") - 1) if raw_csv else 0
        gz_bytes = gzip.compress(raw_csv, mtime=0)
        sha = hashlib.sha256(gz_bytes).hexdigest()
        rel = f"datasets/{ds_name}/period={ym_str}/part_{idx:04d}.csv.gz"
        full_p = os.path.join(local_out_dir, rel)
        os.makedirs(os.path.dirname(full_p), exist_ok=True)
        with open(full_p, "wb") as f:
            f.write(gz_bytes)
        files.append(
            {
                "path": rel,
                "period": ym_str,
                "bytes": len(gz_bytes),
                "row_count": row_cnt,
                "checksum": {"algorithm": "sha256", "value": sha},
            }
        )
        total_bytes += len(gz_bytes)
        total_rows += row_cnt

    return {"status": "Completed", "files": files, "bytes": total_bytes, "rows": total_rows}, None


# ── Scope & Contract Topology Discovery ────────────────────────────────────────

def discover_azure_topology(ctx: RunContext, window: Mapping[str, Any]) -> Dict[str, Any]:
    acct, err = ctx.az_json(["account", "show"], allow_fail=True)
    if not acct:
        if "Command not found" in err:
            ctx.log("ERROR: Azure CLI (az) is required.", err=True)
        else:
            ctx.log("ERROR: Not signed into Azure CLI. Run 'az login' first.", err=True)
        raise _CliExit(1)

    subs, _ = ctx.az_json(["account", "list"], allow_fail=True)
    enabled_subs = [s for s in (subs or []) if isinstance(s, Mapping) and s.get("state") == "Enabled"]
    sub_by_id = {s["id"]: s for s in enabled_subs}

    candidates: List[Dict[str, Any]] = []
    bas, ba_err = ctx.az_rest_paged(
        f"{ARM_BASE}/providers/Microsoft.Billing/billingAccounts?api-version={BILLING_API_VERSION}"
    )

    for ba in bas:
        ba_id = ba.get("id", "")
        ba_name = ba.get("name", "")
        props = ba.get("properties") or {}
        agreement = props.get("agreementType", "Unknown")
        acct_type = props.get("accountType", "")
        display = props.get("displayName") or ba_name

        bsubs, _ = ctx.az_rest_paged(f"{ARM_BASE}{ba_id}/billingSubscriptions?api-version={BILLING_API_VERSION}")
        bp_subs: Dict[str, List[str]] = {}
        ba_azure_subs: List[str] = []
        for bs in bsubs:
            bs_id = bs.get("name", "")
            bs_props = bs.get("properties") or {}
            bp_full = bs_props.get("billingProfileId") or ""
            bp_short = bp_full.rsplit("/", 1)[-1] if bp_full else ""
            if bs_id in sub_by_id:
                ba_azure_subs.append(bs_id)
                bp_subs.setdefault(bp_short, []).append(bs_id)

        is_cp = (
            agreement == "MicrosoftPartnerAgreement"
            or "partner" in agreement.lower()
            or "csp" in agreement.lower()
        )

        if agreement == "MicrosoftCustomerAgreement":
            bps, _ = ctx.az_rest_paged(f"{ARM_BASE}{ba_id}/billingProfiles?api-version={BILLING_API_VERSION}")
            for bp in bps:
                bp_id = bp.get("id", "")
                bp_name = bp.get("name", "")
                bp_props = bp.get("properties") or {}
                bp_disp = bp_props.get("displayName") or bp_name
                bp_curr = bp_props.get("currency", "")
                s_date, _ = month_bounds(window["start_month"], window["today_utc"])
                _, e_date = month_bounds(window["end_month"], window["today_utc"])
                invs, _ = ctx.az_rest_paged(
                    f"{ARM_BASE}{bp_id}/invoices?api-version={BILLING_API_VERSION}"
                    f"&periodStartDate={s_date}&periodEndDate={e_date}"
                )
                inv_dates = sorted(
                    [
                        (v.get("properties") or {}).get("invoicePeriodStartDate", "")[:10]
                        for v in invs
                        if (v.get("properties") or {}).get("invoicePeriodStartDate")
                    ]
                )
                linked = bp_subs.get(bp_name, [])
                candidates.append(
                    {
                        "scope": bp_id,
                        "scope_level": "billing_profile",
                        "contract_topology": "mca",
                        "agreement_type": agreement,
                        "account_type": acct_type,
                        "billing_account_id": ba_name,
                        "billing_profile_id": bp_name,
                        "label": f"MCA Billing Profile '{bp_disp}' ({bp_name}, {acct_type}, {bp_curr or '?'})",
                        "currency": bp_curr,
                        "linked_azure_subscriptions": linked,
                        "invoice_count": len(invs),
                        "invoice_min": inv_dates[0] if inv_dates else None,
                        "invoice_max": inv_dates[-1] if inv_dates else None,
                        "is_channel_partner": is_cp,
                    }
                )
            candidates.append(
                {
                    "scope": ba_id,
                    "scope_level": "billing_account",
                    "contract_topology": "mca",
                    "agreement_type": agreement,
                    "account_type": acct_type,
                    "billing_account_id": ba_name,
                    "billing_profile_id": None,
                    "label": f"MCA Billing Account '{display}' ({acct_type}, all profiles)",
                    "currency": "",
                    "linked_azure_subscriptions": ba_azure_subs,
                    "invoice_count": None,
                    "invoice_min": None,
                    "invoice_max": None,
                    "is_channel_partner": is_cp,
                }
            )
        elif agreement == "EnterpriseAgreement":
            candidates.append(
                {
                    "scope": ba_id,
                    "scope_level": "billing_account",
                    "contract_topology": "ea",
                    "agreement_type": agreement,
                    "account_type": acct_type,
                    "billing_account_id": ba_name,
                    "billing_profile_id": None,
                    "label": f"EA Billing Account / Enrollment '{display}' ({ba_name})",
                    "currency": "",
                    "linked_azure_subscriptions": ba_azure_subs or [s["id"] for s in enabled_subs],
                    "invoice_count": None,
                    "invoice_min": None,
                    "invoice_max": None,
                    "is_channel_partner": False,
                }
            )
        elif agreement == "MicrosoftPartnerAgreement":
            candidates.append(
                {
                    "scope": ba_id,
                    "scope_level": "billing_account",
                    "contract_topology": "csp_mpa",
                    "agreement_type": agreement,
                    "account_type": acct_type,
                    "billing_account_id": ba_name,
                    "billing_profile_id": None,
                    "label": f"MPA / CSP Billing Account '{display}' ({ba_name}) [CHANNEL PARTNER]",
                    "currency": "",
                    "linked_azure_subscriptions": ba_azure_subs,
                    "invoice_count": None,
                    "invoice_min": None,
                    "invoice_max": None,
                    "is_channel_partner": True,
                }
            )

    for s in enabled_subs:
        sid = s["id"]
        sname = s.get("name", sid)
        sub_detail, _ = ctx.az_rest("GET", f"{ARM_BASE}/subscriptions/{sid}?api-version=2022-12-01")
        quota = ((sub_detail or {}).get("subscriptionPolicies") or {}).get("quotaId", "")
        is_csp_sub = "CSP" in quota.upper()
        topo = "csp_mpa" if is_csp_sub else ("payg_mosp" if "PAYG" in quota.upper() else "subscription")
        candidates.append(
            {
                "scope": f"/subscriptions/{sid}",
                "scope_level": "subscription",
                "contract_topology": topo,
                "agreement_type": quota or "Subscription",
                "account_type": "",
                "billing_account_id": "",
                "billing_profile_id": None,
                "label": f"Subscription '{sname}' ({sid}, quota={quota or 'unknown'})",
                "currency": "",
                "linked_azure_subscriptions": [sid],
                "invoice_count": None,
                "invoice_min": None,
                "invoice_max": None,
                "is_channel_partner": is_csp_sub,
            }
        )

    def rank_key(c: Mapping[str, Any]) -> Tuple[int, int, int]:
        has_linked = 0 if c["linked_azure_subscriptions"] else 1
        level_pri = {"billing_profile": 0, "billing_account": 1, "subscription": 2}.get(c["scope_level"], 3)
        inv_bonus = 0 if (c.get("invoice_count") or 0) > 0 else 1
        return (has_linked, level_pri, inv_bonus)

    candidates.sort(key=rank_key)

    return {
        "signed_in_user": (acct.get("user") or {}).get("name", "unknown"),
        "tenant_id": acct.get("tenantId", ""),
        "default_subscription_id": acct.get("id", ""),
        "enabled_subscriptions": enabled_subs,
        "billing_accounts_error": ba_err,
        "candidates": candidates,
    }


def select_scope(ctx: RunContext, opts: Mapping[str, Any], topo: Mapping[str, Any]) -> Dict[str, Any]:
    cands = topo["candidates"]
    if not cands:
        ctx.log("ERROR: No Azure billing scopes or enabled subscriptions found.", err=True)
        raise _CliExit(1)

    if opts["scope"]:
        target = opts["scope"].rstrip("/")
        for c in cands:
            if c["scope"].rstrip("/").lower() == target.lower():
                return c
        is_bp = "/billingProfiles/" in target
        is_ba = "/billingAccounts/" in target
        is_sub = target.startswith("/subscriptions/")
        return {
            "scope": target,
            "scope_level": "billing_profile" if is_bp else ("billing_account" if is_ba else ("subscription" if is_sub else "custom")),
            "contract_topology": "mca" if is_bp else ("ea_or_mca" if is_ba else "subscription"),
            "agreement_type": "ExplicitScope",
            "account_type": "",
            "billing_account_id": target.split("/billingAccounts/")[1].split("/")[0] if is_ba else "",
            "billing_profile_id": target.split("/billingProfiles/")[1].split("/")[0] if is_bp else None,
            "label": f"Explicit scope {target}",
            "currency": "",
            "linked_azure_subscriptions": [s["id"] for s in topo["enabled_subscriptions"]],
            "invoice_count": None,
            "invoice_min": None,
            "invoice_max": None,
            "is_channel_partner": False,
        }

    if opts["dry_run"] or opts["non_interactive"] or not ctx.rt.is_tty():
        return cands[0]

    ctx.log("\nDiscovered Azure billing scopes:")
    for idx, c in enumerate(cands, 1):
        linked_str = f"{len(c['linked_azure_subscriptions'])} Azure sub(s)"
        inv_str = f", {c['invoice_count']} invoices ({c['invoice_min']}..{c['invoice_max']})" if c.get("invoice_count") else ""
        rec = " [recommended]" if idx == 1 else ""
        ctx.log(f"  [{idx}] {c['label']} — {linked_str}{inv_str}{rec}")

    while True:
        try:
            reply = ctx.rt.prompt(f"Select scope [1-{len(cands)}] (default 1): ").strip()
        except EOFError:
            return cands[0]
        if not reply:
            return cands[0]
        if reply.isdigit() and 1 <= int(reply) <= len(cands):
            return cands[int(reply) - 1]
        ctx.log("  Please enter a valid number.")


def show_disclaimer(ctx: RunContext, opts: Mapping[str, Any], effective_mode: str) -> None:
    if opts["dry_run"] or opts["skip_disclaimer"]:
        if opts["skip_disclaimer"]:
            ctx.log("(Disclaimer acknowledgment skipped via --skip-disclaimer)")
        return
    if not ctx.rt.is_tty():
        ctx.log(
            "ERROR: Interactive disclaimer confirmation requires a TTY. "
            "Pass --non-interactive --skip-disclaimer for unattended execution.",
            err=True,
        )
        raise _CliExit(2)
    ctx.log("")
    ctx.log("This script is provided by Intellibold Tecnologia Ltda. as a data-collection")
    ctx.log("utility under the Contrato de Prestacao de Servicos in force with your")
    ctx.log("organization. Cloud hosting and billing services remain governed exclusively")
    ctx.log("by Microsoft/Azure; Intellibold has no control over or responsibility for")
    ctx.log("Azure SLAs or the availability/accuracy of billing data exposed by Azure APIs.")
    ctx.log("")
    if effective_mode == "storage":
        ctx.log("STORAGE MODE NOTICE: This script creates temporary inactive Microsoft.CostManagement")
        ctx.log("export definitions, triggers historical runs into your BYO Azure Storage container,")
        ctx.log("and deletes only the temporary export definitions when done. It NEVER creates storage")
        ctx.log("accounts/containers, NEVER modifies production workloads, and NEVER deletes staged")
        ctx.log("billing data.")
    else:
        ctx.log("DIRECT MODE NOTICE: This script performs strictly read-only Azure REST queries and")
        ctx.log("writes compressed exports only to the local output directory.")
    ctx.log("")
    if not ctx.confirm_prompt("Type 'yes' to continue"):
        ctx.log("Aborted.")
        raise _CliExit(1)


def _build_scope_section(scope_ctx: Mapping[str, Any], commercial_pricing_valid: bool) -> Dict[str, Any]:
    return {
        "contract_topology": scope_ctx["contract_topology"],
        "agreement_type": scope_ctx["agreement_type"],
        "scope": scope_ctx["scope"],
        "scope_level": scope_ctx["scope_level"],
        "is_channel_partner": bool(scope_ctx["is_channel_partner"]),
        "commercial_pricing_valid": bool(commercial_pricing_valid),
        "currency_codes": [scope_ctx["currency"]] if scope_ctx.get("currency") else [],
        "billing_account_id": scope_ctx.get("billing_account_id") or "",
        "billing_profile_id": scope_ctx.get("billing_profile_id"),
        "linked_azure_subscriptions": list(scope_ctx.get("linked_azure_subscriptions") or []),
    }


def _run_collector(argv: Sequence[str], runtime: Any) -> int:
    opts = parse_args(argv)
    ctx = RunContext(runtime, verbose=bool(opts["verbose"]))
    started_at = ctx.utc_iso()

    if opts["resume"]:
        parts = opts["resume"].rstrip("/").rsplit("/", 1)
        if len(parts) != 2 or not parts[0] or not parts[1]:
            print("ERROR: --resume must be <dest_uri>/<run_id>.", file=sys.stderr)
            raise _CliExit(2)
        opts["dest"] = parts[0]
        opts["run_id"] = parts[1]
        if opts["mode"] == "auto":
            opts["mode"] = "storage"

    run_id = opts["run_id"] or f"run-{ctx.rt.utc_now().strftime('%Y%m%dT%H%M%SZ')}"
    window = resolve_window(opts, ctx.rt.utc_now().date())

    ctx.log("======================================================================")
    ctx.log(f"  {TOOL_NAME} ({TOOL_VERSION})")
    ctx.log(f"  Customer   : {opts['customer_id']}")
    ctx.log(f"  Window     : {window['start_month']} .. {window['end_month']} ({window['months']} month(s))")
    ctx.log(f"  Mode       : {opts['mode']}{' (dry-run)' if opts['dry_run'] else ''}")
    ctx.log(f"  Run ID     : {run_id}")
    ctx.log("======================================================================")

    # 1. Discover topology & select scope
    ctx.log("\n[1/5] Discovering Azure billing topology and scopes...")
    topo = discover_azure_topology(ctx, window)
    ctx.log(f"  Signed in as : {topo['signed_in_user']} (tenant: {topo['tenant_id']})")
    ctx.log(f"  Enabled subs : {len(topo['enabled_subscriptions'])}")
    scope_ctx = select_scope(ctx, opts, topo)
    ctx.log(f"  Target scope : {scope_ctx['scope']}")
    ctx.log(f"  Topology     : {scope_ctx['contract_topology']} ({scope_ctx['agreement_type']})")
    if scope_ctx.get("invoice_count") is not None:
        ctx.log(f"  Invoices seen: {scope_ctx['invoice_count']} ({scope_ctx['invoice_min']} .. {scope_ctx['invoice_max']})")

    # Channel Partner confirmation gate (ADR-0001)
    limitations: List[Dict[str, str]] = []
    coverage_gaps: List[Dict[str, Any]] = []
    commercial_pricing_valid = not scope_ctx["is_channel_partner"]
    if scope_ctx["is_channel_partner"]:
        add_limitation(
            limitations,
            "AZURE_CSP_COST_VISIBILITY_RETAIL_ONLY",
            "usage_actual",
            (
                "Channel Partner (CSP/MPA) topology detected. Customer-tenant exports reflect PAYG retail "
                "rates (if Cost Visibility Policy is enabled) with $0 Reservation usage — not Channel Partner "
                "contracted invoice rates."
            ),
        )
        if not opts["dry_run"] and not opts["allow_channel_partner"]:
            if opts["non_interactive"] or not ctx.rt.is_tty():
                ctx.log("ERROR: Channel Partner topology detected. Pass --allow-channel-partner to proceed.", err=True)
                raise _CliExit(2)
            ctx.log("\n  WARNING: Channel Partner (CSP/MPA) topology detected (commercial_pricing_valid=false).")
            if not ctx.confirm_prompt("Proceed anyway knowing commercial pricing is non-contracted?"):
                ctx.log("Aborted due to Channel Partner gate.")
                raise _CliExit(2)

    # 2. Decide effective mode & run pre-flight checks
    ctx.log("\n[2/5] Running pre-flight checks...")
    effective_mode = opts["mode"]
    if effective_mode == "auto":
        if opts["dest"]:
            effective_mode = "storage"
        elif window["months"] <= DIRECT_MAX_MONTHS:
            effective_mode = "direct"
        else:
            effective_mode = "storage"

    dest_ctx: Optional[Dict[str, Any]] = None
    prereq_ok = True
    prereq_errors: List[str] = []

    if effective_mode == "storage":
        if not opts["dest"]:
            prereq_ok = False
            prereq_errors.append(
                f"Storage mode is required for {window['months']} months (direct mode hard ceiling is {DIRECT_MAX_MONTHS} months), "
                "but --dest was not provided."
            )
            print_byo_provisioning_commands(ctx)
        else:
            dest_parsed = parse_dest_uri(opts["dest"])
            assert dest_parsed is not None
            dest_ctx = validate_byo_dest(ctx, dest_parsed, topo["tenant_id"], topo["enabled_subscriptions"])
            if not dest_ctx["ok"]:
                prereq_ok = False
                prereq_errors.append(dest_ctx["error"])
                if dest_ctx.get("rp_not_registered"):
                    add_limitation(
                        limitations,
                        "AZURE_RP_NOT_REGISTERED",
                        "usage_actual",
                        dest_ctx["error"],
                    )
                print_byo_provisioning_commands(ctx)
            else:
                ctx.log(f"  BYO --dest   : OK ({dest_ctx['uri']}, region={dest_ctx['location']}, auth={dest_ctx['auth_mode']})")
                for w in dest_ctx["warnings"]:
                    ctx.log(f"  WARNING: Storage: {w}")
    else:
        if window["months"] > DIRECT_MAX_MONTHS:
            ctx.log(
                f"ERROR: Direct mode (generateCostDetailsReport) enforces a hard {DIRECT_MAX_MONTHS}-month lookback ceiling "
                f"(requested {window['months']} months). Provide a BYO --dest Azure Blob container for storage mode.",
                err=True,
            )
            print_byo_provisioning_commands(ctx)
            raise _CliExit(2)
        home_free = ctx.rt.disk_free(os.path.expanduser("~"))
        ctx.log(f"  Direct mode  : OK (months={window['months']} <= {DIRECT_MAX_MONTHS}, $HOME free={home_free // (1024 * 1024)} MiB)")
        if home_free < 2 * DIRECT_MAX_BYTES and not opts["force_direct"]:
            ctx.log(
                f"ERROR: Less than 200 MiB free in $HOME ({home_free // (1024 * 1024)} MiB). "
                "Provide --dest for storage mode or pass --force-direct on a local workstation.",
                err=True,
            )
            raise _CliExit(2)
        add_limitation(
            limitations,
            "AZURE_READ_ONLY_13M_AND_2GB_LIMIT",
            "usage_actual",
            (
                "Direct fallback mode uses generateCostDetailsReport (capped at 13 months lookback and 2 GB/month). "
                "Use storage mode (--dest) for 36-month or enterprise-scale extractions."
            ),
        )

    # Echo exact non-interactive equivalent command for auditability
    equiv_cmd = [
        f"bash {TOOL_NAME}",
        f"--mode {effective_mode}",
        f"--scope {scope_ctx['scope']}",
        f"--start-month {window['start_month']}",
        f"--end-month {window['end_month']}",
        f"--customer-id {opts['customer_id']}",
    ]
    if opts["dest"]:
        equiv_cmd.append(f"--dest {opts['dest']}")
    if opts["include_current_month"]:
        equiv_cmd.append("--include-current-month")
    if scope_ctx["is_channel_partner"]:
        equiv_cmd.append("--allow-channel-partner")
    equiv_cmd += ["--non-interactive", "--skip-disclaimer", "--skip-acl-review"]
    ctx.log(f"  Equivalent CLI: {' '.join(equiv_cmd)}")

    # Pre-flight topology limitations
    if scope_ctx["contract_topology"] == "mca" and window["months"] > 13:
        add_limitation(
            limitations,
            "AZURE_MCA_PRICESHEET_13M_LIMIT",
            "price_sheet",
            (
                "MCA Price Sheet Exports cover at most 13 months; months 14-36 contracted rates must be "
                "reconstructed from UnitPrice / EffectivePrice in usage_actual + signed MCA amendments."
            ),
        )
    elif scope_ctx["contract_topology"] == "ea" and opts["price_sheet_months"] != "none":
        add_limitation(
            limitations,
            "AZURE_EA_RI_PRICESHEET_CURRENT_ONLY",
            "price_sheet",
            (
                "EA Price Sheet Exports cover at most 25 months (13 months via standalone API; older via Azure "
                "Support) and expose Reserved Instance prices for the current billing period only."
            ),
        )

    # --dry-run exit path (emits valid v2 manifest)
    if opts["dry_run"]:
        dest_uri_str = f"{dest_ctx['uri']}/{run_id}" if (dest_ctx and dest_ctx.get("ok")) else (opts["out"] or "")
        report = {
            "schema_version": "2.0",
            "status": "dry_run" if prereq_ok else "blocked",
            "customer_id": opts["customer_id"],
            "hyperscaler": "azure",
            "tool": {
                "name": TOOL_NAME,
                "version": TOOL_VERSION,
                "run_id": run_id,
                "mode": effective_mode,
                "dry_run": True,
                "started_at": started_at,
                "completed_at": ctx.utc_iso(),
            },
            "scope": _build_scope_section(scope_ctx, commercial_pricing_valid),
            "requested_window": {
                "start_month": window["start_month"],
                "end_month": window["end_month"],
                "months": window["months"],
                "include_current_month": window["include_current_month"],
            },
            "actual_coverage": {
                "usage_start_month": None,
                "usage_end_month": None,
                "covered_months": [],
                "missing_months": [],
            },
            "datasets": [],
            "control_totals": None,
            "limitations": limitations,
            "coverage_gaps": coverage_gaps,
            "reconciliation_hints": RECONCILIATION_HINTS,
            "handoff": {
                "destination_uri": dest_uri_str,
                "artifacts": ["manifest.json"],
                "cleanup_not_performed": True,
            },
            "preflight": {
                "ready": prereq_ok,
                "errors": prereq_errors,
                "dest": dest_ctx["uri"] if (dest_ctx and dest_ctx.get("ok")) else None,
            },
        }
        if opts["out"]:
            out_dir = os.path.dirname(os.path.abspath(opts["out"]))
            if out_dir:
                os.makedirs(out_dir, exist_ok=True)
            with open(opts["out"], "w", encoding="utf-8") as f:
                json.dump(report, f, indent=2)
            ctx.log(f"\nDry-run report written to {opts['out']}")
        ctx.log("\nPre-flight verdict: " + ("READY" if prereq_ok else f"BLOCKED ({'; '.join(prereq_errors)})"))
        return 0 if prereq_ok else 1

    if not prereq_ok:
        for e in prereq_errors:
            ctx.log(f"ERROR: {e}", err=True)
        return 2 if not opts["dest"] else 1

    # Disclaimer + ACL review
    show_disclaimer(ctx, opts, effective_mode)
    if not opts["skip_acl_review"]:
        ctx.log(f"\nRole assignments for {topo['signed_in_user']}:")
        r = ctx.run_cmd(["az", "role", "assignment", "list", "--assignee", topo["signed_in_user"], "--all", "-o", "table"])
        ctx.log(r.stdout.strip() if r.returncode == 0 else "  WARNING: Could not list ARM role assignments.")
        if not opts["non_interactive"] and ctx.rt.is_tty():
            if not ctx.confirm_prompt("Review the role assignments above. Type 'yes' to continue"):
                ctx.log("Aborted.")
                return 1

    # Prepare staging prefix / local output dir
    run_prefix = f"{dest_ctx['prefix']}/{run_id}".lstrip("/") if dest_ctx else run_id
    local_out_dir = opts["out"] or f"./azure_v2_{run_id}"
    if effective_mode == "direct":
        os.makedirs(local_out_dir, exist_ok=True)

    # Load or initialize remote checkpoint.json
    checkpoint_blob = f"{run_prefix}/checkpoint.json"
    checkpoint: Dict[str, Any] = {
        "run_id": run_id,
        "scope": scope_ctx["scope"],
        "completed": {},
        "queued": {},
        "exports": {},
    }
    if effective_mode == "storage" and opts["resume"] and dest_ctx is not None:
        raw_cp, cp_err = blob_download_bytes(ctx, dest_ctx, checkpoint_blob)
        if raw_cp and not cp_err:
            checkpoint = json.loads(raw_cp.decode("utf-8"))
            checkpoint.setdefault("completed", {})
            checkpoint.setdefault("queued", {})
            checkpoint.setdefault("exports", {})
            done_cnt = sum(len(v) for v in checkpoint["completed"].values())
            q_cnt = sum(len(v) for v in checkpoint["queued"].values())
            ctx.log(f"  Resumed checkpoint.json ({done_cnt} completed, {q_cnt} queued month(s)).")

    def save_checkpoint() -> None:
        payload = json.dumps(checkpoint, indent=2).encode("utf-8")
        if effective_mode == "storage" and dest_ctx is not None:
            blob_upload_bytes(ctx, dest_ctx, checkpoint_blob, payload, "application/json")
        else:
            with open(os.path.join(local_out_dir, "checkpoint.json"), "wb") as f:
                f.write(payload)

    datasets: List[Dict[str, Any]] = []
    covered_actual_months: List[str] = []
    missing_actual_months: List[str] = []

    # 3. Execute bulk datasets
    if effective_mode == "storage" and dest_ctx is not None:
        ctx.log("\n[3/5] Running server-side Microsoft.CostManagement/exports (Parquet + Snappy)...")
        run_suffix = re.sub(r"[^a-zA-Z0-9]", "", run_id)[-8:].lower() or "run"
        export_specs: List[Dict[str, Any]] = [
            {
                "name": "usage_actual",
                "export_name": f"ico-v2-actual-{run_suffix}",
                "azure_type": "ActualCost",
                "data_version": "2021-10-01",
                "azure_format": "Parquet",
                "azure_compression": "snappy",
                "format": "parquet",
                "compression": "snappy",
                "granularity": "Daily",
                "timeframe": "TheLastMonth",
                "recurrence": "Monthly",
                "kind": "usage",
                "billing_basis": "actual",
                "invoice_reconcilable": True,
                "schema_profile": "azure.export.actual_cost.2021_10_01",
                "months": list(window["month_list"]),
            },
            {
                "name": "usage_amortized",
                "export_name": f"ico-v2-amort-{run_suffix}",
                "azure_type": "AmortizedCost",
                "data_version": "2021-10-01",
                "azure_format": "Parquet",
                "azure_compression": "snappy",
                "format": "parquet",
                "compression": "snappy",
                "granularity": "Daily",
                "timeframe": "TheLastMonth",
                "recurrence": "Monthly",
                "kind": "usage",
                "billing_basis": "amortized",
                "invoice_reconcilable": False,
                "schema_profile": "azure.export.amortized_cost.2021_10_01",
                "months": list(window["month_list"]),
            },
        ]
        if scope_ctx["scope_level"] in ("billing_account", "billing_profile"):
            export_specs.append(
                {
                    "name": "reservation_transactions",
                    "export_name": f"ico-v2-ritx-{run_suffix}",
                    "azure_type": "ReservationTransactions",
                    "data_version": "2023-05-01",
                    "azure_format": "Csv",
                    "azure_compression": "None",
                    "format": "csv",
                    "compression": "none",
                    "granularity": None,
                    "timeframe": "TheLastMonth",
                    "recurrence": "Monthly",
                    "kind": "commitments",
                    "billing_basis": "actual",
                    "invoice_reconcilable": False,
                    "schema_profile": "azure.export.reservation_transactions.2023_05_01",
                    "months": list(window["month_list"]),
                }
            )
            if (
                scope_ctx["contract_topology"] in ("mca", "ea")
                and not scope_ctx["is_channel_partner"]
                and opts["price_sheet_months"] != "none"
            ):
                ps_months, eligible_ps, ps_cap, cutoff_ym = _select_price_sheet_months(
                    window, scope_ctx["contract_topology"], opts["price_sheet_months"]
                )
                if ps_months:
                    export_specs.append(
                        {
                            "name": "price_sheet",
                            "export_name": f"ico-v2-price-{run_suffix}",
                            "azure_type": "PriceSheet",
                            "data_version": "2023-05-01",
                            "azure_format": "Parquet",
                            "azure_compression": "snappy",
                            "format": "parquet",
                            "compression": "snappy",
                            "granularity": None,
                            "timeframe": "Custom",
                            "recurrence": None,
                            "kind": "pricing",
                            "billing_basis": "catalog",
                            "invoice_reconcilable": False,
                            "schema_profile": "azure.export.price_sheet.2023_05_01",
                            "months": ps_months,
                        }
                    )
                    if opts["price_sheet_months"] in ("annual", "latest") and len(eligible_ps) > len(ps_months):
                        add_limitation(
                            limitations,
                            "AZURE_PRICESHEET_SNAPSHOT_CADENCE",
                            "price_sheet",
                            (
                                f"PriceSheet exported using --price-sheet-months={opts['price_sheet_months']} "
                                f"({', '.join(ps_months)}) to avoid ~300 MB/month catalog duplication. "
                                f"Pass --price-sheet-months=all to export all eligible months within Azure's {ps_cap}-month window."
                            ),
                        )
                else:
                    coverage_gaps.append(
                        {
                            "dataset": "price_sheet",
                            "missing_months": list(window["month_list"]),
                            "reason_code": "AZURE_MCA_PRICESHEET_13M_LIMIT"
                            if scope_ctx["contract_topology"] == "mca"
                            else "PRICESHEET_LOOKBACK_LIMIT",
                            "backfillable": False,
                            "remediation": (
                                f"All requested months predate Azure's {ps_cap}-month PriceSheet lookback ceiling (cutoff {cutoff_ym})."
                            ),
                        }
                    )

        # Phase 3A: Ensure reusable export definitions exist
        active_specs: List[Dict[str, Any]] = []
        exports_to_cleanup: List[str] = []

        for spec in export_specs:
            ds_name = spec["name"]
            existing_exp = checkpoint["exports"].get(ds_name)
            exp_name = existing_exp or re.sub(r"[^a-zA-Z0-9-]", "", spec["export_name"])[:50]
            root_folder = f"{run_prefix}/datasets/{ds_name}"
            spec["_exp_name"] = exp_name
            spec["_root_folder"] = root_folder
            cp_done = checkpoint["completed"].setdefault(ds_name, {})
            cp_q = checkpoint["queued"].setdefault(ds_name, {})

            if all(m in cp_done for m in spec["months"]):
                ctx.log(f"\n  Dataset: {ds_name} — all {len(spec['months'])} month(s) already completed in checkpoint.json")
                if existing_exp:
                    exports_to_cleanup.append(existing_exp)
                active_specs.append(spec)
                continue

            if existing_exp and all(m in cp_done or m in cp_q for m in spec["months"]):
                ctx.log(f"\n  Dataset: {ds_name} — reusing queued export {exp_name} from checkpoint.json")
                exports_to_cleanup.append(exp_name)
                active_specs.append(spec)
                continue

            ctx.log(
                f"\n  Dataset: {ds_name} ({spec['azure_type']}, {spec['azure_format']}/{spec['azure_compression']}, "
                f"{len(spec['months'])} month(s))"
            )
            info, create_err = ensure_export_definition(
                ctx, scope_ctx["scope"], exp_name, spec, dest_ctx, root_folder, window["today_utc"]
            )
            if create_err or not info:
                ctx.log(f"    WARNING: Export create failed for {ds_name}: {(create_err or '')[:260]}")
                coverage_gaps.append(
                    {
                        "dataset": ds_name,
                        "missing_months": list(spec["months"]),
                        "reason_code": "EXPORT_DEFINITION_FAILED",
                        "backfillable": False,
                        "remediation": (create_err or "Export definition PUT failed")[:240],
                    }
                )
                datasets.append(
                    {
                        "name": ds_name,
                        "kind": spec["kind"],
                        "billing_basis": spec["billing_basis"],
                        "invoice_reconcilable": spec["invoice_reconcilable"],
                        "schema_profile": spec["schema_profile"],
                        "format": spec["format"],
                        "compression": spec["compression"],
                        "status": "failed",
                        "window_covered": {"start_month": None, "end_month": None},
                        "row_count": 0,
                        "total_bytes": 0,
                        "file_count": 0,
                        "files": [],
                    }
                )
                continue

            checkpoint["exports"][ds_name] = exp_name
            exports_to_cleanup.append(exp_name)
            active_specs.append(spec)
            ctx.log(f"    OK: Export ready: {exp_name} ({info['rbac_note']})")

        resume_cmd = (
            f"bash {TOOL_NAME} --resume {dest_ctx['uri']}/{run_id} "
            f"--start-month {window['start_month']} --end-month {window['end_month']} "
            f"--scope {scope_ctx['scope']} --customer-id {opts['customer_id']} "
            f"--price-sheet-months {opts['price_sheet_months']} "
            "--non-interactive --skip-disclaimer --skip-acl-review"
        )

        # Phase 3B: Concurrent 12-month wave batching (queue -> checkpoint -> poll per wave)
        waves = [
            window["month_list"][i : i + WAVE_SIZE_MONTHS]
            for i in range(0, len(window["month_list"]), WAVE_SIZE_MONTHS)
        ]
        all_terminal = True

        for wave_idx, wave_months in enumerate(waves, 1):
            wave_set = set(wave_months)
            wave_has_work = any(
                any(m not in checkpoint["completed"].get(spec["name"], {}) for m in spec["months"] if m in wave_set)
                for spec in active_specs
            )
            if not wave_has_work:
                continue

            ctx.log(
                f"\n  [Wave {wave_idx}/{len(waves)}] Processing {len(wave_months)} month(s): "
                f"{wave_months[0]} .. {wave_months[-1]}"
            )
            for spec in active_specs:
                ds_name = spec["name"]
                exp_name = spec["_exp_name"]
                cp_done = checkpoint["completed"].setdefault(ds_name, {})
                cp_q = checkpoint["queued"].setdefault(ds_name, {})
                spec_wave_months = [m for m in spec["months"] if m in wave_set]
                for ym in spec_wave_months:
                    if ym in cp_done:
                        ctx.log(f"    skip {ds_name} [{ym}]: already completed in checkpoint.json")
                        continue
                    if ym in cp_q:
                        ctx.log(f"    skip {ds_name} [{ym}]: already queued in checkpoint.json (will poll)")
                        continue
                    trig = trigger_export_month(ctx, scope_ctx["scope"], exp_name, ym, window["today_utc"])
                    if trig["ok"]:
                        cp_q[ym] = trig
                        ctx.log(f"    queued {ds_name} [{ym}]")
                    else:
                        # Never checkpoint failed triggers in completed so --resume retries them
                        ctx.log(f"    FAILED {ds_name} [{ym}]: TriggerFailed — {trig['error'][:220]}")
                    ctx.rt.sleep(2)
            save_checkpoint()

            if opts["trigger_only"]:
                ctx.log(
                    f"\n--trigger-only set: Wave {wave_idx}/{len(waves)} months queued in Azure Cost Management "
                    "and recorded in remote checkpoint.json."
                )
                ctx.log("Re-run once Azure completes processing (~10-25 min parallel batch wait):")
                ctx.log(f"  {resume_cmd}")
                return 0

            has_wave_queued = any(
                any(m in checkpoint["queued"].get(spec["name"], {}) for m in spec["months"] if m in wave_set)
                for spec in active_specs
            )
            if has_wave_queued:
                ctx.log("\n  --------------------------------------------------------------------")
                ctx.log(f"  SAFE TO DISCONNECT: Wave {wave_idx}/{len(waves)} months are queued in Azure Cost Management")
                ctx.log("  and checkpoint.json is saved remotely. Polling in-place with")
                ctx.log("  periodic Cloud Shell heartbeats (~10-25 min parallel batch wait).")
                ctx.log("  If Cloud Shell disconnects or you press Ctrl+C, resume cleanly with:")
                ctx.log(f"    {resume_cmd}")
                ctx.log("  --------------------------------------------------------------------")

            poll_start = ctx.rt.now()
            poll_deadline = poll_start + opts["max_poll_seconds"]
            wave_terminal = False
            while True:
                pending_total = 0
                status_counts: Dict[str, int] = {}
                for spec in active_specs:
                    ds_name = spec["name"]
                    exp_name = spec["_exp_name"]
                    root_folder = spec["_root_folder"]
                    cp_done = checkpoint["completed"].setdefault(ds_name, {})
                    cp_q = checkpoint["queued"].setdefault(ds_name, {})
                    pending_yms = [
                        m for m in spec["months"] if m in wave_set and m in cp_q and m not in cp_done
                    ]
                    if not pending_yms:
                        continue
                    hist_map, herr = poll_export_run_history(ctx, scope_ctx["scope"], exp_name)
                    if herr or hist_map is None:
                        pending_total += len(pending_yms)
                        status_counts["PollErr"] = status_counts.get("PollErr", 0) + len(pending_yms)
                        continue
                    changed = False
                    for ym in list(pending_yms):
                        run = hist_map.get(ym)
                        if not run:
                            pending_total += 1
                            status_counts["WaitingHistory"] = status_counts.get("WaitingHistory", 0) + 1
                            continue
                        st = run["status"]
                        if st == "Completed":
                            inspected = inspect_azure_export_manifest(
                                ctx, dest_ctx, root_folder, run_prefix, exp_name, ym, run
                            )
                            if not inspected.get("ok"):
                                # Unreadable native manifest or missing dataRowCount: failed/retryable, never EmptyData
                                cp_q.pop(ym, None)
                                changed = True
                                ctx.log(
                                    f"    FAILED {ds_name} [{ym}]: {inspected.get('error', 'manifest unreadable')} "
                                    "(not checkpointed; retryable via --resume)"
                                )
                            else:
                                eff_status = "EmptyData" if inspected["total_rows"] == 0 else "Completed"
                                cp_done[ym] = {
                                    "status": eff_status,
                                    "files": inspected["files"],
                                    "total_bytes": inspected["total_bytes"],
                                    "total_rows": inspected["total_rows"],
                                }
                                cp_q.pop(ym, None)
                                changed = True
                                ctx.log(
                                    f"    done {ds_name} [{ym}]: {eff_status} — {len(inspected['files'])} file(s), "
                                    f"{inspected['total_rows']} rows, {inspected['total_bytes']} bytes"
                                )
                        elif st in ("NewDataNotAvailable", "DataNotAvailable"):
                            cp_done[ym] = {"status": st, "files": [], "total_bytes": 0, "total_rows": 0}
                            cp_q.pop(ym, None)
                            changed = True
                            ctx.log(f"    empty {ds_name} [{ym}]: {st} (zero rows)")
                        elif st in ("Failed", "Timeout"):
                            # Never checkpoint Failed/Timeout months in completed so --resume retries them
                            cp_q.pop(ym, None)
                            changed = True
                            ctx.log(
                                f"    FAILED {ds_name} [{ym}]: {st} — {str(run.get('error', ''))[:200]} "
                                "(not checkpointed; retryable via --resume)"
                            )
                        else:
                            # Non-terminal states include Queued, InProgress, DataCopying, DataReady
                            pending_total += 1
                            status_counts[st] = status_counts.get(st, 0) + 1
                    if changed:
                        save_checkpoint()

                if pending_total == 0:
                    wave_terminal = True
                    break
                if ctx.rt.now() >= poll_deadline:
                    ctx.log(
                        f"  WARNING: Reached --max-poll-seconds ({opts['max_poll_seconds']}s) on Wave {wave_idx}/{len(waves)} "
                        f"with {pending_total} run(s) still pending ({status_counts}). "
                        f"Keeping export definitions alive; re-run with --resume {dest_ctx['uri']}/{run_id}."
                    )
                    break
                elapsed = int(ctx.rt.now() - poll_start)
                summary = ", ".join(f"{k}={v}" for k, v in sorted(status_counts.items()))
                ctx.heartbeat(f"Wave {wave_idx}/{len(waves)}: waiting on {pending_total} export run(s) ({summary}; elapsed {elapsed}s)...")
                ctx.rt.sleep(20)

            if not wave_terminal:
                all_terminal = False
                break

        # Build dataset summaries from checkpoint
        for spec in active_specs:
            ds_name = spec["name"]
            cp_done = checkpoint["completed"].get(ds_name, {})
            ds_files: List[Dict[str, Any]] = []
            ds_bytes = 0
            ds_rows = 0
            ds_covered: List[str] = []
            ds_empty: List[str] = []
            ds_nodata: List[str] = []
            ds_failed: List[str] = []
            for ym in spec["months"]:
                rec = cp_done.get(ym)
                if not rec:
                    ds_failed.append(ym)
                elif rec.get("status") == "Completed":
                    ds_covered.append(ym)
                    ds_files.extend(rec.get("files", []))
                    ds_bytes += int(rec.get("total_bytes") or 0)
                    ds_rows += int(rec.get("total_rows") or 0)
                elif rec.get("status") == "EmptyData":
                    ds_empty.append(ym)
                    ds_files.extend(rec.get("files", []))
                    ds_bytes += int(rec.get("total_bytes") or 0)
                elif rec.get("status") in ("NewDataNotAvailable", "DataNotAvailable", "NoData"):
                    ds_nodata.append(ym)
                else:
                    ds_failed.append(ym)

            if ds_name == "usage_actual":
                covered_actual_months = ds_covered
                missing_actual_months = sorted(set(spec["months"]) - set(ds_covered))
            if ds_empty:
                if ds_name in ("usage_actual", "usage_amortized"):
                    add_limitation(
                        limitations,
                        "AZURE_PRE_INCEPTION_EMPTY_MONTHS",
                        ds_name,
                        (
                            f"Azure returned Completed with 0 rows for {len(ds_empty)} month(s) "
                            f"({ds_empty[0]}..{ds_empty[-1]}), indicating pre-inception or no-activity periods."
                        ),
                    )
                coverage_gaps.append(
                    {
                        "dataset": ds_name,
                        "missing_months": ds_empty,
                        "reason_code": "AZURE_PRE_INCEPTION_EMPTY_MONTHS",
                        "backfillable": False,
                        "remediation": (
                            "No backfill required; verify whether an older Azure Billing Account or subscription held earlier spend."
                        ),
                    }
                )
            if ds_nodata:
                coverage_gaps.append(
                    {
                        "dataset": ds_name,
                        "missing_months": ds_nodata,
                        "reason_code": "DATA_NOT_AVAILABLE",
                        "backfillable": False,
                        "remediation": "Azure returned DataNotAvailable/NewDataNotAvailable (no usage/transactions in these months).",
                    }
                )
            if ds_failed:
                coverage_gaps.append(
                    {
                        "dataset": ds_name,
                        "missing_months": ds_failed,
                        "reason_code": "EXPORT_RUN_FAILED",
                        "backfillable": True,
                        "remediation": f"Re-run with --resume {dest_ctx['uri']}/{run_id} to retry/collect pending or failed months.",
                    }
                )

            if not ds_failed and not ds_empty and not ds_nodata:
                ds_status = "complete"
            elif ds_covered:
                ds_status = "partial"
            elif ds_empty and not ds_failed:
                ds_status = "empty"
            elif ds_nodata and not ds_failed:
                ds_status = "no_data"
            else:
                ds_status = "failed"

            datasets.append(
                {
                    "name": ds_name,
                    "kind": spec["kind"],
                    "billing_basis": spec["billing_basis"],
                    "invoice_reconcilable": spec["invoice_reconcilable"],
                    "schema_profile": spec["schema_profile"],
                    "format": spec["format"],
                    "compression": spec["compression"],
                    "status": ds_status,
                    "window_covered": {
                        "start_month": ds_covered[0] if ds_covered else None,
                        "end_month": ds_covered[-1] if ds_covered else None,
                    },
                    "row_count": ds_rows,
                    "total_bytes": ds_bytes,
                    "file_count": len(ds_files),
                    "files": ds_files,
                }
            )

        if not opts["keep_exports"] and all_terminal and exports_to_cleanup:
            ctx.log("\n  Cleaning up temporary Cost Management export definitions (staged blobs preserved)...")
            for exp_name in dict.fromkeys(exports_to_cleanup):
                derr = delete_export_definition(ctx, scope_ctx["scope"], exp_name)
                if derr:
                    ctx.log(f"    WARNING: Could not delete export '{exp_name}': {derr[:180]}")
                else:
                    ctx.log(f"    deleted temporary export definition: {exp_name}")
    else:
        ctx.log("\n[3/5] Running direct fallback via generateCostDetailsReport (CSV.gz)...")
        for metric, ds_name, basis, recon, profile in (
            ("ActualCost", "usage_actual", "actual", True, "azure.direct.actual_cost.v2"),
            ("AmortizedCost", "usage_amortized", "amortized", False, "azure.direct.amortized_cost.v2"),
        ):
            ctx.log(f"\n  Dataset: {ds_name} ({metric}, {len(window['month_list'])} month(s))")
            ds_files = []
            ds_bytes = 0
            ds_rows = 0
            ds_covered = []
            ds_failed = []
            ds_nodata = []
            exceeded_cap = False
            for ym in window["month_list"]:
                res, err = run_direct_cost_details_month(
                    ctx, scope_ctx["scope"], metric, ym, window["today_utc"], local_out_dir
                )
                if err or not res:
                    ds_failed.append(ym)
                    ctx.log(f"    FAILED {ym}: {err}")
                    continue
                if res["files"]:
                    ds_covered.append(ym)
                    ds_files.extend(res["files"])
                    ds_bytes += int(res["bytes"])
                    ds_rows += int(res["rows"])
                    ctx.log(f"    done {ym}: {res['rows']} rows, {res['bytes']} bytes (.csv.gz)")
                else:
                    ds_nodata.append(ym)
                    ctx.log(f"    empty {ym}: {res['status']} (zero rows)")
                if ds_bytes > DIRECT_MAX_BYTES and not opts["force_direct"]:
                    exceeded_cap = True
                    ctx.log(
                        "  WARNING: Exceeded 100 MB direct-mode threshold mid-run; stopping direct download. "
                        "Use --dest for storage mode."
                    )
                    break

            if ds_name == "usage_actual":
                covered_actual_months = ds_covered
                missing_actual_months = sorted(set(window["month_list"]) - set(ds_covered))

            if exceeded_cap:
                unprocessed = sorted(set(window["month_list"]) - set(ds_covered) - set(ds_nodata) - set(ds_failed))
                if unprocessed:
                    coverage_gaps.append(
                        {
                            "dataset": ds_name,
                            "missing_months": unprocessed,
                            "reason_code": "AZURE_READ_ONLY_13M_AND_2GB_LIMIT",
                            "backfillable": True,
                            "remediation": "Re-run in storage mode (--dest <blob-container-uri>) to export without Cloud Shell local size limits.",
                        }
                    )
            if ds_failed:
                coverage_gaps.append(
                    {
                        "dataset": ds_name,
                        "missing_months": ds_failed,
                        "reason_code": "DIRECT_REPORT_FAILED",
                        "backfillable": True,
                        "remediation": "Retry or switch to storage mode (--dest) for server-side Parquet exports.",
                    }
                )

            if not ds_failed and not exceeded_cap and len(ds_covered) == len(window["month_list"]):
                ds_status = "complete"
            elif ds_covered:
                ds_status = "partial"
            elif ds_nodata and not ds_failed:
                ds_status = "no_data"
            else:
                ds_status = "failed"

            datasets.append(
                {
                    "name": ds_name,
                    "kind": "usage",
                    "billing_basis": basis,
                    "invoice_reconcilable": recon,
                    "schema_profile": profile,
                    "format": "csv",
                    "compression": "gzip",
                    "status": ds_status,
                    "window_covered": {
                        "start_month": ds_covered[0] if ds_covered else None,
                        "end_month": ds_covered[-1] if ds_covered else None,
                    },
                    "row_count": ds_rows,
                    "total_bytes": ds_bytes,
                    "file_count": len(ds_files),
                    "files": ds_files,
                }
            )
        save_checkpoint()

    # 4. Collect Commitment Inventory & Recent Utilization API supplements
    ctx.log("\n[4/5] Collecting tenant-root commitment inventory & recent utilization supplements...")
    commit_datasets = collect_commitments(
        ctx, scope_ctx["scope"], window, dest_ctx, run_prefix, local_out_dir, limitations
    )
    datasets.extend(commit_datasets)
    for cd in commit_datasets:
        ctx.log(f"  done {cd['name']}: status={cd['status']}, rows={cd['row_count']}, bytes={cd['total_bytes']}")

    # 5. Write unified manifest.json (schema_version 2.0), handoff.txt, backfill_checklist.txt, export.log
    ctx.log("\n[5/5] Writing manifest.json (v2), handoff.txt, and diagnostics...")
    completed_at = ctx.utc_iso()
    any_partial = (
        bool(coverage_gaps)
        or bool(scope_ctx["is_channel_partner"])
        or any(d["status"] in ("partial", "failed", "empty") for d in datasets)
    )
    overall_status = "partial" if any_partial else "complete"
    if not covered_actual_months:
        overall_status = "partial" if any(d["file_count"] > 0 for d in datasets) else "blocked"

    artifacts = ["manifest.json", "checkpoint.json", "handoff.txt", "export.log"]
    if coverage_gaps or limitations:
        artifacts.append("backfill_checklist.txt")

    dest_run_uri = f"{dest_ctx['uri']}/{run_id}" if dest_ctx else os.path.abspath(local_out_dir)

    manifest = {
        "schema_version": "2.0",
        "status": overall_status,
        "customer_id": opts["customer_id"],
        "hyperscaler": "azure",
        "tool": {
            "name": TOOL_NAME,
            "version": TOOL_VERSION,
            "run_id": run_id,
            "mode": effective_mode,
            "dry_run": False,
            "started_at": started_at,
            "completed_at": completed_at,
        },
        "scope": _build_scope_section(scope_ctx, commercial_pricing_valid),
        "requested_window": {
            "start_month": window["start_month"],
            "end_month": window["end_month"],
            "months": window["months"],
            "include_current_month": window["include_current_month"],
        },
        "actual_coverage": {
            "usage_start_month": covered_actual_months[0] if covered_actual_months else None,
            "usage_end_month": covered_actual_months[-1] if covered_actual_months else None,
            "covered_months": covered_actual_months,
            "missing_months": missing_actual_months,
        },
        "datasets": datasets,
        "control_totals": None,
        "limitations": limitations,
        "coverage_gaps": coverage_gaps,
        "reconciliation_hints": RECONCILIATION_HINTS,
        "handoff": {
            "destination_uri": dest_run_uri,
            "artifacts": artifacts,
            "cleanup_not_performed": True,
        },
    }

    handoff_lines = [
        f"ICO Azure v2 Extraction Handoff — {run_id}",
        f"Status      : {overall_status}",
        f"Destination : {dest_run_uri}",
        f"Mode        : {effective_mode}",
        "",
    ]
    if dest_ctx:
        handoff_lines += [
            "1. Server-side transfer from BYO Azure Storage (bypassing Cloud Shell disk):",
            "   export AZCOPY_LOG_LOCATION=/tmp AZCOPY_JOB_PLAN_LOCATION=/tmp",
            "   # Generate time-bounded read-only container SAS (example: 7 days):",
            "   EXPIRY=$(date -u -d '+7 days' '+%Y-%m-%dT%H:%MZ' 2>/dev/null || date -u -v+7d '+%Y-%m-%dT%H:%MZ')",
            f'   SAS=$(az storage container generate-sas --account-name {dest_ctx["account"]} --name {dest_ctx["container"]} --permissions rl --expiry "$EXPIRY" --auth-mode login --as-user -o tsv)',
            f'   azcopy copy "https://{dest_ctx["account"]}.blob.core.windows.net/{dest_ctx["container"]}/{run_prefix}?${{SAS}}" "<TARGET_SAS_URI>" --recursive',
            "",
            "2. Optional manual cleanup AFTER ingestion is confirmed (never auto-deleted):",
            f'   az storage blob delete-batch --account-name {dest_ctx["account"]} --source {dest_ctx["container"]} --pattern "{run_prefix}/*" --auth-mode login',
        ]
    else:
        handoff_lines += [
            f"Direct-mode files saved locally at: {os.path.abspath(local_out_dir)}",
            "Share manifest.json and datasets/ using your organization's approved secure transfer channel.",
        ]

    checklist_lines = [f"ICO Azure v2 Limitations & Backfill Checklist — {run_id}", ""]
    if limitations:
        checklist_lines.append("Documented Limitations:")
        for lim in limitations:
            checklist_lines.append(
                f"  - [{lim['severity'].upper()}] {lim['code']} ({lim['dataset']}): {lim['message']} "
                f"[LIMITATIONS.md#{lim['doc_anchor']}]"
            )
    if coverage_gaps:
        checklist_lines.append("")
        checklist_lines.append("Coverage Gaps:")
        for g in coverage_gaps:
            checklist_lines.append(
                f"  - {g['dataset']} [{g['reason_code']}] months={','.join(g['missing_months'])} | "
                f"backfillable={g['backfillable']} | {g['remediation']}"
            )

    manifest_bytes = json.dumps(manifest, indent=2).encode("utf-8")
    handoff_bytes = ("\n".join(handoff_lines) + "\n").encode("utf-8")
    checklist_bytes = ("\n".join(checklist_lines) + "\n").encode("utf-8")
    log_bytes = ("\n".join(ctx.log_lines) + "\n").encode("utf-8")

    if effective_mode == "storage" and dest_ctx is not None:
        blob_upload_bytes(ctx, dest_ctx, f"{run_prefix}/manifest.json", manifest_bytes, "application/json")
        blob_upload_bytes(ctx, dest_ctx, f"{run_prefix}/handoff.txt", handoff_bytes, "text/plain")
        if "backfill_checklist.txt" in artifacts:
            blob_upload_bytes(ctx, dest_ctx, f"{run_prefix}/backfill_checklist.txt", checklist_bytes, "text/plain")
        blob_upload_bytes(ctx, dest_ctx, f"{run_prefix}/export.log", log_bytes, "text/plain")
    else:
        with open(os.path.join(local_out_dir, "manifest.json"), "wb") as f:
            f.write(manifest_bytes)
        with open(os.path.join(local_out_dir, "handoff.txt"), "wb") as f:
            f.write(handoff_bytes)
        if "backfill_checklist.txt" in artifacts:
            with open(os.path.join(local_out_dir, "backfill_checklist.txt"), "wb") as f:
                f.write(checklist_bytes)
        with open(os.path.join(local_out_dir, "export.log"), "wb") as f:
            f.write(log_bytes)

    ctx.log("\n======================================================================")
    ctx.log(f"  Run complete! status={overall_status}")
    ctx.log(f"  Destination : {dest_run_uri}")
    ctx.log(f"  Covered mo  : {len(covered_actual_months)}/{window['months']} usage_actual month(s)")
    if limitations:
        ctx.log(f"  Limitations : {', '.join(lim['code'] for lim in limitations)}")
    ctx.log("======================================================================")

    if opts["strict"] and overall_status != "complete":
        ctx.log("Exiting with code 2 because --strict is set and status != complete.", err=True)
        return 2
    return 0


def main(argv: Sequence[str], runtime: Any = None) -> int:
    rt = runtime if runtime is not None else RealRuntime()
    try:
        return _run_collector(argv, rt)
    except _CliExit as exc:
        return exc.code


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
# --- END EMBEDDED PYTHON ---
PYEOF
