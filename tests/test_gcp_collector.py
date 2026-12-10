# SPDX-License-Identifier: Apache-2.0
#
# Copyright 2026 Intellibold. All rights reserved.
#
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

"""Tier 1 seam tests for scripts/gcp_collect.sh via main(argv, runtime)."""

import contextlib
import io
import json
import tempfile
import unittest
import urllib.parse
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from tests.harness import (
    SCHEMA_PROFILES_BY_HYPERSCALER,
    CmdResult,
    FakeRuntime,
    HttpResponse,
    assert_valid_manifest_v2,
    load_embedded_python,
)

REPO_ROOT = Path(__file__).resolve().parent.parent
GCP_SCRIPT = REPO_ROOT / "scripts" / "gcp_collect.sh"

# Synthetic allowlisted identifiers (privacy-clean)
SYNTH_BA = "012345-6789AB-CDEF01"
SYNTH_BA_US = "012345_6789AB_CDEF01"
SYNTH_PROJECT = "example-billing-project"
SYNTH_BUCKET = "example-staging-bucket"
SYNTH_ACCOUNT = "admin@example.com"


def _invoke(mod: Any, argv: List[str], runtime: FakeRuntime) -> Tuple[int, str, str]:
    out_buf = io.StringIO()
    err_buf = io.StringIO()
    with contextlib.redirect_stdout(out_buf), contextlib.redirect_stderr(err_buf):
        rc = mod.main(argv, runtime)
    return rc, out_buf.getvalue(), err_buf.getvalue()


def _default_detailed_schema() -> List[Dict[str, Any]]:
    return [
        {"name": "billing_account_id", "type": "STRING"},
        {"name": "service", "type": "RECORD"},
        {"name": "sku", "type": "RECORD"},
        {"name": "usage_start_time", "type": "TIMESTAMP"},
        {"name": "usage_end_time", "type": "TIMESTAMP"},
        {"name": "export_time", "type": "TIMESTAMP"},
        {"name": "project", "type": "RECORD"},
        {"name": "labels", "type": "RECORD"},
        {"name": "system_labels", "type": "RECORD"},
        {"name": "location", "type": "RECORD"},
        {"name": "tags", "type": "RECORD"},
        {"name": "resource", "type": "RECORD"},
        {"name": "price", "type": "RECORD"},
        {"name": "currency", "type": "STRING"},
        {"name": "currency_conversion_rate", "type": "FLOAT"},
        {"name": "cost_type", "type": "STRING"},
        {"name": "usage", "type": "RECORD"},
        {"name": "cost", "type": "FLOAT"},
        {"name": "credits", "type": "RECORD"},
        {"name": "invoice", "type": "RECORD"},
        {"name": "cost_at_list", "type": "FLOAT"},
        {"name": "cost_at_effective_price_default", "type": "FLOAT"},
        {
            "name": "consumption_model",
            "type": "RECORD",
            "fields": [
                {"name": "id", "type": "STRING"},
                {"name": "description", "type": "STRING"},
                {"name": "applied_subscription_instance_id", "type": "STRING"},
            ],
        },
    ]


class FakeGcpWorld:
    """In-memory GCP BigQuery REST + gcloud/bq/GCS fixture driving FakeRuntime."""

    def __init__(
        self,
        *,
        now_epoch: float = 1767225600.0,  # 2026-01-01T00:00:00Z
        tty: bool = False,
        prompt_responses: Optional[List[str]] = None,
        disk_free_bytes: int = 10 * 1024 * 1024 * 1024,
        env: Optional[Dict[str, str]] = None,
    ) -> None:
        self.project = SYNTH_PROJECT
        self.active_account = SYNTH_ACCOUNT
        self.access_token = "synthetic-oauth-access-token"
        self.billing_accounts: List[Dict[str, Any]] = [
            {
                "name": f"billingAccounts/{SYNTH_BA}",
                "open": True,
                "displayName": "Example Direct Billing",
                "currencyCode": "USD",
            }
        ]
        # Ordered dataset pages for BigQuery REST datasets.list pagination
        self.dataset_pages: List[List[Dict[str, Any]]] = [
            [
                {
                    "datasetReference": {"datasetId": "billing_export", "projectId": SYNTH_PROJECT},
                    "location": "US",
                }
            ]
        ]
        # dataset_id -> list of pages of table items
        self.table_pages: Dict[str, List[List[Dict[str, Any]]]] = {
            "billing_export": [
                [
                    {
                        "tableReference": {
                            "projectId": SYNTH_PROJECT,
                            "datasetId": "billing_export",
                            "tableId": f"gcp_billing_export_resource_v1_{SYNTH_BA_US}",
                        }
                    },
                    {
                        "tableReference": {
                            "projectId": SYNTH_PROJECT,
                            "datasetId": "billing_export",
                            "tableId": "cloud_pricing_export",
                        }
                    },
                ]
            ]
        }
        self.dataset_meta: Dict[str, Dict[str, Any]] = {
            "billing_export": {"id": f"{SYNTH_PROJECT}:billing_export", "location": "US", "type": "DEFAULT"}
        }
        self.table_meta: Dict[str, Dict[str, Any]] = {
            f"billing_export.gcp_billing_export_resource_v1_{SYNTH_BA_US}": {
                "numRows": "240",
                "numBytes": "65536",
                "schema": {"fields": _default_detailed_schema()},
            },
            "billing_export.cloud_pricing_export": {
                "numRows": "50",
                "numBytes": "4096",
                "schema": {
                    "fields": [
                        {"name": "pricing_as_of_time", "type": "TIMESTAMP"},
                        {"name": "consumption_model_prices", "type": "RECORD"},
                    ]
                },
            },
        }
        self.bucket_meta: Dict[str, Dict[str, Any]] = {
            SYNTH_BUCKET: {
                "name": SYNTH_BUCKET,
                "location": "US",
                "location_type": "multi-region",
                "uniform_bucket_level_access": True,
                "public_access_prevention": "enforced",
                "retention_policy": {},
                "soft_delete_policy": {"retentionDurationSeconds": "0"},
            }
        }
        self.partition_rows: List[Dict[str, Any]] = [
            {
                "earliest_partition": "20251101",
                "latest_partition": "20251231",
                "partition_count": "61",
                "total_rows": "240",
                "total_logical_bytes": "65536",
            }
        ]
        self.probe_rows: List[Dict[str, Any]] = [
            {
                "invoice_month": "202511",
                "currency": "USD",
                "row_count": "120",
                "regular_rows": "115",
                "tax_rows": "3",
                "adjustment_rows": "1",
                "rounding_error_rows": "1",
                "null_cost_at_list_rows": "0",
                "cud_credit_rows": "5",
                "non_default_cm_rows": "2",
                "commitment_fee_rows": "1",
                "min_usage_date": "2025-11-01",
                "max_usage_date": "2025-11-30",
                "min_part_date": "2025-10-31",
                "max_part_date": "2025-12-02",
                "has_null_partition": "false",
                "gross_cost_exact": "1000.500000000",
                "total_credits_exact": "-120.250000000",
                "net_cost_exact": "880.250000000",
                "cost_at_list_exact": "1250.000000000",
            },
            {
                "invoice_month": "202512",
                "currency": "USD",
                "row_count": "120",
                "regular_rows": "116",
                "tax_rows": "2",
                "adjustment_rows": "1",
                "rounding_error_rows": "1",
                "null_cost_at_list_rows": "0",
                "cud_credit_rows": "0",
                "non_default_cm_rows": "0",
                "commitment_fee_rows": "0",
                "min_usage_date": "2025-12-01",
                "max_usage_date": "2025-12-31",
                "min_part_date": "2025-12-01",
                "max_part_date": "2026-01-02",
                "has_null_partition": "true",
                "gross_cost_exact": "1100.000000000",
                "total_credits_exact": "-50.000000000",
                "net_cost_exact": "1050.000000000",
                "cost_at_list_exact": "1300.000000000",
            },
        ]
        self.pricing_probe_rows: List[Dict[str, Any]] = [
            {"ym": "2025-12", "max_ts": "2025-12-31 00:00:00 UTC", "total_rows": "50"}
        ]
        self.compute_commitments: List[Dict[str, Any]] = []
        self.dry_run_bytes: int = 1048576
        self.gcs_objects: Dict[str, bytes] = {}
        # Optional pre-seeded GCS object listings by prefix (for multi-shard tests)
        self.gcs_list_override: Dict[str, List[Dict[str, Any]]] = {}
        self.gcs_list_error_prefixes: set = set()
        self.executed_sqls: List[str] = []
        self.export_sqls: List[str] = []

        self.runtime = FakeRuntime(
            cmd_handler=self._handle_cmd,
            http_handler=self._handle_http,
            now_epoch=now_epoch,
            tty=tty,
            prompt_responses=prompt_responses,
            disk_free_bytes=disk_free_bytes,
            env=env,
        )

    def _handle_http(
        self,
        method: str,
        url: str,
        *,
        headers: Optional[Dict[str, str]] = None,
        body: Optional[bytes] = None,
        timeout: Optional[float] = None,
    ) -> HttpResponse:
        parsed = urllib.parse.urlparse(url)
        qs = urllib.parse.parse_qs(parsed.query)
        path = parsed.path

        if "metadata.google.internal" in parsed.netloc:
            return HttpResponse(200, b"projects/123456/zones/us-central1-a")

        auth_hdr = (headers or {}).get("Authorization", "")
        if auth_hdr != f"Bearer {self.access_token}":
            return HttpResponse(401, b'{"error": {"message": "Unauthorized"}}')

        # GET /bigquery/v2/projects/{project}/datasets
        ds_list_path = f"/bigquery/v2/projects/{self.project}/datasets"
        if path == ds_list_path:
            page_idx = int(qs.get("pageToken", ["0"])[0])
            items = self.dataset_pages[page_idx] if page_idx < len(self.dataset_pages) else []
            payload: Dict[str, Any] = {"datasets": items}
            if page_idx + 1 < len(self.dataset_pages):
                payload["nextPageToken"] = str(page_idx + 1)
            return HttpResponse(200, json.dumps(payload).encode("utf-8"))

        # GET /bigquery/v2/projects/{project}/datasets/{dataset}/tables
        parts = path.strip("/").split("/")
        # ['bigquery', 'v2', 'projects', proj, 'datasets', ds, ...]
        if len(parts) == 7 and parts[4] == "datasets" and parts[6] == "tables":
            ds_id = urllib.parse.unquote(parts[5])
            pages = self.table_pages.get(ds_id, [[]])
            page_idx = int(qs.get("pageToken", ["0"])[0])
            items = pages[page_idx] if page_idx < len(pages) else []
            payload = {"tables": items}
            if page_idx + 1 < len(pages):
                payload["nextPageToken"] = str(page_idx + 1)
            return HttpResponse(200, json.dumps(payload).encode("utf-8"))

        # GET /bigquery/v2/projects/{project}/datasets/{dataset}
        if len(parts) == 6 and parts[4] == "datasets":
            ds_id = urllib.parse.unquote(parts[5])
            meta = self.dataset_meta.get(ds_id, {"id": f"{self.project}:{ds_id}", "location": "US", "type": "DEFAULT"})
            return HttpResponse(200, json.dumps(meta).encode("utf-8"))

        # GET /bigquery/v2/projects/{project}/datasets/{dataset}/tables/{table}
        if len(parts) == 8 and parts[4] == "datasets" and parts[6] == "tables":
            ds_id = urllib.parse.unquote(parts[5])
            tbl_id = urllib.parse.unquote(parts[7])
            key = f"{ds_id}.{tbl_id}"
            meta = self.table_meta.get(key)
            if meta is None:
                return HttpResponse(404, b'{"error": {"message": "Not found"}}')
            return HttpResponse(200, json.dumps(meta).encode("utf-8"))

        return HttpResponse(404, f"Unhandled URL: {url}".encode("utf-8"))

    def _handle_cmd(
        self,
        cmd: Tuple[str, ...],
        *,
        input: Optional[str] = None,  # noqa: A002
        env: Optional[Dict[str, str]] = None,
        cwd: Optional[str] = None,
        timeout: Optional[float] = None,
    ) -> CmdResult:
        if cmd[:4] == ("gcloud", "auth", "list", "--filter=status:ACTIVE"):
            return CmdResult(0, stdout=f"{self.active_account}\n")
        if cmd[:3] == ("gcloud", "auth", "print-access-token"):
            return CmdResult(0, stdout=f"{self.access_token}\n")
        if cmd[:3] == ("gcloud", "config", "get-value") and len(cmd) >= 4 and cmd[3] == "project":
            return CmdResult(0, stdout=f"{self.project}\n")
        if cmd[:4] == ("gcloud", "billing", "accounts", "list"):
            return CmdResult(0, stdout=json.dumps(self.billing_accounts))
        if cmd[:4] == ("gcloud", "billing", "accounts", "describe"):
            ba_id = cmd[4]
            for ba in self.billing_accounts:
                if ba.get("name", "").endswith(f"/{ba_id}"):
                    return CmdResult(0, stdout=json.dumps(ba))
            return CmdResult(1, stderr="Not found")
        if cmd[:4] == ("gcloud", "storage", "buckets", "describe"):
            bname = cmd[4].replace("gs://", "").strip("/")
            meta = self.bucket_meta.get(bname)
            if meta is None:
                return CmdResult(1, stderr=f"Bucket gs://{bname} not found")
            return CmdResult(0, stdout=json.dumps(meta))
        if cmd[:3] == ("gcloud", "storage", "cp"):
            src = cmd[-2]
            dst = cmd[-1]
            if src == "-":
                self.gcs_objects[dst] = (input or "").encode("utf-8")
            else:
                self.gcs_objects[dst] = Path(src).read_bytes()
            return CmdResult(0, stdout="")
        if cmd[:3] == ("gcloud", "storage", "cat"):
            uri = cmd[3]
            if uri not in self.gcs_objects:
                return CmdResult(1, stderr=f"Object not found: {uri}")
            return CmdResult(0, stdout=self.gcs_objects[uri].decode("utf-8"))
        if cmd[:4] == ("gcloud", "storage", "objects", "list"):
            pattern = cmd[4]
            prefix = pattern[:-3] if pattern.endswith("/**") else pattern.rstrip("/")
            for err_pref in self.gcs_list_error_prefixes:
                if prefix.endswith(err_pref) or prefix == err_pref:
                    return CmdResult(1, stderr="ERROR: (gcloud.storage.objects.list) 503 Service Unavailable")
            for k, v in self.gcs_list_override.items():
                if prefix.endswith(k) or prefix == k:
                    return CmdResult(0, stdout=json.dumps(v))
            # Return synthetic shard for any exported prefix
            rest = prefix[5:]  # strip gs://
            bucket, obj_prefix = rest.split("/", 1)
            default_obj = [
                {
                    "bucket": bucket,
                    "name": f"{obj_prefix}/part-000000000000.parquet",
                    "storage_url": f"gs://{bucket}/{obj_prefix}/part-000000000000.parquet#1700000000000001",
                    "size": "4096",
                    "crc32c_hash": "AAAAAA==",
                }
            ]
            return CmdResult(0, stdout=json.dumps(default_obj))
        if cmd[:3] == ("gcloud", "projects", "get-iam-policy"):
            return CmdResult(0, stdout="ROLE\nroles/bigquery.jobUser\nroles/storage.objectAdmin\n")
        if cmd[:4] == ("gcloud", "compute", "commitments", "list"):
            return CmdResult(0, stdout=json.dumps(self.compute_commitments))
        if cmd[:2] == ("bq", "query"):
            sql = cmd[-1]
            self.executed_sqls.append(sql)
            if "--dry_run" in cmd:
                return CmdResult(
                    0,
                    stdout=json.dumps({"statistics": {"query": {"totalBytesProcessed": str(self.dry_run_bytes)}}}),
                )
            if "INFORMATION_SCHEMA.PARTITIONS" in sql:
                return CmdResult(0, stdout=json.dumps(self.partition_rows))
            if "AS gross_cost_exact" in sql:
                return CmdResult(0, stdout=json.dumps(self.probe_rows))
            if "FORMAT_TIMESTAMP('%Y-%m'" in sql:
                return CmdResult(0, stdout=json.dumps(self.pricing_probe_rows))
            if sql.lstrip().upper().startswith("EXPORT DATA"):
                self.export_sqls.append(sql)
                return CmdResult(0, stdout="Waiting on bqjob_example ... (0s) Current status: DONE\n")
            if "--format=csv" in cmd:
                # Emit header + exact row count matching probe_rows for that invoice.month
                rows_to_emit = 1
                for pr in self.probe_rows:
                    if f"'{pr['invoice_month']}'" in sql:
                        rows_to_emit = int(pr["row_count"])
                        break
                lines = ["invoice_month,currency,cost_exact"] + [
                    f"202511,USD,1.000000000" for _ in range(rows_to_emit)
                ]
                return CmdResult(0, stdout="\n".join(lines) + "\n")
            return CmdResult(0, stdout="[]")

        return CmdResult(1, stderr=f"Unhandled command: {cmd!r}")


class GcpCliContractTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.mod = load_embedded_python(GCP_SCRIPT)

    def test_version_returns_zero_and_prints_2_0_0(self) -> None:
        rc, out, err = _invoke(self.mod, ["--version"], FakeRuntime())
        self.assertEqual(rc, 0, err)
        self.assertEqual(out.strip(), "gcp_collect.sh 2.0.0")

    def test_dataset_rejects_billing_table_names_with_exit_2(self) -> None:
        for bad_ds in (
            "gcp_billing_export_v1_012345_6789AB_CDEF01",
            "gcp_billing_export_resource_v1_012345_6789AB_CDEF01",
            "example-billing-project.billing_export.gcp_billing_export_v1_012345_6789AB_CDEF01",
        ):
            rc, _out, err = _invoke(
                self.mod,
                ["--dataset", bad_ds, "--non-interactive", "--skip-disclaimer"],
                FakeRuntime(),
            )
            self.assertEqual(rc, 2, f"Expected exit 2 for --dataset {bad_ds}")
            self.assertIn("dataset", err.lower())

    def test_legacy_positional_args_exit_2_with_translated_flags(self) -> None:
        rc, _out, err = _invoke(
            self.mod,
            [SYNTH_BA, SYNTH_PROJECT, "billing_export", "90", "acme"],
            FakeRuntime(),
        )
        self.assertEqual(rc, 2)
        self.assertIn("gcp_collect.sh", err)
        self.assertIn(f"--billing-account {SYNTH_BA}", err)
        self.assertIn(f"--project {SYNTH_PROJECT}", err)
        self.assertIn("--dataset billing_export", err)

    def test_non_interactive_requires_explicit_skip_disclaimer(self) -> None:
        rc, _out, err = _invoke(
            self.mod,
            ["--non-interactive", "--project", SYNTH_PROJECT],
            FakeRuntime(),
        )
        self.assertEqual(rc, 2)
        self.assertIn("--skip-disclaimer", err)

    def test_non_interactive_dry_run_also_requires_explicit_skip_disclaimer(self) -> None:
        rc, _out, err = _invoke(
            self.mod,
            ["--non-interactive", "--dry-run", "--project", SYNTH_PROJECT],
            FakeRuntime(),
        )
        self.assertEqual(rc, 2)
        self.assertIn("--skip-disclaimer", err)

    def test_invalid_billing_account_and_flags_exit_2(self) -> None:
        for bad_argv in (
            ["--billing-account", "not-a-billing-id", "--non-interactive", "--skip-disclaimer"],
            ["--mode", "invalid", "--non-interactive", "--skip-disclaimer"],
            ["--pricing-months", "weekly", "--non-interactive", "--skip-disclaimer"],
            ["--months", "0", "--non-interactive", "--skip-disclaimer"],
            ["--unknown-flag"],
        ):
            rc, _out, _err = _invoke(self.mod, bad_argv, FakeRuntime())
            self.assertEqual(rc, 2, f"Expected exit 2 for {bad_argv}")


class GcpDiscoveryAndChannelPartnerTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.mod = load_embedded_python(GCP_SCRIPT)

    def test_paginated_bq_rest_discovers_120_plus_datasets_including_linked_without_bq_ls(self) -> None:
        world = FakeGcpWorld()
        # Build 3 dataset pages (50 + 50 + 25 = 125 datasets); billing + LINKED datasets on page 3
        page1 = [
            {"datasetReference": {"datasetId": f"analytics_{i:03d}", "projectId": SYNTH_PROJECT}, "location": "US"}
            for i in range(50)
        ]
        page2 = [
            {"datasetReference": {"datasetId": f"analytics_{i:03d}", "projectId": SYNTH_PROJECT}, "location": "US"}
            for i in range(50, 100)
        ]
        page3 = [
            {"datasetReference": {"datasetId": f"analytics_{i:03d}", "projectId": SYNTH_PROJECT}, "location": "US"}
            for i in range(100, 122)
        ] + [
            {"datasetReference": {"datasetId": "finops_billing", "projectId": SYNTH_PROJECT}, "location": "US"},
            {"datasetReference": {"datasetId": "cud_subscriptions_export", "projectId": SYNTH_PROJECT}, "location": "US"},
            {"datasetReference": {"datasetId": "gcp_billing_immutable_focus", "projectId": SYNTH_PROJECT}, "location": "US"},
        ]
        world.dataset_pages = [page1, page2, page3]
        world.table_pages = {
            "finops_billing": [
                # Split tables across 2 pages to verify table-list pageToken too
                [{"tableReference": {"datasetId": "finops_billing", "tableId": "scratch_tbl"}}],
                [
                    {
                        "tableReference": {
                            "datasetId": "finops_billing",
                            "tableId": f"gcp_billing_export_resource_v1_{SYNTH_BA_US}",
                        }
                    },
                    {"tableReference": {"datasetId": "finops_billing", "tableId": "cloud_pricing_export"}},
                ],
            ],
            "cud_subscriptions_export": [
                [{"tableReference": {"datasetId": "cud_subscriptions_export", "tableId": "cud_subscriptions_export"}}]
            ],
            "gcp_billing_immutable_focus": [
                [
                    {
                        "tableReference": {
                            "datasetId": "gcp_billing_immutable_focus",
                            "tableId": f"gcp_billing_export_focus_v1_{SYNTH_BA_US}",
                        }
                    }
                ]
            ],
        }
        world.dataset_meta = {
            "finops_billing": {"id": f"{SYNTH_PROJECT}:finops_billing", "location": "US", "type": "DEFAULT"},
            "cud_subscriptions_export": {
                "id": f"{SYNTH_PROJECT}:cud_subscriptions_export",
                "location": "US",
                "type": "LINKED",
            },
            "gcp_billing_immutable_focus": {
                "id": f"{SYNTH_PROJECT}:gcp_billing_immutable_focus",
                "location": "US",
                "type": "LINKED",
            },
        }
        world.table_meta = {
            f"finops_billing.gcp_billing_export_resource_v1_{SYNTH_BA_US}": {
                "numRows": "240",
                "numBytes": "65536",
                "schema": {"fields": _default_detailed_schema()},
            },
            "finops_billing.cloud_pricing_export": {
                "numRows": "50",
                "numBytes": "4096",
                "schema": {"fields": [{"name": "pricing_as_of_time", "type": "TIMESTAMP"}]},
            },
            "cud_subscriptions_export.cud_subscriptions_export": {
                "numRows": "3",
                "numBytes": "2048",
                "timePartitioning": {"expirationMs": str(365 * 86400 * 1000)},
            },
            f"gcp_billing_immutable_focus.gcp_billing_export_focus_v1_{SYNTH_BA_US}": {
                "numRows": "100",
                "numBytes": "8192",
                "timePartitioning": {"expirationMs": str(720 * 86400 * 1000)},
            },
        }

        with tempfile.TemporaryDirectory() as tmpdir:
            report_path = Path(tmpdir) / "dry_run.json"
            rc, _out, err = _invoke(
                self.mod,
                [
                    "--dry-run",
                    "--non-interactive",
                    "--skip-disclaimer",
                    "--months",
                    "2",
                    "--dest",
                    f"gs://{SYNTH_BUCKET}/ico-export",
                    "--out",
                    str(report_path),
                ],
                world.runtime,
            )
            self.assertEqual(rc, 0, err)
            report = json.loads(report_path.read_text(encoding="utf-8"))
            assert_valid_manifest_v2(report)
            self.assertEqual(report["status"], "dry_run")
            self.assertEqual(report["scope"]["bq_dataset"], "finops_billing")
            self.assertEqual(report["scope"]["billing_account_id"], SYNTH_BA)
            codes = {lim["code"] for lim in report["limitations"]}
            self.assertIn("GCP_CUD_SUBSCRIPTIONS_TTL", codes)
            self.assertIn("GCP_FOCUS_TTL_LIMIT", codes)

            # Verify zero bq ls / bq show subprocesses and genuine pageToken REST pagination
            bq_discovery_cmds = [
                c.cmd for c in world.runtime.cmd_calls if len(c.cmd) >= 2 and c.cmd[0] == "bq" and c.cmd[1] in ("ls", "show")
            ]
            self.assertEqual(bq_discovery_cmds, [], f"Discovery must not shell out to bq ls/show: {bq_discovery_cmds}")
            paginated_urls = [c.url for c in world.runtime.http_calls if "pageToken=" in c.url]
            self.assertGreaterEqual(len(paginated_urls), 3)

    def test_reseller_channel_partner_gate_blocks_without_flag_and_proceeds_with_flag(self) -> None:
        # Case A: Non-interactive without --allow-channel-partner exits 2
        world_blocked = FakeGcpWorld()
        world_blocked.billing_accounts[0]["masterBillingAccount"] = "billingAccounts/AAAAAA-BBBBBB-CCCCCC"
        rc, _out, err = _invoke(
            self.mod,
            [
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
                "--months",
                "2",
                "--dest",
                f"gs://{SYNTH_BUCKET}/ico-export",
            ],
            world_blocked.runtime,
        )
        self.assertEqual(rc, 2)
        self.assertIn("--allow-channel-partner", err)

        # Case B: Interactive TTY declines reseller confirmation -> exits 2
        world_declined = FakeGcpWorld(tty=True, prompt_responses=["no"])
        world_declined.billing_accounts[0]["masterBillingAccount"] = "billingAccounts/AAAAAA-BBBBBB-CCCCCC"
        rc_dec, _out, _err = _invoke(
            self.mod,
            [
                "--skip-disclaimer",
                "--skip-acl-review",
                "--months",
                "2",
                "--dest",
                f"gs://{SYNTH_BUCKET}/ico-export",
            ],
            world_declined.runtime,
        )
        self.assertEqual(rc_dec, 2)

        # Case C: Non-interactive WITH --allow-channel-partner proceeds and stamps critical limitation
        world_ok = FakeGcpWorld()
        world_ok.billing_accounts[0]["masterBillingAccount"] = "billingAccounts/AAAAAA-BBBBBB-CCCCCC"
        rc_ok, _out, err_ok = _invoke(
            self.mod,
            [
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
                "--allow-channel-partner",
                "--months",
                "2",
                "--run-id",
                "run-reseller",
                "--dest",
                f"gs://{SYNTH_BUCKET}/ico-export",
            ],
            world_ok.runtime,
        )
        self.assertEqual(rc_ok, 0, err_ok)
        manifest_raw = world_ok.gcs_objects[f"gs://{SYNTH_BUCKET}/ico-export/run-reseller/manifest.json"]
        manifest = json.loads(manifest_raw.decode("utf-8"))
        assert_valid_manifest_v2(manifest)
        self.assertEqual(manifest["status"], "partial")
        self.assertTrue(manifest["scope"]["is_channel_partner"])
        self.assertFalse(manifest["scope"]["commercial_pricing_valid"])
        cp_lims = [lim for lim in manifest["limitations"] if lim["code"] == "GCP_CHANNEL_PARTNER_RESELLER"]
        self.assertEqual(len(cp_lims), 1)
        self.assertEqual(cp_lims[0]["severity"], "critical")
        self.assertEqual(cp_lims[0]["doc_anchor"], "gcp-channel-partner-reseller")

        # Case D: --allow-channel-partner --strict MUST exit 2 because Channel Partner runs are partial
        world_strict = FakeGcpWorld()
        world_strict.billing_accounts[0]["masterBillingAccount"] = "billingAccounts/AAAAAA-BBBBBB-CCCCCC"
        rc_strict, _out, err_strict = _invoke(
            self.mod,
            [
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
                "--allow-channel-partner",
                "--strict",
                "--months",
                "2",
                "--run-id",
                "run-reseller-strict",
                "--dest",
                f"gs://{SYNTH_BUCKET}/ico-export",
            ],
            world_strict.runtime,
        )
        self.assertEqual(rc_strict, 2, err_strict)


class GcpByoGcsAndPreflightTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.mod = load_embedded_python(GCP_SCRIPT)

    def test_byo_gcs_colocation_retention_lock_soft_delete_and_security_checks(self) -> None:
        # 1. Cross-region mismatch (US BQ -> EU bucket) fails fast
        world_mismatch = FakeGcpWorld()
        world_mismatch.bucket_meta[SYNTH_BUCKET]["location"] = "EU"
        rc, out, err = _invoke(
            self.mod,
            [
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
                "--months",
                "2",
                "--dest",
                f"gs://{SYNTH_BUCKET}/ico-export",
            ],
            world_mismatch.runtime,
        )
        self.assertNotEqual(rc, 0)
        self.assertIn("Incompatible locations", err)
        self.assertIn("gcloud storage buckets create", out)
        self.assertEqual(world_mismatch.export_sqls, [])

        # 2. US BQ -> us-central1 single-region GCS is supported
        world_us_single = FakeGcpWorld()
        world_us_single.bucket_meta[SYNTH_BUCKET]["location"] = "us-central1"
        rc_us, _out, err_us = _invoke(
            self.mod,
            [
                "--dry-run",
                "--non-interactive",
                "--skip-disclaimer",
                "--months",
                "2",
                "--dest",
                f"gs://{SYNTH_BUCKET}/ico-export",
            ],
            world_us_single.runtime,
        )
        self.assertEqual(rc_us, 0, err_us)

        # 3. Bucket Retention Lock hard fails before any EXPORT DATA runs
        world_lock = FakeGcpWorld()
        world_lock.bucket_meta[SYNTH_BUCKET]["retention_policy"] = {
            "retentionPeriod": "86400",
            "isLocked": True,
        }
        rc_lock, _out, err_lock = _invoke(
            self.mod,
            [
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
                "--months",
                "2",
                "--dest",
                f"gs://{SYNTH_BUCKET}/ico-export",
            ],
            world_lock.runtime,
        )
        self.assertNotEqual(rc_lock, 0)
        self.assertIn("Retention Lock", err_lock)
        self.assertEqual(world_lock.export_sqls, [])

        # 4. Soft Delete enabled (with UBLA=True and PAP=enforced) emits GCP_GCS_SOFT_DELETE_ENABLED warning and proceeds
        world_sd = FakeGcpWorld()
        world_sd.bucket_meta[SYNTH_BUCKET]["soft_delete_policy"] = {"retentionDurationSeconds": "604800"}
        rc_sd, _out_sd, err_sd = _invoke(
            self.mod,
            [
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
                "--months",
                "2",
                "--run-id",
                "run-soft-del",
                "--dest",
                f"gs://{SYNTH_BUCKET}/ico-export",
            ],
            world_sd.runtime,
        )
        self.assertEqual(rc_sd, 0, err_sd)
        manifest = json.loads(
            world_sd.gcs_objects[f"gs://{SYNTH_BUCKET}/ico-export/run-soft-del/manifest.json"].decode("utf-8")
        )
        assert_valid_manifest_v2(manifest)
        sd_lims = [lim for lim in manifest["limitations"] if lim["code"] == "GCP_GCS_SOFT_DELETE_ENABLED"]
        self.assertEqual(len(sd_lims), 1)
        self.assertEqual(sd_lims[0]["severity"], "warning")
        self.assertEqual(sd_lims[0]["doc_anchor"], "gcp-gcs-soft-delete")

    def test_ubla_and_pap_hard_fail_preflight_and_dry_run_with_hardening_command(self) -> None:
        for label, ubla, pap in (
            ("ubla_disabled", False, "enforced"),
            ("pap_inherited", True, "inherited"),
            ("both_unhardened", False, "inherited"),
            ("missing_fields", None, None),
        ):
            world = FakeGcpWorld()
            if ubla is None:
                world.bucket_meta[SYNTH_BUCKET].pop("uniform_bucket_level_access", None)
            else:
                world.bucket_meta[SYNTH_BUCKET]["uniform_bucket_level_access"] = ubla
            if pap is None:
                world.bucket_meta[SYNTH_BUCKET].pop("public_access_prevention", None)
            else:
                world.bucket_meta[SYNTH_BUCKET]["public_access_prevention"] = pap

            rc, out, err = _invoke(
                self.mod,
                [
                    "--non-interactive",
                    "--skip-disclaimer",
                    "--skip-acl-review",
                    "--months",
                    "2",
                    "--dest",
                    f"gs://{SYNTH_BUCKET}/ico-export",
                ],
                world.runtime,
            )
            self.assertEqual(rc, 1, f"{label}: expected exit 1, got {rc}")
            combined = out + "\n" + err
            self.assertIn(f"gcloud storage buckets update gs://{SYNTH_BUCKET}", combined, label)
            self.assertEqual(world.export_sqls, [], f"{label}: must not run EXPORT DATA on unhardened bucket")

            # --dry-run must report UBLA/PAP as a blocker (status=blocked, ready=False, exit 1)
            world_dry = FakeGcpWorld()
            world_dry.bucket_meta[SYNTH_BUCKET] = dict(world.bucket_meta[SYNTH_BUCKET])
            with tempfile.TemporaryDirectory() as tmpdir:
                report_path = Path(tmpdir) / f"dry_{label}.json"
                rc_dry, out_dry, err_dry = _invoke(
                    self.mod,
                    [
                        "--dry-run",
                        "--non-interactive",
                        "--skip-disclaimer",
                        "--months",
                        "2",
                        "--dest",
                        f"gs://{SYNTH_BUCKET}/ico-export",
                        "--out",
                        str(report_path),
                    ],
                    world_dry.runtime,
                )
                self.assertEqual(rc_dry, 1, f"{label} dry-run: expected exit 1, got {rc_dry}")
                report = json.loads(report_path.read_text(encoding="utf-8"))
                assert_valid_manifest_v2(report)
                self.assertEqual(report["status"], "blocked", label)
                self.assertFalse(report["preflight"]["ready"], label)
                self.assertTrue(
                    any("gcloud storage buckets update" in e for e in report["preflight"]["errors"]),
                    f"{label}: expected hardening command in preflight.errors: {report['preflight']['errors']}",
                )
                self.assertIn("BLOCKED", out_dry + "\n" + err_dry, label)

    def test_preflight_avoids_reserved_as_rows_detects_incomplete_closed_month_and_enforces_strict(self) -> None:
        # Truncated closed month 2025-11 (max_usage_date=2025-11-18 < 2025-11-29)
        world = FakeGcpWorld()
        world.probe_rows[0]["max_usage_date"] = "2025-11-18"

        rc, _out, err = _invoke(
            self.mod,
            [
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
                "--months",
                "2",
                "--run-id",
                "run-partial",
                "--dest",
                f"gs://{SYNTH_BUCKET}/ico-export",
            ],
            world.runtime,
        )
        self.assertEqual(rc, 0, err)
        manifest = json.loads(
            world.gcs_objects[f"gs://{SYNTH_BUCKET}/ico-export/run-partial/manifest.json"].decode("utf-8")
        )
        assert_valid_manifest_v2(manifest)
        self.assertEqual(manifest["status"], "partial")
        inc_lims = [lim for lim in manifest["limitations"] if lim["code"] == "GCP_INCOMPLETE_MONTH_COVERAGE"]
        self.assertEqual(len(inc_lims), 1)
        self.assertEqual(inc_lims[0]["severity"], "warning")
        self.assertEqual(inc_lims[0]["doc_anchor"], "gcp-incomplete-month-backfill")
        # Verify Stage 1 SQL avoids reserved keyword AS rows
        stage1_sqls = [s for s in world.executed_sqls if "INFORMATION_SCHEMA.PARTITIONS" in s]
        self.assertEqual(len(stage1_sqls), 1)
        self.assertNotIn("AS rows", stage1_sqls[0])
        self.assertIn("AS total_rows", stage1_sqls[0])
        # Verify control_totals captured exact NUMERIC strings per month
        per_month = {m["invoice_month"]: m for m in manifest["control_totals"]["per_month"]}
        self.assertEqual(per_month["2025-11"]["by_currency"][0]["gross_cost_exact"], "1000.500000000")
        self.assertEqual(per_month["2025-11"]["by_currency"][0]["net_cost_exact"], "880.250000000")

        # Same truncated closed month under --strict exits 2
        world_strict = FakeGcpWorld()
        world_strict.probe_rows[0]["max_usage_date"] = "2025-11-18"
        rc_strict, _out, err_strict = _invoke(
            self.mod,
            [
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
                "--strict",
                "--months",
                "2",
                "--run-id",
                "run-strict",
                "--dest",
                f"gs://{SYNTH_BUCKET}/ico-export",
            ],
            world_strict.runtime,
        )
        self.assertEqual(rc_strict, 2)
        self.assertIn("--strict", err_strict)

    def test_missing_months_emit_multi_region_vs_single_region_backfill_limitations_and_cost_at_list_floor(self) -> None:
        # Multi-region US requesting 36 months (starts 2023-01 <= 2023-06) with only 2 months in BQ
        world_us = FakeGcpWorld()
        rc_us, _out, err_us = _invoke(
            self.mod,
            [
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
                "--months",
                "36",
                "--run-id",
                "run-36m-us",
                "--dest",
                f"gs://{SYNTH_BUCKET}/ico-export",
            ],
            world_us.runtime,
        )
        self.assertEqual(rc_us, 0, err_us)
        m_us = json.loads(
            world_us.gcs_objects[f"gs://{SYNTH_BUCKET}/ico-export/run-36m-us/manifest.json"].decode("utf-8")
        )
        assert_valid_manifest_v2(m_us)
        self.assertEqual(m_us["status"], "partial")
        codes_us = {lim["code"] for lim in m_us["limitations"]}
        self.assertIn("GCP_BQ_MULTI_REGION_BACKFILL_LIMIT", codes_us)
        self.assertIn("GCP_COST_AT_LIST_HISTORICAL_FLOOR", codes_us)
        self.assertEqual(len(m_us["actual_coverage"]["missing_months"]), 34)

        # Single-region southamerica-east1 emits GCP_BQ_SINGLE_REGION_ZERO_BACKFILL
        world_sr = FakeGcpWorld()
        world_sr.dataset_pages[0][0]["location"] = "southamerica-east1"
        world_sr.dataset_meta["billing_export"]["location"] = "southamerica-east1"
        world_sr.bucket_meta[SYNTH_BUCKET]["location"] = "southamerica-east1"
        rc_sr, _out, err_sr = _invoke(
            self.mod,
            [
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
                "--months",
                "6",
                "--run-id",
                "run-6m-sr",
                "--dest",
                f"gs://{SYNTH_BUCKET}/ico-export",
            ],
            world_sr.runtime,
        )
        self.assertEqual(rc_sr, 0, err_sr)
        m_sr = json.loads(
            world_sr.gcs_objects[f"gs://{SYNTH_BUCKET}/ico-export/run-6m-sr/manifest.json"].decode("utf-8")
        )
        assert_valid_manifest_v2(m_sr)
        codes_sr = {lim["code"] for lim in m_sr["limitations"]}
        self.assertIn("GCP_BQ_SINGLE_REGION_ZERO_BACKFILL", codes_sr)


class GcpStorageExportAndResumeTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.mod = load_embedded_python(GCP_SCRIPT)

    def test_storage_export_uses_observed_partitiondate_pruning_preserves_structs_and_drops_cost_brl(self) -> None:
        world = FakeGcpWorld()
        rc, _out, err = _invoke(
            self.mod,
            [
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
                "--months",
                "2",
                "--run-id",
                "run-sql",
                "--dest",
                f"gs://{SYNTH_BUCKET}/ico-export",
            ],
            world.runtime,
        )
        self.assertEqual(rc, 0, err)
        usage_exports = [s for s in world.export_sqls if "datasets/billing_detailed/period=" in s]
        self.assertEqual(len(usage_exports), 2)

        sql_nov, sql_dec = usage_exports[0], usage_exports[1]
        # Month 2025-11: observed bounds 2025-10-31..2025-12-02, has_null_partition=false
        self.assertIn("(_PARTITIONDATE BETWEEN DATE('2025-10-31') AND DATE('2025-12-02')) AND invoice.month = '202511'", sql_nov)
        self.assertNotIn("_PARTITIONTIME IS NULL", sql_nov)
        # Month 2025-12: observed bounds 2025-12-01..2026-01-02, has_null_partition=true -> OR _PARTITIONTIME IS NULL
        self.assertIn(
            "(_PARTITIONDATE BETWEEN DATE('2025-12-01') AND DATE('2026-01-02') OR _PARTITIONTIME IS NULL) AND invoice.month = '202512'",
            sql_dec,
        )
        # Parquet + Snappy + overwrite=true + nested structs + NUMERIC exact + zero cost_brl
        for sql in (sql_nov, sql_dec):
            self.assertIn("format = 'PARQUET'", sql)
            self.assertIn("compression = 'SNAPPY'", sql)
            self.assertIn("overwrite = true", sql)
            self.assertIn("CAST(cost AS NUMERIC) AS cost_exact", sql)
            self.assertIn("credits", sql)
            self.assertIn("labels", sql)
            self.assertIn("price", sql)
            self.assertIn("consumption_model", sql)
            self.assertNotIn("cost_brl", sql)
            self.assertNotIn("ORDER BY", sql)

    def test_multi_shard_parquet_indexing_strips_generation_and_captures_crc32c(self) -> None:
        world = FakeGcpWorld()
        prefix_nov = f"gs://{SYNTH_BUCKET}/ico-export/run-shards/datasets/billing_detailed/period=2025-11"
        world.gcs_list_override[prefix_nov] = [
            {
                "bucket": SYNTH_BUCKET,
                "name": "ico-export/run-shards/datasets/billing_detailed/period=2025-11/part-000000000000.parquet",
                "storage_url": f"gs://{SYNTH_BUCKET}/ico-export/run-shards/datasets/billing_detailed/period=2025-11/part-000000000000.parquet#1700000000111",
                "size": "1024",
                "crc32c_hash": "AA1111==",
            },
            {
                # Exercise fallback when only storage_url (with #<generation>) is present
                "storage_url": f"gs://{SYNTH_BUCKET}/ico-export/run-shards/datasets/billing_detailed/period=2025-11/part-000000000001.parquet#1700000000222",
                "size": "2048",
                "crc32c_hash": "BB2222==",
            },
            {
                "bucket": SYNTH_BUCKET,
                "name": "ico-export/run-shards/datasets/billing_detailed/period=2025-11/part-000000000002.parquet",
                "storage_url": f"gs://{SYNTH_BUCKET}/ico-export/run-shards/datasets/billing_detailed/period=2025-11/part-000000000002.parquet#1700000000333",
                "size": "3072",
                "crc32c_hash": "CC3333==",
            },
        ]

        rc, _out, err = _invoke(
            self.mod,
            [
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
                "--months",
                "2",
                "--run-id",
                "run-shards",
                "--dest",
                f"gs://{SYNTH_BUCKET}/ico-export",
            ],
            world.runtime,
        )
        self.assertEqual(rc, 0, err)
        manifest = json.loads(
            world.gcs_objects[f"gs://{SYNTH_BUCKET}/ico-export/run-shards/manifest.json"].decode("utf-8")
        )
        assert_valid_manifest_v2(manifest)
        usage_ds = next(d for d in manifest["datasets"] if d["name"] == "billing_detailed")
        self.assertEqual(usage_ds["file_count"], 4)  # 3 shards for Nov + 1 shard for Dec
        self.assertEqual(usage_ds["total_bytes"], 1024 + 2048 + 3072 + 4096)
        nov_files = [f for f in usage_ds["files"] if f["period"] == "2025-11"]
        self.assertEqual(len(nov_files), 3)
        for fobj in nov_files:
            self.assertNotIn("#", fobj["path"])
            self.assertTrue(fobj["path"].startswith("datasets/billing_detailed/period=2025-11/part-"))
            self.assertIsNone(fobj["row_count"])  # multi-shard individual file row_count is None
            self.assertEqual(fobj["checksum"]["algorithm"], "crc32c")
            self.assertTrue(fobj["checksum"]["value"])

    def test_resume_skips_completed_months_from_remote_checkpoint_without_duplicate_exports(self) -> None:
        world = FakeGcpWorld()
        run_uri = f"gs://{SYNTH_BUCKET}/ico-export/run-resumable"
        # Pre-seed remote checkpoint.json with 2025-11 already completed
        prior_checkpoint = {
            "run_id": "run-resumable",
            "billing_account_id": SYNTH_BA,
            "active_table": f"{SYNTH_PROJECT}.billing_export.gcp_billing_export_resource_v1_{SYNTH_BA_US}",
            "completed": {
                "billing_detailed": {
                    "2025-11": {
                        "status": "completed",
                        "rows": 120,
                        "bytes": 5000,
                        "files": [
                            {
                                "path": "datasets/billing_detailed/period=2025-11/part-000000000000.parquet",
                                "period": "2025-11",
                                "bytes": 5000,
                                "row_count": 120,
                                "checksum": {"algorithm": "crc32c", "value": "PRIOR1=="},
                            }
                        ],
                    }
                },
                "cud_analysis": {
                    "2025-11": {
                        "status": "completed",
                        "rows": 8,
                        "bytes": 1200,
                        "files": [
                            {
                                "path": "datasets/cud_analysis/period=2025-11/part-000000000000.parquet",
                                "period": "2025-11",
                                "bytes": 1200,
                                "row_count": 8,
                                "checksum": {"algorithm": "crc32c", "value": "CUDPR1=="},
                            }
                        ],
                    }
                },
            },
        }
        world.gcs_objects[f"{run_uri}/checkpoint.json"] = json.dumps(prior_checkpoint).encode("utf-8")

        rc, _out, err = _invoke(
            self.mod,
            [
                "--resume",
                run_uri,
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
                "--months",
                "2",
            ],
            world.runtime,
        )
        self.assertEqual(rc, 0, err)
        # 2025-11 must NOT be re-exported for billing_detailed or cud_analysis
        self.assertFalse(any("period=2025-11" in s for s in world.export_sqls))
        # 2025-12 MUST be exported
        self.assertTrue(any("datasets/billing_detailed/period=2025-12" in s for s in world.export_sqls))

        # Final manifest includes BOTH resumed 2025-11 and newly exported 2025-12
        manifest = json.loads(world.gcs_objects[f"{run_uri}/manifest.json"].decode("utf-8"))
        assert_valid_manifest_v2(manifest)
        self.assertEqual(manifest["status"], "complete")
        self.assertEqual(manifest["actual_coverage"]["covered_months"], ["2025-11", "2025-12"])
        usage_ds = next(d for d in manifest["datasets"] if d["name"] == "billing_detailed")
        self.assertEqual(usage_ds["row_count"], 240)
        self.assertEqual(usage_ds["total_bytes"], 5000 + 4096)
        self.assertEqual(usage_ds["file_count"], 2)

    def test_extra_tables_stitches_via_union_all_without_partitiondate_pruning(self) -> None:
        world = FakeGcpWorld()
        extra_tbl = f"legacy-project.legacy_billing.gcp_billing_export_resource_v1_{SYNTH_BA_US}"
        rc, _out, err = _invoke(
            self.mod,
            [
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
                "--months",
                "2",
                "--extra-tables",
                extra_tbl,
                "--run-id",
                "run-union",
                "--dest",
                f"gs://{SYNTH_BUCKET}/ico-export",
            ],
            world.runtime,
        )
        self.assertEqual(rc, 0, err)
        usage_exports = [s for s in world.export_sqls if "datasets/billing_detailed/period=" in s]
        self.assertEqual(len(usage_exports), 2)
        for sql in usage_exports:
            self.assertIn("UNION ALL", sql)
            self.assertIn(extra_tbl, sql)
            self.assertNotIn("_PARTITIONDATE", sql)
        manifest = json.loads(
            world.gcs_objects[f"gs://{SYNTH_BUCKET}/ico-export/run-union/manifest.json"].decode("utf-8")
        )
        assert_valid_manifest_v2(manifest)
        self.assertEqual(manifest["scope"]["extra_tables"], [extra_tbl])

    def test_null_invoice_month_rows_not_exported_as_unbilled_and_recorded_in_notes(self) -> None:
        world = FakeGcpWorld()
        world.probe_rows.append(
            {
                "invoice_month": "__NULL__",
                "currency": "USD",
                "row_count": "17",
                "regular_rows": "17",
                "tax_rows": "0",
                "adjustment_rows": "0",
                "rounding_error_rows": "0",
                "null_cost_at_list_rows": "0",
                "cud_credit_rows": "0",
                "non_default_cm_rows": "0",
                "commitment_fee_rows": "0",
                "min_usage_date": "2026-01-01",
                "max_usage_date": "2026-01-01",
                "min_part_date": "2026-01-01",
                "max_part_date": "2026-01-01",
                "has_null_partition": "false",
                "gross_cost_exact": "12.000000000",
                "total_credits_exact": "0.000000000",
                "net_cost_exact": "12.000000000",
                "cost_at_list_exact": "12.000000000",
            }
        )
        rc, _out, err = _invoke(
            self.mod,
            [
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
                "--months",
                "2",
                "--run-id",
                "run-no-unbilled",
                "--dest",
                f"gs://{SYNTH_BUCKET}/ico-export",
            ],
            world.runtime,
        )
        self.assertEqual(rc, 0, err)
        # Must NEVER export a period=unbilled partition
        self.assertFalse(
            any("period=unbilled" in s or "invoice.month IS NULL" in s for s in world.export_sqls),
            f"Must not export period=unbilled: {world.export_sqls}",
        )
        manifest = json.loads(
            world.gcs_objects[f"gs://{SYNTH_BUCKET}/ico-export/run-no-unbilled/manifest.json"].decode("utf-8")
        )
        assert_valid_manifest_v2(manifest)
        for ds in manifest["datasets"]:
            for fobj in ds["files"]:
                self.assertIsNotNone(fobj["period"])
                self.assertNotIn("unbilled", fobj["path"])
        notes = manifest["reconciliation_hints"]["notes"]
        self.assertTrue(
            any("17" in note and "invoice.month" in note for note in notes),
            f"Expected NULL invoice.month count (17) in reconciliation_hints.notes, got: {notes}",
        )

    def test_gcs_list_failure_or_empty_files_never_checkpointed_and_retried_on_resume(self) -> None:
        world = FakeGcpWorld()
        run_id = "run-empty-gcs-list"
        run_uri = f"gs://{SYNTH_BUCKET}/ico-export/{run_id}"
        nov_prefix = f"{run_uri}/datasets/billing_detailed/period=2025-11"
        dec_prefix = f"{run_uri}/datasets/billing_detailed/period=2025-12"
        # Simulate listing error on 2025-11 and empty listing [] on 2025-12
        world.gcs_list_error_prefixes.add(nov_prefix)
        world.gcs_list_override[dec_prefix] = []

        rc1, _out1, err1 = _invoke(
            self.mod,
            [
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
                "--months",
                "2",
                "--run-id",
                run_id,
                "--dest",
                f"gs://{SYNTH_BUCKET}/ico-export",
            ],
            world.runtime,
        )
        self.assertEqual(rc1, 0, err1)
        cp = json.loads(world.gcs_objects[f"{run_uri}/checkpoint.json"].decode("utf-8"))
        done_usage = cp.get("completed", {}).get("billing_detailed", {})
        self.assertNotIn("2025-11", done_usage)
        self.assertNotIn("2025-12", done_usage)

        m1 = json.loads(world.gcs_objects[f"{run_uri}/manifest.json"].decode("utf-8"))
        assert_valid_manifest_v2(m1)
        self.assertEqual(m1["status"], "partial")
        usage_ds1 = next(d for d in m1["datasets"] if d["name"] == "billing_detailed")
        self.assertIn(usage_ds1["status"], ("partial", "failed"))
        usage_gaps = [g for g in m1["coverage_gaps"] if g["dataset"] == "billing_detailed"]
        self.assertTrue(usage_gaps)
        self.assertEqual(sorted(usage_gaps[0]["missing_months"]), ["2025-11", "2025-12"])
        self.assertIn("GCP_INCOMPLETE_MONTH_COVERAGE", {lim["code"] for lim in m1["limitations"]})

        # Clear GCS listing failures and --resume: both months must be retried and complete
        world.gcs_list_error_prefixes.clear()
        world.gcs_list_override.pop(dec_prefix, None)
        world.export_sqls.clear()

        rc2, _out2, err2 = _invoke(
            self.mod,
            [
                "--resume",
                run_uri,
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
                "--months",
                "2",
            ],
            world.runtime,
        )
        self.assertEqual(rc2, 0, err2)
        self.assertTrue(any("period=2025-11" in s for s in world.export_sqls))
        self.assertTrue(any("period=2025-12" in s for s in world.export_sqls))
        m2 = json.loads(world.gcs_objects[f"{run_uri}/manifest.json"].decode("utf-8"))
        assert_valid_manifest_v2(m2)
        self.assertEqual(m2["status"], "complete")
        self.assertEqual(m2["actual_coverage"]["covered_months"], ["2025-11", "2025-12"])


class GcpSiblingsDirectGateAndInteractiveTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.mod = load_embedded_python(GCP_SCRIPT)

    def test_all_six_canonical_gcp_schema_profiles_and_sibling_flags(self) -> None:
        # Run 1: Detailed + CUD analysis + cud_subscriptions + pricing + compute_commitments
        world1 = FakeGcpWorld()
        world1.dataset_pages[0].append(
            {"datasetReference": {"datasetId": "cud_subscriptions_export", "projectId": SYNTH_PROJECT}, "location": "US"}
        )
        world1.table_pages["cud_subscriptions_export"] = [
            [{"tableReference": {"datasetId": "cud_subscriptions_export", "tableId": "cud_subscriptions_export"}}]
        ]
        world1.dataset_meta["cud_subscriptions_export"] = {
            "id": f"{SYNTH_PROJECT}:cud_subscriptions_export",
            "location": "US",
            "type": "LINKED",
        }
        world1.table_meta["cud_subscriptions_export.cud_subscriptions_export"] = {
            "numRows": "4",
            "numBytes": "1024",
            "timePartitioning": {"expirationMs": str(365 * 86400 * 1000)},
        }
        world1.compute_commitments = [{"name": "commit-1", "region": "us-central1", "status": "ACTIVE"}]

        rc1, _out, err1 = _invoke(
            self.mod,
            [
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
                "--months",
                "2",
                "--run-id",
                "run-all-siblings",
                "--dest",
                f"gs://{SYNTH_BUCKET}/ico-export",
            ],
            world1.runtime,
        )
        self.assertEqual(rc1, 0, err1)
        m1 = json.loads(
            world1.gcs_objects[f"gs://{SYNTH_BUCKET}/ico-export/run-all-siblings/manifest.json"].decode("utf-8")
        )
        assert_valid_manifest_v2(m1)
        seen_profiles = {d["schema_profile"] for d in m1["datasets"]}
        self.assertEqual(
            seen_profiles,
            {
                "gcp.billing.detailed.v2",
                "gcp.cud.analysis.v2",
                "gcp.cud.subscriptions.v2",
                "gcp.pricing.export.v2",
                "gcp.compute.commitments.v2",
            },
        )
        self.assertIn("GCP_CUD_SUBSCRIPTIONS_TTL", {lim["code"] for lim in m1["limitations"]})
        # Snapshot datasets must carry as-of YYYY-MM period, never None
        for ds in m1["datasets"]:
            for fobj in ds["files"]:
                self.assertIsNotNone(fobj["period"], f"Dataset {ds['name']} file has null period")
                self.assertRegex(fobj["period"], r"^\d{4}-(0[1-9]|1[0-2])$")
        cud_sub_ds = next(d for d in m1["datasets"] if d["name"] == "cud_subscriptions")
        self.assertEqual(cud_sub_ds["files"][0]["period"], "2026-01")
        cc_ds = next(d for d in m1["datasets"] if d["name"] == "compute_commitments")
        self.assertEqual(cc_ds["files"][0]["period"], "2026-01")

        # Run 2: Standard table only, no pricing export, --skip-compute-commitments
        world2 = FakeGcpWorld()
        world2.table_pages["billing_export"] = [
            [
                {
                    "tableReference": {
                        "datasetId": "billing_export",
                        "tableId": f"gcp_billing_export_v1_{SYNTH_BA_US}",
                    }
                }
            ]
        ]
        world2.table_meta = {
            f"billing_export.gcp_billing_export_v1_{SYNTH_BA_US}": {
                "numRows": "240",
                "numBytes": "32768",
                "schema": {"fields": _default_detailed_schema()},
            }
        }
        rc2, _out, err2 = _invoke(
            self.mod,
            [
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
                "--skip-compute-commitments",
                "--months",
                "2",
                "--run-id",
                "run-standard",
                "--dest",
                f"gs://{SYNTH_BUCKET}/ico-export",
            ],
            world2.runtime,
        )
        self.assertEqual(rc2, 0, err2)
        m2 = json.loads(
            world2.gcs_objects[f"gs://{SYNTH_BUCKET}/ico-export/run-standard/manifest.json"].decode("utf-8")
        )
        assert_valid_manifest_v2(m2)
        seen_profiles |= {d["schema_profile"] for d in m2["datasets"]}
        self.assertEqual(seen_profiles, set(SCHEMA_PROFILES_BY_HYPERSCALER["gcp"]))
        self.assertIn("GCP_PRICING_EXPORT_NOT_AVAILABLE", {lim["code"] for lim in m2["limitations"]})
        self.assertFalse(
            any(c.cmd[:3] == ("gcloud", "compute", "commitments") for c in world2.runtime.cmd_calls)
        )

    def test_direct_mode_succeeds_under_ceiling_and_blocks_over_500k_rows_or_400mb(self) -> None:
        # 1. Small dataset (240 rows) succeeds in direct mode writing real .csv.gz + valid manifest
        world_small = FakeGcpWorld()
        with tempfile.TemporaryDirectory() as tmpdir:
            rc, _out, err = _invoke(
                self.mod,
                [
                    "--mode",
                    "direct",
                    "--non-interactive",
                    "--skip-disclaimer",
                    "--skip-acl-review",
                    "--pricing-months",
                    "none",
                    "--skip-compute-commitments",
                    "--months",
                    "2",
                    "--out",
                    tmpdir,
                ],
                world_small.runtime,
            )
            self.assertEqual(rc, 0, err)
            manifest_path = Path(tmpdir) / "manifest.json"
            self.assertTrue(manifest_path.is_file())
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
            assert_valid_manifest_v2(manifest)
            self.assertEqual(manifest["tool"]["mode"], "direct")
            usage_ds = next(d for d in manifest["datasets"] if d["name"] == "billing_detailed")
            self.assertEqual(usage_ds["format"], "csv")
            self.assertEqual(usage_ds["compression"], "gzip")
            self.assertEqual(usage_ds["schema_profile"], "gcp.billing.detailed.v2")
            self.assertEqual(usage_ds["row_count"], 240)
            for fobj in usage_ds["files"]:
                self.assertEqual(fobj["checksum"]["algorithm"], "sha256")
                self.assertTrue((Path(tmpdir) / fobj["path"]).is_file())

        # 2. Row ceiling (> 500,000 rows) triggers exit 2 + BYO GCS provisioning commands
        world_rows = FakeGcpWorld()
        world_rows.probe_rows[0]["row_count"] = "300001"
        world_rows.probe_rows[1]["row_count"] = "200000"
        rc_rows, out_rows, err_rows = _invoke(
            self.mod,
            [
                "--mode",
                "direct",
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
                "--months",
                "2",
            ],
            world_rows.runtime,
        )
        self.assertEqual(rc_rows, 2)
        self.assertIn("500,000", err_rows)
        self.assertIn("gcloud storage buckets create", out_rows)

        # 3. Byte ceiling (> 400 MB uncompressed CSV even when rows <= 500k: 400k * 1100B = 440 MB)
        world_bytes = FakeGcpWorld()
        world_bytes.probe_rows[0]["row_count"] = "200000"
        world_bytes.probe_rows[1]["row_count"] = "200000"
        rc_bytes, _out, err_bytes = _invoke(
            self.mod,
            [
                "--mode",
                "direct",
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
                "--months",
                "2",
            ],
            world_bytes.runtime,
        )
        self.assertEqual(rc_bytes, 2)
        self.assertIn("400 MiB", err_bytes)

        # 4. Same >400 MB dataset WITH --force-direct passes pre-flight gate in --dry-run
        world_force = FakeGcpWorld()
        world_force.probe_rows[0]["row_count"] = "200000"
        world_force.probe_rows[1]["row_count"] = "200000"
        rc_force, out_force, err_force = _invoke(
            self.mod,
            [
                "--mode",
                "direct",
                "--force-direct",
                "--dry-run",
                "--non-interactive",
                "--skip-disclaimer",
                "--months",
                "2",
            ],
            world_force.runtime,
        )
        self.assertEqual(rc_force, 0, err_force)
        self.assertIn("overridden via --force-direct", out_force)

    def test_interactive_tty_guided_selection_disclaimer_and_rest_429_retry(self) -> None:
        # Interactive TTY with 2 datasets picks #2 and accepts disclaimer ("yes")
        world = FakeGcpWorld(tty=True, prompt_responses=["2", "yes"])
        world.dataset_pages = [
            [
                {"datasetReference": {"datasetId": "billing_a", "projectId": SYNTH_PROJECT}, "location": "US"},
                {"datasetReference": {"datasetId": "billing_b", "projectId": SYNTH_PROJECT}, "location": "US"},
            ]
        ]
        world.table_pages = {
            "billing_a": [
                [{"tableReference": {"datasetId": "billing_a", "tableId": f"gcp_billing_export_resource_v1_{SYNTH_BA_US}"}}]
            ],
            "billing_b": [
                [{"tableReference": {"datasetId": "billing_b", "tableId": f"gcp_billing_export_resource_v1_{SYNTH_BA_US}"}}]
            ],
        }
        world.table_meta = {
            f"billing_a.gcp_billing_export_resource_v1_{SYNTH_BA_US}": {
                "numRows": "240",
                "numBytes": "65536",
                "schema": {"fields": _default_detailed_schema()},
            },
            f"billing_b.gcp_billing_export_resource_v1_{SYNTH_BA_US}": {
                "numRows": "240",
                "numBytes": "65536",
                "schema": {"fields": _default_detailed_schema()},
            },
        }

        # Inject a single transient HTTP 429 on first BigQuery REST datasets.list call
        orig_http = world._handle_http
        attempts = {"count": 0}

        def flaky_http(method: str, url: str, **kwargs: Any) -> HttpResponse:
            if url.endswith("/datasets?maxResults=1000") and attempts["count"] == 0:
                attempts["count"] += 1
                return HttpResponse(429, b'{"error": {"message": "Rate limit"}}', {"Retry-After": "1"})
            return orig_http(method, url, **kwargs)

        world.runtime._http_handler = flaky_http

        rc, out, err = _invoke(
            self.mod,
            [
                "--skip-acl-review",
                "--pricing-months",
                "none",
                "--skip-compute-commitments",
                "--months",
                "2",
                "--run-id",
                "run-tty",
                "--dest",
                f"gs://{SYNTH_BUCKET}/ico-export",
            ],
            world.runtime,
        )
        self.assertEqual(rc, 0, err)
        self.assertEqual(world.runtime.sleep_calls, [1.0])
        self.assertIn("--dataset billing_b", out)
        manifest = json.loads(
            world.gcs_objects[f"gs://{SYNTH_BUCKET}/ico-export/run-tty/manifest.json"].decode("utf-8")
        )
        assert_valid_manifest_v2(manifest)
        self.assertEqual(manifest["scope"]["bq_dataset"], "billing_b")

        # Declining disclaimer on TTY aborts with exit 1 before exporting
        world_decline = FakeGcpWorld(tty=True, prompt_responses=["no"])
        rc_dec, _out, _err = _invoke(
            self.mod,
            [
                "--skip-acl-review",
                "--months",
                "2",
                "--dest",
                f"gs://{SYNTH_BUCKET}/ico-export",
            ],
            world_decline.runtime,
        )
        self.assertEqual(rc_dec, 1)
        self.assertEqual(world_decline.export_sqls, [])


if __name__ == "__main__":
    unittest.main()
