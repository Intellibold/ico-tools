# SPDX-License-Identifier: Apache-2.0
#
# Copyright 2026 Intellibold. All rights reserved.
#
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

"""Tier 1 seam tests for Azure storage-mode exports, 12-month waves, retries, polling, and resume."""

import json
import unittest
from typing import Any, Dict, List, Optional, Tuple

from tests.azure_fakes import (
    BA_MCA_ID,
    DEST_URI,
    SUB_ID,
    FakeAzureBackend,
    run_azure_main,
)
from tests.harness import CmdResult, HttpResponse, assert_valid_manifest_v2


def _read_staged_json(backend: FakeAzureBackend, run_id: str, filename: str) -> Dict[str, Any]:
    key = f"{run_id}/{filename}"
    if key not in backend.blobs:
        raise AssertionError(f"Expected staged blob {key!r}; present={sorted(backend.blobs)}")
    return json.loads(backend.blobs[key].decode("utf-8"))


class AzureStorageExportProtocolTest(unittest.TestCase):
    def test_exact_export_put_payload_matrix_and_canonical_profiles_and_cleanup(self) -> None:
        backend = FakeAzureBackend()
        rt = backend.make_runtime()
        run_id = "run-matrix-01"
        rc, out, err = run_azure_main(
            [
                "--dest",
                DEST_URI,
                "--months",
                "2",
                "--price-sheet-months",
                "all",
                "--run-id",
                run_id,
                "--customer-id",
                "acme-corp",
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
            ],
            rt,
        )
        self.assertEqual(rc, 0, f"stderr={err}\nstdout={out}")
        self.assertIn("SAFE TO DISCONNECT", out)

        puts_by_type = {body["properties"]["definition"]["type"]: body for _, body in backend.export_puts}
        self.assertEqual(
            set(puts_by_type),
            {"ActualCost", "AmortizedCost", "ReservationTransactions", "PriceSheet"},
        )

        # ActualCost & AmortizedCost: 2021-10-01 Parquet+Snappy, Daily, TheLastMonth, Inactive+Monthly
        for cost_type in ("ActualCost", "AmortizedCost"):
            p = puts_by_type[cost_type]["properties"]
            self.assertEqual(p["format"], "Parquet")
            self.assertEqual(p["compressionMode"], "snappy")
            self.assertEqual(p["definition"]["timeframe"], "TheLastMonth")
            self.assertEqual(p["definition"]["dataSet"]["granularity"], "Daily")
            self.assertEqual(p["definition"]["dataSet"]["configuration"]["dataVersion"], "2021-10-01")
            self.assertEqual(p["schedule"], {"status": "Inactive", "recurrence": "Monthly"})

        # ReservationTransactions: 2023-05-01 Csv+None, no granularity, Inactive+Monthly
        ritx = puts_by_type["ReservationTransactions"]["properties"]
        self.assertEqual(ritx["format"], "Csv")
        self.assertEqual(ritx["compressionMode"], "None")
        self.assertNotIn("granularity", ritx["definition"]["dataSet"])
        self.assertEqual(ritx["definition"]["dataSet"]["configuration"]["dataVersion"], "2023-05-01")
        self.assertEqual(ritx["schedule"], {"status": "Inactive", "recurrence": "Monthly"})

        # PriceSheet: 2023-05-01 Parquet+Snappy, no granularity, Custom+timePeriod, Inactive (no recurrence)
        ps = puts_by_type["PriceSheet"]["properties"]
        self.assertEqual(ps["format"], "Parquet")
        self.assertEqual(ps["compressionMode"], "snappy")
        self.assertNotIn("granularity", ps["definition"]["dataSet"])
        self.assertEqual(ps["definition"]["timeframe"], "Custom")
        self.assertIn("timePeriod", ps["definition"])
        self.assertEqual(ps["definition"]["dataSet"]["configuration"]["dataVersion"], "2023-05-01")
        self.assertEqual(ps["schedule"], {"status": "Inactive"})

        # Temporary export definitions cleaned up while staged data blobs remain intact
        self.assertEqual(len(backend.export_deletes), 4)
        self.assertEqual(backend.exports, {})
        staged_data_blobs = [k for k in backend.blobs if "/datasets/" in k and (k.endswith(".parquet") or k.endswith(".csv"))]
        self.assertGreaterEqual(len(staged_data_blobs), 8)

        # Manifest v2 validation & canonical schema profiles + zero-download content_md5
        manifest = _read_staged_json(backend, run_id, "manifest.json")
        assert_valid_manifest_v2(manifest)
        self.assertEqual(manifest["status"], "complete")
        self.assertEqual(manifest["tool"]["version"], "2.0.0")
        self.assertTrue(manifest["handoff"]["cleanup_not_performed"])
        ds_by_name = {d["name"]: d for d in manifest["datasets"]}
        self.assertEqual(ds_by_name["usage_actual"]["schema_profile"], "azure.export.actual_cost.2021_10_01")
        self.assertEqual(ds_by_name["usage_amortized"]["schema_profile"], "azure.export.amortized_cost.2021_10_01")
        self.assertEqual(
            ds_by_name["reservation_transactions"]["schema_profile"],
            "azure.export.reservation_transactions.2023_05_01",
        )
        self.assertEqual(ds_by_name["price_sheet"]["schema_profile"], "azure.export.price_sheet.2023_05_01")
        self.assertEqual(ds_by_name["usage_actual"]["files"][0]["checksum"]["algorithm"], "content_md5")
        self.assertIn(f"{run_id}/handoff.txt", backend.blobs)
        self.assertIn(f"{run_id}/export.log", backend.blobs)

    def test_keep_exports_preserves_temporary_export_definitions(self) -> None:
        backend = FakeAzureBackend()
        rt = backend.make_runtime()
        rc, _, err = run_azure_main(
            [
                "--dest",
                DEST_URI,
                "--months",
                "1",
                "--price-sheet-months",
                "none",
                "--keep-exports",
                "--run-id",
                "run-keep-01",
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
            ],
            rt,
        )
        self.assertEqual(rc, 0, err)
        self.assertEqual(backend.export_deletes, [])
        self.assertEqual(len(backend.exports), 3)

    def test_12_month_concurrent_wave_queueing_for_36_month_window(self) -> None:
        events: List[Tuple[str, str, str]] = []
        backend = FakeAzureBackend()

        orig_run = backend._handle_rest

        def recording_rest(method: str, url: str, body: Optional[Dict[str, Any]]) -> CmdResult:
            if "/providers/Microsoft.CostManagement/exports/" in url:
                tail = url.split("/providers/Microsoft.CostManagement/exports/")[1].split("?")[0]
                if tail.endswith("/run") and method == "POST":
                    exp = tail[: -len("/run")]
                    ym = str(((body or {}).get("timePeriod") or {}).get("from", ""))[:7]
                    if "actual" in exp:
                        events.append(("POST_RUN", exp, ym))
                elif tail.endswith("/runHistory") and method == "GET":
                    exp = tail[: -len("/runHistory")]
                    if "actual" in exp:
                        events.append(("POLL_HISTORY", exp, ""))
            return orig_run(method, url, body)

        backend._handle_rest = recording_rest  # type: ignore[method-assign]
        rt = backend.make_runtime()
        run_id = "run-36m-waves"
        rc, _, err = run_azure_main(
            [
                "--dest",
                DEST_URI,
                "--months",
                "36",
                "--run-id",
                run_id,
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
            ],
            rt,
        )
        self.assertEqual(rc, 0, err)

        # Verify wave separation: 3 waves of 12 months separated by POLL_HISTORY barriers
        actual_post_indices = [(idx, ym) for idx, (kind, _, ym) in enumerate(events) if kind == "POST_RUN"]
        poll_indices = [idx for idx, (kind, _, _) in enumerate(events) if kind == "POLL_HISTORY"]
        self.assertEqual(len(actual_post_indices), 36)
        self.assertGreaterEqual(len(poll_indices), 3)
        # Wave 1 (indices 0..11) must be followed by a poll before Wave 2 (index 12) starts
        wave1_last_post = actual_post_indices[11][0]
        wave2_first_post = actual_post_indices[12][0]
        wave2_last_post = actual_post_indices[23][0]
        wave3_first_post = actual_post_indices[24][0]
        self.assertTrue(
            any(wave1_last_post < p < wave2_first_post for p in poll_indices),
            f"Expected poll barrier between Wave 1 and Wave 2: events={events}",
        )
        self.assertTrue(
            any(wave2_last_post < p < wave3_first_post for p in poll_indices),
            f"Expected poll barrier between Wave 2 and Wave 3: events={events}",
        )

        # MCA default --price-sheet-months annual => latest (2026-11) + -12m (2025-11)
        manifest = _read_staged_json(backend, run_id, "manifest.json")
        assert_valid_manifest_v2(manifest)
        self.assertEqual(len(manifest["actual_coverage"]["covered_months"]), 36)
        ds_by_name = {d["name"]: d for d in manifest["datasets"]}
        ps_periods = sorted(f["period"] for f in ds_by_name["price_sheet"]["files"])
        self.assertEqual(ps_periods, ["2025-11", "2026-11"])
        lim_codes = {lim["code"] for lim in manifest["limitations"]}
        self.assertIn("AZURE_MCA_PRICESHEET_13M_LIMIT", lim_codes)
        self.assertIn("AZURE_PRICESHEET_SNAPSHOT_CADENCE", lim_codes)

    def test_ea_pricesheet_annual_includes_latest_minus_12m_and_minus_24m(self) -> None:
        backend = FakeAzureBackend(
            billing_accounts=[
                {
                    "id": f"/providers/Microsoft.Billing/billingAccounts/{BA_MCA_ID}",
                    "name": BA_MCA_ID,
                    "properties": {
                        "agreementType": "EnterpriseAgreement",
                        "accountType": "Enterprise",
                        "displayName": "Example EA Enrollment",
                    },
                }
            ],
            billing_profiles={},
            billing_subscriptions={BA_MCA_ID: [{"name": SUB_ID, "properties": {}}]},
        )
        rt = backend.make_runtime()
        run_id = "run-ea-36m"
        rc, _, err = run_azure_main(
            [
                "--dest",
                DEST_URI,
                "--months",
                "36",
                "--run-id",
                run_id,
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
            ],
            rt,
        )
        self.assertEqual(rc, 0, err)
        manifest = _read_staged_json(backend, run_id, "manifest.json")
        assert_valid_manifest_v2(manifest)
        ds_by_name = {d["name"]: d for d in manifest["datasets"]}
        ps_periods = sorted(f["period"] for f in ds_by_name["price_sheet"]["files"])
        self.assertEqual(ps_periods, ["2024-11", "2025-11", "2026-11"])
        lim_codes = {lim["code"] for lim in manifest["limitations"]}
        self.assertIn("AZURE_EA_RI_PRICESHEET_CURRENT_ONLY", lim_codes)
        self.assertIn("AZURE_PRICESHEET_SNAPSHOT_CADENCE", lim_codes)

    def test_retries_on_429_qpu_retry_after_5xx_and_rp_cache_lag_400(self) -> None:
        put_attempts = {"count": 0}
        run_attempts = {"count": 0}

        def put_hook(exp_name: str, body: Dict[str, Any]) -> Optional[CmdResult]:
            if "actual" in exp_name and put_attempts["count"] == 0:
                put_attempts["count"] += 1
                return CmdResult(1, "", "ERROR: BadRequest (400): RP Not Registered for Microsoft.CostManagementExports")
            return None

        def run_hook(exp_name: str, ym: str, body: Dict[str, Any]) -> Optional[CmdResult]:
            if "actual" in exp_name:
                run_attempts["count"] += 1
                if run_attempts["count"] == 1:
                    return CmdResult(
                        1,
                        "",
                        "ERROR: 429 TooManyRequests; x-ms-ratelimit-microsoft.costmanagement-qpu-retry-after: 17",
                    )
                if run_attempts["count"] == 2:
                    return CmdResult(1, "", "ERROR: 503 ServiceUnavailable temporarily unavailable")
            return None

        backend = FakeAzureBackend(export_put_hook=put_hook, export_run_hook=run_hook)
        rt = backend.make_runtime()
        run_id = "run-retries-01"
        rc, _, err = run_azure_main(
            [
                "--dest",
                DEST_URI,
                "--months",
                "1",
                "--price-sheet-months",
                "none",
                "--run-id",
                run_id,
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
            ],
            rt,
        )
        self.assertEqual(rc, 0, err)
        # Verify RP cache lag sleep (10s) and exact QPU Retry-After sleep (17s) occurred
        self.assertIn(10.0, rt.sleep_calls)
        self.assertIn(17.0, rt.sleep_calls)
        manifest = _read_staged_json(backend, run_id, "manifest.json")
        assert_valid_manifest_v2(manifest)
        self.assertEqual(manifest["status"], "complete")

    def test_datacopying_and_dataready_non_terminal_polling_with_blobpath_coalescing(self) -> None:
        backend: FakeAzureBackend

        def history_hook(exp_name: str, poll_num: int) -> Optional[List[Dict[str, Any]]]:
            if "actual" not in exp_name:
                return None
            runs = []
            for ym, rec in backend.queued_runs.get(exp_name, {}).items():
                copied = json.loads(json.dumps(rec))
                if poll_num == 1:
                    copied["properties"]["status"] = "Queued"
                elif poll_num == 2:
                    copied["properties"]["status"] = "DataCopying"
                elif poll_num == 3:
                    copied["properties"]["status"] = "DataReady"
                else:
                    copied["properties"]["status"] = "Completed"
                runs.append(copied)
            return runs

        backend = FakeAzureBackend(run_history_hook=history_hook, use_blob_path_field=True)
        rt = backend.make_runtime()
        run_id = "run-poll-states"
        rc, out, err = run_azure_main(
            [
                "--dest",
                DEST_URI,
                "--months",
                "1",
                "--price-sheet-months",
                "none",
                "--run-id",
                run_id,
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
            ],
            rt,
        )
        self.assertEqual(rc, 0, err)
        self.assertIn("DataCopying=", out)
        self.assertIn("DataReady=", out)
        manifest = _read_staged_json(backend, run_id, "manifest.json")
        assert_valid_manifest_v2(manifest)
        ds_actual = next(d for d in manifest["datasets"] if d["name"] == "usage_actual")
        self.assertEqual(ds_actual["file_count"], 1)
        self.assertEqual(ds_actual["row_count"], 42)
        self.assertEqual(ds_actual["files"][0]["checksum"]["algorithm"], "content_md5")

    def test_zero_row_pre_inception_parquet_emits_limitation_and_strict_exit_2(self) -> None:
        backend = FakeAzureBackend(empty_months=["2026-09"])
        rt = backend.make_runtime()
        run_id = "run-pre-inception"
        rc, _, err = run_azure_main(
            [
                "--dest",
                DEST_URI,
                "--months",
                "3",
                "--price-sheet-months",
                "none",
                "--run-id",
                run_id,
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
            ],
            rt,
        )
        self.assertEqual(rc, 0, err)
        manifest = _read_staged_json(backend, run_id, "manifest.json")
        assert_valid_manifest_v2(manifest)
        self.assertEqual(manifest["status"], "partial")
        self.assertEqual(manifest["actual_coverage"]["usage_start_month"], "2026-10")
        self.assertEqual(manifest["actual_coverage"]["usage_end_month"], "2026-11")
        self.assertEqual(manifest["actual_coverage"]["covered_months"], ["2026-10", "2026-11"])
        self.assertEqual(manifest["actual_coverage"]["missing_months"], ["2026-09"])
        lim_codes = {lim["code"]: lim for lim in manifest["limitations"]}
        self.assertIn("AZURE_PRE_INCEPTION_EMPTY_MONTHS", lim_codes)
        self.assertEqual(lim_codes["AZURE_PRE_INCEPTION_EMPTY_MONTHS"]["doc_anchor"], "azure-pre-inception-empty-months")

        # Same scenario under --strict must exit 2
        backend2 = FakeAzureBackend(empty_months=["2026-09"])
        rt2 = backend2.make_runtime()
        rc2, _, _ = run_azure_main(
            [
                "--dest",
                DEST_URI,
                "--months",
                "3",
                "--price-sheet-months",
                "none",
                "--strict",
                "--run-id",
                "run-pre-inception-strict",
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
            ],
            rt2,
        )
        self.assertEqual(rc2, 2)

    def test_trigger_only_then_resume_from_remote_checkpoint_avoids_duplicate_triggers(self) -> None:
        backend = FakeAzureBackend()
        rt1 = backend.make_runtime()
        run_id = "run-resume-01"
        rc1, out1, err1 = run_azure_main(
            [
                "--dest",
                DEST_URI,
                "--months",
                "2",
                "--price-sheet-months",
                "none",
                "--trigger-only",
                "--run-id",
                run_id,
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
            ],
            rt1,
        )
        self.assertEqual(rc1, 0, err1)
        self.assertIn(f"--resume {DEST_URI}/{run_id}", out1)
        self.assertIn(f"{run_id}/checkpoint.json", backend.blobs)
        self.assertNotIn(f"{run_id}/manifest.json", backend.blobs)
        self.assertEqual(backend.poll_counts, {})
        self.assertEqual(backend.export_deletes, [])
        runs_after_trigger = len(backend.export_runs)
        self.assertEqual(runs_after_trigger, 6)  # 3 datasets x 2 months

        # Resume collects queued runs without re-triggering POST .../run
        rt2 = backend.make_runtime()
        rc2, _, err2 = run_azure_main(
            [
                "--resume",
                f"{DEST_URI}/{run_id}",
                "--months",
                "2",
                "--price-sheet-months",
                "none",
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
            ],
            rt2,
        )
        self.assertEqual(rc2, 0, err2)
        self.assertEqual(len(backend.export_runs), runs_after_trigger)
        self.assertEqual(len(backend.export_deletes), 3)
        manifest = _read_staged_json(backend, run_id, "manifest.json")
        assert_valid_manifest_v2(manifest)
        self.assertEqual(manifest["status"], "complete")
        self.assertEqual(manifest["actual_coverage"]["covered_months"], ["2026-10", "2026-11"])

    def test_max_poll_seconds_timeout_keeps_exports_alive_for_resume(self) -> None:
        backend: FakeAzureBackend

        def stuck_history(exp_name: str, poll_num: int) -> Optional[List[Dict[str, Any]]]:
            runs = []
            for rec in backend.queued_runs.get(exp_name, {}).values():
                copied = json.loads(json.dumps(rec))
                copied["properties"]["status"] = "InProgress"
                runs.append(copied)
            return runs

        backend = FakeAzureBackend(run_history_hook=stuck_history)
        rt = backend.make_runtime()
        run_id = "run-timeout-01"
        rc, out, err = run_azure_main(
            [
                "--dest",
                DEST_URI,
                "--months",
                "1",
                "--price-sheet-months",
                "none",
                "--max-poll-seconds",
                "30",
                "--run-id",
                run_id,
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
            ],
            rt,
        )
        self.assertEqual(rc, 0, err)
        self.assertIn("--max-poll-seconds", out)
        self.assertIn(f"--resume {DEST_URI}/{run_id}", out)
        # Export definitions must stay alive when poll times out so --resume can finish
        self.assertEqual(backend.export_deletes, [])
        manifest = _read_staged_json(backend, run_id, "manifest.json")
        assert_valid_manifest_v2(manifest)
        self.assertIn(manifest["status"], ("partial", "blocked"))

    def test_storage_exports_never_invoke_az_role_assignment_create(self) -> None:
        backend = FakeAzureBackend()
        rt = backend.make_runtime()
        rc, _, err = run_azure_main(
            [
                "--dest",
                DEST_URI,
                "--months",
                "1",
                "--price-sheet-months",
                "none",
                "--run-id",
                "run-no-iam-mutate",
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
            ],
            rt,
        )
        self.assertEqual(rc, 0, err)
        for call in rt.cmd_calls:
            self.assertFalse(
                len(call.cmd) >= 4 and call.cmd[:4] == ("az", "role", "assignment", "create"),
                f"Collector must never run az role assignment create: {call.cmd}",
            )

    def test_429_http_retry_after_header_is_honoured_via_http_request(self) -> None:
        run_attempts = {"count": 0}

        def run_hook(exp_name: str, ym: str, body: Dict[str, Any]) -> Optional[HttpResponse]:
            if "actual" in exp_name:
                run_attempts["count"] += 1
                if run_attempts["count"] == 1:
                    # Body intentionally has NO retry-after number; only the HTTP header carries it
                    return HttpResponse(
                        429,
                        b'{"error":{"code":"TooManyRequests","message":"Rate limited"}}',
                        {"Retry-After": "23"},
                    )
            return None

        backend = FakeAzureBackend(export_run_hook=run_hook)
        rt = backend.make_runtime()
        run_id = "run-http-retry-after"
        rc, _, err = run_azure_main(
            [
                "--dest",
                DEST_URI,
                "--months",
                "1",
                "--price-sheet-months",
                "none",
                "--run-id",
                run_id,
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
            ],
            rt,
        )
        self.assertEqual(rc, 0, err)
        self.assertIn(23.0, rt.sleep_calls)
        export_http_calls = [c for c in rt.http_calls if "/providers/Microsoft.CostManagement/exports/" in c.url]
        self.assertTrue(export_http_calls, "Expected Cost Management export calls to go through runtime.http_request")
        self.assertTrue(
            any(
                (c.headers or {}).get("Authorization", "").startswith("Bearer ")
                for c in export_http_calls
            )
        )

    def test_failed_timeout_and_trigger_failed_months_not_checkpointed_and_retried_on_resume(self) -> None:
        trigger_fail_once = {"done": False}

        def run_hook(exp_name: str, ym: str, body: Dict[str, Any]) -> Optional[HttpResponse]:
            if "actual" in exp_name and ym == "2026-09" and not trigger_fail_once["done"]:
                trigger_fail_once["done"] = True
                return HttpResponse(400, b'{"error":{"code":"BadRequest","message":"Transient trigger failure"}}')
            return None

        backend = FakeAzureBackend(
            export_run_hook=run_hook,
            failed_months=["2026-10"],
            timeout_months=["2026-11"],
        )
        rt1 = backend.make_runtime()
        run_id = "run-retry-failures"
        rc1, _, err1 = run_azure_main(
            [
                "--dest",
                DEST_URI,
                "--months",
                "3",
                "--price-sheet-months",
                "none",
                "--run-id",
                run_id,
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
            ],
            rt1,
        )
        self.assertEqual(rc1, 0, err1)
        cp = _read_staged_json(backend, run_id, "checkpoint.json")
        actual_done = cp["completed"].get("usage_actual", {})
        for failed_ym in ("2026-09", "2026-10", "2026-11"):
            self.assertNotIn(
                failed_ym,
                actual_done,
                f"Failed/timed-out month {failed_ym} must NEVER be checkpointed in completed",
            )
        m1 = _read_staged_json(backend, run_id, "manifest.json")
        assert_valid_manifest_v2(m1)
        self.assertEqual(m1["status"], "partial")
        actual_gaps = [g for g in m1["coverage_gaps"] if g["dataset"] == "usage_actual"]
        self.assertTrue(actual_gaps)
        self.assertEqual(sorted(actual_gaps[0]["missing_months"]), ["2026-09", "2026-10", "2026-11"])

        # Clear transient backend failures and resume: all 3 months must be retried and complete
        backend.failed_months.clear()
        backend.timeout_months.clear()
        rt2 = backend.make_runtime()
        rc2, _, err2 = run_azure_main(
            [
                "--resume",
                f"{DEST_URI}/{run_id}",
                "--months",
                "3",
                "--price-sheet-months",
                "none",
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
            ],
            rt2,
        )
        self.assertEqual(rc2, 0, err2)
        m2 = _read_staged_json(backend, run_id, "manifest.json")
        assert_valid_manifest_v2(m2)
        self.assertEqual(m2["status"], "complete")
        self.assertEqual(m2["actual_coverage"]["covered_months"], ["2026-09", "2026-10", "2026-11"])

    def test_unreadable_or_missing_row_count_native_manifest_is_failed_retryable_never_empty_data(self) -> None:
        backend = FakeAzureBackend(
            corrupt_manifest_months=["2026-09"],
            missing_row_count_months=["2026-10"],
        )
        rt1 = backend.make_runtime()
        run_id = "run-bad-native-manifest"
        rc1, _, err1 = run_azure_main(
            [
                "--dest",
                DEST_URI,
                "--months",
                "3",
                "--price-sheet-months",
                "none",
                "--run-id",
                run_id,
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
            ],
            rt1,
        )
        self.assertEqual(rc1, 0, err1)
        cp = _read_staged_json(backend, run_id, "checkpoint.json")
        actual_done = cp["completed"].get("usage_actual", {})
        self.assertNotIn("2026-09", actual_done)
        self.assertNotIn("2026-10", actual_done)
        self.assertIn("2026-11", actual_done)

        m1 = _read_staged_json(backend, run_id, "manifest.json")
        assert_valid_manifest_v2(m1)
        self.assertEqual(m1["status"], "partial")
        lim_codes = {lim["code"] for lim in m1["limitations"]}
        self.assertNotIn("AZURE_PRE_INCEPTION_EMPTY_MONTHS", lim_codes)
        actual_ds = next(d for d in m1["datasets"] if d["name"] == "usage_actual")
        self.assertEqual(actual_ds["status"], "partial")
        actual_gaps = [g for g in m1["coverage_gaps"] if g["dataset"] == "usage_actual"]
        self.assertEqual(sorted(actual_gaps[0]["missing_months"]), ["2026-09", "2026-10"])
        self.assertTrue(actual_gaps[0]["backfillable"])

        # Fix manifests on backend and --resume: must retry and succeed
        backend.corrupt_manifest_months.clear()
        backend.missing_row_count_months.clear()
        rt2 = backend.make_runtime()
        rc2, _, err2 = run_azure_main(
            [
                "--resume",
                f"{DEST_URI}/{run_id}",
                "--months",
                "3",
                "--price-sheet-months",
                "none",
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
            ],
            rt2,
        )
        self.assertEqual(rc2, 0, err2)
        m2 = _read_staged_json(backend, run_id, "manifest.json")
        assert_valid_manifest_v2(m2)
        self.assertEqual(m2["status"], "complete")
        self.assertEqual(m2["actual_coverage"]["covered_months"], ["2026-09", "2026-10", "2026-11"])

    def test_manifest_file_paths_are_run_relative_and_snapshot_periods_are_as_of_month(self) -> None:
        backend = FakeAzureBackend()
        rt = backend.make_runtime()
        prefix = "custom-prefix/sub"
        run_id = "run-relpath-01"
        dest_with_prefix = f"{DEST_URI}/{prefix}"
        rc, _, err = run_azure_main(
            [
                "--dest",
                dest_with_prefix,
                "--months",
                "1",
                "--price-sheet-months",
                "none",
                "--run-id",
                run_id,
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
            ],
            rt,
        )
        self.assertEqual(rc, 0, err)
        manifest = json.loads(backend.blobs[f"{prefix}/{run_id}/manifest.json"].decode("utf-8"))
        assert_valid_manifest_v2(manifest)
        for ds in manifest["datasets"]:
            for fobj in ds["files"]:
                self.assertTrue(
                    fobj["path"].startswith("datasets/"),
                    f"Dataset {ds['name']} file path must be run-relative (start with 'datasets/'), got {fobj['path']!r}",
                )
                self.assertNotIn(prefix, fobj["path"])
                self.assertNotIn(run_id, fobj["path"])
                self.assertIsNotNone(
                    fobj["period"],
                    f"Dataset {ds['name']} file period must not be None (expected YYYY-MM)",
                )
                self.assertRegex(fobj["period"], r"^\d{4}-(0[1-9]|1[0-2])$")
                # Confirm the staged blob actually exists at <prefix>/<run_id>/<path>
                self.assertIn(f"{prefix}/{run_id}/{fobj['path']}", backend.blobs)
        inv = next(d for d in manifest["datasets"] if d["name"] == "commitment_inventory")
        self.assertEqual(inv["files"][0]["period"], "2026-12")
        util = next(d for d in manifest["datasets"] if d["name"] == "commitment_utilization")
        self.assertEqual(util["files"][0]["period"], "2026-12")


if __name__ == "__main__":
    unittest.main()
