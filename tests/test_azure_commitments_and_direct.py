# SPDX-License-Identifier: Apache-2.0
#
# Copyright 2026 Intellibold. All rights reserved.
#
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

"""Tier 1 seam tests for Azure commitments, 403 RBAC degradation, direct mode, and CSP allowed execution."""

import hashlib
import json
import tempfile
import unittest
from pathlib import Path
from typing import Dict, Optional

from tests.azure_fakes import (
    BA_MCA_ID,
    DEST_URI,
    SUB_ID,
    FakeAzureBackend,
    run_azure_main,
)
from tests.harness import (
    ALL_DOC_ANCHORS,
    LIMITATION_REGISTRY,
    SCHEMA_PROFILES_BY_HYPERSCALER,
    HttpResponse,
    assert_valid_manifest_v2,
)


def _read_staged_json(backend: FakeAzureBackend, run_id: str, filename: str) -> Dict:
    return json.loads(backend.blobs[f"{run_id}/{filename}"].decode("utf-8"))


class AzureCommitmentsTest(unittest.TestCase):
    def test_commitment_inventory_and_utilization_with_13m_cliff_limitation(self) -> None:
        backend = FakeAzureBackend(
            reservation_orders=[{"name": "00000000-0000-0000-0000-000000000000", "properties": {"term": "P1Y"}}],
            reservations=[{"name": "11111111-1111-1111-1111-111111111111", "properties": {"quantity": 2}}],
            savings_plan_orders=[{"name": "22222222-2222-2222-2222-222222222222", "properties": {"term": "P3Y"}}],
            savings_plans=[{"name": "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa", "properties": {"commitment": {"amount": 5.0}}}],
            reservation_summaries=[
                {
                    "properties": {
                        "reservationOrderId": "00000000-0000-0000-0000-000000000000",
                        "reservationId": "11111111-1111-1111-1111-111111111111",
                        "usageDate": "2026-11-01T00:00:00Z",
                        "skuName": "Standard_D4s_v5",
                        "minUtilizationPercentage": 95.0,
                        "avgUtilizationPercentage": 98.5,
                        "maxUtilizationPercentage": 100.0,
                        "utilizedPercentage": 98.5,
                        "reservedHours": 24,
                        "usedHours": 23.6,
                    }
                }
            ],
            benefit_utilization=[
                {
                    "properties": {
                        "benefitOrderId": "22222222-2222-2222-2222-222222222222",
                        "benefitId": "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
                        "usageDate": "2026-11-01T00:00:00Z",
                        "armSkuName": "Compute_Savings_Plan",
                        "minUtilizationPercentage": 90.0,
                        "avgUtilizationPercentage": 96.0,
                        "maxUtilizationPercentage": 100.0,
                    }
                }
            ],
        )
        rt = backend.make_runtime()
        run_id = "run-commit-14m"
        rc, _, err = run_azure_main(
            [
                "--dest",
                DEST_URI,
                "--months",
                "14",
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

        ds_by_name = {d["name"]: d for d in manifest["datasets"]}
        self.assertIn("commitment_inventory", ds_by_name)
        self.assertIn("commitment_utilization", ds_by_name)

        inv = ds_by_name["commitment_inventory"]
        self.assertEqual(inv["schema_profile"], "azure.commitment.inventory.v2")
        self.assertIsNone(inv["billing_basis"])
        self.assertEqual(inv["row_count"], 4)
        self.assertEqual(inv["status"], "complete")
        self.assertEqual(inv["files"][0]["checksum"]["algorithm"], "sha256")

        util = ds_by_name["commitment_utilization"]
        self.assertEqual(util["schema_profile"], "azure.commitment.utilization.v2")
        self.assertEqual(util["billing_basis"], "amortized")
        self.assertEqual(util["status"], "partial")
        self.assertGreater(util["row_count"], 0)
        self.assertEqual(util["window_covered"], {"start_month": "2025-11", "end_month": "2026-11"})

        lim_codes = {lim["code"] for lim in manifest["limitations"]}
        self.assertIn("AZURE_COMMITMENT_API_13M_CLIFF", lim_codes)

    def test_commitment_403_rbac_degrades_gracefully_without_aborting_usage_exports(self) -> None:
        backend = FakeAzureBackend(commitment_403=True)
        rt = backend.make_runtime()
        run_id = "run-commit-403"
        rc, _, err = run_azure_main(
            [
                "--dest",
                DEST_URI,
                "--months",
                "2",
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

        ds_by_name = {d["name"]: d for d in manifest["datasets"]}
        self.assertEqual(ds_by_name["usage_actual"]["status"], "complete")
        self.assertEqual(ds_by_name["usage_amortized"]["status"], "complete")
        self.assertEqual(ds_by_name["commitment_inventory"]["status"], "partial")

        lim_by_code = {lim["code"]: lim for lim in manifest["limitations"]}
        self.assertIn("AZURE_MISSING_TENANT_COMMITMENT_RBAC", lim_by_code)
        self.assertEqual(lim_by_code["AZURE_MISSING_TENANT_COMMITMENT_RBAC"]["severity"], "warning")
        self.assertEqual(
            lim_by_code["AZURE_MISSING_TENANT_COMMITMENT_RBAC"]["doc_anchor"],
            "azure-missing-tenant-commitment-rbac",
        )


class AzureDirectModeExecutionTest(unittest.TestCase):
    def test_direct_mode_downloads_actual_and_amortized_csv_gz_with_429_retry_and_valid_v2_manifest(self) -> None:
        post_calls = {"count": 0}
        poll_calls = {"count": 0}
        csv_body = b"Date,CostInBillingCurrency,Quantity\n2026-10-01,12.34,1\n2026-10-02,56.78,2\n"

        def http_handler(method: str, url: str, *, headers=None, body=None, timeout=None) -> HttpResponse:
            if method == "POST" and "generateCostDetailsReport" in url:
                post_calls["count"] += 1
                if post_calls["count"] == 1:
                    return HttpResponse(
                        429,
                        b'{"error":"TooManyRequests"}',
                        {"x-ms-ratelimit-microsoft.costmanagement-qpu-retry-after": "12"},
                    )
                return HttpResponse(
                    202,
                    b"",
                    {"Location": f"https://management.azure.com/operations/op-{post_calls['count']}"},
                )
            if method == "GET" and "/operations/op-" in url:
                poll_calls["count"] += 1
                if poll_calls["count"] == 1:
                    return HttpResponse(202, b'{"status":"InProgress"}')
                return HttpResponse(
                    200,
                    json.dumps(
                        {
                            "status": "Completed",
                            "manifest": {
                                "blobs": [{"blobLink": "https://downloads.example.com/cost-part-0.csv"}]
                            },
                        }
                    ).encode("utf-8"),
                )
            if method == "GET" and url == "https://downloads.example.com/cost-part-0.csv":
                return HttpResponse(200, csv_body)
            return HttpResponse(404, b'{"error":"not found"}')

        backend = FakeAzureBackend(direct_http_handler=http_handler)
        rt = backend.make_runtime()
        with tempfile.TemporaryDirectory() as tmpdir:
            out_dir = Path(tmpdir) / "direct-run"
            rc, _, err = run_azure_main(
                [
                    "--mode",
                    "direct",
                    "--months",
                    "2",
                    "--out",
                    str(out_dir),
                    "--run-id",
                    "run-direct-01",
                    "--non-interactive",
                    "--skip-disclaimer",
                    "--skip-acl-review",
                ],
                rt,
            )
            self.assertEqual(rc, 0, err)
            self.assertIn(12.0, rt.sleep_calls)

            manifest_path = out_dir / "manifest.json"
            self.assertTrue(manifest_path.is_file())
            self.assertTrue((out_dir / "handoff.txt").is_file())
            self.assertTrue((out_dir / "export.log").is_file())

            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
            assert_valid_manifest_v2(manifest)
            self.assertEqual(manifest["tool"]["mode"], "direct")
            self.assertEqual(manifest["tool"]["version"], "2.0.0")
            self.assertEqual(manifest["actual_coverage"]["covered_months"], ["2026-10", "2026-11"])

            ds_by_name = {d["name"]: d for d in manifest["datasets"]}
            self.assertEqual(ds_by_name["usage_actual"]["schema_profile"], "azure.direct.actual_cost.v2")
            self.assertEqual(ds_by_name["usage_amortized"]["schema_profile"], "azure.direct.amortized_cost.v2")
            self.assertEqual(ds_by_name["usage_actual"]["row_count"], 4)  # 2 months x 2 data rows

            # Verify sha256 matches actual local .csv.gz bytes on disk
            first_file = ds_by_name["usage_actual"]["files"][0]
            disk_bytes = (out_dir / first_file["path"]).read_bytes()
            self.assertEqual(first_file["checksum"]["algorithm"], "sha256")
            self.assertEqual(first_file["checksum"]["value"], hashlib.sha256(disk_bytes).hexdigest())

            lim_codes = {lim["code"] for lim in manifest["limitations"]}
            self.assertIn("AZURE_READ_ONLY_13M_AND_2GB_LIMIT", lim_codes)


class AzureChannelPartnerAllowedRunTest(unittest.TestCase):
    def _csp_backend(self) -> FakeAzureBackend:
        return FakeAzureBackend(
            billing_accounts=[
                {
                    "id": f"/providers/Microsoft.Billing/billingAccounts/{BA_MCA_ID}",
                    "name": BA_MCA_ID,
                    "properties": {
                        "agreementType": "MicrosoftPartnerAgreement",
                        "accountType": "Partner",
                        "displayName": "Partner CSP Account",
                    },
                }
            ],
            billing_profiles={},
            billing_subscriptions={BA_MCA_ID: [{"name": SUB_ID, "properties": {}}]},
            subscription_quotas={SUB_ID: "CSP_2015-05-01"},
        )

    def test_channel_partner_allowed_run_sets_partial_and_strict_exits_2(self) -> None:
        backend = self._csp_backend()
        rt = backend.make_runtime()
        run_id = "run-csp-allowed"
        rc, _, err = run_azure_main(
            [
                "--dest",
                DEST_URI,
                "--months",
                "1",
                "--allow-channel-partner",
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
        self.assertTrue(manifest["scope"]["is_channel_partner"])
        self.assertFalse(manifest["scope"]["commercial_pricing_valid"])
        lim_codes = {lim["code"]: lim for lim in manifest["limitations"]}
        self.assertIn("AZURE_CSP_COST_VISIBILITY_RETAIL_ONLY", lim_codes)
        self.assertEqual(lim_codes["AZURE_CSP_COST_VISIBILITY_RETAIL_ONLY"]["severity"], "critical")

        # Under --strict, CSP run exits 2 because status is partial (commercial_pricing_valid=false)
        backend2 = self._csp_backend()
        rt2 = backend2.make_runtime()
        rc2, _, _ = run_azure_main(
            [
                "--dest",
                DEST_URI,
                "--months",
                "1",
                "--allow-channel-partner",
                "--strict",
                "--run-id",
                "run-csp-strict",
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
            ],
            rt2,
        )
        self.assertEqual(rc2, 2)


class AzureCanonicalRegistryAlignmentTest(unittest.TestCase):
    def test_all_8_canonical_azure_schema_profiles_and_9_limitations_are_covered(self) -> None:
        # Collect all emitted schema_profiles across storage + direct runs
        emitted_profiles = set()

        # 1. Storage run (MCA with PriceSheet + commitments)
        backend_storage = FakeAzureBackend()
        rt1 = backend_storage.make_runtime()
        rc1, _, err1 = run_azure_main(
            [
                "--dest",
                DEST_URI,
                "--months",
                "1",
                "--price-sheet-months",
                "all",
                "--run-id",
                "run-profiles-storage",
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
            ],
            rt1,
        )
        self.assertEqual(rc1, 0, err1)
        m1 = _read_staged_json(backend_storage, "run-profiles-storage", "manifest.json")
        assert_valid_manifest_v2(m1)
        emitted_profiles.update(d["schema_profile"] for d in m1["datasets"])

        # 2. Direct run
        def http_ok(method: str, url: str, *, headers=None, body=None, timeout=None) -> HttpResponse:
            if method == "POST":
                return HttpResponse(202, b"", {"Location": "https://management.azure.com/ops/1"})
            if "/ops/1" in url:
                return HttpResponse(
                    200,
                    json.dumps(
                        {"status": "Completed", "manifest": {"blobs": [{"blobLink": "https://dl.example.com/a.csv"}]}}
                    ).encode("utf-8"),
                )
            return HttpResponse(200, b"Date,CostInBillingCurrency\n2026-11-01,1.0\n")

        backend_direct = FakeAzureBackend(direct_http_handler=http_ok)
        rt2 = backend_direct.make_runtime()
        with tempfile.TemporaryDirectory() as tmpdir:
            rc2, _, err2 = run_azure_main(
                [
                    "--mode",
                    "direct",
                    "--months",
                    "1",
                    "--out",
                    tmpdir,
                    "--run-id",
                    "run-profiles-direct",
                    "--non-interactive",
                    "--skip-disclaimer",
                    "--skip-acl-review",
                ],
                rt2,
            )
            self.assertEqual(rc2, 0, err2)
            m2 = json.loads((Path(tmpdir) / "manifest.json").read_text(encoding="utf-8"))
            assert_valid_manifest_v2(m2)
            emitted_profiles.update(d["schema_profile"] for d in m2["datasets"])

        self.assertEqual(emitted_profiles, set(SCHEMA_PROFILES_BY_HYPERSCALER["azure"]))

        # Verify every Azure limitation spec in LIMITATION_REGISTRY has a valid anchor in ALL_DOC_ANCHORS
        azure_specs = [spec for spec in LIMITATION_REGISTRY.values() if spec.hyperscaler == "azure"]
        self.assertEqual(len(azure_specs), 9)
        for spec in azure_specs:
            self.assertIn(spec.doc_anchor, ALL_DOC_ANCHORS)


if __name__ == "__main__":
    unittest.main()
