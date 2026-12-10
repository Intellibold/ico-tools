# SPDX-License-Identifier: Apache-2.0
#
# Copyright 2026 Intellibold. All rights reserved.
#
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

"""Tier 1 seam tests for Azure discovery, Channel Partner gating, BYO pre-flight, and direct guardrails."""

import json
import tempfile
import unittest
from pathlib import Path

from tests.azure_fakes import (
    BA_M365_ID,
    BA_MCA_ID,
    BP_AZURE_ID,
    BP_M365_ID,
    DEST_URI,
    SA_NAME,
    SUB_ID,
    FakeAzureBackend,
    run_azure_main,
)
from tests.harness import assert_valid_manifest_v2


class AzureDiscoveryAndRankingTest(unittest.TestCase):
    def test_ranks_azure_owning_mca_billing_profile_above_m365_only_billing_account(self) -> None:
        backend = FakeAzureBackend(
            billing_accounts=[
                {
                    "id": f"/providers/Microsoft.Billing/billingAccounts/{BA_M365_ID}",
                    "name": BA_M365_ID,
                    "properties": {
                        "agreementType": "MicrosoftCustomerAgreement",
                        "accountType": "Organization",
                        "displayName": "M365 Only Account",
                    },
                },
                {
                    "id": f"/providers/Microsoft.Billing/billingAccounts/{BA_MCA_ID}",
                    "name": BA_MCA_ID,
                    "properties": {
                        "agreementType": "MicrosoftCustomerAgreement",
                        "accountType": "Enterprise",
                        "displayName": "Azure Enterprise MCA",
                    },
                },
            ],
            billing_profiles={
                BA_M365_ID: [
                    {
                        "id": f"/providers/Microsoft.Billing/billingAccounts/{BA_M365_ID}/billingProfiles/{BP_M365_ID}",
                        "name": BP_M365_ID,
                        "properties": {"displayName": "M365 Licenses", "currency": "USD"},
                    }
                ],
                BA_MCA_ID: [
                    {
                        "id": f"/providers/Microsoft.Billing/billingAccounts/{BA_MCA_ID}/billingProfiles/{BP_AZURE_ID}",
                        "name": BP_AZURE_ID,
                        "properties": {"displayName": "Azure Workloads", "currency": "USD"},
                    }
                ],
            },
            billing_subscriptions={
                BA_M365_ID: [],
                BA_MCA_ID: [
                    {
                        "name": SUB_ID,
                        "properties": {
                            "billingProfileId": f"/providers/Microsoft.Billing/billingAccounts/{BA_MCA_ID}/billingProfiles/{BP_AZURE_ID}"
                        },
                    }
                ],
            },
            invoices={
                BP_M365_ID: [],
                BP_AZURE_ID: [{"properties": {"invoicePeriodStartDate": "2025-01-01T00:00:00Z"}}],
            },
        )
        # Interactive TTY user accepts default [1], then declines disclaimer to stop cleanly
        rt = backend.make_runtime(tty=True, prompt_responses=["", "no"])
        rc, out, _ = run_azure_main(
            ["--dest", DEST_URI, "--months", "36", "--skip-acl-review"],
            rt,
        )
        self.assertEqual(rc, 1)  # aborted at disclaimer
        self.assertIn("[1] MCA Billing Profile 'Azure Workloads'", out)
        self.assertIn("[recommended]", out)
        self.assertIn(f"--scope /providers/Microsoft.Billing/billingAccounts/{BA_MCA_ID}/billingProfiles/{BP_AZURE_ID}", out)
        self.assertIn("Equivalent CLI:", out)
        # Zero mutating export calls before disclaimer confirmation
        self.assertEqual(backend.export_puts, [])


class AzureChannelPartnerGateTest(unittest.TestCase):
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

    def test_csp_non_interactive_without_allow_flag_exits_2(self) -> None:
        backend = self._csp_backend()
        rt = backend.make_runtime(tty=False)
        rc, _, err = run_azure_main(
            ["--dest", DEST_URI, "--non-interactive", "--skip-disclaimer", "--skip-acl-review"],
            rt,
        )
        self.assertEqual(rc, 2)
        self.assertIn("--allow-channel-partner", err)
        self.assertEqual(backend.export_puts, [])

    def test_csp_interactive_decline_exits_2(self) -> None:
        backend = self._csp_backend()
        rt = backend.make_runtime(tty=True, prompt_responses=["1", "no"])
        rc, out, _ = run_azure_main(["--dest", DEST_URI, "--skip-disclaimer", "--skip-acl-review"], rt)
        self.assertEqual(rc, 2)
        self.assertIn("commercial_pricing_valid=false", out)
        self.assertEqual(backend.export_puts, [])

    def test_csp_dry_run_emits_valid_v2_manifest_with_critical_limitation(self) -> None:
        backend = self._csp_backend()
        rt = backend.make_runtime(tty=False)
        with tempfile.TemporaryDirectory() as tmpdir:
            report_path = Path(tmpdir) / "dry_run.json"
            rc, _, _ = run_azure_main(
                ["--dest", DEST_URI, "--dry-run", "--out", str(report_path)],
                rt,
            )
            self.assertEqual(rc, 0)
            manifest = json.loads(report_path.read_text(encoding="utf-8"))
            assert_valid_manifest_v2(manifest)
            self.assertEqual(manifest["status"], "dry_run")
            self.assertTrue(manifest["scope"]["is_channel_partner"])
            self.assertFalse(manifest["scope"]["commercial_pricing_valid"])
            codes = {lim["code"]: lim for lim in manifest["limitations"]}
            self.assertIn("AZURE_CSP_COST_VISIBILITY_RETAIL_ONLY", codes)
            self.assertEqual(codes["AZURE_CSP_COST_VISIBILITY_RETAIL_ONLY"]["severity"], "critical")
            self.assertEqual(
                codes["AZURE_CSP_COST_VISIBILITY_RETAIL_ONLY"]["doc_anchor"],
                "azure-csp-cost-visibility-retail-only",
            )


class AzureByoPreflightTest(unittest.TestCase):
    def test_missing_dest_for_36m_exits_2_and_prints_byo_commands_without_creating_storage(self) -> None:
        backend = FakeAzureBackend()
        rt = backend.make_runtime()
        rc, out, _ = run_azure_main(
            ["--months", "36", "--non-interactive", "--skip-disclaimer", "--skip-acl-review"],
            rt,
        )
        self.assertEqual(rc, 2)
        self.assertIn("az storage account create", out)
        self.assertIn("az storage container create", out)
        for call in rt.cmd_calls:
            self.assertNotIn("create", call.cmd[:4], f"Collector must never create storage: {call.cmd}")

    def test_unregistered_rp_blocks_preflight_and_emits_canonical_limitation(self) -> None:
        backend = FakeAzureBackend(rp_state="NotRegistered")
        rt = backend.make_runtime()
        with tempfile.TemporaryDirectory() as tmpdir:
            report_path = Path(tmpdir) / "blocked.json"
            rc, out, _ = run_azure_main(
                ["--dest", DEST_URI, "--dry-run", "--out", str(report_path)],
                rt,
            )
            self.assertEqual(rc, 1)
            self.assertIn("az provider register --namespace Microsoft.CostManagementExports", out)
            manifest = json.loads(report_path.read_text(encoding="utf-8"))
            assert_valid_manifest_v2(manifest)
            self.assertEqual(manifest["status"], "blocked")
            codes = {lim["code"] for lim in manifest["limitations"]}
            self.assertIn("AZURE_RP_NOT_REGISTERED", codes)

    def test_firewalled_storage_without_azure_services_bypass_blocks_preflight(self) -> None:
        backend = FakeAzureBackend(
            storage_accounts=[
                {
                    "name": SA_NAME,
                    "id": f"/subscriptions/{SUB_ID}/resourceGroups/rg-ico-staging/providers/Microsoft.Storage/storageAccounts/{SA_NAME}",
                    "resourceGroup": "rg-ico-staging",
                    "location": "eastus",
                    "minimumTlsVersion": "TLS1_2",
                    "allowBlobPublicAccess": False,
                    "networkRuleSet": {"defaultAction": "Deny", "bypass": "None"},
                }
            ]
        )
        rt = backend.make_runtime()
        rc, out, _ = run_azure_main(["--dest", DEST_URI, "--dry-run"], rt)
        self.assertEqual(rc, 1)
        self.assertIn("AzureServices", out)

    def test_valid_mca_36m_dry_run_produces_valid_v2_manifest_with_mca_pricesheet_limitation(self) -> None:
        backend = FakeAzureBackend()
        rt = backend.make_runtime()
        with tempfile.TemporaryDirectory() as tmpdir:
            report_path = Path(tmpdir) / "ready.json"
            rc, _, _ = run_azure_main(
                ["--dest", DEST_URI, "--months", "36", "--dry-run", "--out", str(report_path)],
                rt,
            )
            self.assertEqual(rc, 0)
            manifest = json.loads(report_path.read_text(encoding="utf-8"))
            assert_valid_manifest_v2(manifest)
            self.assertEqual(manifest["tool"]["version"], "2.0.0")
            self.assertEqual(manifest["status"], "dry_run")
            self.assertTrue(manifest["tool"]["dry_run"])
            codes = {lim["code"] for lim in manifest["limitations"]}
            self.assertIn("AZURE_MCA_PRICESHEET_13M_LIMIT", codes)

    def test_non_interactive_dry_run_without_skip_disclaimer_exits_2(self) -> None:
        backend = FakeAzureBackend()
        rt = backend.make_runtime()
        rc, _, err = run_azure_main(
            ["--dest", DEST_URI, "--non-interactive", "--dry-run"],
            rt,
        )
        self.assertEqual(rc, 2)
        self.assertIn("--skip-disclaimer", err)
        self.assertEqual(rt.cmd_calls, [])

    def test_missing_data_plane_rbac_fails_preflight_with_admin_role_command_and_no_iam_mutation(self) -> None:
        backend = FakeAzureBackend(data_plane_403=True)
        rt = backend.make_runtime()
        rc, out, err = run_azure_main(
            ["--dest", DEST_URI, "--non-interactive", "--skip-disclaimer", "--skip-acl-review"],
            rt,
        )
        self.assertEqual(rc, 1)
        combined = out + "\n" + err
        self.assertIn("Storage Blob Data Contributor", combined)
        self.assertIn("az role assignment create", combined)
        self.assertIn(f"/storageAccounts/{SA_NAME}", combined)
        for call in rt.cmd_calls:
            self.assertFalse(
                len(call.cmd) >= 4 and call.cmd[:4] == ("az", "role", "assignment", "create"),
                f"Collector must never mutate IAM: {call.cmd}",
            )

        # Dry-run also blocks with exit 1 and reports the copy-pasteable command
        rt_dry = backend.make_runtime()
        rc_dry, out_dry, err_dry = run_azure_main(
            ["--dest", DEST_URI, "--dry-run", "--non-interactive", "--skip-disclaimer"],
            rt_dry,
        )
        self.assertEqual(rc_dry, 1)
        self.assertIn("az role assignment create", out_dry + "\n" + err_dry)
        self.assertIn("Storage Blob Data Contributor", out_dry + "\n" + err_dry)


class AzureDirectPreflightGuardrailsTest(unittest.TestCase):
    def test_direct_mode_above_13_months_exits_2_even_with_force_direct(self) -> None:
        backend = FakeAzureBackend()
        rt = backend.make_runtime()
        rc, out, err = run_azure_main(
            [
                "--mode",
                "direct",
                "--months",
                "14",
                "--force-direct",
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
            ],
            rt,
        )
        self.assertEqual(rc, 2)
        self.assertIn("13", err)
        self.assertIn("az storage account create", out)

    def test_direct_mode_low_disk_exits_2_without_force_direct(self) -> None:
        backend = FakeAzureBackend()
        rt = backend.make_runtime(disk_free_bytes=50 * 1024 * 1024)  # 50 MiB < 200 MiB gate
        rc, _, err = run_azure_main(
            [
                "--mode",
                "direct",
                "--months",
                "6",
                "--non-interactive",
                "--skip-disclaimer",
                "--skip-acl-review",
            ],
            rt,
        )
        self.assertEqual(rc, 2)
        self.assertIn("200 MiB", err)

    def test_direct_mode_dry_run_emits_valid_v2_manifest_with_13m_limitation(self) -> None:
        backend = FakeAzureBackend()
        rt = backend.make_runtime()
        with tempfile.TemporaryDirectory() as tmpdir:
            report_path = Path(tmpdir) / "direct_dry_run.json"
            rc, _, _ = run_azure_main(
                ["--mode", "direct", "--months", "6", "--dry-run", "--out", str(report_path)],
                rt,
            )
            self.assertEqual(rc, 0)
            manifest = json.loads(report_path.read_text(encoding="utf-8"))
            assert_valid_manifest_v2(manifest)
            self.assertEqual(manifest["tool"]["mode"], "direct")
            codes = {lim["code"] for lim in manifest["limitations"]}
            self.assertIn("AZURE_READ_ONLY_13M_AND_2GB_LIMIT", codes)


if __name__ == "__main__":
    unittest.main()
