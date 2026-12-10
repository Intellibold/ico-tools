# SPDX-License-Identifier: Apache-2.0
#
# Copyright 2026 Intellibold. All rights reserved.
#
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

"""Thin black-box bash subprocess smoke tests for scripts/gcp_collect.sh."""

import subprocess
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
GCP_SCRIPT = REPO_ROOT / "scripts" / "gcp_collect.sh"


class GcpBashSmokeTest(unittest.TestCase):
    def _run(self, *args: str) -> subprocess.CompletedProcess:
        return subprocess.run(
            ["bash", str(GCP_SCRIPT), *args],
            capture_output=True,
            text=True,
            timeout=15,
        )

    def test_version_flag_prints_2_0_0_and_exits_zero(self) -> None:
        res = self._run("--version")
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertIn("gcp_collect.sh", res.stdout)
        self.assertIn("2.0.0", res.stdout)

    def test_help_flag_prints_usage_and_exits_zero(self) -> None:
        res = self._run("--help")
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertIn("--months", res.stdout)
        self.assertIn("--dest", res.stdout)
        self.assertIn("--resume", res.stdout)
        self.assertIn("--pricing-months", res.stdout)
        self.assertNotIn("THROWAWAY PROTOTYPE", res.stdout)

    def test_legacy_positional_args_exit_2_with_v2_translation(self) -> None:
        res = self._run("012345-6789AB-CDEF01", "example-billing-project", "billing_export", "90", "acme")
        self.assertEqual(res.returncode, 2)
        self.assertIn("--billing-account 012345-6789AB-CDEF01", res.stderr)
        self.assertIn("--project example-billing-project", res.stderr)
        self.assertIn("--dataset billing_export", res.stderr)
        self.assertIn("--customer-id acme", res.stderr)

    def test_non_interactive_without_skip_disclaimer_exits_2(self) -> None:
        res = self._run("--non-interactive", "--project", "example-billing-project")
        self.assertEqual(res.returncode, 2)
        self.assertIn("--skip-disclaimer", res.stderr)


if __name__ == "__main__":
    unittest.main()
