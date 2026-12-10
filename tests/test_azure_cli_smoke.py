# SPDX-License-Identifier: Apache-2.0
#
# Copyright 2026 Intellibold. All rights reserved.
#
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

"""Black-box bash smoke tests and CLI contract tests for scripts/azure_collect.sh."""

import contextlib
import io
import subprocess
import tempfile
import unittest
from pathlib import Path

from tests.harness import FakeRuntime, load_embedded_python

REPO_ROOT = Path(__file__).resolve().parent.parent
AZURE_SCRIPT = REPO_ROOT / "scripts" / "azure_collect.sh"


def _run_bash(*args: str) -> subprocess.CompletedProcess:
    with tempfile.TemporaryDirectory() as tmpdir:
        return subprocess.run(
            ["bash", str(AZURE_SCRIPT), *args],
            cwd=tmpdir,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=15,
            check=False,
        )


def _call_main(argv, runtime=None):
    mod = load_embedded_python(AZURE_SCRIPT)
    stdout_buf = io.StringIO()
    stderr_buf = io.StringIO()
    with contextlib.redirect_stdout(stdout_buf), contextlib.redirect_stderr(stderr_buf):
        rc = mod.main(list(argv), runtime if runtime is not None else FakeRuntime())
    return rc, stdout_buf.getvalue(), stderr_buf.getvalue()


class AzureBashSmokeTest(unittest.TestCase):
    def test_script_has_apache_spdx_header_and_no_prototype_banner(self) -> None:
        text = AZURE_SCRIPT.read_text(encoding="utf-8")
        self.assertIn("SPDX-License-Identifier: Apache-2.0", text)
        self.assertNotIn("THROWAWAY PROTOTYPE", text)
        self.assertNotIn("azure_collect_v2_prototype.sh", text)

    def test_bash_version_exits_zero_with_2_0_0(self) -> None:
        res = _run_bash("--version")
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertIn("azure_collect.sh", res.stdout)
        self.assertIn("2.0.0", res.stdout)

    def test_bash_help_lists_unified_and_azure_flags(self) -> None:
        res = _run_bash("--help")
        self.assertEqual(res.returncode, 0, res.stderr)
        for flag in (
            "--months",
            "--start-month",
            "--end-month",
            "--include-current-month",
            "--mode",
            "--dest",
            "--scope",
            "--run-id",
            "--resume",
            "--force-direct",
            "--out",
            "--customer-id",
            "--dry-run",
            "--non-interactive",
            "--skip-disclaimer",
            "--skip-acl-review",
            "--allow-channel-partner",
            "--strict",
            "--keep-exports",
            "--price-sheet-months",
            "--trigger-only",
            "--max-poll-seconds",
            "--verbose",
            "--version",
        ):
            self.assertIn(flag, res.stdout, f"--help missing flag {flag}")

    def test_bash_legacy_positional_args_exit_2_with_translated_command(self) -> None:
        res = _run_bash(
            "00000000-0000-0000-0000-000000000000",
            "90",
            "acme-corp",
            "examplestorage:ico-exports/prefix",
        )
        self.assertEqual(res.returncode, 2)
        self.assertIn("bash azure_collect.sh", res.stderr)
        self.assertIn("--months 3", res.stderr)
        self.assertIn("--customer-id acme-corp", res.stderr)
        self.assertIn("--scope /subscriptions/00000000-0000-0000-0000-000000000000", res.stderr)
        self.assertIn("--dest examplestorage:ico-exports/prefix", res.stderr)

    def test_bash_non_interactive_without_skip_disclaimer_exits_2(self) -> None:
        res = _run_bash("--non-interactive")
        self.assertEqual(res.returncode, 2)
        self.assertIn("--skip-disclaimer", res.stderr)


class AzureCliValidationTest(unittest.TestCase):
    def test_seam_version_and_help(self) -> None:
        rc, out, _ = _call_main(["--version"])
        self.assertEqual(rc, 0)
        self.assertIn("2.0.0", out)

        rc, out, _ = _call_main(["--help"])
        self.assertEqual(rc, 0)
        self.assertIn("--price-sheet-months", out)

    def test_seam_rejects_invalid_flags_and_values_with_exit_2(self) -> None:
        for bad_argv in (
            ["--unknown-flag"],
            ["--mode", "invalid"],
            ["--price-sheet-months", "weekly"],
            ["--months", "not-a-number"],
            ["--months", "0"],
            ["--max-poll-seconds", "-5"],
            ["--start-month", "2025-13", "--non-interactive", "--skip-disclaimer"],
            ["--start-month", "2025-06", "--end-month", "2025-01", "--non-interactive", "--skip-disclaimer"],
            ["--resume", "no-slash-here", "--non-interactive", "--skip-disclaimer"],
            ["all", "90", "acme"],
            ["--non-interactive"],
        ):
            rc, _, err = _call_main(bad_argv)
            self.assertEqual(rc, 2, f"Expected exit 2 for {bad_argv!r}, got {rc} (stderr={err!r})")


if __name__ == "__main__":
    unittest.main()
