# SPDX-License-Identifier: Apache-2.0
#
# Copyright 2026 Intellibold. All rights reserved.
#
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

"""Static repository contract tests enforced on every PR in CI."""

import unittest
from pathlib import Path

from tests.harness import (
    SCHEMA_PROFILES,
    lint_repo_privacy,
    validate_limitations_doc,
)

REPO_ROOT = Path(__file__).resolve().parent.parent


class RepoContractsTest(unittest.TestCase):
    def test_limitations_doc_matches_canonical_registry(self) -> None:
        limitations_path = REPO_ROOT / "LIMITATIONS.md"
        self.assertTrue(limitations_path.is_file(), "LIMITATIONS.md must exist at repository root")
        errors = validate_limitations_doc(limitations_path)
        self.assertEqual(errors, [], "LIMITATIONS.md contract violations:\n- " + "\n- ".join(errors))

    def test_repo_passes_privacy_lint(self) -> None:
        findings = lint_repo_privacy(REPO_ROOT)
        self.assertEqual(findings, [], "Privacy lint findings:\n- " + "\n- ".join(findings))

    def test_manifest_schema_doc_covers_all_20_schema_profiles(self) -> None:
        path = REPO_ROOT / "MANIFEST_SCHEMA.md"
        self.assertTrue(path.is_file(), "MANIFEST_SCHEMA.md must exist at repository root")
        text = path.read_text(encoding="utf-8")
        self.assertIn("SPDX-License-Identifier: Apache-2.0", text)
        self.assertIn('"2.0"', text)
        missing = sorted(p for p in SCHEMA_PROFILES if p not in text)
        self.assertEqual(missing, [], f"MANIFEST_SCHEMA.md missing schema_profile IDs: {missing}")

    def test_testing_doc_covers_tier1_tier2_and_extension_contract(self) -> None:
        path = REPO_ROOT / "TESTING.md"
        self.assertTrue(path.is_file(), "TESTING.md must exist at repository root")
        text = path.read_text(encoding="utf-8")
        self.assertIn("SPDX-License-Identifier: Apache-2.0", text)
        for required in ("Tier 1", "Tier 2", "FakeRuntime", "load_embedded_python", "bridge/"):
            self.assertIn(required, text, f"TESTING.md must document {required!r}")

    def test_readme_documents_v1_fallback_tag_and_v2_storage_first(self) -> None:
        text = (REPO_ROOT / "README.md").read_text(encoding="utf-8")
        self.assertIn("v1.0.0", text)
        self.assertIn("LIMITATIONS.md", text)
        self.assertIn("MANIFEST_SCHEMA.md", text)
        self.assertIn("TESTING.md", text)


if __name__ == "__main__":
    unittest.main()
