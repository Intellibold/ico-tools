<!--
SPDX-License-Identifier: Apache-2.0

Copyright 2026 Intellibold. All rights reserved.

Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.
-->

# Coding Standards (Reviewer Judgement Rules)

Mechanical contracts live in automated tests—run `bash scripts/dev-check.sh` rather than re-checking them by hand:
- CLI and Channel Partner invariants across `scripts/*_collect.sh`: `tests/test_collector_contract.py`
- Mutating-IAM/storage-provisioning ban, privacy lint, and doc parity: `tests/test_repo_contracts.py`
- Manifest v2 schema and `datasets/<name>/` path rules: `tests/harness/manifest.py`, `bridge/src/ico_bridge/manifest.py`
- Legacy GCP v1 CSV header parity: `bridge/tests/test_gcp_v1_compat.py`

Audit every change against both judgement rules below; report every violation.

## 1. Preserve every spec *enforce* / *fail* / *refuse* gate

Implement any specification requirement stated as *enforce*, *fail*, or *refuse* as a hard failure (non-zero exit or raised error). Keep it hard-failing unless a recorded decision explicitly authorizes downgrading it to a warning or opt-in flag.

- **Why:** Softening a hard gate into a warning or default-pass hides security, pricing-validity, or reconciliation defects behind a green exit `0`.
- **Codebase example:** `scripts/gcp_collect.sh` initially logged warnings when a BYO GCS bucket lacked Uniform Bucket-Level Access or `enforced` Public Access Prevention instead of enforcing them at pre-flight; `bridge/src/ico_bridge/handlers/aws.py` initially hardcoded `status="pass"` on anti-double-counting checks instead of failing on real violations. Both now hard-fail with actionable remediation.

## 2. Checkpoint only verified output; route failures to `coverage_gaps[]`

Mark a unit of work (month, billing period, or export) complete or write it to `checkpoint.json` strictly after verifying its expected output files exist and are valid. Route every failure, missing shard, or unreadable metadata to `coverage_gaps[]` without checkpointing so `--resume` retries it.

- **Why:** Checkpointing unverified or failed work turns transient failures into silent, permanent data loss because `--resume` skips completed entries.
- **Codebase example:** `scripts/aws_collect.sh` previously checkpointed CUR periods when S3 `dataFiles[]` were missing; `scripts/azure_collect.sh` previously recorded `TriggerFailed`/`Failed`/`Timeout` runs and unreadable native manifests in `checkpoint["completed"]`; `scripts/gcp_collect.sh` previously checkpointed a month when GCS listing failed and returned `[]`. All three now verify output files first and leave failed periods uncheckpointed for `--resume`.
