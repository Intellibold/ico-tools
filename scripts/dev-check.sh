#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
#
# Copyright 2026 Intellibold. All rights reserved.
#
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.
#
# dev-check.sh — Run all local Tier 1 verification checks using uv.
#
# Executes:
#   1. bash -n syntax check on scripts/*.sh
#   2. shellcheck on scripts/*.sh (via uv tool run shellcheck-py)
#   3. Stdlib unittest suite and privacy lint on Python 3.9 and 3.12
#   4. Operator bridge pytest suite on Python 3.12
#
# Installs uv via its official installer if not already on PATH. Does not add
# uv or any virtual environments to the repository.

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

ensure_uv() {
  export PATH="${HOME}/.local/bin:${HOME}/.cargo/bin:${PATH}"
  if command -v uv >/dev/null 2>&1; then
    return 0
  fi
  echo "==> Installing uv via official installer (https://astral.sh/uv/install.sh)..."
  if ! command -v curl >/dev/null 2>&1; then
    echo "ERROR: curl is required to install uv automatically. Install uv manually: https://docs.astral.sh/uv/getting-started/installation/" >&2
    exit 1
  fi
  curl -LsSf https://astral.sh/uv/install.sh | sh
  export PATH="${HOME}/.local/bin:${HOME}/.cargo/bin:${PATH}"
  if ! command -v uv >/dev/null 2>&1; then
    echo "ERROR: uv installation completed but 'uv' is still not on PATH." >&2
    exit 1
  fi
}

ensure_uv

shopt -s nullglob
scripts=(scripts/*.sh)
if [[ ${#scripts[@]} -eq 0 ]]; then
  echo "ERROR: No shell scripts found under scripts/*.sh" >&2
  exit 1
fi

echo "==> [1/4] Checking bash syntax (bash -n)..."
for script in "${scripts[@]}"; do
  echo "  bash -n $script"
  bash -n "$script"
done

echo "==> [2/4] Running ShellCheck via uv (shellcheck-py)..."
uv tool run --from shellcheck-py shellcheck "${scripts[@]}"

echo "==> [3/4] Running stdlib unittest suite and privacy lint on Python 3.9 and 3.12..."
for pyver in 3.9 3.12; do
  echo "  --- Python ${pyver} ---"
  uv run --python "$pyver" --no-project -- python -m unittest discover -s tests -v
  uv run --python "$pyver" --no-project -- python -m tests.privacy_lint .
done

echo "==> [4/4] Running operator bridge pytest suite on Python 3.12..."
(
  cd "${REPO_ROOT}/bridge"
  uv run --python 3.12 --no-project --reinstall-package ico-bridge --with "${REPO_ROOT}/bridge[dev]" -- pytest -v
)

echo "==> All local Tier 1 checks passed."
