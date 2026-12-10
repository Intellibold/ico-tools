# SPDX-License-Identifier: Apache-2.0
#
# Copyright 2026 Intellibold. All rights reserved.
#
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

"""Command-line interface for ico-bridge."""

from __future__ import annotations

import argparse
import sys
from typing import List, Optional

from ico_bridge import __version__
from ico_bridge.errors import BridgeError
from ico_bridge.models import BridgeOptions
from ico_bridge.runner import run_bridge


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="ico-bridge",
        description=(
            "Operator-side DuckDB streaming bridge converting ico-tools v2 "
            "manifests and Parquet exports into legacy v1 CSVs and local "
            "Reconciliation Sign-Off Pack checks."
        ),
    )
    parser.add_argument(
        "--manifest",
        "-m",
        required=True,
        help="Path to v2 manifest.json.",
    )
    parser.add_argument(
        "--output-dir",
        "-o",
        required=True,
        help="Directory where bridge CSV outputs and reconciliation_summary.json are written.",
    )
    parser.add_argument(
        "--include-amortized",
        action="store_true",
        default=False,
        help=(
            "Azure: explicitly emit a separate AmortizedCost v1 CSV in addition "
            "to the default ActualCost-only CSV."
        ),
    )
    parser.add_argument(
        "--allow-channel-partner",
        action="store_true",
        default=False,
        help=(
            "Explicitly acknowledge Channel Partner / pro-forma billing runs "
            "(scope.commercial_pricing_valid: false)."
        ),
    )
    parser.add_argument(
        "--memory-limit",
        default="1536MB",
        help="DuckDB memory_limit ceiling (default: 1536MB; must stay < 2GB).",
    )
    parser.add_argument(
        "--threads",
        type=int,
        default=None,
        help="Optional DuckDB worker thread count.",
    )
    parser.add_argument(
        "--strict",
        action="store_true",
        default=False,
        help="Fail on partial/warning reconciliation conditions.",
    )
    parser.add_argument(
        "--version",
        action="version",
        version=f"%(prog)s {__version__}",
    )
    return parser


def main(argv: Optional[List[str]] = None) -> int:
    parser = build_parser()
    try:
        ns = parser.parse_args(argv)
    except SystemExit as exc:
        return int(exc.code) if isinstance(exc.code, int) else 2

    options = BridgeOptions(
        include_amortized=ns.include_amortized,
        allow_channel_partner=ns.allow_channel_partner,
        memory_limit=ns.memory_limit,
        threads=ns.threads,
        strict=ns.strict,
    )
    try:
        result = run_bridge(ns.manifest, ns.output_dir, options)
    except BridgeError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return exc.exit_code

    print(
        f"ico-bridge complete: hyperscaler={result.hyperscaler} "
        f"outputs={len(result.outputs)} summary={result.summary_path}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
