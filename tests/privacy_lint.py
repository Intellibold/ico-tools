# SPDX-License-Identifier: Apache-2.0
#
# Copyright 2026 Intellibold. All rights reserved.
#
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

"""CLI entrypoint for running the repository privacy regex lint."""

import sys
from pathlib import Path

from tests.harness.privacy import lint_repo_privacy


def main(argv=None) -> int:
    args = sys.argv[1:] if argv is None else list(argv)
    root = Path(args[0]) if args else Path(".")
    findings = lint_repo_privacy(root)
    if findings:
        for item in findings:
            print(item, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
