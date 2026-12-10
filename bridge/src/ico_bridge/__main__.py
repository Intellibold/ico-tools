# SPDX-License-Identifier: Apache-2.0
#
# Copyright 2026 Intellibold. All rights reserved.
#
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

"""Module entry point for `python -m ico_bridge`."""

from __future__ import annotations

from ico_bridge.cli import main

if __name__ == "__main__":
    raise SystemExit(main())
