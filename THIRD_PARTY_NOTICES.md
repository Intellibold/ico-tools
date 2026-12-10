<!--
SPDX-License-Identifier: Apache-2.0

Copyright 2026 Intellibold. All rights reserved.

Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.
-->

# Third-Party Notices

This repository may use or reference third-party software, SDKs, command-line tools, documentation samples, or cloud provider APIs.

Each third-party component remains subject to its own license terms. Nothing in this repository changes the license terms of third-party components.

## Dependency inventory

Maintain this table as dependencies are added.

> **Scope note:** All Python packages below are strictly isolated to the optional operator-side `bridge/` package (`bridge/pyproject.toml`). The **Customer**-facing collectors in `scripts/` remain 100% zero-`pip` (Python stdlib + cloud CLIs only).

| Component | Purpose | Version | License | Source |
| --- | --- | --- | --- | --- |
| DuckDB (`duckdb`) | Runtime bounded-memory Parquet/CSV streaming SQL engine for optional operator `bridge/` CLI | `>=1.1.0` | MIT | https://github.com/duckdb/duckdb |
| PyArrow (`pyarrow`) | Dev/test only (`bridge[dev]`): generates synthetic legacy `INT96` Parquet test fixtures | `>=17.0` | Apache-2.0 | https://github.com/apache/arrow |
| pytest (`pytest`) | Dev/test only (`bridge[dev]`): contract and streaming test runner for `bridge/` | `>=8.0` | MIT | https://github.com/pytest-dev/pytest |
| setuptools (`setuptools`) | Build backend (`bridge/pyproject.toml`, PEP 517) | `>=77.0` | MIT | https://github.com/pypa/setuptools |

## Cloud provider SDKs and tools

If this repository uses SDKs or tools from cloud providers, list them here before publishing production-ready releases.

| Provider | Component | License | Notes |
| --- | --- | --- | --- |
| Microsoft Azure | To be completed | To be completed | To be completed |
| Amazon Web Services | To be completed | To be completed | To be completed |
| Google Cloud | To be completed | To be completed | To be completed |

## Generated files

Generated billing exports, invoices, pricing files, and customer-specific outputs are not part of this repository and should not be committed.
