<!--
SPDX-License-Identifier: Apache-2.0

Copyright 2026 Intellibold. All rights reserved.

Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.
-->

# `ico-bridge` — Operator-Side v2 Streaming Bridge CLI

Optional, strictly isolated Python + DuckDB operator-side CLI that reads `ico-tools` v2 `manifest.json` (`schema_version: "2.0"`) and monthly-partitioned Parquet/CSV exports, validates integrity and **Channel Partner** gates, and emits drop-in legacy v1 CSVs (starting with Azure `03_azure_ingestion` 63-column `ActualCost`-only output) under a strict `< 2 GB` RAM ceiling.

> **Zero-`pip` collector guarantee:** The **Customer**-facing collectors in `../scripts/` never import or depend on `bridge/`. Install `ico-bridge` only on operator workstations or CI runners.

## Install

Requires Python `3.11+` (matching DuckDB's supported Python versions).

```bash
pip install -e ./bridge
# With test dependencies (pytest + pyarrow for INT96 Parquet test fixtures):
pip install -e "./bridge[dev]"
```

## Usage

```bash
ico-bridge \
  --manifest /path/to/run/manifest.json \
  --output-dir /path/to/output \
  [--include-amortized] \
  [--allow-channel-partner] \
  [--memory-limit 1536MB]
```
