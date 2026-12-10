# SPDX-License-Identifier: Apache-2.0
#
# Copyright 2026 Intellibold. All rights reserved.
#
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

"""Hyperscaler handler registry — primary extension point for GCP and AWS (#39)."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, Protocol, Tuple

import duckdb

from ico_bridge.errors import UnsupportedHyperscalerError
from ico_bridge.models import BridgeOptions, HyperscalerResult, ResolvedDataset


@dataclass(frozen=True)
class BridgeContext:
    """Validated runtime context passed by run_bridge to a HyperscalerHandler."""

    manifest: Dict[str, Any]
    manifest_dir: Path
    output_dir: Path
    datasets: Tuple[ResolvedDataset, ...]
    hyperscaler_spec: Dict[str, Any]
    options: BridgeOptions
    con: duckdb.DuckDBPyConnection


class HyperscalerHandler(Protocol):
    """Protocol implemented by each Hyperscaler bridge handler (azure, gcp, aws)."""

    hyperscaler: str

    def run(self, ctx: BridgeContext) -> HyperscalerResult:
        """Transform/validate resolved datasets and emit artifacts into ctx.output_dir."""
        ...


_HANDLERS: Dict[str, HyperscalerHandler] = {}


def register_handler(handler: HyperscalerHandler) -> None:
    """Register a HyperscalerHandler keyed by handler.hyperscaler."""
    _HANDLERS[handler.hyperscaler] = handler


def get_handler(hyperscaler: str) -> HyperscalerHandler:
    """Return the registered handler for hyperscaler or fail fast."""
    handler = _HANDLERS.get(hyperscaler)
    if handler is None:
        supported = ", ".join(sorted(_HANDLERS)) or "(none)"
        raise UnsupportedHyperscalerError(
            f"No bridge handler registered for hyperscaler {hyperscaler!r} "
            f"(currently registered: {supported})."
        )
    return handler


def registered_hyperscalers() -> Tuple[str, ...]:
    """Return sorted hyperscaler keys currently registered."""
    return tuple(sorted(_HANDLERS))


def register_builtin_handlers() -> None:
    """Register built-in Hyperscaler handlers if not already registered."""
    if "azure" not in _HANDLERS:
        from ico_bridge.handlers.azure import AzureBridgeHandler

        register_handler(AzureBridgeHandler())
    if "gcp" not in _HANDLERS:
        from ico_bridge.handlers.gcp import GcpBridgeHandler

        register_handler(GcpBridgeHandler())
    if "aws" not in _HANDLERS:
        from ico_bridge.handlers.aws import AwsBridgeHandler

        register_handler(AwsBridgeHandler())
