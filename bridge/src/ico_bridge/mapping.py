# SPDX-License-Identifier: Apache-2.0
#
# Copyright 2026 Intellibold. All rights reserved.
#
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

"""Loader for the versioned declarative mapping specification."""

from __future__ import annotations

import json
from functools import lru_cache
from importlib import resources
from pathlib import Path
from typing import Any, Dict, Optional

DEFAULT_SPEC_FILENAME: str = "mapping_spec.v1.json"


@lru_cache(maxsize=4)
def _load_packaged_spec(filename: str) -> Dict[str, Any]:
    spec_text = (
        resources.files("ico_bridge.specs")
        .joinpath(filename)
        .read_text(encoding="utf-8")
    )
    return json.loads(spec_text)


def load_mapping_spec(spec_path: Optional[Path] = None) -> Dict[str, Any]:
    """Load the versioned declarative mapping spec (packaged v1 by default).

    Downstream extensions (e.g. GCP and AWS in #39) add entries under
    ``hyperscalers.<provider>`` in ``specs/mapping_spec.v1.json`` and register
    their handler in ``ico_bridge.handlers``.
    """
    if spec_path is not None:
        return json.loads(Path(spec_path).read_text(encoding="utf-8"))
    return _load_packaged_spec(DEFAULT_SPEC_FILENAME)
