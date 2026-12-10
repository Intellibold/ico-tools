# SPDX-License-Identifier: Apache-2.0
#
# Copyright 2026 Intellibold. All rights reserved.
#
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

"""In-memory loader for embedded Python blocks inside single-file bash collectors."""

from pathlib import Path
from types import ModuleType
from typing import Optional, Union

BEGIN_EMBEDDED_PYTHON = "# --- BEGIN EMBEDDED PYTHON ---"
END_EMBEDDED_PYTHON = "# --- END EMBEDDED PYTHON ---"


def extract_embedded_python(script_path: Union[str, Path]) -> str:
    """Return the Python source between BEGIN/END embedded-Python markers."""
    path = Path(script_path)
    lines = path.read_text(encoding="utf-8").splitlines(keepends=True)

    begin_indices = [i for i, line in enumerate(lines) if line.strip() == BEGIN_EMBEDDED_PYTHON]
    end_indices = [i for i, line in enumerate(lines) if line.strip() == END_EMBEDDED_PYTHON]

    if len(begin_indices) != 1 or len(end_indices) != 1:
        raise ValueError(
            f"{path}: expected exactly one '{BEGIN_EMBEDDED_PYTHON}' and one "
            f"'{END_EMBEDDED_PYTHON}' marker (found {len(begin_indices)} begin, {len(end_indices)} end)"
        )

    begin_idx = begin_indices[0]
    end_idx = end_indices[0]
    if end_idx <= begin_idx:
        raise ValueError(
            f"{path}: '{END_EMBEDDED_PYTHON}' (line {end_idx + 1}) must follow "
            f"'{BEGIN_EMBEDDED_PYTHON}' (line {begin_idx + 1})"
        )

    return "".join(lines[begin_idx + 1 : end_idx])


def load_embedded_python(
    script_path: Union[str, Path],
    module_name: Optional[str] = None,
) -> ModuleType:
    """Compile and execute a collector's embedded Python block in a fresh ModuleType."""
    path = Path(script_path)
    source = extract_embedded_python(path)
    name = module_name or f"ico_embedded_{path.stem}"
    module = ModuleType(name)
    module.__file__ = str(path)
    code = compile(source, str(path), "exec")
    exec(code, module.__dict__)  # noqa: S102
    return module
