# SPDX-License-Identifier: Apache-2.0
#
# Copyright 2026 Intellibold. All rights reserved.
#
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

"""Anchor-parity and template validator for public Customer-facing LIMITATIONS.md."""

import re
from collections import Counter
from pathlib import Path
from typing import Dict, List, Tuple, Union

from tests.harness.registries import (
    ALL_DOC_ANCHORS,
    LIMITATION_REGISTRY,
    PROVIDER_DOC_ANCHORS,
)

_ANCHOR_RE = re.compile(r'<a\s+id="([a-z0-9-]+)"\s*></a>')

_REQUIRED_SECTIONS: Tuple[str, ...] = (
    "Cross-Hyperscaler Rules",
    "Microsoft Azure",
    "Google Cloud Platform",
    "Amazon Web Services",
)

_REQUIRED_TEMPLATE_FIELDS: Tuple[str, ...] = (
    "Code",
    "Severity",
    "Dataset",
    "Why it happens",
    "Remediation / Backfill",
)

# Private / internal Intellibold Fabric or negotiation terms that must never
# appear in public Customer-facing LIMITATIONS.md.
_FORBIDDEN_INTERNAL_TERMS: Tuple[str, ...] = (
    "OneLake",
    "Microsoft Fabric",
    "03_azure_ingestion",
    "Analysis Recipe",
    "Golden Case",
    "Book of Tests",
    "Founder IP",
)


def extract_doc_anchors(markdown_text: str) -> List[str]:
    """Return all explicit `<a id="..."></a>` anchor slugs in document order."""
    return _ANCHOR_RE.findall(markdown_text)


def _split_anchor_blocks(markdown_text: str) -> Dict[str, str]:
    matches = list(_ANCHOR_RE.finditer(markdown_text))
    blocks: Dict[str, str] = {}
    for idx, match in enumerate(matches):
        slug = match.group(1)
        start = match.end()
        end = matches[idx + 1].start() if idx + 1 < len(matches) else len(markdown_text)
        blocks[slug] = markdown_text[start:end]
    return blocks


def validate_limitations_doc(limitations_path: Union[str, Path]) -> List[str]:
    """Validate LIMITATIONS.md against the canonical 34-anchor / 33-code registry."""
    path = Path(limitations_path)
    text = path.read_text(encoding="utf-8")
    errors: List[str] = []

    if "SPDX-License-Identifier: Apache-2.0" not in text:
        errors.append(f"{path.name}: missing 'SPDX-License-Identifier: Apache-2.0' header")

    for section in _REQUIRED_SECTIONS:
        if f"## {section}" not in text:
            errors.append(f"{path.name}: missing required section '## {section}'")

    anchors = extract_doc_anchors(text)
    counts = Counter(anchors)
    duplicates = sorted(slug for slug, count in counts.items() if count > 1)
    if duplicates:
        errors.append(f"{path.name}: duplicate anchors found: {duplicates}")

    found_set = set(anchors)
    missing_anchors = sorted(ALL_DOC_ANCHORS - found_set)
    extra_anchors = sorted(found_set - ALL_DOC_ANCHORS)
    if missing_anchors:
        errors.append(f"{path.name}: missing canonical anchors ({len(missing_anchors)}): {missing_anchors}")
    if extra_anchors:
        errors.append(f"{path.name}: unexpected non-canonical anchors ({len(extra_anchors)}): {extra_anchors}")

    blocks = _split_anchor_blocks(text)
    for code, spec in sorted(LIMITATION_REGISTRY.items()):
        block = blocks.get(spec.doc_anchor)
        if block is None:
            continue
        if code not in block:
            errors.append(
                f"{path.name}: canonical code {code!r} not documented under anchor {spec.doc_anchor!r}"
            )
        if spec.severity not in block:
            errors.append(
                f"{path.name}: severity {spec.severity!r} not documented under anchor {spec.doc_anchor!r}"
            )

    for anchor in sorted(PROVIDER_DOC_ANCHORS):
        block = blocks.get(anchor)
        if block is None:
            continue
        for field_name in _REQUIRED_TEMPLATE_FIELDS:
            if f"**{field_name}:**" not in block:
                errors.append(
                    f"{path.name}: anchor {anchor!r} missing uniform template field '**{field_name}:**'"
                )

    for term in _FORBIDDEN_INTERNAL_TERMS:
        if re.search(re.escape(term), text, re.IGNORECASE):
            errors.append(
                f"{path.name}: forbidden internal/private term {term!r} found in public Customer-facing doc"
            )

    return errors
