# SPDX-License-Identifier: Apache-2.0
#
# Copyright 2026 Intellibold. All rights reserved.
#
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

"""Privacy regex linter catching accidental Customer/sandbox identifiers or secrets."""

import re
import sys
from pathlib import Path
from typing import FrozenSet, Iterable, List, Tuple, Union

from tests.harness.loader import BEGIN_EMBEDDED_PYTHON

_AWS_ACCESS_KEY_RE = re.compile(r"\b(?:AKIA|ASIA)[0-9A-Z]{16}\b")
_PRIVATE_KEY_RE = re.compile(r"-----BEGIN (?:RSA |EC |OPENSSH |DSA )?PRIVATE KEY-----")
_TOKEN_RE = re.compile(
    r"\b(?:ghp_[0-9A-Za-z]{36}|gho_[0-9A-Za-z]{36}|github_pat_[0-9A-Za-z_]{20,}|"
    r"AIza[0-9A-Za-z\-_]{35}|ya29\.[0-9A-Za-z\-_]+|xox[baprs]-[0-9A-Za-z\-]{10,})\b"
)
_UUID_RE = re.compile(
    r"\b[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\b"
)
_ARN_ACCOUNT_RE = re.compile(r"arn:aws[a-z-]*:[a-z0-9-]*:[a-z0-9-]*:(\d{12}):")
_GCP_BILLING_ACCOUNT_RE = re.compile(r"\b[0-9A-F]{6}-[0-9A-F]{6}-[0-9A-F]{6}\b")
_EMAIL_RE = re.compile(r"\b[A-Za-z0-9._%+-]+@([A-Za-z0-9.-]+\.[A-Za-z]{2,})\b")

_ALLOWED_UUIDS: FrozenSet[str] = frozenset(
    {
        "00000000-0000-0000-0000-000000000000",
        "11111111-1111-1111-1111-111111111111",
        "22222222-2222-2222-2222-222222222222",
        "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
        "12345678-1234-1234-1234-123456789012",
        "deadbeef-dead-beef-dead-beefdeadbeef",
    }
)

_ALLOWED_AWS_ACCOUNTS: FrozenSet[str] = frozenset(
    {
        "000000000000",
        "111111111111",
        "123456789012",
        "222222222222",
        "999999999999",
    }
)

_ALLOWED_GCP_BILLING_ACCOUNTS: FrozenSet[str] = frozenset(
    {
        "000000-000000-000000",
        "012345-6789AB-CDEF01",
        "AAAAAA-BBBBBB-CCCCCC",
    }
)

_ALLOWED_EMAIL_DOMAINS: FrozenSet[str] = frozenset(
    {
        "example.com",
        "example.org",
        "example.net",
        "intellibold.com",
        "anthropic.com",
        "users.noreply.github.com",
    }
)

_SKIP_DIRS: FrozenSet[str] = frozenset(
    {".git", "__pycache__", ".venv", "venv", ".pytest_cache", ".mypy_cache"}
)

_SKIP_EXTENSIONS: FrozenSet[str] = frozenset(
    {".png", ".jpg", ".jpeg", ".gif", ".ico", ".pdf", ".parquet", ".gz", ".zip", ".tar", ".pyc"}
)


def lint_text_privacy(text: str, *, source: str = "<string>") -> List[str]:
    """Return a list of privacy lint findings for the given text."""
    findings: List[str] = []
    for lineno, line in enumerate(text.splitlines(), start=1):
        for match in _AWS_ACCESS_KEY_RE.finditer(line):
            findings.append(f"{source}:{lineno}: potential AWS access key ID ({match.group(0)[:8]}...)")
        if _PRIVATE_KEY_RE.search(line):
            findings.append(f"{source}:{lineno}: private key header detected")
        for match in _TOKEN_RE.finditer(line):
            findings.append(f"{source}:{lineno}: potential API/OAuth token ({match.group(0)[:8]}...)")
        for match in _UUID_RE.finditer(line):
            val = match.group(0).lower()
            if val not in _ALLOWED_UUIDS:
                findings.append(
                    f"{source}:{lineno}: non-placeholder UUID {match.group(0)!r} "
                    "(use 00000000-0000-0000-0000-000000000000 or another synthetic placeholder)"
                )
        for match in _ARN_ACCOUNT_RE.finditer(line):
            acct = match.group(1)
            if acct not in _ALLOWED_AWS_ACCOUNTS:
                findings.append(
                    f"{source}:{lineno}: non-placeholder AWS account ID {acct!r} in ARN "
                    "(use 123456789012)"
                )
        for match in _GCP_BILLING_ACCOUNT_RE.finditer(line):
            ba = match.group(0)
            if ba not in _ALLOWED_GCP_BILLING_ACCOUNTS:
                findings.append(
                    f"{source}:{lineno}: non-placeholder GCP billing account ID {ba!r} "
                    "(use 012345-6789AB-CDEF01)"
                )
        for match in _EMAIL_RE.finditer(line):
            domain = match.group(1).lower()
            if domain not in _ALLOWED_EMAIL_DOMAINS:
                findings.append(
                    f"{source}:{lineno}: non-allowlisted email domain {domain!r} "
                    "(use @example.com)"
                )
    return findings


def _iter_repo_files(repo_root: Path) -> Iterable[Tuple[Path, str]]:
    for path in sorted(repo_root.rglob("*")):
        if not path.is_file():
            continue
        rel = path.relative_to(repo_root)
        if any(part in _SKIP_DIRS for part in rel.parts):
            continue
        if path.suffix.lower() in _SKIP_EXTENSIONS:
            continue
        yield path, rel.as_posix()


def lint_repo_privacy(repo_root: Union[str, Path]) -> List[str]:
    """Scan all tracked/text files under repo_root for privacy violations."""
    root = Path(repo_root)
    findings: List[str] = []
    for path, rel_posix in _iter_repo_files(root):
        try:
            text = path.read_text(encoding="utf-8")
        except UnicodeDecodeError:
            continue
        # Legacy v1 scripts/gcp_collect.sh (upstream commit 72a1795) contains a
        # pre-existing example billing account string in bash comments; it is
        # skipped only until replaced by the v2 collector (which contains the
        # embedded Python marker).
        if rel_posix == "scripts/gcp_collect.sh" and BEGIN_EMBEDDED_PYTHON not in text:
            continue
        findings.extend(lint_text_privacy(text, source=rel_posix))
    return findings


def main(argv: List[str]) -> int:
    root = Path(argv[0]) if argv else Path(".")
    findings = lint_repo_privacy(root)
    if findings:
        for item in findings:
            print(item, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
