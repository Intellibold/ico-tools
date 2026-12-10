# SPDX-License-Identifier: Apache-2.0
#
# Copyright 2026 Intellibold. All rights reserved.
#
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

"""In-memory fake runtime adapter for testing v2 collectors at the main(argv, runtime) seam."""

import json
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable, Dict, Iterable, List, Mapping, Optional, Sequence, Union


@dataclass(frozen=True)
class CmdResult:
    """Result returned by runtime.run_cmd."""

    returncode: int = 0
    stdout: str = ""
    stderr: str = ""


@dataclass(frozen=True)
class HttpResponse:
    """Response returned by runtime.http_request."""

    status: int = 200
    body: bytes = b""
    headers: Dict[str, str] = field(default_factory=dict)

    @property
    def text(self) -> str:
        return self.body.decode("utf-8", errors="replace")

    def json(self) -> Any:
        return json.loads(self.text)


@dataclass(frozen=True)
class CmdCall:
    """Recorded invocation of runtime.run_cmd."""

    cmd: Sequence[str]
    input: Optional[str] = None
    env: Optional[Mapping[str, str]] = None
    cwd: Optional[str] = None
    timeout: Optional[float] = None


@dataclass(frozen=True)
class HttpCall:
    """Recorded invocation of runtime.http_request."""

    method: str
    url: str
    headers: Optional[Mapping[str, str]] = None
    body: Optional[bytes] = None
    timeout: Optional[float] = None


CmdHandler = Callable[..., CmdResult]
HttpHandler = Callable[..., HttpResponse]


class FakeRuntime:
    """Deterministic in-memory runtime adapter satisfying the collector runtime contract.

    Capabilities provided to collector `main(argv, runtime)`:
    - `run_cmd(cmd, *, input=None, env=None, cwd=None, timeout=None) -> CmdResult`
    - `http_request(method, url, *, headers=None, body=None, timeout=None) -> HttpResponse`
    - `now() -> float`, `utc_now() -> datetime`, `sleep(seconds: float) -> None`
    - `is_tty() -> bool`, `prompt(message: str) -> str`
    - `env: Dict[str, str]`, `getenv(key: str, default=None) -> Optional[str]`
    - `disk_free(path: str) -> int`
    """

    def __init__(
        self,
        *,
        cmd_handler: Optional[CmdHandler] = None,
        cmd_responses: Optional[Iterable[CmdResult]] = None,
        http_handler: Optional[HttpHandler] = None,
        http_responses: Optional[Iterable[HttpResponse]] = None,
        now_epoch: float = 1700000000.0,
        tty: bool = False,
        prompt_responses: Optional[Iterable[str]] = None,
        env: Optional[Mapping[str, str]] = None,
        disk_free_bytes: Union[int, Callable[[str], int]] = 10 * 1024 * 1024 * 1024,
    ) -> None:
        self._cmd_handler = cmd_handler
        self._cmd_queue: List[CmdResult] = list(cmd_responses) if cmd_responses else []
        self._http_handler = http_handler
        self._http_queue: List[HttpResponse] = list(http_responses) if http_responses else []
        self._now_epoch = float(now_epoch)
        self._tty = bool(tty)
        self._prompt_queue: List[str] = list(prompt_responses) if prompt_responses else []
        self.env: Dict[str, str] = dict(env) if env else {}
        self._disk_free = disk_free_bytes

        self.cmd_calls: List[CmdCall] = []
        self.http_calls: List[HttpCall] = []
        self.sleep_calls: List[float] = []
        self.prompts: List[str] = []

    def run_cmd(
        self,
        cmd: Sequence[str],
        *,
        input: Optional[str] = None,
        env: Optional[Mapping[str, str]] = None,
        cwd: Optional[str] = None,
        timeout: Optional[float] = None,
    ) -> CmdResult:
        cmd_tuple = tuple(cmd)
        self.cmd_calls.append(CmdCall(cmd=cmd_tuple, input=input, env=env, cwd=cwd, timeout=timeout))
        if self._cmd_handler is not None:
            return self._cmd_handler(cmd_tuple, input=input, env=env, cwd=cwd, timeout=timeout)
        if self._cmd_queue:
            return self._cmd_queue.pop(0)
        raise AssertionError(f"Unexpected run_cmd call with no handler/response queued: {cmd_tuple!r}")

    def http_request(
        self,
        method: str,
        url: str,
        *,
        headers: Optional[Mapping[str, str]] = None,
        body: Optional[bytes] = None,
        timeout: Optional[float] = None,
    ) -> HttpResponse:
        self.http_calls.append(
            HttpCall(method=method, url=url, headers=headers, body=body, timeout=timeout)
        )
        if self._http_handler is not None:
            return self._http_handler(method, url, headers=headers, body=body, timeout=timeout)
        if self._http_queue:
            return self._http_queue.pop(0)
        raise AssertionError(
            f"Unexpected http_request call with no handler/response queued: {method} {url}"
        )

    def now(self) -> float:
        return self._now_epoch

    def utc_now(self) -> datetime:
        return datetime.fromtimestamp(self._now_epoch, tz=timezone.utc)

    def sleep(self, seconds: float) -> None:
        self.sleep_calls.append(float(seconds))
        self._now_epoch += float(seconds)

    def is_tty(self) -> bool:
        return self._tty

    def prompt(self, message: str = "") -> str:
        self.prompts.append(message)
        if self._prompt_queue:
            return self._prompt_queue.pop(0)
        raise EOFError(f"No prompt response queued for: {message!r}")

    def getenv(self, key: str, default: Optional[str] = None) -> Optional[str]:
        return self.env.get(key, default)

    def disk_free(self, path: str) -> int:
        if callable(self._disk_free):
            return int(self._disk_free(path))
        return int(self._disk_free)
