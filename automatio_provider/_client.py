"""HTTP calls to the Automatio API, with and without an event loop."""

from __future__ import annotations

import asyncio
import json
import time
from typing import Any
from urllib.parse import quote

import httpx

BASE_URL = "https://automatio.ai/api/v1"
KEYS_URL = "https://automatio.ai/integrations?tab=api-keys"
RUNNING = "running"
ENDED = ("completed", "failed", "cancelled")
MAX_TRIES = 3


class AutomatioError(Exception):
    """A refused or failed call. The message says what to do about it."""

    def __init__(self, message: str, status: int | None = None) -> None:
        super().__init__(message)
        self.status = status

    @property
    def permanent(self) -> bool:
        """True when the same call will be refused again until a person changes something."""
        return self.status in (400, 401, 402, 403, 404, 409)


def _headers(key: str) -> dict[str, str]:
    key = (key or "").strip()
    if not key or not (key.isascii() and key.isprintable()):
        raise AutomatioError(f"The Automatio API key is missing or damaged. Create one at {KEYS_URL}.", 401)
    return {"authorization": f"Bearer {key}", "accept": "application/json"}


def _json(response: httpx.Response) -> dict[str, Any] | None:
    try:
        body = response.json()
    except ValueError:
        return None
    return body if isinstance(body, dict) else None


def _refusal(response: httpx.Response) -> AutomatioError:
    body = _json(response) or {}
    said = body.get("error") if isinstance(body.get("error"), str) else "The call was refused."
    remedy = body.get("remedy") if isinstance(body.get("remedy"), dict) else {}
    fix = [part for part in (remedy.get("action"), remedy.get("url")) if isinstance(part, str)]
    return AutomatioError(" ".join([f"Automatio ({response.status_code}): {said}", *fix]), response.status_code)


def _pause(response: httpx.Response | None, attempt: int, repeatable: bool) -> float | None:
    """Seconds before the next try, or None. A call that costs credits is repeated only after a 429."""
    if attempt >= MAX_TRIES:
        return None
    if response is None or response.status_code >= 500:
        return float(attempt) if repeatable else None
    if response.status_code != 429:
        return None
    try:
        return min(max(float(response.headers.get("retry-after", "")), 0.0), 60.0)
    except ValueError:
        return float(attempt)


def _finish(response: httpx.Response | None, failure: AutomatioError | None) -> dict[str, Any]:
    if response is None:
        raise failure or AutomatioError("Could not reach Automatio.")
    if not response.is_success:
        raise _refusal(response)
    body = _json(response)
    if body is None:
        raise AutomatioError("Automatio returned an answer in an unexpected shape.", response.status_code)
    return body


def _task_path(job_id: str) -> str:
    return f"/agent/{quote(job_id, safe='')}"


def _tool_data(answer: dict[str, Any]) -> dict[str, Any]:
    data = answer.get("data")
    if answer.get("success") is False or not isinstance(data, dict):
        said = answer.get("error")
        raise AutomatioError(said if isinstance(said, str) else "Automatio returned an answer without data.")
    return data


class AutomatioClient:
    """The calls this package makes. Redirects are not followed, so the key goes to automatio.ai only."""

    def __init__(
        self,
        api_key: str,
        *,
        timeout: float = 60.0,
        transport: httpx.BaseTransport | None = None,
        async_transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self._headers = _headers(api_key)
        self._timeout = timeout
        self._transport = transport
        self._async_transport = async_transport

    def request(self, method: str, path: str, body: Any = None, *, repeatable: bool = True) -> dict[str, Any]:
        with httpx.Client(timeout=self._timeout, transport=self._transport) as client:
            for attempt in range(1, MAX_TRIES + 1):
                response, failure = None, None
                try:
                    response = client.request(method, BASE_URL + path, json=body, headers=self._headers)
                except httpx.TransportError as error:
                    failure = AutomatioError(f"Could not reach Automatio: {type(error).__name__}")
                if response is not None and response.is_success:
                    break
                pause = _pause(response, attempt, repeatable)
                if pause is None:
                    break
                time.sleep(pause)
        return _finish(response, failure)

    async def arequest(self, method: str, path: str) -> dict[str, Any]:
        async with httpx.AsyncClient(timeout=self._timeout, transport=self._async_transport) as client:
            for attempt in range(1, MAX_TRIES + 1):
                response, failure = None, None
                try:
                    response = await client.request(method, BASE_URL + path, headers=self._headers)
                except httpx.TransportError as error:
                    failure = AutomatioError(f"Could not reach Automatio: {type(error).__name__}")
                if response is not None and response.is_success:
                    break
                pause = _pause(response, attempt, True)
                if pause is None:
                    break
                await asyncio.sleep(pause)
        return _finish(response, failure)

    def check_key(self) -> dict[str, Any]:
        """The key's name and limits. Free."""
        return self.request("GET", "/me")

    def start_task(
        self, goal: str, idempotency_key: str, *, conversation_id: str | None = None, model: str | None = None
    ) -> dict[str, Any]:
        """Start a task. The same idempotency key again returns the same task and starts no second one."""
        body = {"goal": goal, "idempotencyKey": idempotency_key, "conversationId": conversation_id, "model": model}
        return self.request("POST", "/agent", {name: value for name, value in body.items() if value})

    def get_task(self, job_id: str) -> dict[str, Any]:
        return self.request("GET", _task_path(job_id))

    async def aget_task(self, job_id: str) -> dict[str, Any]:
        return await self.arequest("GET", _task_path(job_id))

    def tool(self, name: str, params: dict[str, Any]) -> dict[str, Any]:
        """Run one data tool and return its ``data``."""
        params = {key: value for key, value in params.items() if value is not None}
        return _tool_data(self.request("POST", f"/tools/{name}", params, repeatable=False))


def question_of(task: dict[str, Any]) -> str:
    """What a task in ``awaiting_input`` asks for, as text."""
    waiting = task.get("awaitingInput") if isinstance(task.get("awaitingInput"), dict) else {}
    asked = waiting.get("input") or waiting.get("approval") or waiting.get("kind") or "no text"
    return asked if isinstance(asked, str) else json.dumps(asked, ensure_ascii=False)[:2000]
