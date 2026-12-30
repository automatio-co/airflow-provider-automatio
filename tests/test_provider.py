"""Unit tests against a mocked API. No Airflow database is needed."""

from __future__ import annotations

import asyncio
import json
import time
from types import SimpleNamespace

import httpx
import pytest
from airflow.exceptions import AirflowException, AirflowFailException, TaskDeferred

from automatio_provider import get_provider_info
from automatio_provider._client import AutomatioClient, AutomatioError, question_of
from automatio_provider.hooks.automatio import AutomatioHook
from automatio_provider.operators.automatio import (
    AutomatioReadPageOperator,
    AutomatioRunTaskOperator,
    AutomatioScreenshotOperator,
    AutomatioSearchWebOperator,
)
from automatio_provider.triggers.automatio import AutomatioTaskTrigger


class Api:
    """A small stand-in for the API that keeps its promise about idempotency keys."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, str, dict | None]] = []
        self.jobs: dict[str, str] = {}
        self.states: list[dict] = [{"status": "completed", "result": "Done.", "creditsSpent": 3}]
        self.answers: list[httpx.Response] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        assert request.headers["authorization"] == "Bearer test-key"
        body = json.loads(request.content) if request.content else None
        path = request.url.path.removeprefix("/api/v1")
        self.calls.append((request.method, path, body))
        if self.answers:
            return self.answers.pop(0)
        if path == "/agent":
            job = self.jobs.setdefault(body["idempotencyKey"], f"job{len(self.jobs) + 1}")
            return httpx.Response(202, json={"jobId": job, "status": "running"})
        if path.startswith("/agent/"):
            state = self.states.pop(0) if len(self.states) > 1 else self.states[0]
            return httpx.Response(200, json={"jobId": path.rsplit("/", 1)[1], **state})
        if path == "/tools/web_search":
            return httpx.Response(200, json={"success": True, "data": {"results": [{"title": "T", "url": "u"}]}})
        if path == "/tools/web_read_url":
            return httpx.Response(200, json={"success": True, "data": {"title": "T", "content": "# T"}})
        if path == "/tools/web_screenshot":
            return httpx.Response(200, json={"success": True, "data": {"screenshotUrl": "https://x/y.png"}})
        return httpx.Response(200, json={"key": {}, "capabilities": {}, "limits": {}})


@pytest.fixture
def api(monkeypatch):
    fake = Api()
    transport = httpx.MockTransport(fake)
    client = AutomatioClient("test-key", transport=transport, async_transport=transport)
    monkeypatch.setattr(AutomatioHook, "get_conn", lambda self: client)
    monkeypatch.setattr(time, "sleep", lambda seconds: None)
    return fake


def context(try_number: int = 1, run_id: str = "r1") -> dict:
    ti = SimpleNamespace(dag_id="d", task_id="t", run_id=run_id, map_index=-1, try_number=try_number)
    return {"ti": ti}


def run_task(**kwargs) -> AutomatioRunTaskOperator:
    kwargs = {"goal": "Say hi", "deferrable": False, **kwargs}
    return AutomatioRunTaskOperator(task_id="t", **kwargs)


def test_waits_and_returns_the_task(api):
    api.states = [{"status": "running"}, {"status": "completed", "result": "Hi", "creditsSpent": 2}]
    assert run_task().execute(context())["result"] == "Hi"
    assert [c[0] for c in api.calls] == ["POST", "GET", "GET"]
    assert set(api.calls[0][2]) == {"goal", "idempotencyKey"}


def test_start_only(api):
    assert run_task(wait_for_completion=False).execute(context()) == {"jobId": "job1", "status": "running"}


def test_retry_goes_on_with_the_running_task(api):
    api.states = [{"status": "running"}, {"status": "completed", "result": "Hi"}]
    run_task(wait_for_completion=False).execute(context())
    assert run_task().execute(context(try_number=2))["jobId"] == "job1"
    assert len(api.jobs) == 1


@pytest.mark.parametrize("ended", ["completed", "failed", "cancelled"])
def test_retry_starts_anew_when_the_task_has_ended(api, ended):
    run_task(wait_for_completion=False).execute(context())
    api.states = [{"status": ended}, {"status": "completed", "result": "Hi"}]
    assert run_task().execute(context(try_number=2))["jobId"] == "job2"


def test_another_run_or_goal_is_another_task(api):
    run_task(wait_for_completion=False).execute(context())
    run_task(wait_for_completion=False).execute(context(run_id="r2"))
    run_task(wait_for_completion=False, goal="Other").execute(context())
    assert len(api.jobs) == 3


def test_question_fails_without_retry(api):
    api.states = [{"status": "awaiting_input", "awaitingInput": {"kind": "question", "input": {"q": "Which city?"}}}]
    with pytest.raises(AirflowFailException, match="Which city"):
        run_task().execute(context())


@pytest.mark.parametrize("ended", ["failed", "cancelled"])
def test_failure_may_be_retried(api, ended):
    api.states = [{"status": ended}]
    with pytest.raises(AirflowException, match=ended) as caught:
        run_task().execute(context())
    assert not isinstance(caught.value, AirflowFailException)


def test_max_wait(api):
    api.states = [{"status": "running"}]
    with pytest.raises(AirflowException, match="still runs"):
        run_task(max_wait=0).execute(context())


def test_defers_and_completes(api):
    with pytest.raises(TaskDeferred) as deferred:
        run_task(deferrable=True).execute(context())
    path, kwargs = deferred.value.trigger.serialize()
    assert path == "automatio_provider.triggers.automatio.AutomatioTaskTrigger"
    event = asyncio.run(anext(AutomatioTaskTrigger(**kwargs).run()))
    assert run_task().execute_complete(context(), event.payload)["result"] == "Done."


def test_trigger_reports_timeout_and_refusal(api):
    api.states = [{"status": "running"}]
    event = asyncio.run(anext(AutomatioTaskTrigger("job1", "automatio_default", 1, 0).run()))
    with pytest.raises(AirflowException, match="still runs"):
        run_task().execute_complete(context(), event.payload)
    api.answers = [httpx.Response(401, json={"error": "Bad key."})]
    event = asyncio.run(anext(AutomatioTaskTrigger("job1", "automatio_default", 1, time.time() + 9).run()))
    with pytest.raises(AirflowFailException, match="Bad key"):
        run_task().execute_complete(context(), event.payload)


def test_web_operators(api):
    assert AutomatioSearchWebOperator(task_id="a", query="q").execute({})[0]["url"] == "u"
    assert AutomatioReadPageOperator(task_id="b", url="https://example.com").execute({})["title"] == "T"
    shot = AutomatioScreenshotOperator(task_id="c", url="https://example.com", full_page=True)
    assert shot.execute({})["screenshotUrl"]
    assert api.calls[0][2] == {"query": "q"}
    assert api.calls[2][2] == {"url": "https://example.com", "fullPage": True}


def test_refusal_shows_the_remedy_and_does_not_retry(api):
    api.answers = [httpx.Response(402, json={"error": "No credits.", "remedy": {"action": "Top up."}})]
    with pytest.raises(AirflowFailException, match=r"402.*No credits\. Top up\."):
        AutomatioReadPageOperator(task_id="b", url="https://example.com").execute({})
    assert len(api.calls) == 1


def test_paid_call_is_repeated_only_after_429(api):
    api.answers = [httpx.Response(429, headers={"retry-after": "0"}, json={})]
    AutomatioReadPageOperator(task_id="b", url="https://example.com").execute({})
    assert len(api.calls) == 2
    api.answers = [httpx.Response(502, text="<html>")]
    with pytest.raises(AirflowException):
        AutomatioReadPageOperator(task_id="b", url="https://example.com").execute({})
    assert len(api.calls) == 3


def test_start_is_repeated_after_a_server_error(api):
    api.answers = [httpx.Response(502, text="")]
    run_task(wait_for_completion=False).execute(context())
    assert api.calls[0] == api.calls[1]


def test_connection(api):
    assert AutomatioHook().test_connection()[0] is True
    api.answers = [httpx.Response(401, json={"error": "Bad key."})]
    assert AutomatioHook().test_connection() == (False, "Automatio (401): Bad key.")


def test_missing_key_is_refused_before_a_call():
    with pytest.raises(AutomatioError, match="missing"):
        AutomatioClient("  ")


def test_provider_info_names_real_modules():
    import importlib

    info = get_provider_info()
    path, name = info["connection-types"][0]["hook-class-name"].rsplit(".", 1)
    assert getattr(importlib.import_module(path), name) is AutomatioHook
    for kind in ("hooks", "operators", "triggers"):
        importlib.import_module(info[kind][0]["python-modules"][0])


def test_question_without_text():
    assert question_of({}) == "no text"
