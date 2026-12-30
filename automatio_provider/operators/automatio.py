"""Operators for tasks and web tools."""

from __future__ import annotations

import hashlib
import json
import time
from collections.abc import Sequence
from datetime import timedelta
from typing import Any

from airflow.configuration import conf
from airflow.exceptions import AirflowException, AirflowFailException

try:
    from airflow.sdk import BaseOperator
except ImportError:  # Airflow 2
    from airflow.models.baseoperator import BaseOperator  # type: ignore[no-redef]

from automatio_provider._client import ENDED, RUNNING, AutomatioError, question_of
from automatio_provider.hooks.automatio import AutomatioHook
from automatio_provider.triggers.automatio import AutomatioTaskTrigger


def _raise(error: AutomatioError) -> None:
    """A refusal only a person can fix ends the Airflow task at once; anything else may be retried."""
    if error.permanent:
        raise AirflowFailException(str(error)) from error
    raise AirflowException(str(error)) from error


class _AutomatioOperator(BaseOperator):
    ui_color = "#eef2ff"

    def __init__(self, *, automatio_conn_id: str = AutomatioHook.default_conn_name, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.automatio_conn_id = automatio_conn_id

    @property
    def hook(self) -> AutomatioHook:
        return AutomatioHook(self.automatio_conn_id)


class AutomatioRunTaskOperator(_AutomatioOperator):
    """Gives the Automatio agent a goal, waits for the end, and returns the task with its ``result``.

    A retry finds the task the earlier try started and goes on waiting for it. It starts a new one only when
    the earlier one has ended.

    :param goal: what the agent should do, in plain words. Templated.
    :param conversation_id: the ``jobId`` of an earlier task, to continue its conversation. Templated.
    :param model: a model id from https://automatio.ai/api/v1/catalog. Default: the key owner's model. Templated.
    :param wait_for_completion: False returns right after the start, with the ``jobId``.
    :param poll_interval: seconds between two looks at the task.
    :param max_wait: how long to wait. The task itself goes on in Automatio after that: the API has no cancel call.
    :param deferrable: wait on the triggerer and free the worker slot.
    """

    template_fields: Sequence[str] = ("goal", "conversation_id", "model", "automatio_conn_id")

    def __init__(
        self,
        *,
        goal: str,
        conversation_id: str | None = None,
        model: str | None = None,
        wait_for_completion: bool = True,
        poll_interval: float = 5.0,
        max_wait: timedelta | float = timedelta(hours=1),
        deferrable: bool = conf.getboolean("operators", "default_deferrable", fallback=False),
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.goal = goal
        self.conversation_id = conversation_id
        self.model = model
        self.wait_for_completion = wait_for_completion
        self.poll_interval = max(poll_interval, 1.0)
        self.max_wait = max_wait.total_seconds() if isinstance(max_wait, timedelta) else float(max_wait)
        self.deferrable = deferrable

    def _idempotency_key(self, context: Any) -> str:
        ti = context["ti"]
        parts = [ti.dag_id, ti.task_id, ti.run_id, getattr(ti, "map_index", -1)]
        parts += [self.goal, self.conversation_id, self.model]
        return "airflow-" + hashlib.sha256(json.dumps(parts).encode()).hexdigest()[:40]

    def _start(self, context: Any) -> dict[str, Any]:
        options = {"conversation_id": self.conversation_id, "model": self.model}
        key = self._idempotency_key(context)
        started = self.hook.start_task(self.goal, key, **options)
        attempt = getattr(context["ti"], "try_number", 1) or 1
        if attempt > 1:
            if self.hook.get_task(started["jobId"]).get("status") in ENDED:
                return self.hook.start_task(self.goal, f"{key}-{attempt}", **options)
            self.log.info("Going on with task %s of an earlier try.", started["jobId"])
        return started

    def execute(self, context: Any) -> dict[str, Any]:
        try:
            started = self._start(context)
            job_id = started["jobId"]
            self.log.info("Automatio task %s started.", job_id)
            if not self.wait_for_completion:
                return started
            end_time = time.time() + self.max_wait
            if self.deferrable:
                self.defer(
                    trigger=AutomatioTaskTrigger(job_id, self.automatio_conn_id, self.poll_interval, end_time),
                    method_name="execute_complete",
                )
            hook = self.hook
            task = hook.get_task(job_id)
            while task.get("status") == RUNNING:
                if time.time() >= end_time:
                    raise AirflowException(self._too_long(job_id))
                time.sleep(self.poll_interval)
                task = hook.get_task(job_id)
        except AutomatioError as error:
            _raise(error)
        return self._result(job_id, task)

    def execute_complete(self, context: Any, event: dict[str, Any]) -> dict[str, Any]:
        """Called when the trigger has fired."""
        if event.get("timed_out"):
            raise AirflowException(self._too_long(event["job_id"]))
        if "error" in event:
            raise (AirflowFailException if event.get("permanent") else AirflowException)(event["error"])
        return self._result(event["job_id"], event["task"])

    def _too_long(self, job_id: str) -> str:
        return f"Automatio task {job_id} still runs after {self.max_wait:.0f} s. It goes on in Automatio."

    def _result(self, job_id: str, task: dict[str, Any]) -> dict[str, Any]:
        status = task.get("status")
        if status == "awaiting_input":
            raise AirflowFailException(
                f"Automatio task {job_id} waits for an answer: {question_of(task)} "
                "Put the answer into the goal, or answer in Automatio."
            )
        if status != "completed":
            raise AirflowException(f"Automatio task {job_id} ended as {status}. {task.get('result') or ''}".strip())
        if task.get("resultWithheld"):
            self.log.warning("The result is readable only in Automatio (%s).", task["resultWithheld"])
        self.log.info("Automatio task %s completed, %s credits.", job_id, task.get("creditsSpent"))
        return task


class AutomatioSearchWebOperator(_AutomatioOperator):
    """Searches the web and returns a list of results with title, url and description.

    :param query: what to search for. Templated.
    :param country: two-letter country code, for a local search. Templated.
    :param language: two-letter language code of the results. Templated.
    """

    template_fields: Sequence[str] = ("query", "country", "language", "automatio_conn_id")

    def __init__(self, *, query: str, country: str | None = None, language: str | None = None, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.query = query
        self.country = country
        self.language = language

    def execute(self, context: Any) -> list[dict[str, Any]]:
        try:
            return self.hook.search_web(self.query, self.country, self.language)
        except AutomatioError as error:
            _raise(error)
            raise


class AutomatioReadPageOperator(_AutomatioOperator):
    """Reads a page and returns its title and main text as Markdown.

    :param url: the page. Templated.
    """

    template_fields: Sequence[str] = ("url", "automatio_conn_id")

    def __init__(self, *, url: str, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.url = url

    def execute(self, context: Any) -> dict[str, Any]:
        try:
            return self.hook.read_page(self.url)
        except AutomatioError as error:
            _raise(error)
            raise


class AutomatioScreenshotOperator(_AutomatioOperator):
    """Takes a picture of a page and returns a link to it. The link stops working at ``expiresAt``.

    :param url: the page. Templated.
    :param device: ``desktop``, ``tablet`` or ``mobile``. Templated.
    :param full_page: the whole page instead of the visible part.
    """

    template_fields: Sequence[str] = ("url", "device", "automatio_conn_id")

    def __init__(self, *, url: str, device: str | None = None, full_page: bool | None = None, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.url = url
        self.device = device
        self.full_page = full_page

    def execute(self, context: Any) -> dict[str, Any]:
        try:
            return self.hook.take_screenshot(self.url, self.device, self.full_page)
        except AutomatioError as error:
            _raise(error)
            raise
