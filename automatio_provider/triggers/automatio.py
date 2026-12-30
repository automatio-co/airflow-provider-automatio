"""Waits for a task on the triggerer, so no worker slot is held."""

from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncIterator
from typing import Any

from airflow.triggers.base import BaseTrigger, TriggerEvent
from asgiref.sync import sync_to_async

from automatio_provider._client import RUNNING, AutomatioError
from automatio_provider.hooks.automatio import AutomatioHook


class AutomatioTaskTrigger(BaseTrigger):
    """Fires once the task has ended, asks something, or the wait is over.

    :param job_id: the task.
    :param automatio_conn_id: the Airflow connection.
    :param poll_interval: seconds between two looks.
    :param end_time: Unix time at which the wait ends.
    """

    def __init__(self, job_id: str, automatio_conn_id: str, poll_interval: float, end_time: float) -> None:
        super().__init__()
        self.job_id = job_id
        self.automatio_conn_id = automatio_conn_id
        self.poll_interval = poll_interval
        self.end_time = end_time

    def serialize(self) -> tuple[str, dict[str, Any]]:
        return (
            "automatio_provider.triggers.automatio.AutomatioTaskTrigger",
            {
                "job_id": self.job_id,
                "automatio_conn_id": self.automatio_conn_id,
                "poll_interval": self.poll_interval,
                "end_time": self.end_time,
            },
        )

    async def run(self) -> AsyncIterator[TriggerEvent]:
        try:
            client = await sync_to_async(AutomatioHook(self.automatio_conn_id).get_conn)()
            while True:
                task = await client.aget_task(self.job_id)
                if task.get("status") != RUNNING:
                    yield TriggerEvent({"job_id": self.job_id, "task": task})
                    return
                if time.time() >= self.end_time:
                    yield TriggerEvent({"job_id": self.job_id, "timed_out": True})
                    return
                await asyncio.sleep(self.poll_interval)
        except AutomatioError as error:
            yield TriggerEvent({"job_id": self.job_id, "error": str(error), "permanent": error.permanent})
