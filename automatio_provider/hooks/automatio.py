"""The connection to Automatio."""

from __future__ import annotations

from typing import Any

try:
    from airflow.sdk import BaseHook
except ImportError:  # Airflow 2
    from airflow.hooks.base import BaseHook  # type: ignore[no-redef]

from automatio_provider._client import AutomatioClient, AutomatioError


class AutomatioHook(BaseHook):
    """Calls the Automatio API with the key kept in an Airflow connection.

    :param automatio_conn_id: the connection whose password is the Automatio API key.
    """

    conn_name_attr = "automatio_conn_id"
    default_conn_name = "automatio_default"
    conn_type = "automatio"
    hook_name = "Automatio"

    def __init__(self, automatio_conn_id: str = default_conn_name) -> None:
        super().__init__()
        self.automatio_conn_id = automatio_conn_id
        self._client: AutomatioClient | None = None

    @staticmethod
    def get_ui_field_behaviour() -> dict[str, Any]:
        return {
            "hidden_fields": ["host", "schema", "login", "port", "extra"],
            "relabeling": {"password": "API key"},
            "placeholders": {"password": "aut_..."},
        }

    def get_conn(self) -> AutomatioClient:
        if self._client is None:
            self._client = AutomatioClient(self.get_connection(self.automatio_conn_id).password or "")
        return self._client

    def test_connection(self) -> tuple[bool, str]:
        try:
            self.get_conn().check_key()
        except AutomatioError as error:
            return False, str(error)
        return True, "The Automatio API key works."

    def start_task(self, goal: str, idempotency_key: str, **options: Any) -> dict[str, Any]:
        """Start a task and return its ``jobId`` and ``status``."""
        return self.get_conn().start_task(goal, idempotency_key, **options)

    def get_task(self, job_id: str) -> dict[str, Any]:
        """The status of a task and, once it has ended, its result."""
        return self.get_conn().get_task(job_id)

    def search_web(self, query: str, country: str | None = None, language: str | None = None) -> list[dict[str, Any]]:
        """Search results: title, url and a short description of each."""
        data = self.get_conn().tool("web_search", {"query": query, "country": country, "language": language})
        return data.get("results") or []

    def read_page(self, url: str) -> dict[str, Any]:
        """The title and the main text of a page, as Markdown."""
        return self.get_conn().tool("web_read_url", {"url": url})

    def take_screenshot(self, url: str, device: str | None = None, full_page: bool | None = None) -> dict[str, Any]:
        """A link to a picture of a page, and when the link stops working."""
        return self.get_conn().tool("web_screenshot", {"url": url, "device": device, "fullPage": full_page})
