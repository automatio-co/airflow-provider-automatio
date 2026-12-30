"""Search the web, then let the agent write a short report from the results."""

from __future__ import annotations

import pendulum

try:
    from airflow.sdk import DAG
except ImportError:  # Airflow 2
    from airflow import DAG

from automatio_provider.operators.automatio import (
    AutomatioReadPageOperator,
    AutomatioRunTaskOperator,
    AutomatioSearchWebOperator,
)

with DAG(
    dag_id="automatio_example",
    schedule=None,
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    render_template_as_native_obj=True,
    tags=["automatio"],
):
    search = AutomatioSearchWebOperator(task_id="search", query="Apache Airflow release notes")
    read = AutomatioReadPageOperator(task_id="read", url="https://airflow.apache.org/")
    report = AutomatioRunTaskOperator(
        task_id="report",
        goal=(
            "Answer from this page text only, in one sentence: what does Apache Airflow do?\n\n"
            "{{ ti.xcom_pull(task_ids='read')['content'][:3000] }}"
        ),
        deferrable=True,
    )

    search >> read >> report
