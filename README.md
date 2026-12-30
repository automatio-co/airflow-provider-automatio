# Airflow provider for Automatio

Use [Automatio](https://automatio.ai) in Apache Airflow DAGs: give the agent a goal and wait for the finished result, search the web, read a page, take a screenshot.

Automatio is one AI agent for automation, coding and research, in one chat. You describe a job in plain words; the agent opens a real browser, does research, writes and runs code, and brings back the finished result.

## Install

```bash
pip install "airflow-provider-automatio @ git+https://github.com/automatio-co/airflow-provider-automatio@0.1.0"
```

Works with Airflow 2.10 and later, and Airflow 3.

## Connect

1. Create an API key at https://automatio.ai/integrations?tab=api-keys. An account is free to start, with 1,000 credits and no card.
2. In Airflow, add a connection of type **Automatio** with the id `automatio_default` and the key as **API key**. Or set it in the environment:

```bash
export AIRFLOW_CONN_AUTOMATIO_DEFAULT='{"conn_type": "automatio", "password": "aut_..."}'
```

## Use

```python
import pendulum
from airflow.sdk import DAG  # Airflow 2: from airflow import DAG

from automatio_provider.operators.automatio import AutomatioReadPageOperator, AutomatioRunTaskOperator

with DAG("release_watch", schedule="@weekly", start_date=pendulum.datetime(2026, 1, 1), catchup=False):
    page = AutomatioReadPageOperator(task_id="page", url="https://airflow.apache.org/announcements/")
    summary = AutomatioRunTaskOperator(
        task_id="summary",
        goal="List the releases of the last week in this text, one line each:\n{{ ti.xcom_pull(task_ids='page')['content'][:8000] }}",
        deferrable=True,
    )
    page >> summary
```

| Operator | Returns (XCom) |
|---|---|
| `AutomatioRunTaskOperator` | the task: `jobId`, `status`, `result`, `creditsSpent` |
| `AutomatioSearchWebOperator` | a list of results: `title`, `url`, `description` |
| `AutomatioReadPageOperator` | `title` and `content` (Markdown) |
| `AutomatioScreenshotOperator` | `screenshotUrl` and `expiresAt` |

`AutomatioHook` has the same calls for your own operators and `@task` functions.

## How a task behaves

- **It takes from ten seconds to many minutes.** With `deferrable=True` the wait happens on the triggerer and holds no worker slot. `max_wait` (default one hour) ends the wait.
- **A retry does not start the work twice.** It finds the task the earlier try started and goes on waiting. If that task has already ended, the retry, or a cleared Airflow task, starts a new one.
- **A question ends the Airflow task.** When the agent asks for an answer, the operator fails without a retry and the message holds the question. Put the answer into the goal.
- **Stopping the Airflow task does not stop the agent.** The API has no cancel call. Stop it in Automatio.
- **Tasks and web tools cost credits** on the key's account. You can give each key its own limit.

## Develop

```bash
uv venv && uv pip install apache-airflow pytest ruff -e .
pytest
ruff check . && ruff format --check .
```

MIT licence. Questions: support@automatio.ai
