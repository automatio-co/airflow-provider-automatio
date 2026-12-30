"""Apache Airflow provider for Automatio."""

from __future__ import annotations

from typing import Any

__version__ = "0.1.0"


def get_provider_info() -> dict[str, Any]:
    """What Airflow reads through the ``apache_airflow_provider`` entry point."""
    field_behaviour = {
        "hidden-fields": ["host", "schema", "login", "port", "extra"],
        "relabeling": {"password": "API key"},
        "placeholders": {"password": "aut_..."},
    }
    return {
        "package-name": "airflow-provider-automatio",
        "name": "Automatio",
        "description": "Run Automatio agent tasks, search the web, read pages and take screenshots from a DAG.",
        "versions": [__version__],
        "integrations": [
            {"integration-name": "Automatio", "external-doc-url": "https://automatio.ai", "tags": ["service"]}
        ],
        "hooks": [{"integration-name": "Automatio", "python-modules": ["automatio_provider.hooks.automatio"]}],
        "operators": [{"integration-name": "Automatio", "python-modules": ["automatio_provider.operators.automatio"]}],
        "triggers": [{"integration-name": "Automatio", "python-modules": ["automatio_provider.triggers.automatio"]}],
        "connection-types": [
            {
                "connection-type": "automatio",
                "hook-class-name": "automatio_provider.hooks.automatio.AutomatioHook",
                "hook-name": "Automatio",
                "ui-field-behaviour": field_behaviour,
            }
        ],
    }
