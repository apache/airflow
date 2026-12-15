# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
from __future__ import annotations

from json import loads
from typing import Any

from fastapi import Depends, status

from airflow._shared.secrets_masker import should_mask_input_for_key
from airflow.api_fastapi.common.router import AirflowRouter
from airflow.api_fastapi.common.types import UIAlert
from airflow.api_fastapi.core_api.datamodels.ui.config import (
    ConfigResponse,
    SensitiveFieldNamesRequest,
    SensitiveFieldNamesResponse,
)
from airflow.api_fastapi.core_api.openapi.exceptions import create_openapi_http_exception_doc
from airflow.api_fastapi.core_api.security import requires_authenticated
from airflow.configuration import conf
from airflow.settings import DASHBOARD_UIALERTS
from airflow.utils.log.log_reader import TaskLogReader

config_router = AirflowRouter(tags=["Config"])


API_CONFIG_KEYS = [
    "enable_swagger_ui",
    "hide_paused_dags_by_default",
    "fallback_page_limit",
    "default_wrap",
    "default_match_anywhere",
    "auto_refresh_interval",
    "require_confirmation_dag_change",
]


@config_router.get(
    "/config",
    responses=create_openapi_http_exception_doc([status.HTTP_404_NOT_FOUND]),
    dependencies=[Depends(requires_authenticated())],
)
def get_configs() -> ConfigResponse:
    """Get configs for UI."""
    config = {key: conf.get("api", key) for key in API_CONFIG_KEYS}
    # The API never returns more than maximum_page_limit rows, so the UI must not page with more.
    config["fallback_page_limit"] = str(
        min(
            conf.getint("api", "fallback_page_limit"),
            conf.getint("api", "maximum_page_limit"),
        )
    )

    task_log_reader = TaskLogReader()
    additional_config: dict[str, Any] = {
        "instance_name": conf.get("api", "instance_name", fallback="Airflow"),
        "test_connection": conf.get("core", "test_connection", fallback="Disabled"),
        # Expose "dashboard_alert" using a list comprehension so UIAlert instances can be expressed dynamically.
        "dashboard_alert": [alert for alert in DASHBOARD_UIALERTS if isinstance(alert, UIAlert)],
        "show_external_log_redirect": task_log_reader.supports_external_link,
        "external_log_name": getattr(task_log_reader.log_handler, "log_name", None),
        "theme": loads(conf.get("api", "theme", fallback="{}")) or None,
        "multi_team": conf.getboolean("core", "multi_team"),
        # Return None when the option isn't explicitly set so the UI hook can apply
        # its own fallback (False for clear/rerun, True for backfills).
        "rerun_with_latest_version": (
            conf.getboolean("core", "rerun_with_latest_version")
            if conf.has_option("core", "rerun_with_latest_version")
            else None
        ),
    }

    config.update({key: value for key, value in additional_config.items()})

    return ConfigResponse.model_validate(config)


@config_router.post(
    "/config/sensitive-fields",
    responses=create_openapi_http_exception_doc([status.HTTP_404_NOT_FOUND]),
    dependencies=[Depends(requires_authenticated())],
)
def get_sensitive_field_names(
    request: SensitiveFieldNamesRequest,
) -> SensitiveFieldNamesResponse:
    """
    Return which of the given field names have to be masked in an input field.

    The UI renders free-form Connection extra keys, Variable keys and Dag params, so it only learns
    the field names as the form is built. Answering here keeps the rule in one place instead of
    reimplementing the secrets masker's matching in TypeScript.
    """
    return SensitiveFieldNamesResponse(
        names=[name for name in request.names if should_mask_input_for_key(name)]
    )
