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

from pydantic import ConfigDict, Field, field_serializer

from airflow.api_fastapi.common.types import Theme, UIAlert
from airflow.api_fastapi.core_api.base import BaseModel


class ConfigResponse(BaseModel):
    """configuration serializer."""

    model_config = ConfigDict(json_schema_mode_override="validation")

    fallback_page_limit: int
    auto_refresh_interval: int
    hide_paused_dags_by_default: bool
    instance_name: str
    enable_swagger_ui: bool
    require_confirmation_dag_change: bool
    default_wrap: bool
    test_connection: str
    dashboard_alert: list[UIAlert]
    show_external_log_redirect: bool
    external_log_name: str | None = None
    theme: Theme | None
    multi_team: bool
    sensitive_field_names: list[str] = Field(
        description=(
            "Field names whose value is a secret, substring-matched against the normalized name. "
            "Covers Connection extra keys, Variable keys and Dag params, mirroring the server-side "
            "secrets masker. Empty unless ``[core] hide_sensitive_var_conn_fields`` is enabled."
        )
    )
    sensitive_whole_field_names: list[str] = Field(
        description=(
            "Field names that are secret only as a whole name (``certificate``, ``oauth``...). "
            "Matched against the last ``__``-separated segment or either camelCase-split form."
        )
    )
    rerun_with_latest_version: bool | None = None

    @field_serializer("theme")
    def serialize_theme(self, theme: Theme | None) -> dict | None:
        if theme is None:
            return None
        return theme.model_dump(exclude_none=True)
