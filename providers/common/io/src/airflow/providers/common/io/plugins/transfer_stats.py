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
"""The "Ingestion" view: transfer statistics published under the ``transfer_stats`` XCom key."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from airflow.plugins_manager import AirflowPlugin
from airflow.providers.common.io.version_compat import AIRFLOW_V_3_4_PLUS

if TYPE_CHECKING:
    from airflow.plugins_manager import ExternalViewDict, FastAPIAppDict

URL_PREFIX = "/ingestion"


class _LazyApp:
    """ASGI app that imports the API on its first request, so workers that load plugins never import it."""

    async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
        from airflow.providers.common.io.plugins._transfer_stats_app import app

        await app(scope, receive, send)


class TransferStatsPlugin(AirflowPlugin):
    """Add an "Ingestion" view, in the Browse menu and on each Dag, that charts transfer statistics."""

    name = "common_io_transfer_stats"
    fastapi_apps: list[FastAPIAppDict] = []
    external_views: list[ExternalViewDict] = []
    # The view reads XComs through the XCom model, which has the columns it needs only from 3.4.
    if AIRFLOW_V_3_4_PLUS:
        fastapi_apps = [{"name": "common-io-transfer-stats", "app": _LazyApp(), "url_prefix": URL_PREFIX}]
        external_views = [
            {
                "name": "Ingestion",
                "href": f"{URL_PREFIX}/",
                "destination": "nav",
                "category": "browse",
                "url_route": "ingestion",
            },
            {
                "name": "Ingestion",
                "href": f"{URL_PREFIX}/?dag_id={{DAG_ID}}",
                "destination": "dag",
                # Airflow keeps only the first view for a given url_route.
                "url_route": "ingestion-dag",
            },
        ]
