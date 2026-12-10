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

import contextlib
import re

import pytest
from fastapi.testclient import TestClient

from airflow.models.dag import clear_team_name_cache

from tests_common.test_utils.api_fastapi import iter_api_routes
from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.db import (
    clear_db_backfills,
    clear_db_connections,
    clear_db_logs,
    clear_db_pools,
    clear_db_variables,
)

MODES = ("default", "multi_team")


def _list_routes(app) -> list[tuple[str, str]]:
    return sorted(
        (method, route.path)
        for route in iter_api_routes(app.routes)
        for method in (route.methods or set()) - {"HEAD", "OPTIONS"}
    )


def _send_request(client: TestClient, records: list, method: str, path: str, mode: str) -> list[str]:
    """Send one request and return the sorted, unique sites that ``records`` collected on the event loop."""
    # DagModel.get_team_name is cached, which would hide its query from every route after the first.
    clear_team_name_cache()
    records.clear()
    url = re.sub(r"\{[^}]+\}", "1", path)
    body: dict | None = {} if method in {"POST", "PUT", "PATCH"} else None
    with conf_vars({("core", "multi_team"): "True" if mode == "multi_team" else "False"}):
        # The client re-raises server errors (anyio may group them). The calls recorded before the
        # error are all we need. Timeouts and interrupts must propagate so a hanging route is reported.
        with contextlib.suppress(Exception, BaseExceptionGroup):
            client.request(method, url, json=body)
    return sorted({record.site for record in records})


def _clear_db_rows_the_routes_create() -> None:
    clear_db_logs()
    clear_db_connections()
    clear_db_variables()
    clear_db_pools()
    clear_db_backfills()


@pytest.mark.db_test
class TestNoAuthManagerCallOnEventLoop:
    """
    No route may call the auth manager on the event loop.

    Each root-app route is requested in both modes with ``"1"`` for every path parameter and ``{}`` as
    the body, so a route that rejects that input before its auth check is not covered. Mounted sub-apps
    such as ``/execution`` reject the UI token before any dependency runs, so they are skipped.
    """

    def teardown_method(self):
        _clear_db_rows_the_routes_create()

    @pytest.mark.parametrize("mode", MODES)
    def test_no_route_calls_the_auth_manager_on_the_event_loop(
        self, test_client, event_loop_auth_calls, mode
    ):
        routes = _list_routes(test_client.app)
        assert routes, "found no routes, so this would pass vacuously"

        offenders = []
        for method, path in routes:
            if sites := _send_request(test_client, event_loop_auth_calls.on_event_loop, method, path, mode):
                offenders.append("\n    ".join([f"{method} {path}::{mode}", *sites]))

        assert event_loop_auth_calls.total, "no route called the auth manager, so this would pass vacuously"
        assert not offenders, (
            "These routes called the auth manager on the event loop. Run the check in the threadpool:\n"
            + "\n".join(offenders)
        )
