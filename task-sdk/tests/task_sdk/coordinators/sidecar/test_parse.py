#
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
"""The sidecar that the Dag processor runs while it parses a Dag file: its app, and a real process serving it."""

from __future__ import annotations

import selectors
import time
from typing import Any, Literal
from unittest.mock import patch

import pytest
import structlog
from pydantic import BaseModel
from uuid6 import uuid7

from airflow.example_dags.plugins.custom_partition_mapper import PrefixStripMapper
from airflow.example_dags.plugins.custom_partition_timetable import ScheduledRuntimePartitionTimetable
from airflow.sdk.coordinators._sidecar.app import SidecarApp, SidecarRouter
from airflow.sdk.coordinators._sidecar.comms import SidecarCall, SidecarCallFailed
from airflow.sdk.coordinators._sidecar.context import SidecarContext
from airflow.sdk.coordinators._sidecar.jobs import parse as parse_job
from airflow.sdk.coordinators._sidecar.jobs.parse import (
    BuildPartitionMapperRef,
    BuildTimetableRef,
    BuiltPartitionMapper,
    BuiltTimetable,
    NormalizeAsset,
    NormalizedAsset,
    RequestError,
    ResolvedPythonValues,
    ResolvePythonValues,
)
from airflow.sdk.coordinators._sidecar.parse import (
    ParseSidecarClient,
    build_parse_sidecar_app,
    run_parse_sidecar,
)
from airflow.sdk.coordinators._sidecar.process import serve

from tests_common.test_utils.version_compat import AIRFLOW_V_3_3_PLUS

if not AIRFLOW_V_3_3_PLUS:
    pytest.skip("Coordinator is only compatible with Airflow >= 3.3.0", allow_module_level=True)

_LOG = structlog.get_logger(logger_name="parse")


class _Found(BaseModel):
    key: str


class _LookUp(SidecarCall[_Found]):
    key: str
    type: Literal["LookUp"] = "LookUp"


_lookup_router = SidecarRouter()


@_lookup_router.handles(_LookUp)
def _look_up(call: _LookUp, ctx: SidecarContext) -> _Found:
    from airflow.sdk import Connection, Variable

    if call.key == "a connection":
        Connection.get("missing")
    return _Found(key=Variable.get(call.key, default="the default"))


def _serve_lookups() -> None:
    serve(SidecarApp.build(_lookup_router), SidecarContext())


def _normalized(uri: str) -> NormalizedAsset:
    return NormalizedAsset(asset={"__type": "asset", "name": "a", "uri": uri, "group": "asset", "extra": {}})


def test_the_parse_sidecar_runs_the_parse_job():
    assert dict(build_parse_sidecar_app().handlers) == dict(parse_job.router.handlers)


@patch("airflow.sdk.coordinators._sidecar.parse.serve", autospec=True)
def test_the_parse_sidecar_serves_without_an_xcom_backend(mock_serve):
    run_parse_sidecar()

    app, ctx = mock_serve.call_args.args
    assert app == build_parse_sidecar_app()
    assert ctx == SidecarContext()
    with pytest.raises(RuntimeError, match="no XCom backend"):
        ctx.xcom


@pytest.fixture
def selector():
    with selectors.DefaultSelector() as selector:
        yield selector


@pytest.fixture
def start_client(selector):
    """Return a function that starts a ``ParseSidecarClient`` with a forked process."""
    clients: list[ParseSidecarClient] = []

    def start(app: SidecarApp, target: Any) -> ParseSidecarClient:
        client = ParseSidecarClient(id=uuid7(), logger=_LOG, selector=selector, app=app, target=target)
        clients.append(client)
        return client

    with patch(
        "airflow.sdk.coordinators._sidecar.process.task_process_uses_exec", autospec=True, return_value=False
    ):
        yield start
    for client in clients:
        client.close()


def _run(client: ParseSidecarClient, call: SidecarCall[Any], limit: float = 20.0) -> Any:
    """Send ``call`` and service the process until the call is finished."""
    outcomes: list[Any] = []
    client.call(call, outcomes.append)
    deadline = time.monotonic() + limit
    while not outcomes:
        assert time.monotonic() < deadline, "The Python sidecar did not answer the call"
        if (sidecar := client._current) is not None:
            sidecar.service(0.1)
        client.check_deadlines()
    return outcomes[0]


def test_a_real_sidecar_answers_a_call_without_an_api_client(start_client):
    client = start_client(build_parse_sidecar_app(), run_parse_sidecar)
    call = ResolvePythonValues(
        requests=[
            NormalizeAsset(name="a", uri="GS://bucket/key/", location="/a"),
            NormalizeAsset(name="a", uri="airflow://reserved", location="/b"),
            NormalizeAsset(name="a", uri="gs://bucket/other/", location="/c"),
        ],
        timeout=30,
    )

    outcome = _run(client, call)

    assert outcome == ResolvedPythonValues(
        results=[
            _normalized("gs://bucket/key"),
            RequestError(error="ValueError: Asset scheme 'airflow' is reserved"),
            _normalized("gs://bucket/other"),
        ]
    )


def test_a_real_sidecar_builds_a_partition_mapper_of_a_plugin(start_client):
    client = start_client(build_parse_sidecar_app(), run_parse_sidecar)
    path = "airflow.example_dags.plugins.custom_partition_mapper.PrefixStripMapper"
    call = ResolvePythonValues(
        requests=[BuildPartitionMapperRef(import_path=path, kwargs={"prefix": "eu"}, location="/mapper")],
        timeout=30,
    )

    # The forked process inherits the patch.
    with patch(
        "airflow.plugins_manager.get_partition_mapper_plugins",
        autospec=True,
        return_value={path: PrefixStripMapper},
    ):
        outcome = _run(client, call)

    assert outcome == ResolvedPythonValues(
        results=[
            BuiltPartitionMapper(envelope={"__type": path, "__var": {"prefix": "eu", "separator": "::"}})
        ]
    )


def test_a_real_sidecar_builds_a_timetable_of_a_plugin(start_client):
    client = start_client(build_parse_sidecar_app(), run_parse_sidecar)
    path = "airflow.example_dags.plugins.custom_partition_timetable.ScheduledRuntimePartitionTimetable"
    call = ResolvePythonValues(
        requests=[
            BuildTimetableRef(
                import_path=path, kwargs={"cron": "0 5 * * *", "timezone": "UTC"}, location="/timetable"
            )
        ],
        timeout=30,
    )

    # The forked process inherits the patch.
    with patch(
        "airflow.plugins_manager.get_timetables_plugins",
        autospec=True,
        return_value={path: ScheduledRuntimePartitionTimetable},
    ):
        outcome = _run(client, call)

    assert outcome == ResolvedPythonValues(
        results=[
            BuiltTimetable(
                envelope={
                    "__type": path,
                    "__var": {
                        "expression": "0 5 * * *",
                        "timezone": "UTC",
                        "interval": 0.0,
                        "run_immediately": False,
                    },
                }
            )
        ]
    )


def test_a_real_sidecar_answers_another_call_after_the_first(start_client):
    client = start_client(build_parse_sidecar_app(), run_parse_sidecar)

    first = _run(
        client, ResolvePythonValues(requests=[NormalizeAsset(name="a", uri="gs://b/one/", location="/a")])
    )
    second = _run(
        client, ResolvePythonValues(requests=[NormalizeAsset(name="a", uri="gs://b/two/", location="/a")])
    )

    assert [first.results, second.results] == [
        [_normalized("gs://b/one")],
        [_normalized("gs://b/two")],
    ]


def test_a_real_sidecar_fails_a_call_that_runs_past_its_timeout(start_client):
    def slow(scheme: str):
        time.sleep(60)

    client = start_client(build_parse_sidecar_app(), run_parse_sidecar)
    call = ResolvePythonValues(
        requests=[NormalizeAsset(name="a", uri="gs://b/one/", location="/a")], timeout=0.5
    )

    # The forked process inherits the patch.
    with patch("airflow.sdk.definitions.asset._get_uri_normalizer", autospec=True, side_effect=slow):
        outcome = _run(client, call)

    assert outcome == SidecarCallFailed(error="ResolvePythonValues did not finish within its timeout of 0.5s")


@pytest.mark.parametrize("key", ["a variable", "a connection"])
def test_a_lookup_that_needs_the_api_server_fails_instead_of_taking_its_default(start_client, key):
    client = start_client(SidecarApp.build(_lookup_router), _serve_lookups)

    outcome = _run(client, _LookUp(key=key))

    assert isinstance(outcome, SidecarCallFailed)
    assert outcome.error.startswith("AirflowSecretsBackendAccessDenied: Access denied")


def test_a_lookup_that_the_environment_answers_does_not_need_the_api_server(start_client, monkeypatch):
    monkeypatch.setenv("AIRFLOW_VAR_CRON", "0 5 * * *")
    client = start_client(SidecarApp.build(_lookup_router), _serve_lookups)

    assert _run(client, _LookUp(key="cron")) == _Found(key="0 5 * * *")
