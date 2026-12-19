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

import pytest

from tests_common.test_utils.version_compat import AIRFLOW_V_3_4_PLUS

if not AIRFLOW_V_3_4_PLUS:
    pytest.skip("The transfer stats view needs Airflow 3.4 or later", allow_module_level=True)

from unittest import mock

from fastapi.testclient import TestClient

from airflow.api_fastapi.app import create_app, purge_cached_app
from airflow.api_fastapi.auth.managers.simple.simple_auth_manager import SimpleAuthManager
from airflow.api_fastapi.auth.managers.simple.user import SimpleAuthManagerUser
from airflow.models.xcom import XComModel
from airflow.providers.common.compat.sdk import timezone
from airflow.providers.common.io.plugins.transfer_stats import TransferStatsPlugin
from airflow.providers.common.io.transfer_stats import XCOM_KEY, TransferStats, dump_streams
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.utils.types import DagRunType

from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.db import clear_db_dag_bundles, clear_db_dags, clear_db_runs, clear_db_xcom

pytestmark = pytest.mark.db_test

STREAMS_URL = "/ingestion/api/streams"


def test_view_is_in_the_menu_and_on_the_dag_page():
    views = TransferStatsPlugin.external_views
    assert {view["destination"] for view in views} == {"nav", "dag"}
    assert len({view["url_route"] for view in views}) == len(views)


def _make_client(role: str | None) -> TestClient:
    purge_cached_app()
    app = create_app()
    if role is None:
        return TestClient(app)
    auth_manager: SimpleAuthManager = app.state.auth_manager
    token = auth_manager._get_token_signer().generate(
        auth_manager.serialize_user(SimpleAuthManagerUser(username="u", role=role))
    )
    return TestClient(app, headers={"Authorization": f"Bearer {token}"})


@pytest.fixture
def make_client():
    with (
        conf_vars(
            {
                ("core", "auth_manager"): (
                    "airflow.api_fastapi.auth.managers.simple.simple_auth_manager.SimpleAuthManager"
                ),
                ("core", "lazy_discover_providers"): "false",
            }
        ),
        mock.patch("airflow.settings.LAZY_LOAD_PROVIDERS", False),
    ):
        yield _make_client


@pytest.fixture
def clean_db():
    def clear():
        clear_db_dags()
        clear_db_runs()
        clear_db_dag_bundles()
        clear_db_xcom()

    clear()
    yield
    clear()


@pytest.fixture
def publish(dag_maker, session, clean_db):
    """Create a Dag run whose only task published the given streams."""

    def publish(dag_id: str, run_id: str, *streams: TransferStats) -> None:
        with dag_maker(dag_id, schedule=None, serialized=True):
            EmptyOperator(task_id="copy")
        dag_run = dag_maker.create_dagrun(
            run_id=run_id, run_type=DagRunType.MANUAL, logical_date=timezone.utcnow()
        )
        dag_maker.sync_dagbag_to_db()
        (ti,) = dag_run.task_instances
        # Stored as JSON, as a worker stores an XCom with the default backend.
        XComModel.set_for_attempt(
            task_instance_id=ti.id,
            key=XCOM_KEY,
            value=dump_streams(streams),
            serialize=False,
            session=session,
        )
        session.commit()

    return publish


def test_page_is_served(make_client):
    response = make_client("admin").get("/ingestion/")
    assert response.status_code == 200
    assert "<title>Ingestion</title>" in response.text


def test_stats_need_a_signed_in_user(make_client):
    assert make_client(None).get(STREAMS_URL).status_code == 401


def test_stats_need_xcom_access(make_client):
    assert make_client("").get(STREAMS_URL).status_code == 403


def test_streams_of_each_dag_run(make_client, publish):
    publish("orders", "r1", TransferStats(stream="orders", rows_written=3, status="success"))
    publish("orders", "r2", TransferStats(stream="orders", rows_written=5, status="success"))

    data = make_client("admin").get(STREAMS_URL).json()

    assert (data["truncated"], data["unreadable"]) == (False, 0)
    ((stream,),) = [data["streams"]]
    assert (stream["dag_id"], stream["task_id"], stream["stream"]) == ("orders", "copy", "orders")
    assert [(run["run_id"], run["rows_written"]) for run in stream["runs"]] == [("r2", 5), ("r1", 3)]


def test_max_runs_keeps_the_newest_runs(make_client, publish):
    publish("orders", "r1", TransferStats(rows_written=3))
    publish("orders", "r2", TransferStats(rows_written=5))

    data = make_client("admin").get(STREAMS_URL, params={"max_runs": 1}).json()

    assert data["truncated"] is True
    assert [run["run_id"] for run in data["streams"][0]["runs"]] == ["r2"]


def test_users_only_see_dags_they_can_read(make_client, publish):
    publish("orders", "r1", TransferStats(rows_written=3))
    publish("payroll", "r1", TransferStats(rows_written=7))
    client = make_client("admin")

    with mock.patch.object(
        SimpleAuthManager, "get_authorized_dag_ids", autospec=True, return_value={"orders"}
    ):
        visible = client.get(STREAMS_URL).json()
        hidden = client.get(STREAMS_URL, params={"dag_id": "payroll"}).json()

    assert [s["dag_id"] for s in visible["streams"]] == ["orders"]
    assert hidden["streams"] == []
