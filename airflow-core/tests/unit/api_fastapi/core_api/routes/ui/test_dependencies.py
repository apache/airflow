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

import sys
from itertools import pairwise
from unittest import mock

import pendulum
import pytest
from sqlalchemy import delete, select

from airflow._shared.timezones import timezone
from airflow.api_fastapi.auth.managers.base_auth_manager import BaseAuthManager
from airflow.api_fastapi.auth.managers.simple.simple_auth_manager import SimpleAuthManager
from airflow.jobs.job import Job
from airflow.models.asset import AssetActive, AssetModel, AssetWatcherModel
from airflow.models.dag import DagModel
from airflow.models.dagbundle import DagBundleModel
from airflow.models.team import Team
from airflow.models.trigger import Trigger
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.providers.standard.sensors.external_task import ExternalTaskSensor
from airflow.sdk.definitions.asset import Asset

from tests_common.test_utils.asserts import assert_queries_count, count_queries
from tests_common.test_utils.db import (
    clear_db_assets,
    clear_db_dags,
    clear_db_jobs,
    clear_db_serialized_dags,
    clear_db_triggers,
)

pytestmark = pytest.mark.db_test

# One of them is the watcher lookup.
QUERY_COUNT = 10
SIMPLE_AUTH = "airflow.api_fastapi.auth.managers.simple.simple_auth_manager.SimpleAuthManager"


@pytest.fixture(autouse=True)
def cleanup():
    clear_db_triggers()
    clear_db_jobs()
    clear_db_dags()
    clear_db_serialized_dags()
    yield
    clear_db_triggers()
    clear_db_jobs()


def _watch(session, asset_id, name, *, failures=None, trigger=None):
    """Watch an asset with a trigger on a live triggerer; a new trigger unless one is given."""
    if trigger is None:
        job = Job(job_type="TriggererJob", heartrate=5)
        job.latest_heartbeat = timezone.utcnow()
        session.add(job)
        session.flush()
        trigger = Trigger(classpath=f"tests.{name}.Trigger", kwargs={})
        trigger.triggerer_id = job.id
        trigger.consecutive_failures = failures
        session.add(trigger)
        session.flush()
    session.add(AssetWatcherModel(name=name, asset_id=asset_id, trigger_id=trigger.id))
    session.commit()
    return trigger


def _watcher_graph(result):
    nodes = sorted(
        (node["id"], node["label"], node["trigger_id"], node["trigger_status"])
        for node in result["nodes"]
        if node["type"] == "asset-watcher"
    )
    edges = sorted(
        (edge["source_id"], edge["target_id"])
        for edge in result["edges"]
        if edge["source_id"].startswith("asset-watcher:")
    )
    return nodes, edges


@pytest.fixture
def asset1() -> Asset:
    return Asset(uri="s3://bucket/next-run-asset/1", name="asset1")


@pytest.fixture
def make_primary_connected_component(dag_maker, asset1):
    with dag_maker(
        dag_id="external_trigger_dag_id",
        serialized=True,
        start_date=pendulum.DateTime(2023, 2, 1, 0, 0, 0, tzinfo=pendulum.UTC),
    ):
        TriggerDagRunOperator(task_id="trigger_dag_run_operator", trigger_dag_id="downstream")

    with dag_maker(dag_id="other_dag", serialized=True):
        EmptyOperator(task_id="task1")

    with dag_maker(dag_id="upstream", serialized=True):
        EmptyOperator(task_id="task2", outlets=[asset1])

    with dag_maker(
        dag_id="downstream",
        schedule=[asset1],
        serialized=True,
    ):
        EmptyOperator(task_id="task1") >> ExternalTaskSensor(
            task_id="external_task_sensor", external_dag_id="other_dag"
        )

    dag_maker.sync_dagbag_to_db()


@pytest.fixture
def asset1_id(make_primary_connected_component, asset1, session) -> int:
    return session.scalar(
        select(AssetModel.id).where(AssetModel.name == asset1.name, AssetModel.uri == asset1.uri)
    )


@pytest.fixture
def expected_primary_component_response(asset1_id):
    return {
        "edges": [
            {
                "source_id": f"asset:{asset1_id}",
                "target_id": "dag:downstream",
            },
            {
                "source_id": "dag:external_trigger_dag_id",
                "target_id": "trigger:external_trigger_dag_id:downstream:trigger_dag_run_operator",
            },
            {
                "source_id": "dag:other_dag",
                "target_id": "sensor:other_dag:downstream:external_task_sensor",
            },
            {
                "source_id": "dag:upstream",
                "target_id": f"asset:{asset1_id}",
            },
            {
                "source_id": "sensor:other_dag:downstream:external_task_sensor",
                "target_id": "dag:downstream",
            },
            {
                "source_id": "trigger:external_trigger_dag_id:downstream:trigger_dag_run_operator",
                "target_id": "dag:downstream",
            },
        ],
        "nodes": [
            {
                "id": "dag:downstream",
                "label": "downstream",
                "type": "dag",
                "team": None,
                "asset_condition_type": None,
                "trigger_id": None,
                "trigger_status": None,
            },
            {
                "id": "sensor:other_dag:downstream:external_task_sensor",
                "label": "external_task_sensor",
                "type": "sensor",
                "team": None,
                "asset_condition_type": None,
                "trigger_id": None,
                "trigger_status": None,
            },
            {
                "id": "dag:external_trigger_dag_id",
                "label": "external_trigger_dag_id",
                "type": "dag",
                "team": None,
                "asset_condition_type": None,
                "trigger_id": None,
                "trigger_status": None,
            },
            {
                "id": "trigger:external_trigger_dag_id:downstream:trigger_dag_run_operator",
                "label": "trigger_dag_run_operator",
                "type": "trigger",
                "team": None,
                "asset_condition_type": None,
                "trigger_id": None,
                "trigger_status": None,
            },
            {
                "id": "dag:upstream",
                "label": "upstream",
                "type": "dag",
                "team": None,
                "asset_condition_type": None,
                "trigger_id": None,
                "trigger_status": None,
            },
            {
                "id": f"asset:{asset1_id}",
                "label": "asset1",
                "type": "asset",
                "team": None,
                "asset_condition_type": None,
                "trigger_id": None,
                "trigger_status": None,
            },
            {
                "id": "dag:other_dag",
                "label": "other_dag",
                "type": "dag",
                "team": None,
                "asset_condition_type": None,
                "trigger_id": None,
                "trigger_status": None,
            },
        ],
    }


@pytest.fixture
def asset2() -> Asset:
    return Asset(uri="s3://bucket/next-run-asset/2", name="asset2")


@pytest.fixture
def make_secondary_connected_component(dag_maker, asset2):
    with dag_maker(dag_id="upstream_secondary", serialized=True):
        EmptyOperator(task_id="task2", outlets=[asset2])

    with dag_maker(
        dag_id="downstream_secondary",
        schedule=[asset2],
        serialized=True,
    ):
        EmptyOperator(task_id="task1")

    dag_maker.sync_dagbag_to_db()


@pytest.fixture
def asset2_id(make_secondary_connected_component, asset2, session) -> int:
    return session.scalar(
        select(AssetModel.id).where(AssetModel.name == asset2.name, AssetModel.uri == asset2.uri)
    )


@pytest.fixture
def expected_secondary_component_response(asset2_id):
    return {
        "edges": [
            {
                "source_id": f"asset:{asset2_id}",
                "target_id": "dag:downstream_secondary",
            },
            {
                "source_id": "dag:upstream_secondary",
                "target_id": f"asset:{asset2_id}",
            },
        ],
        "nodes": [
            {
                "id": "dag:upstream_secondary",
                "label": "upstream_secondary",
                "type": "dag",
                "team": None,
                "asset_condition_type": None,
                "trigger_id": None,
                "trigger_status": None,
            },
            {
                "id": f"asset:{asset2_id}",
                "label": "asset2",
                "type": "asset",
                "team": None,
                "asset_condition_type": None,
                "trigger_id": None,
                "trigger_status": None,
            },
            {
                "id": "dag:downstream_secondary",
                "label": "downstream_secondary",
                "type": "dag",
                "team": None,
                "asset_condition_type": None,
                "trigger_id": None,
                "trigger_status": None,
            },
        ],
    }


class TestGetDependencies:
    @pytest.mark.usefixtures("make_primary_connected_component")
    def test_should_response_200(self, test_client, expected_primary_component_response):
        with assert_queries_count(QUERY_COUNT):
            response = test_client.get("/dependencies")
        assert response.status_code == 200

        assert response.json() == expected_primary_component_response

    @pytest.mark.usefixtures("make_primary_connected_component")
    def test_delete_dag_should_response_401(self, unauthenticated_test_client):
        response = unauthenticated_test_client.get("/dependencies")
        assert response.status_code == 401

    @pytest.mark.usefixtures("make_primary_connected_component")
    def test_delete_dag_should_response_403(self, unauthorized_test_client):
        response = unauthorized_test_client.get("/dependencies")
        assert response.status_code == 403

    @pytest.mark.parametrize(
        ("node_id", "expected_response_fixture"),
        [
            # Primary Component
            ("dag:downstream", "expected_primary_component_response"),
            ("sensor:other_dag:downstream:external_task_sensor", "expected_primary_component_response"),
            ("dag:external_trigger_dag_id", "expected_primary_component_response"),
            (
                "trigger:external_trigger_dag_id:downstream:trigger_dag_run_operator",
                "expected_primary_component_response",
            ),
            ("dag:upstream", "expected_primary_component_response"),
            # Secondary Component
            ("dag:downstream_secondary", "expected_secondary_component_response"),
            ("dag:upstream_secondary", "expected_secondary_component_response"),
        ],
    )
    @pytest.mark.usefixtures("make_primary_connected_component", "make_secondary_connected_component")
    def test_with_node_id_filter(self, test_client, node_id, expected_response_fixture, request):
        expected_response = request.getfixturevalue(expected_response_fixture)
        with assert_queries_count(QUERY_COUNT):
            response = test_client.get("/dependencies", params={"node_id": node_id})
        assert response.status_code == 200

        assert response.json() == expected_response

    def test_with_node_id_filter_with_asset(
        self,
        test_client,
        asset1_id,
        asset2_id,
        expected_primary_component_response,
        expected_secondary_component_response,
    ):
        for asset_id, expected_response in (
            (asset1_id, expected_primary_component_response),
            (asset2_id, expected_secondary_component_response),
        ):
            with assert_queries_count(QUERY_COUNT):
                response = test_client.get("/dependencies", params={"node_id": f"asset:{asset_id}"})
            assert response.status_code == 200

            assert response.json() == expected_response

    @pytest.mark.parametrize(
        "params",
        [
            pytest.param({}, id="every-dag"),
            pytest.param({"node_id": "dag:downstream"}, id="a-dags-graph"),
            pytest.param({"dependency_type": "data"}, id="an-assets-data-graph"),
        ],
    )
    @mock.patch.object(
        SimpleAuthManager,
        "get_authorized_assets",
        autospec=True,
        side_effect=SimpleAuthManager.get_authorized_assets,
    )
    @mock.patch.object(
        BaseAuthManager,
        "get_authorized_dag_ids",
        autospec=True,
        side_effect=BaseAuthManager.get_authorized_dag_ids,
    )
    def test_asset_watchers_feed_their_asset_with_their_triggers_status(
        self, mock_dag_ids, mock_assets, test_client, session, asset1_id, params
    ):
        running = _watch(session, asset1_id, "kafka_watcher")
        failing = _watch(session, asset1_id, "sqs_watcher", failures=3)
        # GET /triggers lists such a trigger by its task or callback, not by the assets it watches.
        for used_by in ("ti_id", "callback_id"):
            _watch(session, asset1_id, f"{used_by}_watcher").used_by_ref = {used_by: "0"}
        session.commit()
        if params.get("dependency_type") == "data":
            params = {**params, "node_id": f"asset:{asset1_id}"}

        response = test_client.get("/dependencies", params=params)

        assert response.status_code == 200
        assert _watcher_graph(response.json()) == (
            [
                (f"asset-watcher:{asset1_id}:{running.id}", "kafka_watcher", running.id, "running"),
                (f"asset-watcher:{asset1_id}:{failing.id}", "sqs_watcher", failing.id, "failing"),
            ],
            [
                (f"asset-watcher:{asset1_id}:{running.id}", f"asset:{asset1_id}"),
                (f"asset-watcher:{asset1_id}:{failing.id}", f"asset:{asset1_id}"),
            ],
        )
        # The auth manager may check every Dag and asset to answer, so each lookup runs once a request.
        assert (mock_dag_ids.call_count, mock_assets.call_count) == (1, 1)

    def test_asset_watchers_are_looked_up_in_one_query(self, test_client, session, asset1_id, asset2_id):
        shared = _watch(session, asset1_id, "first_watcher")
        with count_queries() as one:
            test_client.get("/dependencies")
        second = _watch(session, asset1_id, "second_watcher", failures=1)
        _watch(session, asset2_id, "first_watcher", trigger=shared)
        with count_queries() as three:
            response = test_client.get("/dependencies")

        assert sum(three.values()) == sum(one.values())
        assert {node[0] for node in _watcher_graph(response.json())[0]} == {
            f"asset-watcher:{asset1_id}:{shared.id}",
            f"asset-watcher:{asset1_id}:{second.id}",
            f"asset-watcher:{asset2_id}:{shared.id}",
        }

    @pytest.mark.parametrize(
        ("readable_assets", "can_read_assets", "shows_asset"),
        [
            pytest.param(set(), True, False, id="unreadable-asset"),
            # The FAB auth manager lists every asset id and leaves the asset read check to the route.
            pytest.param(None, False, True, id="no-asset-read"),
        ],
    )
    @mock.patch(f"{SIMPLE_AUTH}.is_authorized_asset", autospec=True)
    @mock.patch(f"{SIMPLE_AUTH}.get_authorized_assets", autospec=True)
    def test_watchers_show_only_where_the_caller_could_read_their_trigger(
        self,
        mock_assets,
        mock_can_read_assets,
        test_client,
        session,
        asset1_id,
        readable_assets,
        can_read_assets,
        shows_asset,
    ):
        _watch(session, asset1_id, "secret_watcher", failures=1)
        mock_assets.return_value = {asset1_id} if readable_assets is None else readable_assets
        mock_can_read_assets.return_value = can_read_assets

        response = test_client.get("/dependencies", params={"node_id": "dag:downstream"})

        assert response.status_code == 200
        result = response.json()
        assert (f"asset:{asset1_id}" in {node["id"] for node in result["nodes"]}) is shows_asset
        assert _watcher_graph(result) == ([], [])

    @pytest.mark.usefixtures("make_primary_connected_component", "make_secondary_connected_component")
    def test_with_node_id_filter_not_found(self, test_client):
        response = test_client.get("/dependencies", params={"node_id": "missing_node_id"})
        assert response.status_code == 404

        assert response.json() == {
            "detail": "Unique connected component not found, got [] for connected components of node missing_node_id, expected only 1 connected component.",
        }

    @pytest.mark.parametrize(
        ("dependency_type", "has_dag", "has_task"),
        [
            (None, True, False),  # default is scheduling
            ("scheduling", True, False),
            ("data", False, True),
        ],
    )
    def test_dependency_type_filter(self, test_client, asset1_id, dependency_type, has_dag, has_task):
        params = {"node_id": f"asset:{asset1_id}"}
        if dependency_type is not None:
            params["dependency_type"] = dependency_type

        response = test_client.get("/dependencies", params=params)
        assert response.status_code == 200

        result = response.json()
        node_types = {node["type"] for node in result["nodes"]}

        assert "asset" in node_types
        assert ("dag" in node_types) == has_dag
        assert ("task" in node_types) == has_task

    def test_data_dependencies_graph_structure(self, test_client, asset1_id):
        response = test_client.get(
            "/dependencies",
            params={"node_id": f"asset:{asset1_id}", "dependency_type": "data"},
        )
        assert response.status_code == 200

        result = response.json()

        # Verify the exact nodes - should have asset and its producing task
        nodes_by_id = {node["id"]: node for node in result["nodes"]}
        assert f"asset:{asset1_id}" in nodes_by_id
        assert nodes_by_id[f"asset:{asset1_id}"]["label"] == "asset1"
        assert nodes_by_id[f"asset:{asset1_id}"]["type"] == "asset"

        # The producing task should be from upstream dag with task2
        task_node_id = "task:upstream__SEPARATOR__task2"
        assert task_node_id in nodes_by_id

        # Task label includes dag_id.task_id for disambiguation
        assert nodes_by_id[task_node_id]["label"] == "upstream.task2"
        assert nodes_by_id[task_node_id]["type"] == "task"
        # No team association in the default fixture
        assert nodes_by_id[task_node_id]["team"] is None

        # Task should point to asset (producing task → asset)
        edges = result["edges"]
        edge_tuples = {(e["source_id"], e["target_id"]) for e in edges}
        assert (task_node_id, f"asset:{asset1_id}") in edge_tuples

    def test_data_dependencies_requires_asset_node_id(self, test_client):
        # No node_id
        response = test_client.get("/dependencies", params={"dependency_type": "data"})
        assert response.status_code == 400

        # Non-asset node_id
        response = test_client.get("/dependencies", params={"dependency_type": "data", "node_id": "dag:test"})
        assert response.status_code == 400

    @mock.patch(
        "airflow.api_fastapi.auth.managers.base_auth_manager.BaseAuthManager.get_authorized_dag_ids",
        return_value={"upstream", "downstream"},
    )
    @pytest.mark.usefixtures("make_primary_connected_component", "make_secondary_connected_component")
    def test_scheduling_dependencies_respects_readable_dags_filter(self, _, test_client):
        response = test_client.get("/dependencies")
        assert response.status_code == 200

        result = response.json()
        dag_node_ids = {node["id"] for node in result["nodes"] if node["type"] == "dag"}
        expected_present = ["dag:upstream", "dag:downstream"]
        expected_absent = [
            "dag:other_dag",
            "dag:external_trigger_dag_id",
            "dag:upstream_secondary",
            "dag:downstream_secondary",
        ]
        for node_id in expected_present:
            assert node_id in dag_node_ids
        for node_id in expected_absent:
            assert node_id not in dag_node_ids

    @mock.patch(
        "airflow.api_fastapi.auth.managers.base_auth_manager.BaseAuthManager.get_authorized_dag_ids",
        return_value={"downstream"},
    )
    @pytest.mark.usefixtures("make_primary_connected_component")
    def test_scheduling_dependencies_redacts_trigger_sensor_endpoints_referencing_unreadable_dags(
        self, _, test_client, asset1_id
    ):
        """Trigger/sensor dependency objects under a readable top-level DAG must
        not leak unreadable DAG identifiers through ``dep.node_id`` /
        ``dep.source`` / ``dep.target``. The top-level filter only hides the
        unreadable DAG as a top-level key; this regression check covers the
        edge-endpoint leak."""
        response = test_client.get("/dependencies")
        assert response.status_code == 200

        result = response.json()
        unreadable_dag_ids = {"external_trigger_dag_id", "other_dag", "upstream"}

        # No node id may contain any unreadable DAG identifier (covers the
        # bare ``dag:`` nodes that the top-level filter already hid, plus
        # the ``trigger:.../sensor:...`` nodes whose ids embed both endpoints).
        for node in result["nodes"]:
            for unreadable in unreadable_dag_ids:
                assert unreadable not in node["id"], (
                    f"node id {node['id']!r} leaks unreadable DAG {unreadable!r}"
                )

        # No edge endpoint may be a ``dag:<unreadable>`` reference, and no
        # endpoint may be a ``trigger:.../sensor:...`` node whose id embeds
        # an unreadable DAG.
        for edge in result["edges"]:
            for endpoint in (edge["source_id"], edge["target_id"]):
                for unreadable in unreadable_dag_ids:
                    assert unreadable not in endpoint, (
                        f"edge endpoint {endpoint!r} leaks unreadable DAG {unreadable!r}"
                    )

        # The readable top-level DAG itself must still be present, along with
        # its legitimate asset-scheduled-by edge (asset ids are not DAG ids
        # and are unaffected by the readable-DAG filter).
        dag_node_ids = {node["id"] for node in result["nodes"] if node["type"] == "dag"}
        assert dag_node_ids == {"dag:downstream"}

    @pytest.mark.parametrize(
        ("readable_dags", "expected_present", "expected_absent"),
        [
            (
                {"upstream"},
                ["task:upstream__SEPARATOR__task2"],
                [],
            ),
            (
                {"downstream"},
                [],
                ["task:upstream__SEPARATOR__task2"],
            ),
        ],
    )
    @mock.patch("airflow.api_fastapi.auth.managers.base_auth_manager.BaseAuthManager.get_authorized_dag_ids")
    @pytest.mark.usefixtures("make_primary_connected_component")
    def test_data_dependencies_respects_readable_dags_filter(
        self,
        mock_get_authorized_dag_ids,
        test_client,
        asset1_id,
        readable_dags,
        expected_present,
        expected_absent,
    ):
        mock_get_authorized_dag_ids.return_value = readable_dags

        response = test_client.get(
            "/dependencies",
            params={"node_id": f"asset:{asset1_id}", "dependency_type": "data"},
        )
        assert response.status_code == 200

        result = response.json()
        nodes_by_id = {node["id"] for node in result["nodes"]}
        assert f"asset:{asset1_id}" in nodes_by_id
        for node_id in expected_present:
            assert node_id in nodes_by_id
        for node_id in expected_absent:
            assert node_id not in nodes_by_id

    @mock.patch("airflow.api_fastapi.auth.managers.base_auth_manager.BaseAuthManager.get_authorized_dag_ids")
    @pytest.mark.usefixtures("make_primary_connected_component", "make_secondary_connected_component")
    def test_data_dependencies_hides_unrelated_asset(
        self, mock_get_authorized_dag_ids, test_client, asset1_id, asset2_id
    ):
        # User only has read access to dags in the primary component, but asks for an asset
        # belonging exclusively to a disjoint (secondary) component. The graph must not
        # leak the asset's existence, name, or topology.
        mock_get_authorized_dag_ids.return_value = {"upstream", "downstream"}

        response = test_client.get(
            "/dependencies",
            params={"node_id": f"asset:{asset2_id}", "dependency_type": "data"},
        )
        assert response.status_code == 404

    @mock.patch(
        "airflow.api_fastapi.auth.managers.base_auth_manager.BaseAuthManager.get_authorized_dag_ids",
        return_value=set(),
    )
    @pytest.mark.usefixtures("make_primary_connected_component")
    def test_data_dependencies_hides_asset_when_user_has_no_dag_access(self, _, test_client, asset1_id):
        response = test_client.get(
            "/dependencies",
            params={"node_id": f"asset:{asset1_id}", "dependency_type": "data"},
        )
        assert response.status_code == 404

    @mock.patch(
        "airflow.api_fastapi.auth.managers.simple.simple_auth_manager.SimpleAuthManager.get_authorized_assets",
        autospec=True,
        return_value=set(),
    )
    @pytest.mark.usefixtures("make_primary_connected_component")
    def test_scheduling_dependencies_hides_assets_the_caller_may_not_read(self, _, test_client, asset1_id):
        """Reading the Dags around an asset must not expose the asset itself, nor its edges."""
        response = test_client.get("/dependencies")

        assert response.status_code == 200
        result = response.json()
        node_ids = {node["id"] for node in result["nodes"]}
        assert f"asset:{asset1_id}" not in node_ids
        assert {"dag:upstream", "dag:downstream"} <= node_ids
        edge_endpoints = {edge["source_id"] for edge in result["edges"]} | {
            edge["target_id"] for edge in result["edges"]
        }
        assert f"asset:{asset1_id}" not in edge_endpoints

    @mock.patch(
        "airflow.api_fastapi.auth.managers.simple.simple_auth_manager.SimpleAuthManager.get_authorized_assets",
        autospec=True,
    )
    def test_scheduling_dependencies_hides_unreadable_gate_leaf(
        self, mock_get_authorized_assets, dag_maker, test_client, session
    ):
        asset_a = Asset(uri="s3://gate-bucket/a", name="gate_asset_a")
        asset_b = Asset(uri="s3://gate-bucket/b", name="gate_asset_b")
        with dag_maker(
            dag_id="gate_downstream", schedule=(asset_a & asset_b), serialized=True, session=session
        ):
            EmptyOperator(task_id="consume")
        dag_maker.sync_dagbag_to_db()
        asset_a_id = session.scalar(select(AssetModel.id).where(AssetModel.name == "gate_asset_a"))
        asset_b_id = session.scalar(select(AssetModel.id).where(AssetModel.name == "gate_asset_b"))
        mock_get_authorized_assets.return_value = {asset_a_id}

        response = test_client.get("/dependencies", params={"node_id": "dag:gate_downstream"})

        assert response.status_code == 200
        result = response.json()
        node_ids = {node["id"] for node in result["nodes"]}
        assert f"asset:{asset_a_id}" in node_ids
        assert f"asset:{asset_b_id}" not in node_ids
        assert "gate_asset_b" not in {node["label"] for node in result["nodes"]}
        gate_node = next(node for node in result["nodes"] if node["type"] == "asset-condition")
        edge_tuples = {(edge["source_id"], edge["target_id"]) for edge in result["edges"]}
        assert (f"asset:{asset_a_id}", gate_node["id"]) in edge_tuples
        assert (f"asset:{asset_b_id}", gate_node["id"]) not in edge_tuples

    @mock.patch(
        "airflow.api_fastapi.auth.managers.simple.simple_auth_manager.SimpleAuthManager.get_authorized_assets",
        autospec=True,
        return_value=set(),
    )
    @pytest.mark.usefixtures("make_primary_connected_component")
    def test_scheduling_dependencies_with_unreadable_asset_node_id_responds_404(
        self, _, test_client, asset1_id
    ):
        """Selecting an unreadable asset is served like a nonexistent node, so its existence does not leak."""
        response = test_client.get("/dependencies", params={"node_id": f"asset:{asset1_id}"})

        assert response.status_code == 404
        assert "asset1" not in response.text

    def test_scheduling_dependencies_hides_gate_leaf_without_id(self, dag_maker, test_client, session):
        """A leaf the Dag processor has not enriched with an id yet cannot be authorized, so it is hidden."""
        asset_a = Asset(uri="s3://gate-bucket/a", name="gate_asset_a")
        asset_b = Asset(uri="s3://gate-bucket/b", name="gate_asset_b")
        with dag_maker(
            dag_id="gate_downstream", schedule=(asset_a & asset_b), serialized=True, session=session
        ):
            EmptyOperator(task_id="consume")
        dag_maker.sync_dagbag_to_db()
        dag_model = session.get(DagModel, "gate_downstream")
        stale_expression = {
            "all": [
                {"asset": {"name": "gate_asset_a", "uri": "s3://gate-bucket/a", "id": None}},
                {"asset": {"name": "gate_asset_b", "uri": "s3://gate-bucket/b"}},
            ]
        }
        dag_model.asset_expression = stale_expression
        session.commit()

        response = test_client.get("/dependencies", params={"node_id": "dag:gate_downstream"})

        assert response.status_code == 200
        result = response.json()
        assert not any(node["type"] == "asset" for node in result["nodes"])
        assert {"gate_asset_a", "gate_asset_b"}.isdisjoint(node["label"] for node in result["nodes"])

    @mock.patch(
        "airflow.api_fastapi.auth.managers.simple.simple_auth_manager.SimpleAuthManager.get_authorized_assets",
        autospec=True,
        return_value=set(),
    )
    @pytest.mark.usefixtures("make_primary_connected_component")
    def test_data_dependencies_hides_asset_the_caller_may_not_read(self, _, test_client, asset1_id):
        """An unreadable root asset is served like a nonexistent one, even when its Dags are readable."""
        response = test_client.get(
            "/dependencies", params={"node_id": f"asset:{asset1_id}", "dependency_type": "data"}
        )

        assert response.status_code == 404

    @mock.patch(
        "airflow.api_fastapi.auth.managers.simple.simple_auth_manager.SimpleAuthManager.get_authorized_assets",
        autospec=True,
    )
    def test_data_dependencies_hides_unreadable_sibling_asset(
        self, mock_get_authorized_assets, dag_maker, test_client, session
    ):
        """The BFS through a gate must neither name an unreadable sibling asset nor expand past it."""
        asset_a = Asset(uri="s3://gate-bucket/a", name="gate_asset_a")
        asset_b = Asset(uri="s3://gate-bucket/b", name="gate_asset_b")
        with dag_maker(dag_id="gate_upstream_b", serialized=True, session=session):
            EmptyOperator(task_id="produce_b", outlets=[asset_b])
        with dag_maker(
            dag_id="gate_downstream", schedule=(asset_a & asset_b), serialized=True, session=session
        ):
            EmptyOperator(task_id="consume")
        dag_maker.sync_dagbag_to_db()
        asset_a_id = session.scalar(select(AssetModel.id).where(AssetModel.name == "gate_asset_a"))
        asset_b_id = session.scalar(select(AssetModel.id).where(AssetModel.name == "gate_asset_b"))
        mock_get_authorized_assets.return_value = {asset_a_id}

        response = test_client.get(
            "/dependencies", params={"node_id": f"asset:{asset_a_id}", "dependency_type": "data"}
        )

        assert response.status_code == 200
        result = response.json()
        node_ids = {node["id"] for node in result["nodes"]}
        assert f"asset:{asset_a_id}" in node_ids
        assert f"asset:{asset_b_id}" not in node_ids
        assert "gate_asset_b" not in {node["label"] for node in result["nodes"]}
        assert not any(node_id.startswith("task:gate_upstream_b") for node_id in node_ids)

    @mock.patch(
        "airflow.api_fastapi.auth.managers.simple.simple_auth_manager.SimpleAuthManager.get_authorized_assets",
        autospec=True,
    )
    def test_data_dependencies_hides_gate_leaf_without_id(
        self, mock_get_authorized_assets, dag_maker, test_client, session
    ):
        """A gate leaf the Dag processor has not enriched with an id yet is hidden, not a 500."""
        asset_a = Asset(uri="s3://gate-bucket/a", name="gate_asset_a")
        asset_b = Asset(uri="s3://gate-bucket/b", name="gate_asset_b")
        with dag_maker(
            dag_id="gate_downstream", schedule=(asset_a & asset_b), serialized=True, session=session
        ):
            EmptyOperator(task_id="consume")
        dag_maker.sync_dagbag_to_db()
        asset_a_id = session.scalar(select(AssetModel.id).where(AssetModel.name == "gate_asset_a"))
        asset_b_id = session.scalar(select(AssetModel.id).where(AssetModel.name == "gate_asset_b"))
        mock_get_authorized_assets.return_value = {asset_a_id, asset_b_id}
        dag_model = session.get(DagModel, "gate_downstream")
        dag_model.asset_expression = {
            "all": [
                {"asset": {"name": "gate_asset_a", "uri": "s3://gate-bucket/a", "id": asset_a_id}},
                {"asset": {"name": "gate_asset_b", "uri": "s3://gate-bucket/b", "id": None}},
            ]
        }
        session.commit()

        response = test_client.get(
            "/dependencies", params={"node_id": f"asset:{asset_a_id}", "dependency_type": "data"}
        )

        assert response.status_code == 200
        result = response.json()
        node_ids = {node["id"] for node in result["nodes"]}
        assert f"asset:{asset_a_id}" in node_ids
        assert "asset:None" not in node_ids
        assert "gate_asset_b" not in {node["label"] for node in result["nodes"]}

    def test_scheduling_dependencies_include_team_name(self, dag_maker, test_client, session):
        team = Team(name="my-team")
        session.add(team)
        bundle = DagBundleModel(name="team-bundle-sched")
        bundle.teams.append(team)
        session.add(bundle)
        session.flush()

        with dag_maker(
            dag_id="team_upstream",
            serialized=True,
            session=session,
            bundle_name="team-bundle-sched",
        ):
            EmptyOperator(task_id="t1", outlets=[Asset(uri="s3://team-asset/1", name="team_asset")])

        with dag_maker(
            dag_id="team_downstream",
            schedule=[Asset(uri="s3://team-asset/1", name="team_asset")],
            serialized=True,
            session=session,
            bundle_name="team-bundle-sched",
        ):
            EmptyOperator(task_id="t2")

        dag_maker.sync_dagbag_to_db()

        response = test_client.get("/dependencies")
        assert response.status_code == 200

        result = response.json()
        dag_nodes = {node["id"]: node for node in result["nodes"] if node["type"] == "dag"}
        assert dag_nodes["dag:team_upstream"]["team"] == "my-team"
        assert dag_nodes["dag:team_downstream"]["team"] == "my-team"

    def test_data_dependencies_include_team_name_on_task_nodes(self, dag_maker, test_client, session):
        team = Team(name="data-team")
        session.add(team)
        bundle = DagBundleModel(name="team-bundle-data")
        bundle.teams.append(team)
        session.add(bundle)
        session.flush()

        asset = Asset(uri="s3://team-data-asset/1", name="team_data_asset")
        with dag_maker(
            dag_id="producer_dag",
            serialized=True,
            session=session,
            bundle_name="team-bundle-data",
        ):
            EmptyOperator(task_id="produce_task", outlets=[asset])

        dag_maker.sync_dagbag_to_db()

        asset_id = session.scalar(select(AssetModel.id).where(AssetModel.name == "team_data_asset"))

        response = test_client.get(
            "/dependencies",
            params={"node_id": f"asset:{asset_id}", "dependency_type": "data"},
        )
        assert response.status_code == 200

        result = response.json()
        task_nodes = [node for node in result["nodes"] if node["type"] == "task"]
        assert len(task_nodes) == 1
        assert task_nodes[0]["team"] == "data-team"

    def test_trigger_target_without_scheduling_dependencies_is_materialised(self, dag_maker, test_client):
        """A DAG triggered via TriggerDagRunOperator that has no scheduling dependencies must still appear as a node"""
        with dag_maker(dag_id="parent_dag", serialized=True):
            TriggerDagRunOperator(task_id="trigger_child_dag", trigger_dag_id="child_dag")

        with dag_maker(dag_id="child_dag", serialized=True):
            EmptyOperator(task_id="some_task")

        dag_maker.sync_dagbag_to_db()

        response = test_client.get("/dependencies")
        assert response.status_code == 200

        result = response.json()
        node_ids = {node["id"] for node in result["nodes"]}
        assert "dag:child_dag" in node_ids

        expected_edge = (
            "trigger:parent_dag:child_dag:trigger_child_dag",
            "dag:child_dag",
        )
        actual_edges = {(edge["source_id"], edge["target_id"]) for edge in result["edges"]}
        assert expected_edge in actual_edges

    def test_scheduling_dependencies_expands_asset_and_gate(self, dag_maker, test_client, session):
        """A Dag scheduled by multiple ANDed assets renders an and-gate node instead of flat asset edges."""
        asset_a = Asset(uri="s3://gate-bucket/a", name="gate_asset_a")
        asset_b = Asset(uri="s3://gate-bucket/b", name="gate_asset_b")

        with dag_maker(dag_id="gate_upstream", serialized=True, session=session):
            EmptyOperator(task_id="produce", outlets=[asset_a, asset_b])

        with dag_maker(
            dag_id="gate_downstream",
            schedule=(asset_a & asset_b),
            serialized=True,
            session=session,
        ):
            EmptyOperator(task_id="consume")

        dag_maker.sync_dagbag_to_db()

        asset_a_id = session.scalar(select(AssetModel.id).where(AssetModel.name == "gate_asset_a"))
        asset_b_id = session.scalar(select(AssetModel.id).where(AssetModel.name == "gate_asset_b"))

        response = test_client.get("/dependencies", params={"node_id": "dag:gate_downstream"})
        assert response.status_code == 200

        result = response.json()
        gate_node = next(node for node in result["nodes"] if node["type"] == "asset-condition")
        assert gate_node["asset_condition_type"] == "and-gate"

        edge_tuples = {(edge["source_id"], edge["target_id"]) for edge in result["edges"]}
        assert (gate_node["id"], "dag:gate_downstream") in edge_tuples
        assert (f"asset:{asset_a_id}", gate_node["id"]) in edge_tuples
        assert (f"asset:{asset_b_id}", gate_node["id"]) in edge_tuples

        # The flat asset -> dag edge is replaced by the gate, not duplicated alongside it.
        assert (f"asset:{asset_a_id}", "dag:gate_downstream") not in edge_tuples
        assert (f"asset:{asset_b_id}", "dag:gate_downstream") not in edge_tuples

        # The producer side (unrelated to the consumer's gate) is untouched.
        assert ("dag:gate_upstream", f"asset:{asset_a_id}") in edge_tuples
        assert ("dag:gate_upstream", f"asset:{asset_b_id}") in edge_tuples

    def test_scheduling_dependencies_expands_nested_boolean_groups(self, dag_maker, test_client, session):
        """`(a & b) | (c & d)` renders both and-gates under the or-gate -- no sibling branch dropped."""
        asset_a = Asset(uri="s3://nested-bucket/a", name="nested_asset_a")
        asset_b = Asset(uri="s3://nested-bucket/b", name="nested_asset_b")
        asset_c = Asset(uri="s3://nested-bucket/c", name="nested_asset_c")
        asset_d = Asset(uri="s3://nested-bucket/d", name="nested_asset_d")

        with dag_maker(
            dag_id="nested_downstream",
            schedule=((asset_a & asset_b) | (asset_c & asset_d)),
            serialized=True,
            session=session,
        ):
            EmptyOperator(task_id="consume")

        dag_maker.sync_dagbag_to_db()

        asset_ids = {
            name: session.scalar(select(AssetModel.id).where(AssetModel.name == name))
            for name in ("nested_asset_a", "nested_asset_b", "nested_asset_c", "nested_asset_d")
        }

        response = test_client.get("/dependencies", params={"node_id": "dag:nested_downstream"})
        assert response.status_code == 200

        result = response.json()
        gates = [node for node in result["nodes"] if node["type"] == "asset-condition"]
        or_gates = [g for g in gates if g["asset_condition_type"] == "or-gate"]
        and_gates = [g for g in gates if g["asset_condition_type"] == "and-gate"]
        # Both nested and-groups survive: one or-gate, two distinct and-gates.
        assert len(or_gates) == 1
        assert len(and_gates) == 2
        assert and_gates[0]["id"] != and_gates[1]["id"]

        edge_tuples = {(edge["source_id"], edge["target_id"]) for edge in result["edges"]}
        or_gate_id = or_gates[0]["id"]
        assert (or_gate_id, "dag:nested_downstream") in edge_tuples
        # Each and-gate feeds the or-gate, and each is fed by exactly its two assets.
        for and_gate in and_gates:
            assert (and_gate["id"], or_gate_id) in edge_tuples
            feeders = {src for src, tgt in edge_tuples if tgt == and_gate["id"]}
            assert feeders in (
                {f"asset:{asset_ids['nested_asset_a']}", f"asset:{asset_ids['nested_asset_b']}"},
                {f"asset:{asset_ids['nested_asset_c']}", f"asset:{asset_ids['nested_asset_d']}"},
            )
        # All four assets are represented, none dropped.
        all_feeders = {src for src, tgt in edge_tuples if tgt in {g["id"] for g in and_gates}}
        assert all_feeders == {f"asset:{aid}" for aid in asset_ids.values()}

    def test_scheduling_dependencies_expands_gate_with_unresolved_asset_ref(
        self, dag_maker, test_client, session
    ):
        """An AND/OR condition mixing a resolved asset with an unresolved Asset.ref(...) must not 500.

        Asset.ref(...) serializes its half of the expression as {"asset_ref": {"name": ...}},
        distinct from the {"asset-name-ref": ...} shape the rest of get_upstream_assets expects.
        """
        asset_a = Asset(uri="s3://gate-bucket/ref-a", name="gate_asset_ref_a")

        with dag_maker(
            dag_id="gate_downstream_with_ref",
            schedule=(asset_a & Asset.ref(name="not_yet_registered_asset")),
            serialized=True,
            session=session,
        ):
            EmptyOperator(task_id="consume")

        dag_maker.sync_dagbag_to_db()

        asset_a_id = session.scalar(select(AssetModel.id).where(AssetModel.name == "gate_asset_ref_a"))

        response = test_client.get("/dependencies", params={"node_id": "dag:gate_downstream_with_ref"})
        assert response.status_code == 200

        result = response.json()
        nodes_by_id = {node["id"]: node for node in result["nodes"]}
        assert nodes_by_id["asset-name-ref:not_yet_registered_asset"]["type"] == "asset-name-ref"

        edge_tuples = {(edge["source_id"], edge["target_id"]) for edge in result["edges"]}
        gate_node_id = next(node["id"] for node in result["nodes"] if node["type"] == "asset-condition")
        assert (f"asset:{asset_a_id}", gate_node_id) in edge_tuples
        assert ("asset-name-ref:not_yet_registered_asset", gate_node_id) in edge_tuples

    def test_scheduling_dependencies_survives_unrecognized_asset_expression(
        self, dag_maker, test_client, session
    ):
        """A Dag whose asset_expression get_upstream_assets can't parse must not break the whole endpoint.

        The gate expansion falls back to that one Dag's flat asset edge instead of 500ing for
        every caller.
        """
        asset_a = Asset(uri="s3://gate-bucket/broken", name="gate_asset_broken")

        with dag_maker(
            dag_id="gate_downstream_broken",
            schedule=[asset_a],
            serialized=True,
            session=session,
        ):
            EmptyOperator(task_id="consume")

        dag_maker.sync_dagbag_to_db()

        dag_model = session.scalar(select(DagModel).where(DagModel.dag_id == "gate_downstream_broken"))
        dag_model.asset_expression = {"any": [{"weird-op": {}}]}
        session.commit()

        asset_a_id = session.scalar(select(AssetModel.id).where(AssetModel.name == "gate_asset_broken"))

        response = test_client.get("/dependencies", params={"node_id": "dag:gate_downstream_broken"})
        assert response.status_code == 200

        result = response.json()
        assert not any(node["type"] == "asset-condition" for node in result["nodes"])
        edge_tuples = {(edge["source_id"], edge["target_id"]) for edge in result["edges"]}
        assert (f"asset:{asset_a_id}", "dag:gate_downstream_broken") in edge_tuples

    def test_data_dependencies_routes_through_dag_level_schedule_without_task_inlet(
        self, dag_maker, test_client, session
    ):
        """An asset that schedules a Dag via `schedule=`, with no task declaring it as an inlet,
        must still connect to that Dag's entry task in the data-dependencies (Task Dependencies) graph.

        Uses the list form (`schedule=[asset_a]`), since that's the common way a single-asset
        schedule is written -- and, like the bare-asset form, it must not render a redundant
        single-input AND/OR gate.
        """
        asset_a = Asset(uri="s3://data-dep-bucket/a", name="data_dep_asset_a")

        with dag_maker(
            dag_id="data_dep_downstream",
            schedule=[asset_a],
            serialized=True,
            session=session,
        ):
            EmptyOperator(task_id="entry_task")

        dag_maker.sync_dagbag_to_db()

        asset_a_id = session.scalar(select(AssetModel.id).where(AssetModel.name == "data_dep_asset_a"))

        response = test_client.get(
            "/dependencies", params={"node_id": f"asset:{asset_a_id}", "dependency_type": "data"}
        )
        assert response.status_code == 200

        result = response.json()
        entry_task_node_id = "task:data_dep_downstream__SEPARATOR__entry_task"
        nodes_by_id = {node["id"]: node for node in result["nodes"]}
        assert nodes_by_id[entry_task_node_id]["type"] == "task"
        assert not any(node["type"] == "asset-condition" for node in result["nodes"])

        edge_tuples = {(edge["source_id"], edge["target_id"]) for edge in result["edges"]}
        assert (f"asset:{asset_a_id}", entry_task_node_id) in edge_tuples

    def test_data_dependencies_routes_through_asset_condition_gate(self, dag_maker, test_client, session):
        """When the scheduling Dag's condition combines multiple assets, the data-dependencies graph
        must show the gate (not a misleading direct edge from just one of the assets).
        """
        asset_a = Asset(uri="s3://data-dep-bucket/gate-a", name="data_dep_gate_asset_a")
        asset_b = Asset(uri="s3://data-dep-bucket/gate-b", name="data_dep_gate_asset_b")

        with dag_maker(dag_id="data_dep_gate_upstream", serialized=True, session=session):
            EmptyOperator(task_id="produce_b", outlets=[asset_b])

        with dag_maker(
            dag_id="data_dep_gate_downstream",
            schedule=(asset_a & asset_b),
            serialized=True,
            session=session,
        ):
            EmptyOperator(task_id="entry_task")

        dag_maker.sync_dagbag_to_db()

        asset_a_id = session.scalar(select(AssetModel.id).where(AssetModel.name == "data_dep_gate_asset_a"))
        asset_b_id = session.scalar(select(AssetModel.id).where(AssetModel.name == "data_dep_gate_asset_b"))

        response = test_client.get(
            "/dependencies", params={"node_id": f"asset:{asset_a_id}", "dependency_type": "data"}
        )
        assert response.status_code == 200

        result = response.json()
        entry_task_node_id = "task:data_dep_gate_downstream__SEPARATOR__entry_task"
        gate_node = next(node for node in result["nodes"] if node["type"] == "asset-condition")
        assert gate_node["asset_condition_type"] == "and-gate"

        edge_tuples = {(edge["source_id"], edge["target_id"]) for edge in result["edges"]}
        assert (gate_node["id"], entry_task_node_id) in edge_tuples
        assert (f"asset:{asset_a_id}", gate_node["id"]) in edge_tuples
        assert (f"asset:{asset_b_id}", gate_node["id"]) in edge_tuples
        # No misleading direct edge bypassing the gate.
        assert (f"asset:{asset_a_id}", entry_task_node_id) not in edge_tuples

        # BFS continues through the sibling asset in the gate to find its producer.
        producer_task_node_id = "task:data_dep_gate_upstream__SEPARATOR__produce_b"
        assert (producer_task_node_id, f"asset:{asset_b_id}") in edge_tuples

    def test_data_dependencies_batches_entry_point_resolution_across_scheduled_dags(
        self, dag_maker, test_client, session
    ):
        """Resolving each scheduled Dag's entry task must not cost one query (and one full Dag
        deserialization) per Dag: the query count must stay flat as the number of Dags an asset
        schedules grows, not scale linearly with it.
        """
        asset_a = Asset(uri="s3://data-dep-bucket/batch-a", name="data_dep_batch_asset_a")
        dag_ids = [f"data_dep_batch_downstream_{i}" for i in range(3)]

        for dag_id in dag_ids:
            with dag_maker(
                dag_id=dag_id,
                schedule=[asset_a],
                serialized=True,
                session=session,
            ):
                EmptyOperator(task_id="entry_task")

        dag_maker.sync_dagbag_to_db()

        asset_a_id = session.scalar(select(AssetModel.id).where(AssetModel.name == "data_dep_batch_asset_a"))

        with assert_queries_count(14):
            response = test_client.get(
                "/dependencies", params={"node_id": f"asset:{asset_a_id}", "dependency_type": "data"}
            )
        assert response.status_code == 200

        result = response.json()
        nodes_by_id = {node["id"]: node for node in result["nodes"]}
        for dag_id in dag_ids:
            entry_task_node_id = f"task:{dag_id}__SEPARATOR__entry_task"
            assert nodes_by_id[entry_task_node_id]["type"] == "task"

    def test_data_dependencies_batches_inlet_resolution_across_producing_tasks(
        self, dag_maker, test_client, session
    ):
        """Producing tasks trace upstream through their own inlets; that inlet lookup must be
        batched across all producing tasks in a round, not issued once per task."""
        asset_a = Asset(uri="s3://data-dep-bucket/inlet-batch-a", name="data_dep_inlet_batch_asset_a")
        dag_ids = [f"data_dep_inlet_batch_producer_{i}" for i in range(3)]

        for dag_id in dag_ids:
            with dag_maker(
                dag_id=dag_id,
                schedule=None,
                serialized=True,
                session=session,
            ):
                EmptyOperator(task_id="produce", outlets=[asset_a])

        dag_maker.sync_dagbag_to_db()

        asset_a_id = session.scalar(
            select(AssetModel.id).where(AssetModel.name == "data_dep_inlet_batch_asset_a")
        )

        expected_query_count = 13
        with assert_queries_count(expected_query_count):
            response = test_client.get(
                "/dependencies", params={"node_id": f"asset:{asset_a_id}", "dependency_type": "data"}
            )
        assert response.status_code == 200

        result = response.json()
        nodes_by_id = {node["id"]: node for node in result["nodes"]}
        for dag_id in dag_ids:
            task_node_id = f"task:{dag_id}__SEPARATOR__produce"
            assert nodes_by_id[task_node_id]["type"] == "task"

    def test_data_dependencies_batches_outlet_resolution_across_consuming_tasks(
        self, dag_maker, test_client, session
    ):
        """Consuming tasks trace downstream through their own outlets; that outlet lookup must be
        batched across all consuming tasks in a round, not issued once per task."""
        asset_a = Asset(uri="s3://data-dep-bucket/outlet-batch-a", name="data_dep_outlet_batch_asset_a")
        dag_ids = [f"data_dep_outlet_batch_consumer_{i}" for i in range(3)]

        for dag_id in dag_ids:
            with dag_maker(
                dag_id=dag_id,
                schedule=None,
                serialized=True,
                session=session,
            ):
                EmptyOperator(task_id="consume", inlets=[asset_a])

        dag_maker.sync_dagbag_to_db()

        asset_a_id = session.scalar(
            select(AssetModel.id).where(AssetModel.name == "data_dep_outlet_batch_asset_a")
        )

        expected_query_count = 13
        with assert_queries_count(expected_query_count):
            response = test_client.get(
                "/dependencies", params={"node_id": f"asset:{asset_a_id}", "dependency_type": "data"}
            )
        assert response.status_code == 200

        result = response.json()
        nodes_by_id = {node["id"]: node for node in result["nodes"]}
        for dag_id in dag_ids:
            task_node_id = f"task:{dag_id}__SEPARATOR__consume"
            assert nodes_by_id[task_node_id]["type"] == "task"

    def test_data_dependencies_attributes_alias_produced_asset_to_source_task(
        self, dag_maker, test_client, session
    ):
        """An asset produced via an AssetAlias has no static outlet reference, so its producing
        task must be recovered from AssetEvent -- otherwise the consumer sees the asset with no
        producer. The asset is made visible through a consuming task (the realistic case; an asset
        with no reference at all is hidden by the readable-dags gate)."""
        from airflow.models.asset import AssetAliasModel, AssetEvent
        from airflow.sdk.definitions.asset import AssetAlias

        alias_asset = Asset(uri="s3://alias/resolved", name="alias_resolved_asset")

        with dag_maker(dag_id="alias_producer", serialized=True, session=session):
            EmptyOperator(task_id="produce_via_alias", outlets=[AssetAlias("resolving_alias")])
        dr = dag_maker.create_dagrun()

        with dag_maker(dag_id="alias_consumer", serialized=True, session=session):
            EmptyOperator(task_id="consume", inlets=[alias_asset])

        dag_maker.sync_dagbag_to_db()

        asset_id = session.scalar(select(AssetModel.id).where(AssetModel.name == "alias_resolved_asset"))
        asset_alias = session.scalar(select(AssetAliasModel).where(AssetAliasModel.name == "resolving_alias"))
        asset_alias.assets.append(session.get(AssetModel, asset_id))
        asset_alias.asset_events.append(
            AssetEvent(
                timestamp=pendulum.datetime(2024, 1, 1, tz="UTC"),
                asset_id=asset_id,
                source_dag_id="alias_producer",
                source_task_id="produce_via_alias",
                source_run_id=dr.run_id,
                source_map_index=-1,
            )
        )
        session.commit()

        response = test_client.get(
            "/dependencies", params={"node_id": f"asset:{asset_id}", "dependency_type": "data"}
        )
        assert response.status_code == 200

        result = response.json()
        producer_task_node_id = "task:alias_producer__SEPARATOR__produce_via_alias"
        consumer_task_node_id = "task:alias_consumer__SEPARATOR__consume"
        nodes_by_id = {node["id"]: node for node in result["nodes"]}
        assert nodes_by_id[producer_task_node_id]["type"] == "task"

        edge_tuples = {(edge["source_id"], edge["target_id"]) for edge in result["edges"]}
        # Producer edge recovered from the alias event, plus the consumer edge that made it visible.
        assert (producer_task_node_id, f"asset:{asset_id}") in edge_tuples
        assert (f"asset:{asset_id}", consumer_task_node_id) in edge_tuples


class TestGetAssetGroupDependencies:
    @pytest.fixture(autouse=True)
    def cleanup_assets(self):
        clear_db_assets()
        yield
        clear_db_assets()

    def test_should_respond_401(self, unauthenticated_test_client):
        response = unauthenticated_test_client.get("/asset_groups/dependencies", params={"group": "alpha"})
        assert response.status_code == 401

    def test_should_respond_403(self, unauthorized_test_client):
        response = unauthorized_test_client.get("/asset_groups/dependencies", params={"group": "alpha"})
        assert response.status_code == 403

    @mock.patch(f"{SIMPLE_AUTH}.is_authorized_asset", autospec=True, return_value=False)
    def test_should_respond_403_without_asset_read_access(self, _, test_client):
        response = test_client.get("/asset_groups/dependencies", params={"group": "alpha"})
        assert response.status_code == 403

    @pytest.mark.parametrize("connected", [False, True])
    @mock.patch(
        "airflow.api_fastapi.core_api.routes.ui.dependencies.get_scheduling_dependencies", autospec=True
    )
    def test_deep_dependency_chain(self, get_dependencies, connected, session, test_client):
        member = AssetModel(name="member", uri="s3://group/member", group="small")
        session.add(member)
        session.add(AssetActive.for_asset(member))
        session.commit()

        member_id = f"asset:{member.id}"
        chain = [
            f"dag:{i}" if i % 2 == 0 else f"asset:{member.id + i}" for i in range(sys.getrecursionlimit() + 1)
        ]
        ids = ["dag:producer", member_id, *chain]
        nodes = [{"id": key, "type": key.split(":")[0], "label": key} for key in ids]
        edges = [{"source_id": "dag:producer", "target_id": member_id}]
        if connected:
            edges.append({"source_id": member_id, "target_id": chain[0]})
        edges.extend({"source_id": a, "target_id": b} for a, b in pairwise(chain))
        get_dependencies.return_value = {"nodes": nodes, "edges": edges}

        response = test_client.get("/asset_groups/dependencies", params={"group": "small"})
        assert response.status_code == 200
        graph = response.json()
        assert graph["asset_node_ids"] == [member_id]
        assert [node["id"] for node in graph["nodes"]] == (ids if connected else ids[:2])
        assert len(graph["edges"]) == (len(edges) if connected else 1)

    def test_returns_full_group_graph_across_disconnected_components_beyond_one_page(
        self, dag_maker, test_client, session
    ):
        page_one_assets = [
            Asset(uri=f"s3://large/asset_{i}", name=f"large_asset_{i}", group="large_group")
            for i in range(51)
        ]
        disconnected_asset = Asset(
            uri="s3://large/disconnected_52", name="large_asset_51", group="large_group"
        )
        other_group_asset = Asset(uri="s3://other/asset", name="other_asset", group="other_group")

        with dag_maker(dag_id="large_producer_a", serialized=True, session=session):
            EmptyOperator(task_id="produce_batch", outlets=page_one_assets)
        with dag_maker(dag_id="large_producer_b", serialized=True, session=session):
            EmptyOperator(task_id="produce_last", outlets=[disconnected_asset])
        with dag_maker(
            dag_id="large_consumer_b", schedule=[disconnected_asset], serialized=True, session=session
        ):
            EmptyOperator(task_id="consume_last")
        with dag_maker(dag_id="other_group_dag", serialized=True, session=session):
            EmptyOperator(task_id="produce_other", outlets=[other_group_asset])

        dag_maker.sync_dagbag_to_db()

        expected_member_ids = set(
            session.scalars(select(AssetModel.id).where(AssetModel.group == "large_group"))
        )
        other_asset_id = session.scalar(select(AssetModel.id).where(AssetModel.name == "other_asset"))
        assert len(expected_member_ids) == 52

        response = test_client.get("/asset_groups/dependencies", params={"group": "large_group"})
        assert response.status_code == 200
        body = response.json()

        node_ids = {node["id"] for node in body["nodes"]}
        assert set(body["asset_node_ids"]) == {f"asset:{asset_id}" for asset_id in expected_member_ids}
        assert {"dag:large_producer_a", "dag:large_producer_b", "dag:large_consumer_b"} <= node_ids
        assert "dag:other_group_dag" not in node_ids
        assert f"asset:{other_asset_id}" not in node_ids

    @pytest.mark.parametrize("group_name", ["missing_group", "standalone_group"])
    @pytest.mark.usefixtures("make_primary_connected_component")
    def test_empty_or_unlinked_group_returns_empty_graph_not_global_graph(
        self, test_client, session, group_name
    ):
        standalone = AssetModel(name="standalone", uri="s3://standalone/a", group="standalone_group")
        session.add(standalone)
        session.add(AssetActive.for_asset(standalone))
        session.commit()

        response = test_client.get("/asset_groups/dependencies", params={"group": group_name})
        assert response.status_code == 200
        assert response.json() == {"nodes": [], "edges": [], "asset_node_ids": []}

    def test_excludes_inactive_assets_from_group_membership(self, dag_maker, test_client, session):
        active_asset = Asset(uri="s3://grp/active", name="grp_active", group="mixed_group")
        inactive_asset = Asset(uri="s3://grp/inactive", name="grp_inactive", group="mixed_group")

        with dag_maker(dag_id="active_producer", serialized=True, session=session):
            EmptyOperator(task_id="t1", outlets=[active_asset])
        with dag_maker(dag_id="inactive_producer", serialized=True, session=session):
            EmptyOperator(task_id="t2", outlets=[inactive_asset])
        dag_maker.sync_dagbag_to_db()

        active_id = session.scalar(select(AssetModel.id).where(AssetModel.name == "grp_active"))
        inactive_id = session.scalar(select(AssetModel.id).where(AssetModel.name == "grp_inactive"))
        session.execute(delete(AssetActive).where(AssetActive.name == "grp_inactive"))
        session.commit()

        response = test_client.get("/asset_groups/dependencies", params={"group": "mixed_group"})
        assert response.status_code == 200
        body = response.json()

        node_ids = {node["id"] for node in body["nodes"]}
        assert body["asset_node_ids"] == [f"asset:{active_id}"]
        assert "dag:active_producer" in node_ids
        assert "dag:inactive_producer" not in node_ids
        assert f"asset:{inactive_id}" not in node_ids

    @mock.patch(f"{SIMPLE_AUTH}.get_authorized_assets", autospec=True)
    def test_respects_readable_assets_filter(
        self, mock_get_authorized_assets, dag_maker, test_client, session
    ):
        visible = Asset(uri="s3://rbac/visible", name="rbac_visible", group="rbac_group")
        hidden = Asset(uri="s3://rbac/hidden", name="rbac_hidden", group="rbac_group")

        with dag_maker(dag_id="rbac_visible_dag", serialized=True, session=session):
            EmptyOperator(task_id="t1", outlets=[visible])
        with dag_maker(dag_id="rbac_hidden_dag", serialized=True, session=session):
            EmptyOperator(task_id="t2", outlets=[hidden])
        dag_maker.sync_dagbag_to_db()

        visible_id = session.scalar(select(AssetModel.id).where(AssetModel.name == "rbac_visible"))
        hidden_id = session.scalar(select(AssetModel.id).where(AssetModel.name == "rbac_hidden"))

        mock_get_authorized_assets.return_value = {visible_id}
        response = test_client.get("/asset_groups/dependencies", params={"group": "rbac_group"})
        assert response.status_code == 200
        body = response.json()

        node_ids = {node["id"] for node in body["nodes"]}
        assert body["asset_node_ids"] == [f"asset:{visible_id}"]
        assert "dag:rbac_visible_dag" in node_ids
        assert "dag:rbac_hidden_dag" not in node_ids
        assert f"asset:{hidden_id}" not in node_ids

        mock_get_authorized_assets.return_value = set()
        empty_response = test_client.get("/asset_groups/dependencies", params={"group": "rbac_group"})
        assert empty_response.status_code == 200
        assert empty_response.json() == {"nodes": [], "edges": [], "asset_node_ids": []}

    @pytest.mark.parametrize("special_group", ["", ".", "..", "team/data", "g-prefixed"])
    def test_supports_special_group_names(self, dag_maker, test_client, session, special_group):
        target = Asset(uri="s3://special/target", name="special_target", group=special_group)
        other = Asset(uri="s3://special/other", name="special_other", group="unrelated")

        with dag_maker(dag_id="special_target_dag", serialized=True, session=session):
            EmptyOperator(task_id="t1", outlets=[target])
        with dag_maker(dag_id="special_other_dag", serialized=True, session=session):
            EmptyOperator(task_id="t2", outlets=[other])
        dag_maker.sync_dagbag_to_db()

        target_id = session.scalar(select(AssetModel.id).where(AssetModel.name == "special_target"))
        other_id = session.scalar(select(AssetModel.id).where(AssetModel.name == "special_other"))

        response = test_client.get("/asset_groups/dependencies", params={"group": special_group})
        assert response.status_code == 200
        body = response.json()

        node_ids = {node["id"] for node in body["nodes"]}
        assert body["asset_node_ids"] == [f"asset:{target_id}"]
        assert "dag:special_target_dag" in node_ids
        assert "dag:special_other_dag" not in node_ids
        assert f"asset:{other_id}" not in node_ids

    def test_includes_asset_watchers_for_group_assets(self, dag_maker, test_client, session):
        watched = Asset(uri="s3://watched/a", name="watched_asset", group="watched_group")

        with dag_maker(dag_id="watched_dag", serialized=True, session=session):
            EmptyOperator(task_id="t1", outlets=[watched])
        dag_maker.sync_dagbag_to_db()

        watched_id = session.scalar(select(AssetModel.id).where(AssetModel.name == "watched_asset"))
        trigger = _watch(session, watched_id, "group_watcher")

        response = test_client.get("/asset_groups/dependencies", params={"group": "watched_group"})
        assert response.status_code == 200
        body = response.json()
        nodes, edges = _watcher_graph(body)

        assert nodes == [(f"asset-watcher:{watched_id}:{trigger.id}", "group_watcher", trigger.id, "running")]
        assert edges == [(f"asset-watcher:{watched_id}:{trigger.id}", f"asset:{watched_id}")]
