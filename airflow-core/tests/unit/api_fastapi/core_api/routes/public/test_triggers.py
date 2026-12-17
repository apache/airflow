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

import json
from contextlib import contextmanager
from datetime import timedelta
from unittest import mock

import pytest
import requests
import time_machine
from itsdangerous import URLSafeSerializer
from sqlalchemy import delete, event, update
from sqlalchemy.engine import Engine

from airflow._shared.timezones import timezone
from airflow.api_fastapi.auth.managers.models.resource_details import DagAccessEntity
from airflow.api_fastapi.core_api.routes.public import triggers as triggers_route
from airflow.api_fastapi.core_api.routes.public.triggers import _get_public_map_indexes
from airflow.jobs.job import Job
from airflow.models.asset import (
    AssetActive,
    AssetModel,
    AssetWatcherModel,
    DagScheduleAssetNameReference,
    DagScheduleAssetReference,
    DagScheduleAssetUriReference,
)
from airflow.models.deadline import Deadline
from airflow.models.dynamic_region import DynamicRegion
from airflow.models.taskinstance import TaskInstance, clear_task_instances
from airflow.models.team import Team
from airflow.models.trigger import Trigger
from airflow.sdk import task
from airflow.sdk.definitions.callback import AsyncCallback
from airflow.utils.log import trigger_log_reader
from airflow.utils.log.file_task_handler import FileTaskHandler
from airflow.utils.log.trigger_log import (
    get_callback_trigger_log_relative_path,
    get_trigger_log_relative_path,
)
from airflow.utils.session import create_session
from airflow.utils.state import TaskInstanceState

from tests_common.test_utils.asserts import assert_queries_count, capture_orm_selects, count_queries
from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.db import (
    clear_db_assets,
    clear_db_callbacks,
    clear_db_dags,
    clear_db_deadline,
    clear_db_jobs,
    clear_db_runs,
    clear_db_teams,
    clear_db_triggers,
)

pytestmark = pytest.mark.db_test

NOW = timezone.datetime(2026, 10, 21, 12, 0, 0)
SECRET_KWARG = "kwargs-secret-7f3a9c"
SIMPLE_AUTH = "airflow.api_fastapi.auth.managers.simple.simple_auth_manager.SimpleAuthManager"
BASE_AUTH = "airflow.api_fastapi.auth.managers.base_auth_manager.BaseAuthManager"


async def notify(**kwargs):
    """A triggerer callback."""


def _clear():
    clear_db_assets()
    clear_db_deadline()
    clear_db_callbacks()
    clear_db_triggers()
    clear_db_runs()
    clear_db_jobs()
    clear_db_dags()
    clear_db_teams()


@pytest.fixture(autouse=True)
def _clean_db():
    _clear()
    yield
    _clear()


@pytest.fixture(autouse=True)
def _frozen():
    with time_machine.travel(NOW, tick=False):
        yield


def _job(session, *, hostname, heartbeat_age):
    job = Job(job_type="TriggererJob", heartrate=5)
    job.hostname = hostname
    job.latest_heartbeat = NOW - timedelta(seconds=heartbeat_age)
    session.add(job)
    session.flush()
    return job


def _trigger(session, name, *, job=None, **state):
    trigger = Trigger(classpath=f"tests.{name}.Trigger", kwargs={"token": SECRET_KWARG}, created_date=NOW)
    trigger.triggerer_id = job.id if job else None
    for column, value in state.items():
        setattr(trigger, column, value)
    session.add(trigger)
    session.flush()
    return trigger


def _watcher(session, name, trigger):
    asset = AssetModel(name=f"to_{name}_asset", uri=f"s3://bucket/{name}", group="asset")
    session.add(asset)
    session.flush()
    session.add(AssetWatcherModel(name=f"{name}_watcher", asset_id=asset.id, trigger_id=trigger.id))
    session.add(AssetActive.for_asset(asset))
    if trigger.used_by_ref is None:
        # What ``add_asset_trigger_references`` records when it adds the watcher.
        trigger.used_by_ref = {
            "kind": "asset_watcher",
            "asset_id": asset.id,
            "watcher_name": f"{name}_watcher",
        }
    session.flush()
    return asset


def _schedule(session, dag_id, asset, ref):
    """Schedule a Dag on the asset itself, or on ``Asset.ref(name=...)`` / ``Asset.ref(uri=...)`` of it."""
    if ref == "direct":
        session.add(DagScheduleAssetReference(dag_id=dag_id, asset_id=asset.id))
    else:
        model = DagScheduleAssetNameReference if ref == "name" else DagScheduleAssetUriReference
        session.add(model(dag_id=dag_id, **{ref: getattr(asset, ref)}))


@contextmanager
def _capture_statements():
    """Record each statement sent to the database, with its parameters."""
    executed = []

    def capture(conn, cursor, statement, params, context, executemany):
        executed.append((statement, params))

    event.listen(Engine, "before_cursor_execute", capture)
    try:
        yield executed
    finally:
        event.remove(Engine, "before_cursor_execute", capture)


def _deferred_task(session, create_task_instance, name, trigger, *, resumed=False):
    state = TaskInstanceState.SCHEDULED if resumed else TaskInstanceState.DEFERRED
    ti = create_task_instance(dag_id=f"dag_{name}", task_id=f"{name}_task", state=state, session=session)
    trigger.dag_id = ti.dag_id
    trigger.used_by_ref = {"ti_id": str(ti.id)}
    if not resumed:
        ti.trigger_id = trigger.id
    session.flush()
    return ti


def _name(trigger_json):
    return "callback" if trigger_json["kind"] == "callback" else trigger_json["classpath"].split(".")[1]


@pytest.fixture
def triggers(session, create_task_instance):
    """Triggers of each kind and status, on a live and a dead triggerer, and two no longer in use."""
    live = _job(session, hostname="trig-a", heartbeat_age=1)
    dead = _job(session, hostname="trig-b", heartbeat_age=600)
    dead.end_date = NOW

    sensor = _trigger(session, "sensor", job=live)
    sensor_ti = _deferred_task(session, create_task_instance, "sensor", sensor)
    queued = _trigger(session, "queued")
    _deferred_task(session, create_task_instance, "queued", queued)
    # The task resumed: the trigger is deleted on the triggerer's next cleanup.
    fired = _trigger(session, "fired", job=live, last_event_at=NOW - timedelta(seconds=1))
    _deferred_task(session, create_task_instance, "fired", fired, resumed=True)

    # A deadline of the sensor's Dag run, missed: its callback runs on a triggerer.
    deadline = Deadline(
        deadline_time=NOW,
        callback=AsyncCallback(notify),
        dagrun_id=sensor_ti.dag_run.id,
        deadline_alert_id=None,
        dag_id="dag_sensor",
    )
    session.add(deadline)
    session.flush()
    callback = deadline.callback
    callback.queue(session=session)
    session.flush()
    callback.trigger.triggerer_id = dead.id

    failing = _trigger(
        session,
        "failing",
        job=live,
        consecutive_failures=3,
        first_failed_at=NOW - timedelta(minutes=14),
        last_failed_at=NOW - timedelta(seconds=20),
        last_error="ConnectionError: token expired for user:***",
    )
    failing_asset = _watcher(session, "failing", failing)
    session.add(DagScheduleAssetReference(dag_id="dag_sensor", asset_id=failing_asset.id))
    pending = _trigger(session, "pending")
    pending_asset = _watcher(session, "pending", pending)
    # Its watcher was removed: deleted on the next cleanup too.
    removed = _trigger(session, "removed", job=live)
    session.commit()
    return {
        "live": live,
        "sensor": sensor,
        "sensor_ti": sensor_ti,
        "queued": queued,
        "fired": fired,
        "callback": callback,
        "failing": failing,
        "failing_asset": failing_asset,
        "pending": pending,
        "pending_asset": pending_asset,
        "removed": removed,
    }


def _by_id(body):
    return {t["id"]: t for t in body["triggers"]}


def _mapped_task_triggers(session, dag_maker, job, mapped):
    """Deferred task instances of one mapped task, each with its trigger on ``job``."""
    with dag_maker("dag_mapped_wait", serialized=True, session=session) as dag:

        @task
        def values():
            return [0]

        @task
        def wait(value):
            return value

        wait.expand(value=values())
    dr = dag_maker.create_dagrun(session=session)
    region = DynamicRegion.get_or_create(dag_id=dr.dag_id, run_id=dr.run_id, node_id="wait", session=session)
    session.add(region)
    session.flush()
    attempts = []
    for i in range(mapped):
        trigger = _trigger(session, f"mapped{i}", job=job)
        ti = TaskInstance(
            task=dag.get_task("wait"),
            run_id=dr.run_id,
            dag_version_id=dr.created_dag_version_id,
            region_id=region.id,
            map_index=i,
        )
        ti.try_number, ti.state, ti.trigger_id = 1, TaskInstanceState.DEFERRED, trigger.id
        session.add(ti)
        session.flush()
        trigger.dag_id, trigger.used_by_ref = ti.dag_id, {"ti_id": str(ti.id)}
        attempts.append((trigger, ti))
    session.commit()
    return attempts


def _delete_mapped_task_instances_then_get_public_map_indexes(page, *, session, extra_task_instances=()):
    """Another session deletes the task instances after the page and its task instances were read."""
    with create_session() as other:
        other.execute(delete(TaskInstance).where(TaskInstance.dag_id == "dag_mapped_wait"))
    return _get_public_map_indexes(page, session=session, extra_task_instances=extra_task_instances)


class TestGetTriggers:
    def test_lists_every_kind_with_its_status(self, test_client, triggers):
        response = test_client.get("/triggers")

        assert response.status_code == 200
        assert sorted((_name(t), t["kind"], t["status"]) for t in response.json()["triggers"]) == [
            ("callback", "callback", "orphaned"),
            ("failing", "asset_watcher", "failing"),
            ("pending", "asset_watcher", "pending"),
            ("queued", "task", "pending"),
            ("sensor", "task", "running"),
        ]
        assert response.json()["total_entries"] == 5

    def test_names_what_each_kind_is_used_by(self, test_client, triggers):
        body = _by_id(test_client.get("/triggers").json())
        sensor_ti, callback = triggers["sensor_ti"], triggers["callback"]

        assert body[triggers["sensor"].id]["task_instance"] == {
            "dag_id": "dag_sensor",
            "dag_run_id": sensor_ti.run_id,
            "task_id": "sensor_task",
            "map_index": -1,
            "try_number": sensor_ti.try_number,
            "state": "deferred",
        }
        assert body[callback.trigger_id]["callback"] == {
            "id": str(callback.id),
            "dag_id": "dag_sensor",
            "dag_run_id": sensor_ti.run_id,
            "state": "queued",
        }
        assert body[triggers["failing"].id]["asset_watchers"] == [
            {
                "asset_id": triggers["failing_asset"].id,
                "asset_name": "to_failing_asset",
                "asset_uri": "s3://bucket/failing",
                "watcher_name": "failing_watcher",
                "is_paused": False,
                "scheduled_dag_ids": ["dag_sensor"],
            }
        ]

    def test_failing_trigger_says_why_and_since_when(self, test_client, triggers):
        failing = _by_id(test_client.get("/triggers").json())[triggers["failing"].id]

        assert failing == {
            "id": triggers["failing"].id,
            "kind": "asset_watcher",
            "classpath": "tests.failing.Trigger",
            "created_date": "2026-10-21T12:00:00Z",
            "queue": None,
            "team_name": None,
            "status": "failing",
            "finished_at": None,
            "triggerer_hostname": "trig-a",
            "consecutive_failures": 3,
            "first_failed_at": "2026-10-21T11:46:00Z",
            "last_failed_at": "2026-10-21T11:59:40Z",
            "last_error": "ConnectionError: token expired for user:***",
            "last_event_at": None,
            "dag_id": None,
            "task_instance": None,
            "callback": None,
            "asset_watchers": failing["asset_watchers"],
        }

    @pytest.mark.parametrize(
        ("recovered", "expected", "failures"),
        [pytest.param(False, "failing", 3, id="failing"), pytest.param(True, "running", 0, id="recovered")],
    )
    def test_failing_until_the_trigger_recovers(self, test_client, triggers, recovered, expected, failures):
        failing_id = triggers["failing"].id
        if recovered:
            # What the triggerer records once the trigger fires an event or stays up long enough.
            Trigger.clear_recorded_failures({failing_id}, triggerer_id=triggers["live"].id)

        listed = _by_id(test_client.get("/triggers").json())[failing_id]
        filtered = {
            status: [
                t["id"] for t in test_client.get("/triggers", params={"status": status}).json()["triggers"]
            ]
            for status in ("failing", "running")
        }

        assert (listed["status"], listed["consecutive_failures"]) == (expected, failures)
        # The last error is kept after a recovery.
        assert listed["last_error"] == "ConnectionError: token expired for user:***"
        assert (failing_id in filtered["failing"], failing_id in filtered["running"]) == (
            expected == "failing",
            expected == "running",
        )

    def test_a_trigger_turns_orphaned_when_its_triggerer_stops(self, test_client, session, triggers):
        session.get(Job, triggers["live"].id).latest_heartbeat = NOW - timedelta(seconds=600)
        session.commit()

        body = test_client.get("/triggers", params={"status": "orphaned"}).json()

        assert sorted(_name(t) for t in body["triggers"]) == ["callback", "failing", "sensor"]

    def test_never_exposes_trigger_kwargs(self, test_client, triggers):
        response = test_client.get("/triggers")

        assert SECRET_KWARG not in response.text
        assert all("kwargs" not in t for t in response.json()["triggers"])

    @pytest.mark.parametrize(
        ("params", "expected"),
        [
            pytest.param([("kind", "callback")], ["callback"], id="kind"),
            pytest.param([("kind", "task"), ("status", "running")], ["sensor"], id="kind-and-status"),
            pytest.param(
                [("status", "orphaned"), ("status", "pending")],
                ["callback", "pending", "queued"],
                id="statuses",
            ),
            pytest.param([("triggerer_hostname", "trig-a")], ["failing", "sensor"], id="triggerer"),
            pytest.param(
                [("triggerer_hostname", "trig-a"), ("kind", "task")], ["sensor"], id="triggerer-and-kind"
            ),
            pytest.param([("dag_id", "dag_queued")], ["queued"], id="dag"),
            pytest.param([("dag_id", "dag_sensor")], ["callback", "sensor"], id="dag-of-task-and-callback"),
            pytest.param(
                [("kind", "asset_watcher"), ("status", "failing")], ["failing"], id="failing-watchers"
            ),
        ],
    )
    def test_filters(self, test_client, triggers, params, expected):
        response = test_client.get("/triggers", params=params)

        assert response.status_code == 200
        assert sorted(_name(t) for t in response.json()["triggers"]) == expected

    @pytest.mark.parametrize("order_by", ["id", "-id", "created_date", "-created_date"])
    def test_pagination_counts_multi_watcher_trigger_once(self, test_client, session, triggers, order_by):
        _watcher(session, "second_failing", triggers["failing"])
        session.commit()

        response = test_client.get("/triggers", params={"order_by": order_by})
        assert response.status_code == 200
        expected_ids = [trigger["id"] for trigger in response.json()["triggers"]]
        assert response.json()["total_entries"] == 5
        assert len(expected_ids) == len(set(expected_ids)) == 5

        paged_ids = []
        for offset in range(5):
            page = test_client.get(
                "/triggers",
                params={"order_by": order_by, "limit": 1, "offset": offset},
            )
            assert page.status_code == 200
            assert page.json()["total_entries"] == 5
            assert len(page.json()["triggers"]) == 1
            paged_ids.append(page.json()["triggers"][0]["id"])

        assert paged_ids == expected_ids

    @mock.patch(f"{BASE_AUTH}.get_authorized_dag_ids", autospec=True)
    def test_pagination_excludes_unauthorized_triggers(self, mock_dag_ids, test_client, session, triggers):
        _watcher(session, "second_failing", triggers["failing"])
        session.commit()

        mock_dag_ids.return_value = {"dag_sensor"}

        response = test_client.get("/triggers", params={"order_by": "id"})
        assert response.status_code == 200

        visible_ids = [item["id"] for item in response.json()["triggers"]]
        assert triggers["sensor"].id in visible_ids
        assert triggers["queued"].id not in visible_ids
        assert len(visible_ids) == len(set(visible_ids))
        assert response.json()["total_entries"] == len(visible_ids)

        paged_ids = []
        for offset in range(len(visible_ids)):
            page = test_client.get(
                "/triggers",
                params={"order_by": "id", "limit": 1, "offset": offset},
            )
            assert page.status_code == 200
            assert page.json()["total_entries"] == len(visible_ids)
            assert len(page.json()["triggers"]) == 1
            paged_ids.append(page.json()["triggers"][0]["id"])

        assert paged_ids == visible_ids

        last_page = test_client.get(
            "/triggers",
            params={"order_by": "id", "limit": 1, "offset": len(visible_ids)},
        )
        assert last_page.status_code == 200
        assert last_page.json()["triggers"] == []
        assert last_page.json()["total_entries"] == len(visible_ids)

    @pytest.mark.parametrize(
        ("authorized_dags", "authorized_assets", "visible_names"),
        [
            pytest.param(
                {"dag_sensor"},
                set(),
                {"sensor", "callback"},
                id="hide-task-and-watcher",
            ),
            pytest.param(
                set(),
                {"failing_asset"},
                {"failing"},
                id="hide-task-and-callback",
            ),
            pytest.param(
                {"dag_sensor"},
                {"failing_asset"},
                {"sensor", "callback", "failing"},
                id="mixed-visible-categories",
            ),
        ],
    )
    @mock.patch(f"{SIMPLE_AUTH}.get_authorized_assets", autospec=True)
    @mock.patch(f"{BASE_AUTH}.get_authorized_dag_ids", autospec=True)
    def test_pagination_skips_hidden_task_callback_and_watcher_triggers(
        self,
        mock_dag_ids,
        mock_assets,
        test_client,
        triggers,
        authorized_dags,
        authorized_assets,
        visible_names,
    ):
        mock_dag_ids.return_value = authorized_dags
        mock_assets.return_value = {triggers[name].id for name in authorized_assets}

        expected_ids = {
            triggers[name].trigger.id if name == "callback" else triggers[name].id for name in visible_names
        }

        for order_by in ("id", "-id", "created_date", "-created_date"):
            response = test_client.get("/triggers", params={"order_by": order_by})
            assert response.status_code == 200
            body = response.json()
            ids = [item["id"] for item in body["triggers"]]

            assert set(ids) == expected_ids
            assert len(ids) == len(expected_ids)
            assert body["total_entries"] == len(expected_ids)

            paged_ids = []
            for offset in range(len(expected_ids) + 1):
                page = test_client.get(
                    "/triggers",
                    params={"order_by": order_by, "limit": 1, "offset": offset},
                )
                assert page.status_code == 200
                assert page.json()["total_entries"] == len(expected_ids)
                page_ids = [item["id"] for item in page.json()["triggers"]]
                if offset < len(expected_ids):
                    assert len(page_ids) == 1
                else:
                    assert page_ids == []
                paged_ids.extend(page_ids)

            assert paged_ids == ids

    def test_filter_by_asset(self, test_client, triggers):
        response = test_client.get("/triggers", params={"asset_id": triggers["pending_asset"].id})

        assert [t["id"] for t in response.json()["triggers"]] == [triggers["pending"].id]

    @pytest.mark.parametrize(
        ("column", "low", "high"),
        [
            pytest.param("consecutive_failures", 1, 3, id="failures"),
            pytest.param(
                "last_failed_at", NOW - timedelta(minutes=5), NOW - timedelta(seconds=20), id="failed"
            ),
            pytest.param("last_event_at", NOW - timedelta(hours=1), NOW - timedelta(seconds=1), id="event"),
        ],
    )
    def test_sorts_a_value_never_set_as_the_smallest_on_every_database(
        self, test_client, session, triggers, column, low, high
    ):
        setattr(session.get(Trigger, triggers["sensor"].id), column, low)
        setattr(session.get(Trigger, triggers["failing"].id), column, high)
        session.commit()
        unset = sorted(t.id for t in (triggers["queued"], triggers["callback"].trigger, triggers["pending"]))

        def ids(order_by):
            response = test_client.get("/triggers", params={"order_by": order_by})
            return [t["id"] for t in response.json()["triggers"]]

        assert ids(f"-{column}") == [triggers["failing"].id, triggers["sensor"].id, *reversed(unset)]
        assert ids(column) == [*unset, triggers["sensor"].id, triggers["failing"].id]

    @pytest.mark.parametrize("order_by", ["kind", "status", "classpath"])
    def test_rejects_sorting_on_anything_else(self, test_client, triggers, order_by):
        assert test_client.get("/triggers", params={"order_by": order_by}).status_code == 400

    @pytest.mark.parametrize("params", [{"status": "crashed"}, {"kind": "sensor"}])
    def test_rejects_an_unknown_status_or_kind(self, test_client, triggers, params):
        assert test_client.get("/triggers", params=params).status_code == 422

    @pytest.mark.parametrize(
        ("dag_ids", "asset_ids", "expected"),
        [
            pytest.param({"dag_sensor"}, set(), {"sensor", "callback"}, id="one-dag"),
            pytest.param(set(), {"failing"}, {"failing"}, id="one-asset"),
            pytest.param(set(), set(), set(), id="nothing"),
        ],
    )
    @mock.patch(f"{SIMPLE_AUTH}.get_authorized_assets", autospec=True)
    @mock.patch(f"{BASE_AUTH}.get_authorized_dag_ids", autospec=True)
    def test_shows_a_trigger_to_whoever_can_see_what_it_is_used_by(
        self, mock_dag_ids, mock_assets, test_client, triggers, dag_ids, asset_ids, expected
    ):
        mock_dag_ids.return_value = dag_ids
        mock_assets.return_value = {triggers[f"{name}_asset"].id for name in asset_ids}

        body = test_client.get("/triggers").json()

        assert {_name(t) for t in body["triggers"]} == expected
        assert body["total_entries"] == len(expected)

    @pytest.mark.parametrize(
        ("unreadable", "expected"),
        [
            pytest.param(
                {DagAccessEntity.TASK_INSTANCE},
                {"callback", "failing", "pending"},
                id="no-task-instance-read",
            ),
            pytest.param(
                {DagAccessEntity.RUN}, {"sensor", "queued", "failing", "pending"}, id="no-dag-run-read"
            ),
            pytest.param(
                {DagAccessEntity.TASK_INSTANCE, DagAccessEntity.RUN}, {"failing", "pending"}, id="assets-only"
            ),
        ],
    )
    @mock.patch(f"{SIMPLE_AUTH}.is_authorized_dag", autospec=True)
    def test_a_trigger_needs_read_on_what_it_is_used_by_as_those_routes_check_it(
        self, mock_is_authorized_dag, test_client, triggers, unreadable, expected
    ):
        mock_is_authorized_dag.side_effect = lambda _self, *, method, user, access_entity=None, details=None: (
            access_entity not in unreadable
        )

        body = test_client.get("/triggers").json()
        detail_codes = {
            name: test_client.get(f"/triggers/{triggers[name].id}").status_code
            for name in ("sensor", "queued", "failing", "pending")
        }

        assert {_name(t) for t in body["triggers"]} == expected
        assert body["total_entries"] == len(expected)
        assert detail_codes == {name: 200 if name in expected else 404 for name in detail_codes}

    @mock.patch(f"{SIMPLE_AUTH}.is_authorized_dag", autospec=True)
    def test_a_task_trigger_is_not_shown_through_an_asset_it_also_watches(
        self, mock_is_authorized_dag, test_client, session, triggers
    ):
        _watcher(session, "sensor", triggers["sensor"])
        session.commit()
        mock_is_authorized_dag.side_effect = lambda _self, *, method, user, access_entity=None, details=None: (
            access_entity != DagAccessEntity.TASK_INSTANCE
        )

        body = test_client.get("/triggers", params={"kind": "task"}).json()

        assert body == {"triggers": [], "total_entries": 0}

    @mock.patch(f"{SIMPLE_AUTH}.is_authorized_asset", autospec=True, return_value=False)
    @mock.patch(f"{SIMPLE_AUTH}.get_authorized_assets", autospec=True)
    def test_assets_listed_without_asset_read_show_no_watchers(self, mock_assets, _, test_client, triggers):
        # The FAB auth manager lists every asset id and leaves the asset read check to the route, as GET /assets does.
        mock_assets.return_value = {triggers["failing_asset"].id, triggers["pending_asset"].id}

        body = test_client.get("/triggers").json()

        assert [t for t in body["triggers"] if t["asset_watchers"]] == []

    @pytest.mark.parametrize(
        ("readable", "expected"),
        [
            pytest.param({"failing"}, ["failing_watcher"], id="one-of-its-assets"),
            pytest.param({"failing", "shared"}, ["failing_watcher", "shared_watcher"], id="both"),
        ],
    )
    @mock.patch(f"{SIMPLE_AUTH}.get_authorized_assets", autospec=True)
    @mock.patch(f"{BASE_AUTH}.get_authorized_dag_ids", autospec=True)
    def test_a_shared_trigger_lists_only_the_watchers_the_caller_can_read(
        self, mock_dag_ids, mock_assets, test_client, session, triggers, readable, expected
    ):
        assets = {
            "failing": triggers["failing_asset"],
            "shared": _watcher(session, "shared", triggers["failing"]),
        }
        session.commit()
        mock_dag_ids.return_value = set()
        mock_assets.return_value = {assets[name].id for name in readable}
        failing_id = triggers["failing"].id

        listed = test_client.get("/triggers").json()["triggers"]
        one = test_client.get(f"/triggers/{failing_id}").json()

        assert [t["id"] for t in listed] == [failing_id]
        assert [w["watcher_name"] for w in listed[0]["asset_watchers"]] == expected
        assert [w["watcher_name"] for w in one["asset_watchers"]] == expected

    @pytest.mark.parametrize(
        ("readable", "expected"),
        [
            pytest.param({"dag_queued", "dag_sensor"}, ["dag_queued", "dag_sensor"], id="all"),
            pytest.param({"dag_sensor"}, ["dag_sensor"], id="some"),
        ],
    )
    @pytest.mark.parametrize("ref", ["direct", "name", "uri"])
    @mock.patch(f"{BASE_AUTH}.get_authorized_dag_ids", autospec=True)
    def test_a_watcher_is_named_and_found_by_only_the_scheduled_dags_the_caller_can_read(
        self, mock_dag_ids, test_client, session, triggers, ref, readable, expected
    ):
        mock_dag_ids.return_value = readable
        _schedule(session, "dag_queued", triggers["failing_asset"], ref)
        session.commit()
        failing_id = triggers["failing"].id

        listed = _by_id(test_client.get("/triggers").json())[failing_id]
        one = test_client.get(f"/triggers/{failing_id}").json()
        # dag_queued also has a task trigger, which the filter leaves out: it is not a watcher's.
        found = test_client.get("/triggers", params={"scheduled_dag_id": "dag_queued"}).json()

        assert [w["scheduled_dag_ids"] for w in listed["asset_watchers"]] == [expected]
        assert [w["scheduled_dag_ids"] for w in one["asset_watchers"]] == [expected]
        # As scheduled_dag_ids names it: an unreadable Dag finds nothing, like a Dag that does not exist.
        found_ids = [failing_id] if "dag_queued" in expected else []
        assert ([t["id"] for t in found["triggers"]], found["total_entries"]) == (found_ids, len(found_ids))

    @mock.patch(f"{SIMPLE_AUTH}.get_authorized_assets", autospec=True)
    def test_filter_by_a_scheduled_dag_counts_only_assets_the_caller_can_read(
        self, mock_assets, test_client, session, triggers
    ):
        # The pending watcher's trigger also watches a second asset, the only one dag_queued is scheduled on.
        second = _watcher(session, "second", triggers["pending"])
        session.add(DagScheduleAssetReference(dag_id="dag_queued", asset_id=second.id))
        session.commit()
        mock_assets.return_value = {triggers["failing_asset"].id, triggers["pending_asset"].id}

        body = test_client.get("/triggers", params={"scheduled_dag_id": "dag_queued"}).json()

        assert body == {"triggers": [], "total_entries": 0}

    def test_filter_by_a_scheduled_dag_pages_its_own_watchers(self, test_client, session, triggers):
        # Other Dags' failing watchers come between dag_sensor's by id, so they fill its page if left in.
        expected = [triggers["failing"].id]
        for i, dag_id in enumerate(["dag_queued"] * 3 + ["dag_sensor"] * 2):
            trigger = _trigger(session, f"more{i}", job=triggers["live"], consecutive_failures=1)
            _schedule(session, dag_id, _watcher(session, f"more{i}", trigger), "direct")
            if dag_id == "dag_sensor":
                expected.append(trigger.id)
        session.commit()
        params = {"kind": "asset_watcher", "status": "failing", "scheduled_dag_id": "dag_sensor"}

        body = test_client.get("/triggers", params={**params, "limit": len(expected)}).json()

        assert [t["id"] for t in body["triggers"]] == expected
        assert body["total_entries"] == len(expected)

    @pytest.mark.parametrize(
        ("statuses", "paused", "found"),
        [
            pytest.param(["failing"], True, False, id="failing-paused"),
            pytest.param(["failing"], False, True, id="failing-active"),
            pytest.param([], True, True, id="any-status-paused"),
            pytest.param(["failing", "paused"], True, True, id="failing-or-paused-paused"),
        ],
    )
    def test_filter_by_a_scheduled_dag_leaves_out_its_paused_watchers_only_for_other_statuses(
        self, test_client, session, triggers, statuses, paused, found
    ):
        # dag_queued's own watcher shares the failing trigger, which keeps failing for the other watcher.
        asset = _watcher(session, "paused", triggers["failing"])
        session.execute(
            update(AssetWatcherModel).where(AssetWatcherModel.asset_id == asset.id).values(is_paused=paused)
        )
        _schedule(session, "dag_queued", asset, "direct")
        session.commit()
        params = {"kind": "asset_watcher", "status": statuses, "scheduled_dag_id": "dag_queued"}

        body = test_client.get("/triggers", params=params).json()

        assert (triggers["failing"].id in [t["id"] for t in body["triggers"]]) is found

    def test_filter_by_a_scheduled_dag_finds_its_paused_triggers(self, test_client, session, triggers):
        trigger = _trigger(session, "all_paused")
        asset = _watcher(session, "all_paused", trigger)
        session.execute(
            update(AssetWatcherModel).where(AssetWatcherModel.asset_id == asset.id).values(is_paused=True)
        )
        _schedule(session, "dag_queued", asset, "direct")
        session.commit()
        params = {"kind": "asset_watcher", "status": "paused", "scheduled_dag_id": "dag_queued"}

        body = test_client.get("/triggers", params=params).json()

        assert [t["id"] for t in body["triggers"]] == [trigger.id]
        assert [t["status"] for t in body["triggers"]] == ["paused"]

    @pytest.mark.parametrize(
        ("readable", "expected", "never_sent"),
        [
            # A deployment can have thousands of readable Dags, and the UI asks again on every auto-refresh.
            pytest.param({"dag_sensor", "dag_not_scheduled"}, ["dag_sensor"], "dag_not_scheduled", id="some"),
            # Each watched asset can be scheduled on by thousands of Dags, none of which this caller may see.
            pytest.param(set(), [], "dag_schedule_asset_reference", id="none"),
        ],
    )
    @mock.patch(f"{SIMPLE_AUTH}.is_authorized_dag", autospec=True, return_value=False)
    @mock.patch(f"{BASE_AUTH}.get_authorized_dag_ids", autospec=True)
    def test_a_caller_who_reads_only_assets_looks_up_their_dags_only_to_name_them(
        self, mock_dag_ids, _, test_client, triggers, readable, expected, never_sent
    ):
        mock_dag_ids.return_value = readable
        # With some auth managers the lookup checks every Dag: a page without watchers needs none.
        assert test_client.get("/triggers", params={"kind": "task"}).json()["total_entries"] == 0
        assert mock_dag_ids.call_count == 0

        with _capture_statements() as executed:
            listed = _by_id(test_client.get("/triggers").json())

        assert mock_dag_ids.call_count == 1
        assert [w["scheduled_dag_ids"] for w in listed[triggers["failing"].id]["asset_watchers"]] == [
            expected
        ]
        assert never_sent not in repr(executed)

    @mock.patch(f"{SIMPLE_AUTH}.get_authorized_assets", autospec=True)
    @mock.patch(f"{BASE_AUTH}.get_authorized_dag_ids", autospec=True)
    def test_filter_by_an_asset_the_caller_cannot_read_finds_nothing(
        self, mock_dag_ids, mock_assets, test_client, session, triggers
    ):
        shared_asset = _watcher(session, "shared", triggers["failing"])
        session.commit()
        mock_dag_ids.return_value = set()
        mock_assets.return_value = {triggers["failing_asset"].id}

        response = test_client.get("/triggers", params={"asset_id": shared_asset.id})

        assert response.json() == {"triggers": [], "total_entries": 0}

    @mock.patch(f"{SIMPLE_AUTH}.get_authorized_teams", autospec=True, return_value={"team_x"})
    @mock.patch(f"{SIMPLE_AUTH}.get_authorized_assets", autospec=True, return_value=set())
    @mock.patch(f"{BASE_AUTH}.get_authorized_dag_ids", autospec=True)
    def test_a_user_who_can_read_a_dag_sees_its_triggers_whatever_their_team(
        self, mock_dag_ids, _assets, _teams, test_client, session, triggers
    ):
        session.add(Team(name="team_y"))
        session.flush()
        session.get(Trigger, triggers["sensor"].id).team_name = "team_y"
        session.get(Trigger, triggers["callback"].trigger_id).team_name = "team_y"
        session.commit()
        mock_dag_ids.return_value = {"dag_sensor"}

        with conf_vars({("core", "multi_team"): "True"}):
            body = test_client.get("/triggers").json()
            one = test_client.get(f"/triggers/{triggers['sensor'].id}")

        assert sorted((_name(t), t["team_name"]) for t in body["triggers"]) == [
            ("callback", "team_y"),
            ("sensor", "team_y"),
        ]
        assert one.status_code == 200

    @pytest.mark.parametrize(
        ("teams", "expected"),
        [
            pytest.param(["team_x"], ["failing"], id="team-x"),
            pytest.param(["team_y"], ["callback", "sensor"], id="team-y"),
            pytest.param(["team_x", "team_y"], ["callback", "failing", "sensor"], id="both-teams"),
            pytest.param(["team_z"], [], id="no-trigger-of-that-team"),
        ],
    )
    def test_filter_by_teams(self, test_client, session, triggers, teams, expected):
        session.add_all([Team(name="team_x"), Team(name="team_y")])
        session.flush()
        session.get(Trigger, triggers["failing"].id).team_name = "team_x"
        session.get(Trigger, triggers["sensor"].id).team_name = "team_y"
        session.get(Trigger, triggers["callback"].trigger_id).team_name = "team_y"
        session.commit()

        response = test_client.get("/triggers", params={"teams": teams})

        assert sorted(_name(t) for t in response.json()["triggers"]) == expected
        assert response.json()["total_entries"] == len(expected)

    @mock.patch(f"{BASE_AUTH}.get_authorized_dag_ids", autospec=True)
    def test_filter_by_teams_shows_only_what_the_caller_can_see(
        self, mock_dag_ids, test_client, session, triggers
    ):
        session.add(Team(name="team_y"))
        session.flush()
        session.get(Trigger, triggers["sensor"].id).team_name = "team_y"
        session.get(Trigger, triggers["queued"].id).team_name = "team_y"
        session.commit()
        mock_dag_ids.return_value = {"dag_queued"}

        response = test_client.get("/triggers", params={"teams": ["team_y"]})

        assert [_name(t) for t in response.json()["triggers"]] == ["queued"]

    @pytest.mark.parametrize("extra", [0, 6])
    def test_query_count_does_not_grow_with_triggers(self, test_client, session, triggers, extra):
        # Watchers: syncing a Dag for each extra deferred task would orphan the fixture's unreferenced assets.
        for i in range(extra):
            _watcher(session, f"extra{i}", _trigger(session, f"extra{i}"))
        session.commit()

        # readable Dags and assets, the count, the page and its eager loads of watchers, assets, callbacks
        # and task instances, the callbacks' Dag runs and the Dags scheduled on the watched assets
        with assert_queries_count(10):
            response = test_client.get("/triggers")

        assert response.json()["total_entries"] == 5 + extra

    def test_query_count_does_not_grow_with_mapped_task_triggers(
        self, test_client, session, triggers, dag_maker
    ):
        mapped = 4
        _mapped_task_triggers(session, dag_maker, triggers["live"], mapped)

        with count_queries() as one:
            test_client.get("/triggers", params={"dag_id": "dag_mapped_wait", "limit": 1})
        with count_queries() as page:
            response = test_client.get("/triggers", params={"dag_id": "dag_mapped_wait", "limit": mapped})

        assert sum(page.values()) == sum(one.values())

        assert response.status_code == 200
        map_indexes = sorted(t["task_instance"]["map_index"] for t in response.json()["triggers"])
        assert map_indexes == list(range(mapped))

    @mock.patch(
        "airflow.api_fastapi.core_api.routes.public.triggers._get_public_map_indexes",
        autospec=True,
        side_effect=_delete_mapped_task_instances_then_get_public_map_indexes,
    )
    def test_a_task_instance_deleted_while_the_page_is_read_is_left_out(
        self, _, test_client, session, triggers, dag_maker
    ):
        _mapped_task_triggers(session, dag_maker, triggers["live"], 2)

        response = test_client.get("/triggers", params={"dag_id": "dag_mapped_wait"})

        assert response.status_code == 200
        assert response.json()["triggers"] == []

    @mock.patch(f"{SIMPLE_AUTH}.get_authorized_assets", autospec=True)
    @mock.patch(f"{BASE_AUTH}.get_authorized_dag_ids", autospec=True)
    def test_lists_a_finished_watcher_trigger_after_its_watcher_is_gone(
        self, mock_dag_ids, mock_assets, test_client, session
    ):
        trigger = _trigger(
            session,
            "finished_watcher",
            consecutive_failures=2,
            last_failed_at=NOW - timedelta(seconds=5),
            last_error="ConnectionError: token expired",
        )
        asset = _watcher(session, "finished_watcher", trigger)
        session.execute(delete(AssetWatcherModel).where(AssetWatcherModel.trigger_id == trigger.id))
        session.commit()

        Trigger.clean_unused()
        session.expire_all()

        mock_dag_ids.return_value = set()
        mock_assets.return_value = {asset.id}

        listed = test_client.get("/triggers").json()
        detail = test_client.get(f"/triggers/{trigger.id}")

        assert listed["total_entries"] == 1
        assert [(t["id"], t["kind"], t["status"]) for t in listed["triggers"]] == [
            (trigger.id, "asset_watcher", "finished")
        ]
        assert listed["triggers"][0]["finished_at"] is not None
        assert detail.status_code == 200
        assert detail.json()["last_error"] == "ConnectionError: token expired"
        assert detail.json()["asset_watchers"] == [
            {
                "asset_id": asset.id,
                "asset_name": asset.name,
                "asset_uri": asset.uri,
                "watcher_name": "finished_watcher_watcher",
                "is_paused": False,
                "scheduled_dag_ids": [],
            }
        ]

    @mock.patch(f"{SIMPLE_AUTH}.get_authorized_assets", autospec=True, return_value=set())
    @mock.patch(f"{BASE_AUTH}.get_authorized_dag_ids", autospec=True, return_value=set())
    def test_a_finished_watcher_trigger_is_not_shown_without_its_asset(self, _, __, test_client, session):
        trigger = _trigger(session, "finished_watcher", consecutive_failures=2, last_failed_at=NOW)
        _watcher(session, "finished_watcher", trigger)
        session.execute(delete(AssetWatcherModel).where(AssetWatcherModel.trigger_id == trigger.id))
        session.commit()

        Trigger.clean_unused()
        session.expire_all()

        assert test_client.get("/triggers").json() == {"triggers": [], "total_entries": 0}
        assert test_client.get(f"/triggers/{trigger.id}").status_code == 404

    def test_filter_by_asset_finds_a_finished_watcher_trigger(self, test_client, session, triggers):
        trigger = triggers["failing"]
        asset = triggers["failing_asset"]
        session.execute(delete(AssetWatcherModel).where(AssetWatcherModel.trigger_id == trigger.id))
        session.commit()
        Trigger.clean_unused()
        session.expire_all()

        response = test_client.get("/triggers", params={"asset_id": asset.id})

        assert [t["id"] for t in response.json()["triggers"]] == [trigger.id]

    def test_filter_by_scheduled_dag_finds_a_finished_watcher_trigger(self, test_client, session, triggers):
        trigger = triggers["failing"]
        session.execute(delete(AssetWatcherModel).where(AssetWatcherModel.trigger_id == trigger.id))
        session.commit()
        Trigger.clean_unused()
        session.expire_all()

        response = test_client.get("/triggers", params={"scheduled_dag_id": "dag_sensor"})

        assert [t["id"] for t in response.json()["triggers"]] == [trigger.id]

    def test_a_finished_callback_trigger_keeps_its_callback(self, test_client, session, triggers):
        callback = triggers["callback"]
        trigger = callback.trigger
        trigger.consecutive_failures = 1
        callback.trigger = None
        session.commit()

        Trigger.clean_unused()
        session.expire_all()

        listed = _by_id(test_client.get("/triggers").json())[trigger.id]
        detail = test_client.get(f"/triggers/{trigger.id}").json()

        assert listed["callback"] == {
            "id": str(callback.id),
            "dag_id": "dag_sensor",
            "dag_run_id": triggers["sensor_ti"].run_id,
            "state": "queued",
        }
        assert detail["callback"] == listed["callback"]

    def test_a_finished_task_trigger_names_the_task_instance_it_recorded(
        self, test_client, session, create_task_instance
    ):
        trigger = _trigger(session, "finished_task", consecutive_failures=1, last_failed_at=NOW)
        ti = _deferred_task(session, create_task_instance, "finished_task", trigger, resumed=True)
        session.commit()

        Trigger.clean_unused()
        session.expire_all()

        listed = test_client.get("/triggers").json()
        detail = test_client.get(f"/triggers/{trigger.id}").json()

        assert listed["total_entries"] == 1
        assert [(t["id"], t["kind"], t["status"]) for t in listed["triggers"]] == [
            (trigger.id, "task", "finished")
        ]
        assert detail["dag_id"] == "dag_finished_task"
        assert detail["task_instance"] == {
            "dag_id": "dag_finished_task",
            "dag_run_id": ti.run_id,
            "task_id": "finished_task_task",
            "map_index": -1,
            "try_number": ti.try_number,
            "state": "scheduled",
        }

    @pytest.mark.parametrize("action", ["retry", "clear"])
    def test_finished_triggers_keep_archived_attempts(self, test_client, session, dag_maker, action):
        attempts = _mapped_task_triggers(session, dag_maker, job=None, mapped=2)
        for trigger, ti in attempts:
            trigger.finished_at = NOW
            ti.trigger_id = None
            if action == "clear":
                ti.state = TaskInstanceState.FAILED
                clear_task_instances([ti], session, dag_run_state=False)
            else:
                ti.state = TaskInstanceState.UP_FOR_RETRY
                ti.prepare_db_for_next_try(session=session)
        session.commit()
        session.expire_all()

        with count_queries() as one:
            test_client.get("/triggers", params={"limit": 1})
        with count_queries() as page:
            listed = test_client.get("/triggers")

        assert listed.status_code == 200
        assert sum(page.values()) == sum(one.values())
        by_id = _by_id(listed.json())
        for index, (trigger, ti) in enumerate(attempts):
            detail = test_client.get(f"/triggers/{trigger.id}")
            assert detail.status_code == 200
            expected = {
                "dag_id": ti.dag_id,
                "dag_run_id": ti.run_id,
                "task_id": "wait",
                "map_index": index,
                "try_number": 1,
                "state": "failed",
            }
            assert by_id[trigger.id]["task_instance"] == expected
            assert detail.json()["task_instance"] == expected

    def test_a_finished_task_trigger_survives_its_deleted_task_instance(
        self, test_client, session, create_task_instance
    ):
        trigger = _trigger(session, "finished_task", consecutive_failures=1, last_failed_at=NOW)
        ti = _deferred_task(session, create_task_instance, "finished_task", trigger, resumed=True)
        session.commit()

        Trigger.clean_unused()
        session.execute(delete(TaskInstance).where(TaskInstance.id == ti.id))
        session.commit()
        session.expire_all()

        listed = test_client.get("/triggers").json()
        detail = test_client.get(f"/triggers/{trigger.id}").json()

        assert listed["total_entries"] == 1
        assert [(t["id"], t["kind"], t["status"]) for t in listed["triggers"]] == [
            (trigger.id, "task", "finished")
        ]
        assert detail["task_instance"] is None

    def test_should_respond_401(self, unauthenticated_test_client):
        assert unauthenticated_test_client.get("/triggers").status_code == 401

    def test_should_respond_403_to_a_user_who_can_read_nothing_a_trigger_is_used_by(
        self, unauthorized_test_client, triggers
    ):
        assert unauthorized_test_client.get("/triggers").status_code == 403
        assert unauthorized_test_client.get(f"/triggers/{triggers['sensor'].id}").status_code == 403

    @mock.patch(f"{BASE_AUTH}.get_authorized_dag_ids", autospec=True)
    def test_large_authorized_dag_set_does_not_exceed_sql_parameter_limit(
        self, mock_dag_ids, test_client, triggers
    ):
        authorized_dags = {f"synthetic_dag_{index}" for index in range(70_000)}
        authorized_dags.add("dag_sensor")
        mock_dag_ids.return_value = authorized_dags

        response = test_client.get("/triggers")
        assert response.status_code == 200
        trigger_ids = {item["id"] for item in response.json()["triggers"]}
        assert str(triggers["sensor"].id) in {str(value) for value in trigger_ids}
        assert str(triggers["queued"].id) not in {str(value) for value in trigger_ids}

        response = test_client.get(f"/triggers/{triggers['sensor'].id}")
        assert response.status_code == 200

        response = test_client.get(f"/triggers/{triggers['queued'].id}")
        assert response.status_code == 404


class TestGetTrigger:
    def test_get_one(self, test_client, triggers):
        response = test_client.get(f"/triggers/{triggers['sensor'].id}")

        assert response.status_code == 200
        body = response.json()
        assert (body["kind"], body["status"], body["triggerer_hostname"]) == ("task", "running", "trig-a")
        assert body["task_instance"]["state"] == "deferred"

    @mock.patch(f"{BASE_AUTH}.get_authorized_dag_ids", autospec=True)
    def test_a_trigger_the_caller_cannot_see_is_not_found(self, mock_dag_ids, test_client, triggers):
        mock_dag_ids.return_value = {"dag_sensor"}

        assert test_client.get(f"/triggers/{triggers['queued'].id}").status_code == 404
        assert test_client.get(f"/triggers/{triggers['sensor'].id}").status_code == 200

    @pytest.mark.parametrize("name", ["fired", "removed"])
    def test_a_trigger_no_longer_in_use_is_not_found(self, test_client, triggers, name):
        response = test_client.get(f"/triggers/{triggers[name].id}")

        assert (response.status_code, response.json()["detail"]) == (
            404,
            f"The trigger with ID `{triggers[name].id}` was not found",
        )

    def test_should_respond_404(self, test_client, triggers):
        response = test_client.get("/triggers/999999")

        assert (response.status_code, response.json()["detail"]) == (
            404,
            "The trigger with ID `999999` was not found",
        )

    def test_should_respond_401(self, unauthenticated_test_client):
        assert unauthenticated_test_client.get("/triggers/1").status_code == 401


def test_get_asset_lists_its_watchers_with_their_status_and_trigger(test_client, triggers):
    response = test_client.get(f"/assets/{triggers['failing_asset'].id}")

    assert response.json()["watchers"] == [
        {
            "name": "failing_watcher",
            "trigger_id": triggers["failing"].id,
            "created_date": "2026-10-21T12:00:00Z",
            "status": "failing",
            "is_paused": False,
        }
    ]


class TestGetTriggerLogs:
    @staticmethod
    def _lines(name):
        return "".join(
            json.dumps({"timestamp": f"2026-10-21T11:59:{i:02d}Z", "event": f"{name} {i}", "level": "info"})
            + "\n"
            for i in range(5)
        )

    @pytest.fixture
    def log_folder(self, tmp_path, triggers):
        sensor_ti = triggers["sensor_ti"]
        paths = {
            "sensor": f"{FileTaskHandler(str(tmp_path))._render_filename(sensor_ti, sensor_ti.try_number)}"
            ".trigger.9.log",
            "callback": get_callback_trigger_log_relative_path(triggers["callback"]),
            "failing": get_trigger_log_relative_path(triggers["failing"].id, 9),
        }
        for name, path in paths.items():
            (tmp_path / path).parent.mkdir(parents=True, exist_ok=True)
            (tmp_path / path).write_text(self._lines(name))
        # The task try's own lines are not the trigger's.
        (tmp_path / paths["sensor"].removesuffix(".trigger.9.log")).write_text(self._lines("worker"))
        with conf_vars({("logging", "base_log_folder"): str(tmp_path)}):
            yield

    @staticmethod
    def _events(response):
        return [m["event"] for m in response.json()["content"] if not m["event"].startswith("::")]

    @pytest.mark.parametrize(("name", "queries"), [("sensor", 9), ("callback", 8), ("failing", 10)])
    @pytest.mark.usefixtures("log_folder")
    @mock.patch.object(trigger_log_reader, "_read_live_tail", autospec=True, return_value=([], "live", True))
    def test_one_endpoint_reads_every_kind(self, _, test_client, triggers, name, queries):
        trigger_id = triggers["callback"].trigger_id if name == "callback" else triggers[name].id

        with assert_queries_count(queries):
            response = test_client.get(f"/triggers/{trigger_id}/logs", params={"tail_lines": 2})

        assert response.status_code == 200
        assert self._events(response) == [f"{name} 3", f"{name} 4"]

    @pytest.mark.usefixtures("log_folder")
    def test_a_finished_watcher_trigger_logs_are_readable(self, test_client, session, triggers):
        trigger = triggers["failing"]
        session.execute(delete(AssetWatcherModel).where(AssetWatcherModel.trigger_id == trigger.id))
        session.commit()
        Trigger.clean_unused()
        session.expire_all()

        response = test_client.get(f"/triggers/{trigger.id}/logs", params={"tail_lines": 2})

        assert response.status_code == 200
        assert self._events(response) == ["failing 3", "failing 4"]

    @pytest.mark.usefixtures("log_folder")
    def test_a_finished_task_trigger_logs_are_readable(self, test_client, session, triggers):
        trigger = triggers["sensor"]
        trigger.consecutive_failures = 1
        triggers["sensor_ti"].trigger_id = None
        session.commit()
        Trigger.clean_unused()
        session.expire_all()

        response = test_client.get(f"/triggers/{trigger.id}/logs", params={"tail_lines": 2})

        assert response.status_code == 200
        assert self._events(response) == ["sensor 3", "sensor 4"]

    @pytest.mark.usefixtures("log_folder")
    def test_a_finished_callback_trigger_logs_are_readable(self, test_client, session, triggers):
        callback = triggers["callback"]
        trigger = callback.trigger
        trigger.consecutive_failures = 1
        callback.trigger = None
        session.commit()
        Trigger.clean_unused()
        session.expire_all()

        response = test_client.get(f"/triggers/{trigger.id}/logs", params={"tail_lines": 2})

        assert response.status_code == 200
        assert self._events(response) == ["callback 3", "callback 4"]

    @pytest.mark.usefixtures("log_folder")
    @mock.patch.object(trigger_log_reader, "_read_live_tail", autospec=True, return_value=([], "live", True))
    def test_ndjson(self, _, test_client, triggers):
        response = test_client.get(
            f"/triggers/{triggers['sensor'].id}/logs",
            params={"tail_lines": 1},
            headers={"Accept": "application/x-ndjson"},
        )

        assert response.headers["content-type"] == "application/x-ndjson"
        assert json.loads(response.text.splitlines()[-1])["event"] == "sensor 4"

    @pytest.mark.parametrize(
        ("name", "live_file"),
        [
            pytest.param("sensor", lambda trigger, job: f".trigger.{job}.log", id="task-on-a-live-triggerer"),
            pytest.param("failing", get_trigger_log_relative_path, id="watcher-on-a-live-triggerer"),
            pytest.param("callback", None, id="callback-on-a-stopped-triggerer"),
        ],
    )
    @pytest.mark.usefixtures("log_folder")
    @mock.patch.object(trigger_log_reader, "_read_live_tail", autospec=True, return_value=([], "live", True))
    def test_reads_the_live_file_only_from_a_live_triggerer(
        self, read_live, test_client, triggers, name, live_file
    ):
        trigger_id = triggers["callback"].trigger_id if name == "callback" else triggers[name].id

        assert test_client.get(f"/triggers/{trigger_id}/logs").status_code == 200
        if live_file is None:
            read_live.assert_not_called()
        else:
            path, hostname = read_live.call_args_list[0].args
            assert path.endswith(live_file(trigger_id, triggers["live"].id))
            assert hostname == "trig-a"

    @pytest.mark.usefixtures("log_folder")
    @mock.patch.object(trigger_log_reader, "fetch_logs_from_service", autospec=True)
    def test_a_continuation_token_gets_only_the_lines_the_live_triggerer_logged_since(
        self, fetch, test_client, triggers
    ):
        first_line = json.dumps({"timestamp": "2026-10-21T12:00:00Z", "event": "live 0"})
        bodies = [
            f"{first_line}\n",
            f'{first_line}\n{{"timestamp": "2026-10-21T12:00:01Z", "event": "live 1"}}\n',
        ]
        fetch.side_effect = [
            mock.Mock(
                spec=requests.Response,
                status_code=status_code,
                text=body,
                headers={},
                iter_content=mock.Mock(return_value=iter([body.encode()])),
            )
            for status_code, body in zip([200, 206], bodies)
        ]
        url = f"/triggers/{triggers['sensor'].id}/logs"

        first = test_client.get(url, params={"tail_lines": 2})
        token = first.json()["continuation_token"]
        with mock.patch.object(trigger_log_reader, "_read_remote_streams", autospec=True) as remote:
            second = test_client.get(url, params={"token": token})

        assert self._events(first) == ["sensor 4", "live 0"]
        assert second.json()["content"] == [{"timestamp": "2026-10-21T12:00:01Z", "event": "live 1"}]
        # From the line before the offset, which the read checks is still there.
        end = len(first_line) + trigger_log_reader.CURSOR_READ_MAX_BYTES
        assert fetch.call_args.kwargs["headers"] == {"Range": f"bytes=0-{end}"}
        remote.assert_not_called()
        assert second.json()["continuation_token"] not in (None, token)
        assert second.json()["has_more"] is False

    @pytest.mark.parametrize("has_more", [True, False])
    @pytest.mark.parametrize("accept", ["application/json", "application/x-ndjson"])
    @mock.patch.object(triggers_route, "read_trigger_logs_since", autospec=True)
    def test_a_token_read_that_stops_at_its_most_says_there_is_more(
        self, read_since, test_client, triggers, accept, has_more
    ):
        read_since.return_value = ([], {"offset": 1}, has_more)
        token = URLSafeSerializer(test_client.app.state.secret_key).dumps(
            {"trigger_id": triggers["sensor"].id}
        )

        response = test_client.get(
            f"/triggers/{triggers['sensor'].id}/logs", params={"token": token}, headers={"Accept": accept}
        )

        if accept == "application/json":
            assert response.json()["has_more"] is has_more
        else:
            assert response.headers["Airflow-Has-More"] == str(has_more).lower()
            assert response.headers["Airflow-Continuation-Token"]

    @pytest.mark.usefixtures("log_folder")
    @mock.patch.object(trigger_log_reader, "_read_live_tail", autospec=True, return_value=([], "live", True))
    def test_a_continuation_token_of_another_trigger_gets_no_lines_and_no_token(
        self, _, test_client, triggers
    ):
        token = URLSafeSerializer(test_client.app.state.secret_key).dumps(
            {"trigger_id": triggers["failing"].id, "job_id": triggers["live"].id, "path": "x", "offset": 0}
        )

        response = test_client.get(f"/triggers/{triggers['sensor'].id}/logs", params={"token": token})

        assert response.json() == {"content": [], "continuation_token": None, "has_more": False}

    @pytest.mark.usefixtures("log_folder")
    @mock.patch.object(trigger_log_reader, "_read_live_tail", autospec=True, return_value=([], "live", True))
    def test_reads_past_the_most_at_once_are_refused_at_once(self, _, test_client, triggers):
        url = f"/triggers/{triggers['sensor'].id}/logs"
        most = triggers_route.TRIGGER_LOG_MAX_READS

        with (
            mock.patch.object(triggers_route, "_trigger_log_reads", most),
            capture_orm_selects("trigger") as selects,
        ):
            refused = test_client.get(url)
        with mock.patch.object(triggers_route, "_trigger_log_reads", most - 1):
            assert test_client.get(url).status_code == 200
            assert triggers_route._trigger_log_reads == most - 1

        assert refused.status_code == 429
        assert refused.headers["Retry-After"] == "1"
        assert not selects

    @mock.patch.object(
        triggers_route,
        "read_trigger_logs_since",
        autospec=True,
        side_effect=trigger_log_reader.TriggerLogsBusyError,
    )
    def test_a_token_read_refused_while_as_big_a_read_runs_is_answered_429(self, _, test_client, triggers):
        token = URLSafeSerializer(test_client.app.state.secret_key).dumps(
            {"trigger_id": triggers["sensor"].id}
        )

        response = test_client.get(f"/triggers/{triggers['sensor'].id}/logs", params={"token": token})

        assert response.status_code == 429
        assert response.headers["Retry-After"] == "1"

    def test_a_forged_continuation_token_is_refused(self, test_client, triggers):
        response = test_client.get(f"/triggers/{triggers['sensor'].id}/logs", params={"token": "forged"})

        assert response.status_code == 400

    @pytest.mark.parametrize("tail_lines", [0, 10_001])
    def test_tail_lines_is_bounded(self, test_client, triggers, tail_lines):
        response = test_client.get(
            f"/triggers/{triggers['sensor'].id}/logs", params={"tail_lines": tail_lines}
        )

        assert response.status_code == 422

    @pytest.mark.parametrize(
        ("name", "expected"),
        [
            pytest.param("sensor", 200, id="task-of-the-dag"),
            pytest.param("queued", 403, id="task-of-another-dag"),
            pytest.param("callback", 200, id="callback-of-the-dag"),
            pytest.param("failing", 200, id="watcher-of-an-asset-the-dag-is-scheduled-on"),
            pytest.param("pending", 200, id="watcher-no-dag-is-scheduled-on"),
        ],
    )
    @pytest.mark.usefixtures("log_folder")
    @mock.patch.object(trigger_log_reader, "_read_live_tail", autospec=True, return_value=([], "live", True))
    @mock.patch(f"{SIMPLE_AUTH}.is_authorized_dag", autospec=True)
    def test_needs_task_log_access_to_a_dag_the_trigger_runs_for(
        self, is_authorized_dag, _, test_client, triggers, name, expected
    ):
        # Every trigger is visible; only dag_sensor's task logs are readable.
        is_authorized_dag.side_effect = lambda _self, *, method, user, access_entity=None, details=None: (
            access_entity != DagAccessEntity.TASK_LOGS or details.id == "dag_sensor"
        )
        trigger_id = triggers["callback"].trigger_id if name == "callback" else triggers[name].id

        response = test_client.get(f"/triggers/{trigger_id}/logs")

        assert response.status_code == expected
        if expected == 403:
            assert "task log access" in response.json()["detail"]
        # The only per-Dag check is the owner's task logs; the kind's read rule is checked without a Dag.
        assert {
            c.kwargs.get("access_entity") for c in is_authorized_dag.call_args_list if c.kwargs.get("details")
        } - {None} <= {DagAccessEntity.TASK_LOGS}

    @pytest.mark.parametrize(
        ("unreadable", "hidden"),
        [
            pytest.param({DagAccessEntity.TASK_INSTANCE}, {"sensor"}, id="no-task-instance-read"),
            pytest.param({DagAccessEntity.RUN}, {"callback"}, id="no-dag-run-read"),
        ],
    )
    @pytest.mark.usefixtures("log_folder")
    @mock.patch.object(trigger_log_reader, "_read_live_tail", autospec=True, return_value=([], "live", True))
    @mock.patch(f"{SIMPLE_AUTH}.is_authorized_dag", autospec=True)
    def test_a_trigger_hidden_by_its_kinds_rule_is_not_found(
        self, is_authorized_dag, _, test_client, triggers, unreadable, hidden
    ):
        # Task log access alone does not show a trigger: its kind's read rule does, as in GET /triggers.
        is_authorized_dag.side_effect = lambda _self, *, method, user, access_entity=None, details=None: (
            access_entity not in unreadable
        )
        codes = {
            name: test_client.get(
                f"/triggers/{triggers['callback'].trigger_id if name == 'callback' else triggers[name].id}/logs"
            ).status_code
            for name in ("sensor", "callback", "failing")
        }

        assert codes == {name: 404 if name in hidden else 200 for name in codes}

    def test_should_respond_403(self, unauthorized_test_client, triggers):
        assert unauthorized_test_client.get(f"/triggers/{triggers['sensor'].id}/logs").status_code == 403

    @pytest.mark.usefixtures("log_folder")
    @mock.patch(f"{SIMPLE_AUTH}.get_authorized_assets", autospec=True)
    @mock.patch(f"{SIMPLE_AUTH}.is_authorized_dag", autospec=True)
    def test_a_watchers_logs_count_only_dags_scheduled_on_assets_the_caller_can_read(
        self, is_authorized_dag, get_authorized_assets, test_client, session, triggers
    ):
        # The failing watcher's trigger also watches a second asset, which only dag_queued is scheduled on.
        second = _watcher(session, "second", triggers["failing"])
        session.add(DagScheduleAssetReference(dag_id="dag_queued", asset_id=second.id))
        session.commit()
        get_authorized_assets.return_value = {triggers["failing_asset"].id}
        is_authorized_dag.side_effect = lambda _self, *, method, user, access_entity=None, details=None: (
            access_entity != DagAccessEntity.TASK_LOGS or details.id == "dag_queued"
        )

        assert test_client.get(f"/triggers/{triggers['failing'].id}/logs").status_code == 403
        get_authorized_assets.return_value = {triggers["failing_asset"].id, second.id}
        assert test_client.get(f"/triggers/{triggers['failing'].id}/logs").status_code == 200

    @pytest.mark.parametrize("by", ["name", "uri"])
    @pytest.mark.usefixtures("log_folder")
    @mock.patch(f"{SIMPLE_AUTH}.get_authorized_assets", autospec=True)
    @mock.patch(f"{SIMPLE_AUTH}.is_authorized_dag", autospec=True)
    def test_a_watchers_logs_count_dags_scheduled_on_an_asset_reference(
        self, is_authorized_dag, get_authorized_assets, test_client, session, triggers, by
    ):
        # Only dag_queued is scheduled on Asset.ref(name=...) / Asset.ref(uri=...) of the failing asset.
        asset = triggers["failing_asset"]
        if by == "name":
            session.add(DagScheduleAssetNameReference(name=asset.name, dag_id="dag_queued"))
        else:
            session.add(DagScheduleAssetUriReference(uri=asset.uri, dag_id="dag_queued"))
        session.commit()
        is_authorized_dag.side_effect = lambda _self, *, method, user, access_entity=None, details=None: (
            access_entity != DagAccessEntity.TASK_LOGS or details.id == "dag_queued"
        )
        get_authorized_assets.return_value = {asset.id}
        assert test_client.get(f"/triggers/{triggers['failing'].id}/logs").status_code == 200
        # Not through an asset the caller cannot read.
        get_authorized_assets.return_value = set()
        assert test_client.get(f"/triggers/{triggers['failing'].id}/logs").status_code == 404

    @conf_vars({("core", "multi_team"): "True"})
    @mock.patch("airflow.models.dag.DagModel.get_dag_id_to_team_name_mapping", autospec=True)
    @mock.patch(f"{SIMPLE_AUTH}.is_authorized_dag", autospec=True)
    @pytest.mark.usefixtures("log_folder")
    def test_a_watchers_logs_need_a_dag_in_the_triggers_team(
        self, is_authorized_dag, team_mapping, test_client, session, triggers
    ):
        """Task log access to a Dag of another team, scheduled on the asset, is not enough."""
        # dag_queued, of the trigger's team (none), is also scheduled on the asset.
        session.add(DagScheduleAssetReference(dag_id="dag_queued", asset_id=triggers["failing_asset"].id))
        session.commit()
        team_mapping.return_value = {"dag_sensor": "team_x", "dag_queued": None}
        is_authorized_dag.side_effect = lambda _self, *, method, user, access_entity=None, details=None: (
            access_entity != DagAccessEntity.TASK_LOGS or details.id == "dag_sensor"
        )

        assert test_client.get(f"/triggers/{triggers['failing'].id}/logs").status_code == 403

    @pytest.mark.parametrize("finished", [False, True], ids=["in-use", "finished"])
    @pytest.mark.usefixtures("log_folder")
    @mock.patch.object(trigger_log_reader, "_read_live_tail", autospec=True, return_value=([], "live", True))
    def test_a_watchers_logs_are_readable_when_no_dag_is_scheduled_on_its_asset(
        self, _, test_client, session, triggers, finished
    ):
        trigger = triggers["failing"]
        session.execute(delete(DagScheduleAssetReference))
        if finished:
            session.execute(delete(AssetWatcherModel).where(AssetWatcherModel.trigger_id == trigger.id))
        session.commit()
        if finished:
            Trigger.clean_unused()
        session.expire_all()

        response = test_client.get(f"/triggers/{trigger.id}/logs", params={"tail_lines": 2})

        assert response.status_code == 200
        assert self._events(response) == ["failing 3", "failing 4"]

    @pytest.mark.usefixtures("log_folder")
    @mock.patch.object(trigger_log_reader, "_read_live_tail", autospec=True, return_value=([], "live", True))
    @mock.patch(f"{SIMPLE_AUTH}.get_authorized_assets", autospec=True)
    @mock.patch(f"{SIMPLE_AUTH}.is_authorized_dag", autospec=True)
    def test_a_watchers_logs_need_only_asset_read_access_when_no_dag_is_scheduled_on_its_asset(
        self, is_authorized_dag, get_authorized_assets, _, test_client, session, triggers
    ):
        session.execute(delete(DagScheduleAssetReference))
        session.commit()
        is_authorized_dag.side_effect = lambda _self, *, method, user, access_entity=None, details=None: (
            access_entity != DagAccessEntity.TASK_LOGS
        )
        get_authorized_assets.return_value = {triggers["failing_asset"].id}
        assert test_client.get(f"/triggers/{triggers['failing'].id}/logs").status_code == 200
        get_authorized_assets.return_value = set()
        assert test_client.get(f"/triggers/{triggers['failing'].id}/logs").status_code == 404

    @pytest.mark.usefixtures("log_folder")
    @mock.patch(f"{SIMPLE_AUTH}.get_authorized_assets", autospec=True)
    def test_a_watchers_logs_are_hidden_while_a_dag_is_scheduled_on_an_asset_the_caller_cannot_read(
        self, get_authorized_assets, test_client, session, triggers
    ):
        second = _watcher(session, "second", triggers["failing"])
        session.execute(delete(DagScheduleAssetReference))
        session.add(DagScheduleAssetReference(dag_id="dag_queued", asset_id=second.id))
        session.commit()
        get_authorized_assets.return_value = {triggers["failing_asset"].id}

        assert test_client.get(f"/triggers/{triggers['failing'].id}/logs").status_code == 403

    @conf_vars({("core", "multi_team"): "True"})
    @pytest.mark.usefixtures("log_folder")
    @mock.patch.object(trigger_log_reader, "_read_live_tail", autospec=True, return_value=([], "live", True))
    @mock.patch("airflow.models.dag.DagModel.get_dag_id_to_team_name_mapping", autospec=True)
    @mock.patch(f"{SIMPLE_AUTH}.is_authorized_dag", autospec=True)
    def test_a_watchers_logs_need_only_asset_read_access_when_only_another_teams_dag_is_left(
        self, is_authorized_dag, team_mapping, _, test_client, session, triggers
    ):
        """Another team's Dag scheduled on the asset counts as no Dag left for the trigger's team."""
        session.add(Team(name="team_x"))
        session.flush()
        triggers["failing"].team_name = "team_x"
        session.commit()
        team_mapping.return_value = {"dag_sensor": "team_y"}
        is_authorized_dag.side_effect = lambda _self, *, method, user, access_entity=None, details=None: (
            access_entity != DagAccessEntity.TASK_LOGS
        )

        assert test_client.get(f"/triggers/{triggers['failing'].id}/logs").status_code == 200

    @mock.patch(f"{BASE_AUTH}.get_authorized_dag_ids", autospec=True)
    @pytest.mark.usefixtures("log_folder")
    def test_a_trigger_the_caller_cannot_see_is_not_found(self, mock_dag_ids, test_client, triggers):
        mock_dag_ids.return_value = {"dag_sensor"}

        assert test_client.get(f"/triggers/{triggers['queued'].id}/logs").status_code == 404

    @mock.patch(
        f"{BASE_AUTH}.get_authorized_dag_ids", autospec=True, return_value={"dag_sensor", "dag_other"}
    )
    @mock.patch.object(trigger_log_reader, "_read_live_tail", autospec=True, return_value=([], "live", True))
    @pytest.mark.usefixtures("log_folder")
    def test_reads_the_trigger_without_binding_every_readable_dag(self, _, __, test_client, triggers):
        with capture_orm_selects("trigger") as selects:
            response = test_client.get(f"/triggers/{triggers['sensor'].id}/logs")

        assert response.status_code == 200
        assert selects
        assert not any("dag_other" in select for select in selects)

    @pytest.mark.parametrize("name", ["fired", "removed", None], ids=["fired", "removed", "missing"])
    def test_should_respond_404(self, test_client, triggers, name):
        trigger_id = triggers[name].id if name else 999999

        assert test_client.get(f"/triggers/{trigger_id}/logs").status_code == 404

    def test_should_respond_401(self, unauthenticated_test_client):
        assert unauthenticated_test_client.get("/triggers/1/logs").status_code == 401
