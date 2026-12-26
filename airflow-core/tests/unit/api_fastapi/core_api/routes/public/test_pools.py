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

from unittest import mock

import pytest
from sqlalchemy import func, select
from sqlalchemy.orm import Session

from airflow.models.pool import Pool
from airflow.models.team import Team
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.utils.session import NEW_SESSION, provide_session
from airflow.utils.state import TaskInstanceState

from tests_common.test_utils.asserts import capture_orm_selects, count_queries
from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.db import clear_db_pools, clear_db_teams
from tests_common.test_utils.logs import check_last_log

pytestmark = pytest.mark.db_test

POOL1_NAME = "pool1"
POOL1_SLOT = 3
POOL1_INCLUDE_DEFERRED = True


POOL2_NAME = "pool2"
POOL2_SLOT = 10
POOL2_INCLUDE_DEFERRED = False
POOL2_DESCRIPTION = "Some Description"


POOL3_NAME = "pool3/with_slashes"
POOL3_SLOT = 5
POOL3_INCLUDE_DEFERRED = False
POOL3_DESCRIPTION = "Some Description"


@provide_session
def _create_pools(*, session: Session = NEW_SESSION) -> None:
    pool1 = Pool(pool=POOL1_NAME, slots=POOL1_SLOT, include_deferred=POOL1_INCLUDE_DEFERRED, team_name="test")
    pool2 = Pool(pool=POOL2_NAME, slots=POOL2_SLOT, include_deferred=POOL2_INCLUDE_DEFERRED)
    pool3 = Pool(
        pool=POOL3_NAME,
        slots=POOL3_SLOT,
        include_deferred=POOL3_INCLUDE_DEFERRED,
        description=POOL3_DESCRIPTION,
    )
    session.add_all([pool1, pool2, pool3])


@provide_session
def _create_team(*, session: Session = NEW_SESSION) -> None:
    session.add(Team(name="test"))
    session.commit()


class TestPoolsEndpoint:
    @pytest.fixture(autouse=True)
    def setup(self) -> None:
        clear_db_pools()

    def teardown_method(self) -> None:
        clear_db_pools()
        clear_db_teams()

    def create_pools(self):
        _create_team()
        _create_pools()


class TestDeletePool(TestPoolsEndpoint):
    def test_delete_should_respond_204(self, test_client, session):
        self.create_pools()
        pools = session.scalars(select(Pool)).all()
        assert len(pools) == 4
        response = test_client.delete(f"/pools/{POOL1_NAME}")
        assert response.status_code == 204
        pools = session.scalars(select(Pool)).all()
        assert len(pools) == 3
        check_last_log(session, dag_id=None, event="delete_pool", logical_date=None)

    def test_delete_should_respond_401(self, unauthenticated_test_client):
        response = unauthenticated_test_client.delete(f"/pools/{POOL1_NAME}")
        assert response.status_code == 401

    def test_should_respond_403(self, unauthorized_test_client):
        response = unauthorized_test_client.delete(f"/pools/{POOL1_NAME}")
        assert response.status_code == 403

    def test_delete_should_respond_400(self, test_client):
        response = test_client.delete("/pools/default_pool")
        assert response.status_code == 400
        body = response.json()
        assert body["detail"] == "Default Pool can't be deleted"

    def test_delete_should_respond_404(self, test_client):
        response = test_client.delete(f"/pools/{POOL1_NAME}")
        assert response.status_code == 404
        body = response.json()
        assert f"The Pool with name: `{POOL1_NAME}` was not found" == body["detail"]

    def test_delete_pool3_should_respond_204(self, test_client, session):
        """Test deleting POOL3 with forward slash in name"""
        self.create_pools()
        pools = session.scalars(select(Pool)).all()
        assert len(pools) == 4
        response = test_client.delete(f"/pools/{POOL3_NAME}")
        assert response.status_code == 204
        pools = session.scalars(select(Pool)).all()
        assert len(pools) == 3
        check_last_log(session, dag_id=None, event="delete_pool", logical_date=None)


class TestGetPool(TestPoolsEndpoint):
    def test_get_should_respond_200(self, test_client, session):
        self.create_pools()
        response = test_client.get(f"/pools/{POOL1_NAME}")
        assert response.status_code == 200
        assert response.json() == {
            "deferred_slots": 0,
            "description": None,
            "include_deferred": True,
            "name": "pool1",
            "occupied_slots": 0,
            "open_slots": 3,
            "queued_slots": 0,
            "running_slots": 0,
            "scheduled_slots": 0,
            "slots": 3,
            "team_name": "test",
        }

    def test_get_should_respond_401(self, unauthenticated_test_client):
        response = unauthenticated_test_client.get(f"/pools/{POOL1_NAME}")
        assert response.status_code == 401

    def test_should_respond_403(self, unauthorized_test_client):
        response = unauthorized_test_client.get(f"/pools/{POOL1_NAME}")
        assert response.status_code == 403

    def test_get_should_respond_404(self, test_client):
        response = test_client.get(f"/pools/{POOL1_NAME}")
        assert response.status_code == 404
        body = response.json()
        assert f"The Pool with name: `{POOL1_NAME}` was not found" == body["detail"]

    def test_get_pool3_should_respond_200(self, test_client, session):
        """Test getting POOL3 with forward slash in name"""
        self.create_pools()
        response = test_client.get(f"/pools/{POOL3_NAME}")
        assert response.status_code == 200
        assert response.json() == {
            "deferred_slots": 0,
            "description": "Some Description",
            "include_deferred": False,
            "name": "pool3/with_slashes",
            "occupied_slots": 0,
            "open_slots": 5,
            "queued_slots": 0,
            "running_slots": 0,
            "scheduled_slots": 0,
            "slots": 5,
            "team_name": None,
        }

    def test_get_unlimited_pool_should_respond_200(self, test_client, session):
        """Regression for #65377: an unlimited (-1 slots) pool has open_slots == inf internally; the
        response must serialize open_slots as -1 and return 200, not 500."""
        # Seed the DB row directly to exercise the GET/read path that #65377 reported.
        session.add(Pool(pool="unlimited_pool", slots=-1, include_deferred=False))
        session.commit()
        response = test_client.get("/pools/unlimited_pool")
        assert response.status_code == 200
        assert response.json() == {
            "deferred_slots": 0,
            "description": None,
            "include_deferred": False,
            "name": "unlimited_pool",
            "occupied_slots": 0,
            "open_slots": -1,
            "queued_slots": 0,
            "running_slots": 0,
            "scheduled_slots": 0,
            "slots": -1,
            "team_name": None,
        }


class TestGetPools(TestPoolsEndpoint):
    @pytest.mark.parametrize(
        ("query_params", "expected_total_entries", "expected_ids"),
        [
            # Filters
            ({}, 4, [Pool.DEFAULT_POOL_NAME, POOL1_NAME, POOL2_NAME, POOL3_NAME]),
            ({"limit": 1}, 4, [Pool.DEFAULT_POOL_NAME]),
            ({"limit": 1, "offset": 1}, 4, [POOL1_NAME]),
            # Sort
            ({"order_by": "-id"}, 4, [POOL3_NAME, POOL2_NAME, POOL1_NAME, Pool.DEFAULT_POOL_NAME]),
            ({"order_by": "id"}, 4, [Pool.DEFAULT_POOL_NAME, POOL1_NAME, POOL2_NAME, POOL3_NAME]),
            ({"order_by": "name"}, 4, [Pool.DEFAULT_POOL_NAME, POOL1_NAME, POOL2_NAME, POOL3_NAME]),
            # Search
            (
                {"pool_name_pattern": "~"},
                4,
                [Pool.DEFAULT_POOL_NAME, POOL1_NAME, POOL2_NAME, POOL3_NAME],
            ),
            ({"pool_name_pattern": "default"}, 1, [Pool.DEFAULT_POOL_NAME]),
            (
                {"pool_name_prefix_pattern": "~"},
                4,
                [Pool.DEFAULT_POOL_NAME, POOL1_NAME, POOL2_NAME, POOL3_NAME],
            ),
            ({"pool_name_prefix_pattern": "default"}, 1, [Pool.DEFAULT_POOL_NAME]),
            ({"pool_name_prefix_pattern": "pool"}, 3, [POOL1_NAME, POOL2_NAME, POOL3_NAME]),
        ],
    )
    def test_should_respond_200(
        self, test_client, session, query_params, expected_total_entries, expected_ids
    ):
        self.create_pools()
        response = test_client.get("/pools", params=query_params)
        assert response.status_code == 200

        body = response.json()
        assert body["total_entries"] == expected_total_entries
        assert [pool["name"] for pool in body["pools"]] == expected_ids

    def test_should_respond_401(self, unauthenticated_test_client):
        response = unauthenticated_test_client.get("/pools", params={"pool_name_pattern": "~"})
        assert response.status_code == 401

    def test_should_respond_403(self, unauthorized_test_client):
        response = unauthorized_test_client.get("/pools", params={"pool_name_pattern": "~"})
        assert response.status_code == 403

    @mock.patch("airflow.api_fastapi.auth.managers.base_auth_manager.BaseAuthManager.get_authorized_pools")
    def test_should_call_get_authorized_pools(self, mock_get_authorized_pools, test_client):
        self.create_pools()
        mock_get_authorized_pools.return_value = {Pool.DEFAULT_POOL_NAME, POOL1_NAME}
        response = test_client.get("/pools")
        mock_get_authorized_pools.assert_called_once_with(user=mock.ANY, method="GET")
        assert response.status_code == 200
        body = response.json()

        assert body["total_entries"] == 2
        assert [pool["name"] for pool in body["pools"]] == [Pool.DEFAULT_POOL_NAME, POOL1_NAME]

    def test_get_pools_with_unlimited_pool_should_respond_200(self, test_client, session):
        """Regression for #65377: listing pools that include an unlimited (-1 slots) pool must serialize
        open_slots as -1 through the collection serializer and return 200, not 500."""
        # Seed the DB row directly to exercise the GET/read path that #65377 reported.
        session.add(Pool(pool="unlimited_pool", slots=-1, include_deferred=False))
        session.commit()
        response = test_client.get("/pools")
        assert response.status_code == 200
        pools = {pool["name"]: pool for pool in response.json()["pools"]}
        assert pools["unlimited_pool"]["slots"] == -1
        assert pools["unlimited_pool"]["open_slots"] == -1

    def test_should_not_query_on_event_loop(self, test_client, event_loop_queries):
        """Regression for #74239: the slot counts of each pool must not be queried during serialization."""
        self.create_pools()
        response = test_client.get("/pools")
        assert response.status_code == 200
        assert response.json()["pools"][1]["open_slots"] == POOL1_SLOT
        assert event_loop_queries == []

    def test_should_respond_200_with_slot_counts(self, test_client, dag_maker, session):
        session.add_all(
            [
                Pool(pool="deferred_pool", slots=20, include_deferred=True),
                Pool(pool="non_deferred_pool", slots=20, include_deferred=False),
                Pool(pool="unlimited_pool", slots=-1, include_deferred=True),
            ]
        )
        pool_slots_by_state = {
            TaskInstanceState.RUNNING: 1,
            TaskInstanceState.QUEUED: 2,
            TaskInstanceState.SCHEDULED: 3,
            TaskInstanceState.DEFERRED: 4,
            TaskInstanceState.SUCCESS: 5,
        }
        state_by_task_id = {}
        with dag_maker(dag_id="test_pool_slot_counts", session=session):
            for pool_name in ("deferred_pool", "non_deferred_pool", "unlimited_pool"):
                for state, pool_slots in pool_slots_by_state.items():
                    task_id = f"{pool_name}_{state.value}"
                    EmptyOperator(task_id=task_id, pool=pool_name, pool_slots=pool_slots)
                    state_by_task_id[task_id] = state
        for ti in dag_maker.create_dagrun().get_task_instances(session=session):
            ti.state = state_by_task_id[ti.task_id]
        session.commit()

        response = test_client.get("/pools")

        assert response.status_code == 200
        pools = {pool["name"]: pool for pool in response.json()["pools"]}
        assert pools["deferred_pool"] == {
            "deferred_slots": 4,
            "description": None,
            "include_deferred": True,
            "name": "deferred_pool",
            "occupied_slots": 7,
            "open_slots": 13,
            "queued_slots": 2,
            "running_slots": 1,
            "scheduled_slots": 3,
            "slots": 20,
            "team_name": None,
        }
        assert pools["non_deferred_pool"] == {
            "deferred_slots": 4,
            "description": None,
            "include_deferred": False,
            "name": "non_deferred_pool",
            "occupied_slots": 3,
            "open_slots": 17,
            "queued_slots": 2,
            "running_slots": 1,
            "scheduled_slots": 3,
            "slots": 20,
            "team_name": None,
        }
        assert pools["unlimited_pool"] == {
            "deferred_slots": 4,
            "description": None,
            "include_deferred": True,
            "name": "unlimited_pool",
            "occupied_slots": 7,
            "open_slots": -1,
            "queued_slots": 2,
            "running_slots": 1,
            "scheduled_slots": 3,
            "slots": -1,
            "team_name": None,
        }

    @mock.patch.object(Pool, "slots_stats", autospec=True)
    def test_open_slots_use_pool_configuration_from_response_query(
        self, mock_slots_stats, test_client, session
    ):
        session.add(Pool(pool="concurrent_update_pool", slots=10, include_deferred=False))
        session.commit()
        mock_slots_stats.return_value = {
            "concurrent_update_pool": {
                "total": 20,
                "running": 2,
                "queued": 0,
                "open": 18,
                "deferred": 0,
                "scheduled": 0,
            }
        }

        response = test_client.get("/pools", params={"pool_name_pattern": "concurrent_update_pool"})

        assert response.status_code == 200
        assert response.json()["pools"][0]["slots"] == 10
        assert response.json()["pools"][0]["occupied_slots"] == 2
        assert response.json()["pools"][0]["open_slots"] == 8

    @pytest.mark.backend("mysql")
    def test_list_counts_slots_after_pool_is_recreated_with_different_case(
        self, test_client, dag_maker, session
    ):
        response = test_client.post("/pools", json={"name": "analytics", "slots": 10})
        assert response.status_code == 201
        if session.scalar(select(Pool.id).where(Pool.pool == "Analytics")) is None:
            pytest.skip("requires the case-insensitive pool-name collation used by fresh MySQL schemas")

        with dag_maker(dag_id="test_recreated_pool_slot_counts", session=session):
            EmptyOperator(task_id="running_task", pool="analytics", pool_slots=2)
        ti = dag_maker.create_dagrun().get_task_instances(session=session)[0]
        ti.state = TaskInstanceState.RUNNING
        session.commit()

        assert test_client.delete("/pools/analytics").status_code == 204
        response = test_client.post("/pools", json={"name": "Analytics", "slots": 10})
        assert response.status_code == 201

        single_response = test_client.get("/pools/Analytics")
        assert single_response.status_code == 200
        expected_counts = {"running_slots": 2, "occupied_slots": 2, "open_slots": 8}
        single_pool = single_response.json()
        assert {key: single_pool[key] for key in expected_counts} == expected_counts

        response = test_client.get("/pools", params={"pool_name_pattern": "Analytics"})
        assert response.status_code == 200
        pools = response.json()["pools"]
        assert len(pools) == 1
        assert {key: pools[0][key] for key in expected_counts} == expected_counts

    @pytest.mark.parametrize("pool_count", [5, 10, 20])
    def test_query_count_is_independent_of_pool_count(self, test_client, session, pool_count):
        """Regression guard: slot counts of all pools must be fetched together, not with queries per pool."""
        # Readable pools, total count, page of pools, and the two slots_stats queries.
        EXPECTED_QUERY_COUNT = 5

        session.add_all(
            Pool(pool=f"perf_pool_{pool_count}_{i}", slots=1, include_deferred=False)
            for i in range(pool_count)
        )
        session.commit()

        with count_queries() as result:
            response = test_client.get("/pools")

        assert response.status_code == 200
        assert len(response.json()["pools"]) == pool_count + 1
        assert sum(result.values()) == EXPECTED_QUERY_COUNT

    def test_slot_stats_are_scoped_to_returned_page(self, test_client):
        self.create_pools()

        with capture_orm_selects("task_instance") as statements:
            response = test_client.get("/pools", params={"limit": 1, "offset": 1})

        assert response.status_code == 200
        assert [pool["name"] for pool in response.json()["pools"]] == [POOL1_NAME]
        assert len(statements) == 1
        assert "JOIN task_instance ON task_instance.pool = slot_pool.pool" in statements[0]
        assert f"slot_pool.pool IN ('{POOL1_NAME}')" in statements[0]
        assert f"task_instance.pool IN ('{POOL1_NAME}')" in statements[0]

    def test_empty_page_skips_slot_stats(self, test_client):
        self.create_pools()

        with capture_orm_selects("task_instance") as statements:
            response = test_client.get("/pools", params={"limit": 1, "offset": 100})

        assert response.status_code == 200
        assert response.json() == {"pools": [], "total_entries": 4}
        assert statements == []

    def test_should_skip_pool_deleted_during_request(self, test_client, session):
        self.create_pools()
        pool_stats = Pool.slots_stats(session=session)
        del pool_stats[POOL2_NAME]

        with mock.patch.object(Pool, "slots_stats", autospec=True, return_value=pool_stats):
            response = test_client.get("/pools")

        assert response.status_code == 200
        assert [pool["name"] for pool in response.json()["pools"]] == [
            Pool.DEFAULT_POOL_NAME,
            POOL1_NAME,
            POOL3_NAME,
        ]


class TestPatchPool(TestPoolsEndpoint):
    @pytest.mark.parametrize(
        ("pool_name", "query_params", "body", "expected_status_code", "expected_response"),
        [
            # Error
            (
                Pool.DEFAULT_POOL_NAME,
                {},
                {},
                400,
                {"detail": "Only slots and included_deferred can be modified on Default Pool"},
            ),
            (
                Pool.DEFAULT_POOL_NAME,
                {"update_mask": ["description"]},
                {"pool": Pool.DEFAULT_POOL_NAME},
                400,
                {"detail": "Only slots and included_deferred can be modified on Default Pool"},
            ),
            (
                "unknown_pool",
                {},
                {"pool": "unknown_pool"},
                404,
                {"detail": "The Pool with name: `unknown_pool` was not found"},
            ),
            # Pool name can't be updated
            (
                POOL1_NAME,
                {},
                {"pool": "pool1_updated"},
                400,
                {"detail": "Invalid body, pool name from request body doesn't match uri parameter"},
            ),
            (
                POOL1_NAME,
                {},
                {"pool": POOL1_NAME},
                422,
                {
                    "detail": [
                        {
                            "input": {"pool": POOL1_NAME},
                            "loc": ["slots"],
                            "msg": "Field required",
                            "type": "missing",
                        },
                        {
                            "input": {"pool": POOL1_NAME},
                            "loc": ["include_deferred"],
                            "msg": "Field required",
                            "type": "missing",
                        },
                    ],
                },
            ),
            # Negative slot number
            (
                POOL1_NAME,
                {},
                {"slots": -10},
                422,
                {
                    "detail": "Slots must be greater than or equal to -1. Use -1 for unlimited.",
                },
            ),
            # Partial body on default_pool
            (
                Pool.DEFAULT_POOL_NAME,
                {"update_mask": ["slots"]},
                {"slots": 150, "name": Pool.DEFAULT_POOL_NAME, "include_deferred": True},
                200,
                {
                    "deferred_slots": 0,
                    "description": "Default pool",
                    "include_deferred": False,
                    "name": "default_pool",
                    "occupied_slots": 0,
                    "open_slots": 150,
                    "queued_slots": 0,
                    "running_slots": 0,
                    "scheduled_slots": 0,
                    "slots": 150,
                    "team_name": None,
                },
            ),
            # Partial body on default_pool alternate
            (
                Pool.DEFAULT_POOL_NAME,
                {"update_mask": ["slots", "include_deferred"]},
                {"pool": Pool.DEFAULT_POOL_NAME, "slots": 150, "include_deferred": True},
                200,
                {
                    "deferred_slots": 0,
                    "description": "Default pool",
                    "include_deferred": True,
                    "name": "default_pool",
                    "occupied_slots": 0,
                    "open_slots": 150,
                    "queued_slots": 0,
                    "running_slots": 0,
                    "scheduled_slots": 0,
                    "slots": 150,
                    "team_name": None,
                },
            ),
            # Partial body on another pool
            (
                POOL1_NAME,
                {"update_mask": ["slots"]},
                {"slots": 8},
                200,
                {
                    "deferred_slots": 0,
                    "description": None,
                    "include_deferred": True,
                    "name": POOL1_NAME,
                    "occupied_slots": 0,
                    "open_slots": 8,
                    "queued_slots": 0,
                    "running_slots": 0,
                    "scheduled_slots": 0,
                    "slots": 8,
                    "team_name": "test",
                },
            ),
            # Fields outside update_mask are ignored
            (
                POOL1_NAME,
                {"update_mask": ["slots"]},
                {"slots": 8, "include_deferred": None},
                200,
                {
                    "deferred_slots": 0,
                    "description": None,
                    "include_deferred": True,
                    "name": POOL1_NAME,
                    "occupied_slots": 0,
                    "open_slots": 8,
                    "queued_slots": 0,
                    "running_slots": 0,
                    "scheduled_slots": 0,
                    "slots": 8,
                    "team_name": "test",
                },
            ),
            # Full body
            (
                POOL1_NAME,
                {},
                {
                    "slots": 8,
                    "description": "Description Updated",
                    "name": POOL1_NAME,
                    "include_deferred": False,
                },
                200,
                {
                    "deferred_slots": 0,
                    "description": "Description Updated",
                    "include_deferred": False,
                    "name": POOL1_NAME,
                    "occupied_slots": 0,
                    "open_slots": 8,
                    "queued_slots": 0,
                    "running_slots": 0,
                    "scheduled_slots": 0,
                    "slots": 8,
                    "team_name": "test",
                },
            ),
        ],
    )
    def test_should_respond_200(
        self, test_client, session, pool_name, query_params, body, expected_status_code, expected_response
    ):
        self.create_pools()
        response = test_client.patch(f"/pools/{pool_name}", params=query_params, json=body)
        assert response.status_code == expected_status_code

        body = response.json()

        if response.status_code == 422:
            detail = response.json().get("detail")
            assert detail is not None
            assert "slots" in str(detail)
            return

        assert body == expected_response
        if response.status_code == 200:
            check_last_log(session, dag_id=None, event="patch_pool", logical_date=None)

    def test_should_respond_401(self, unauthenticated_test_client):
        response = unauthenticated_test_client.patch(f"/pools/{POOL1_NAME}", params={}, json={})
        assert response.status_code == 401

    def test_update_mask_still_validates_masked_fields(self, test_client):
        self.create_pools()
        response = test_client.patch(
            f"/pools/{POOL1_NAME}", params={"update_mask": ["slots"]}, json={"slots": None}
        )
        assert response.status_code == 422
        assert [error["loc"] for error in response.json()["detail"]] == [["slots"]]

    def test_should_respond_403(self, unauthorized_test_client):
        response = unauthorized_test_client.patch(f"/pools/{POOL1_NAME}", params={}, json={})
        assert response.status_code == 403

    def test_patch_pool3_should_respond_200(self, test_client, session):
        """Test patching POOL3 with forward slash in name"""
        self.create_pools()
        body = {
            "slots": 10,
            "description": "Updated Description",
            "name": POOL3_NAME,
            "include_deferred": True,
        }
        response = test_client.patch(f"/pools/{POOL3_NAME}", json=body)
        assert response.status_code == 200
        expected_response = {
            "deferred_slots": 0,
            "description": "Updated Description",
            "include_deferred": True,
            "name": "pool3/with_slashes",
            "occupied_slots": 0,
            "open_slots": 10,
            "queued_slots": 0,
            "running_slots": 0,
            "scheduled_slots": 0,
            "slots": 10,
            "team_name": None,
        }
        assert response.json() == expected_response
        check_last_log(session, dag_id=None, event="patch_pool", logical_date=None)

    @conf_vars({("core", "multi_team"): "False"})
    def test_patch_pool_rejects_team_name_when_multi_team_disabled(self, test_client):
        self.create_pools()
        response = test_client.patch(
            f"/pools/{POOL2_NAME}",
            json={
                "name": POOL2_NAME,
                "slots": POOL2_SLOT,
                "include_deferred": POOL2_INCLUDE_DEFERRED,
                "team_name": "test_team",
            },
        )
        assert response.status_code == 422
        assert (
            "team_name cannot be set when multi_team mode is disabled. Please contact your administrator."
            in response.json()["detail"][0]["msg"]
        )

    def test_patch_pool_rejects_blank_name_instead_of_renaming(self, test_client, session):
        # The guard tested the body name for truthiness, so a blank one was read as "no name
        # supplied", skipped the mismatch check and renamed the pool to "" instead.
        self.create_pools()
        response = test_client.patch(
            f"/pools/{POOL1_NAME}",
            json={"name": "", "slots": POOL1_SLOT, "include_deferred": POOL1_INCLUDE_DEFERRED},
        )
        assert response.status_code == 400
        assert response.json()["detail"] == (
            "Invalid body, pool name from request body doesn't match uri parameter"
        )
        assert session.scalar(select(Pool.pool).where(Pool.pool == POOL1_NAME)) == POOL1_NAME


class TestPostPool(TestPoolsEndpoint):
    @conf_vars({("core", "multi_team"): "True"})
    @pytest.mark.parametrize(
        ("body", "expected_status_code", "expected_response"),
        [
            (
                {"name": "my_pool", "slots": 11},
                201,
                {
                    "name": "my_pool",
                    "slots": 11,
                    "description": None,
                    "include_deferred": False,
                    "occupied_slots": 0,
                    "running_slots": 0,
                    "queued_slots": 0,
                    "scheduled_slots": 0,
                    "open_slots": 11,
                    "deferred_slots": 0,
                    "team_name": None,
                },
            ),
            (
                {"name": "my_pool", "slots": 11, "include_deferred": True, "description": "Some description"},
                201,
                {
                    "name": "my_pool",
                    "slots": 11,
                    "description": "Some description",
                    "include_deferred": True,
                    "occupied_slots": 0,
                    "running_slots": 0,
                    "queued_slots": 0,
                    "scheduled_slots": 0,
                    "open_slots": 11,
                    "deferred_slots": 0,
                    "team_name": None,
                },
            ),
            (
                {
                    "name": "my_pool",
                    "slots": 11,
                    "include_deferred": True,
                    "description": "Some description",
                    "team_name": "test",
                },
                201,
                {
                    "name": "my_pool",
                    "slots": 11,
                    "description": "Some description",
                    "include_deferred": True,
                    "occupied_slots": 0,
                    "running_slots": 0,
                    "queued_slots": 0,
                    "scheduled_slots": 0,
                    "open_slots": 11,
                    "deferred_slots": 0,
                    "team_name": "test",
                },
            ),
        ],
    )
    def test_should_respond_200(self, test_client, session, body, expected_status_code, expected_response):
        self.create_pools()
        n_pools = session.scalar(select(func.count()).select_from(Pool))

        response = test_client.post("/pools", json=body)

        assert response.status_code == expected_status_code
        assert response.json() == expected_response
        assert session.scalar(select(func.count()).select_from(Pool)) == n_pools + 1
        check_last_log(session, dag_id=None, event="post_pool", logical_date=None)

    def test_post_pool_allows_unlimited_slots(self, test_client, session):
        self.create_pools()
        n_pools = session.scalar(select(func.count()).select_from(Pool))

        response = test_client.post(
            "/pools",
            json={
                "name": "unlimited_pool",
                "slots": -1,
                "description": "Unlimited pool",
                "include_deferred": False,
            },
        )

        assert response.status_code == 201
        body = response.json()
        assert body["name"] == "unlimited_pool"
        assert body["slots"] == -1
        assert body["open_slots"] == -1
        assert session.scalar(select(func.count()).select_from(Pool)) == n_pools + 1
        check_last_log(session, dag_id=None, event="post_pool", logical_date=None)

    def test_post_pool_rejects_infinity_string(self, test_client, session):
        response = test_client.post(
            "/pools",
            json={
                "name": "bad_pool",
                "slots": "infinity",
                "include_deferred": False,
            },
        )
        assert response.status_code == 422

    @pytest.mark.parametrize("name", ["", " ", "   ", "\t", "\n"])
    def test_post_pool_rejects_blank_name(self, test_client, session, name):
        n_pools = session.scalar(select(func.count()).select_from(Pool))
        response = test_client.post(
            "/pools",
            json={"name": name, "slots": 1, "include_deferred": False},
        )
        assert response.status_code == 422
        assert session.scalar(select(func.count()).select_from(Pool)) == n_pools

    @conf_vars({("core", "multi_team"): "False"})
    def test_post_pool_rejects_team_name_when_multi_team_disabled(self, test_client):
        response = test_client.post(
            "/pools",
            json={
                "name": "bad_team_pool",
                "slots": 1,
                "team_name": "test_team",
            },
        )
        assert response.status_code == 422
        assert (
            "team_name cannot be set when multi_team mode is disabled. Please contact your administrator."
            in response.json()["detail"][0]["msg"]
        )

    def test_should_respond_401(self, unauthenticated_test_client):
        response = unauthenticated_test_client.post("/pools", json={})
        assert response.status_code == 401

    def test_should_respond_403(self, unauthorized_test_client):
        response = unauthorized_test_client.post("/pools", json={})
        assert response.status_code == 403

    @pytest.mark.parametrize(
        (
            "body",
            "first_expected_status_code",
            "first_expected_response",
            "second_expected_status_code",
            "second_expected_response",
        ),
        [
            (
                {"name": "my_pool", "slots": 11},
                201,
                {
                    "name": "my_pool",
                    "slots": 11,
                    "description": None,
                    "include_deferred": False,
                    "occupied_slots": 0,
                    "running_slots": 0,
                    "queued_slots": 0,
                    "scheduled_slots": 0,
                    "open_slots": 11,
                    "deferred_slots": 0,
                    "team_name": None,
                },
                409,
                None,
            ),
        ],
    )
    def test_should_response_409(
        self,
        test_client,
        session,
        body,
        first_expected_status_code,
        first_expected_response,
        second_expected_status_code,
        second_expected_response,
    ):
        self.create_pools()
        n_pools = session.scalar(select(func.count()).select_from(Pool))
        response = test_client.post("/pools", json=body)
        assert response.status_code == first_expected_status_code
        assert response.json() == first_expected_response
        assert session.scalar(select(func.count()).select_from(Pool)) == n_pools + 1
        response = test_client.post("/pools", json=body)
        assert response.status_code == second_expected_status_code
        if second_expected_status_code == 201:
            assert response.json() == second_expected_response
        else:
            response_json = response.json()
            assert "detail" in response_json
            assert list(response_json["detail"].keys()) == ["reason", "statement", "orig_error", "message"]

        assert session.scalar(select(func.count()).select_from(Pool)) == n_pools + 1


class TestBulkPools(TestPoolsEndpoint):
    @conf_vars({("core", "multi_team"): "True"})
    @pytest.mark.enable_redact
    @pytest.mark.parametrize(
        ("actions", "expected_results"),
        [
            pytest.param(
                {
                    "actions": [
                        {
                            "action": "create",
                            "entities": [
                                {"name": "pool3", "slots": 10, "description": "New Description"},
                                {"name": "pool4", "slots": 20, "description": "New Description"},
                            ],
                            "action_on_existence": "fail",
                        }
                    ]
                },
                {"create": {"success": ["pool3", "pool4"], "errors": []}},
                id="test_successful_create",
            ),
            pytest.param(
                {
                    "actions": [
                        {
                            "action": "create",
                            "entities": [
                                {"name": "pool3", "slots": 10, "description": "New Description"},
                                {"name": "pool1", "slots": 20, "description": "New Description"},
                            ],
                            "action_on_existence": "skip",
                        }
                    ]
                },
                {"create": {"success": ["pool3"], "errors": []}},
                id="test_successful_create_with_skip",
            ),
            pytest.param(
                {
                    "actions": [
                        {
                            "action": "create",
                            "entities": [
                                {
                                    "name": "pool3",
                                    "slots": 10,
                                    "description": "New Description",
                                    "team_name": "test",
                                },
                                {"name": "pool2", "slots": 20, "description": "New Description"},
                            ],
                            "action_on_existence": "overwrite",
                        }
                    ]
                },
                {"create": {"success": ["pool3", "pool2"], "errors": []}},
                id="test_successful_create_with_overwrite",
            ),
            pytest.param(
                {
                    "actions": [
                        {
                            "action": "create",
                            "entities": [{"name": "pool2", "slots": 20, "description": "New Description"}],
                            "action_on_existence": "fail",
                        }
                    ]
                },
                {
                    "create": {
                        "success": [],
                        "errors": [
                            {
                                "error": "The pools with these pool names: {'pool2'} already exist.",
                                "status_code": 409,
                            }
                        ],
                    }
                },
                id="test_create_conflict",
            ),
            pytest.param(
                {
                    "actions": [
                        {
                            "action": "update",
                            "entities": [
                                {
                                    "name": "pool2",
                                    "slots": 10,
                                    "description": "New Description",
                                    "include_deferred": False,
                                }
                            ],
                            "action_on_non_existence": "fail",
                        }
                    ]
                },
                {"update": {"success": ["pool2"], "errors": []}},
                id="test_successful_update",
            ),
            pytest.param(
                {
                    "actions": [
                        {
                            "action": "update",
                            "entities": [
                                {
                                    "name": "pool4",
                                    "slots": 20,
                                    "description": "New Description",
                                    "include_deferred": False,
                                }
                            ],
                            "action_on_non_existence": "skip",
                        }
                    ]
                },
                {"update": {"success": [], "errors": []}},
                id="test_update_with_skip",
            ),
            pytest.param(
                {
                    "actions": [
                        {
                            "action": "update",
                            "entities": [
                                {
                                    "name": "pool4",
                                    "slots": 10,
                                    "description": "New Description",
                                    "include_deferred": False,
                                }
                            ],
                            "action_on_non_existence": "fail",
                        }
                    ]
                },
                {
                    "update": {
                        "success": [],
                        "errors": [
                            {
                                "error": "The pools with these pool names: {'pool4'} were not found.",
                                "status_code": 404,
                            }
                        ],
                    }
                },
                id="test_update_not_found",
            ),
            pytest.param(
                {
                    "actions": [
                        {
                            "action": "update",
                            "entities": [
                                {
                                    "name": "pool1",
                                    "slots": 50,
                                    "description": "Updated description",
                                    "include_deferred": False,
                                }
                            ],
                            "update_mask": ["slots", "description"],
                            "action_on_non_existence": "fail",
                        }
                    ]
                },
                {
                    "update": {"success": ["pool1"], "errors": []},
                },
                id="test_update_with_valid_update_mask",
            ),
            pytest.param(
                {"actions": [{"action": "delete", "entities": ["pool1"], "action_on_non_existence": "skip"}]},
                {"delete": {"success": ["pool1"], "errors": []}},
                id="test_successful_delete",
            ),
            pytest.param(
                {"actions": [{"action": "delete", "entities": ["pool3"], "action_on_non_existence": "skip"}]},
                {"delete": {"success": [], "errors": []}},
                id="test_delete_with_skip",
            ),
            pytest.param(
                {"actions": [{"action": "delete", "entities": ["pool4"], "action_on_non_existence": "fail"}]},
                {
                    "delete": {
                        "success": [],
                        "errors": [
                            {
                                "error": "The pools with these pool names: {'pool4'} were not found.",
                                "status_code": 404,
                            }
                        ],
                    }
                },
                id="test_delete_not_found",
            ),
            pytest.param(
                {
                    "actions": [
                        {
                            "action": "create",
                            "entities": [{"name": "pool6", "slots": 10, "description": "New Description"}],
                            "action_on_existence": "skip",
                        },
                        {
                            "action": "update",
                            "entities": [
                                {
                                    "name": "pool1",
                                    "slots": 10,
                                    "description": "New Description",
                                    "include_deferred": False,
                                }
                            ],
                            "action_on_non_existence": "fail",
                        },
                        {"action": "delete", "entities": ["pool2"], "action_on_non_existence": "skip"},
                    ]
                },
                {
                    "create": {"success": ["pool6"], "errors": []},
                    "update": {"success": ["pool1"], "errors": []},
                    "delete": {"success": ["pool2"], "errors": []},
                },
                id="test_create_update_delete",
            ),
            pytest.param(
                {
                    "actions": [
                        {
                            "action": "create",
                            "entities": [{"name": "pool1", "slots": 10, "description": "New Description"}],
                            "action_on_existence": "fail",
                        },
                        {
                            "action": "update",
                            "entities": [
                                {
                                    "name": "pool1",
                                    "slots": 100,
                                    "description": "New Description",
                                    "include_deferred": False,
                                }
                            ],
                            "action_on_non_existence": "fail",
                        },
                        {"action": "delete", "entities": ["pool4"], "action_on_non_existence": "skip"},
                    ]
                },
                {
                    "create": {
                        "success": [],
                        "errors": [
                            {
                                "error": "The pools with these pool names: {'pool1'} already exist.",
                                "status_code": 409,
                            }
                        ],
                    },
                    "update": {"success": ["pool1"], "errors": []},
                    "delete": {"success": [], "errors": []},
                },
                id="test_create_update_delete_with_fail",
            ),
            pytest.param(
                {
                    "actions": [
                        {
                            "action": "create",
                            "entities": [{"name": "pool1", "slots": 10, "description": "New Description"}],
                            "action_on_existence": "skip",
                        },
                        {
                            "action": "update",
                            "entities": [
                                {
                                    "name": "pool5",
                                    "slots": 10,
                                    "description": "New Description",
                                    "include_deferred": False,
                                }
                            ],
                            "action_on_non_existence": "skip",
                        },
                        {"action": "delete", "entities": ["pool5"], "action_on_non_existence": "skip"},
                    ]
                },
                {
                    "create": {"success": [], "errors": []},
                    "update": {"success": [], "errors": []},
                    "delete": {"success": [], "errors": []},
                },
                id="test_create_update_delete_with_skip",
            ),
            pytest.param(
                {
                    "actions": [
                        {
                            "action": "create",
                            "entities": [{"name": "pool5", "slots": 10, "description": "New Description"}],
                            "action_on_existence": "fail",
                        },
                        {
                            "action": "update",
                            "entities": [
                                {
                                    "name": "pool5",
                                    "slots": 100,
                                    "description": "New test Description",
                                    "include_deferred": False,
                                }
                            ],
                            "action_on_non_existence": "fail",
                        },
                        {"action": "delete", "entities": ["pool5"], "action_on_non_existence": "fail"},
                    ]
                },
                {
                    "create": {"success": ["pool5"], "errors": []},
                    "update": {"success": ["pool5"], "errors": []},
                    "delete": {"success": ["pool5"], "errors": []},
                },
                id="test_dependent_actions",
            ),
            pytest.param(
                {
                    "actions": [
                        {
                            "action": "create",
                            "entities": [
                                {"name": "pool1", "slots": 100, "description": "New test Description"}
                            ],
                            "action_on_existence": "fail",
                        },
                        {
                            "action": "update",
                            "entities": [
                                {
                                    "name": "pool1",
                                    "slots": 100,
                                    "description": "New test Description",
                                    "include_deferred": False,
                                }
                            ],
                            "action_on_non_existence": "fail",
                        },
                        {
                            "action": "create",
                            "entities": [
                                {"name": "pool5", "slots": 100, "description": "New test Description"}
                            ],
                            "action_on_existence": "fail",
                        },
                        {
                            "action": "update",
                            "entities": [
                                {
                                    "name": "pool8",
                                    "slots": 100,
                                    "description": "New test Description",
                                    "include_deferred": False,
                                }
                            ],
                            "action_on_non_existence": "fail",
                        },
                        {"action": "delete", "entities": ["pool2"], "action_on_non_existence": "fail"},
                        {
                            "action": "create",
                            "entities": [
                                {"name": "pool6", "slots": 100, "description": "New test Description"}
                            ],
                            "action_on_existence": "fail",
                        },
                        {
                            "action": "update",
                            "entities": [
                                {
                                    "name": "pool9",
                                    "slots": 100,
                                    "description": "New test Description",
                                    "include_deferred": False,
                                }
                            ],
                            "action_on_non_existence": "fail",
                        },
                    ]
                },
                {
                    "create": {
                        "success": ["pool5", "pool6"],
                        "errors": [
                            {
                                "error": "The pools with these pool names: {'pool1'} already exist.",
                                "status_code": 409,
                            }
                        ],
                    },
                    "update": {
                        "success": ["pool1"],
                        "errors": [
                            {
                                "error": "The pools with these pool names: {'pool8'} were not found.",
                                "status_code": 404,
                            },
                            {
                                "error": "The pools with these pool names: {'pool9'} were not found.",
                                "status_code": 404,
                            },
                        ],
                    },
                    "delete": {"success": ["pool2"], "errors": []},
                },
                id="test_repeated_actions",
            ),
            pytest.param(
                {
                    "actions": [
                        {
                            "action": "create",
                            "entities": [{"name": "pool6", "slots": 5, "description": "Initial Description"}],
                            "action_on_existence": "fail",
                        },
                        {
                            "action": "update",
                            "entities": [
                                {
                                    "name": "pool6",
                                    "slots": 50,
                                    "description": "Masked Update Description",
                                    "include_deferred": False,
                                }
                            ],
                            "update_mask": ["slots"],
                            "action_on_non_existence": "fail",
                        },
                        {
                            "action": "delete",
                            "entities": ["pool6"],
                            "action_on_non_existence": "fail",
                        },
                    ]
                },
                {
                    "create": {"success": ["pool6"], "errors": []},
                    "update": {"success": ["pool6"], "errors": []},
                    "delete": {"success": ["pool6"], "errors": []},
                },
                id="test_dependent_actions_with_update_mask",
            ),
        ],
    )
    def test_bulk_pools(self, test_client, actions, expected_results, session):
        self.create_pools()

        response = test_client.patch("/pools", json=actions)

        response_data = response.json()
        for key, value in expected_results.items():
            assert response_data[key] == value
        check_last_log(session, dag_id=None, event="bulk_pools", logical_date=None)

    @pytest.mark.parametrize(
        "entity",
        [
            pytest.param(
                {
                    "name": "pool1",
                    "slots": 50,
                    "description": "Should not be updated",
                    "include_deferred": False,
                },
                id="full-entity",
            ),
            pytest.param({"name": "pool1", "slots": 50}, id="partial-entity"),
        ],
    )
    def test_update_mask_preserves_other_fields(self, test_client, session, entity):
        # Arrange: create a pool with initial values
        self.create_pools()

        # Act: update only the "slots" field via update_mask
        response = test_client.patch(
            "/pools",
            json={
                "actions": [
                    {
                        "action": "update",
                        "entities": [entity],
                        "update_mask": ["slots"],  # only slots should update
                        "action_on_non_existence": "fail",
                    }
                ]
            },
        )
        assert response.status_code == 200
        response_data = response.json()
        assert response_data["update"]["success"] == ["pool1"]

        # Assert: fetch from DB and check only masked field changed
        updated_pool = session.execute(select(Pool).where(Pool.pool == "pool1")).scalar_one()
        assert updated_pool.slots == 50  # updated
        assert updated_pool.description is None  # unchanged
        assert updated_pool.include_deferred is True  # unchanged

    @pytest.mark.parametrize(
        ("entities", "action_on_non_existence"),
        [
            pytest.param(["default_pool"], "fail", id="default_pool_only"),
            pytest.param(["default_pool"], "skip", id="default_pool_only_with_skip"),
            pytest.param(["default_pool", POOL2_NAME], "fail", id="default_pool_with_other_pool"),
        ],
    )
    def test_bulk_delete_rejects_default_pool(self, test_client, session, entities, action_on_non_existence):
        self.create_pools()

        response = test_client.patch(
            "/pools",
            json={
                "actions": [
                    {
                        "action": "delete",
                        "entities": entities,
                        "action_on_non_existence": action_on_non_existence,
                    }
                ]
            },
        )

        assert response.status_code == 200
        assert response.json()["delete"] == {
            "success": [],
            "errors": [{"error": "Default Pool can't be deleted", "status_code": 400}],
        }
        assert sorted(session.scalars(select(Pool.pool).where(Pool.pool.in_(entities)))) == sorted(entities)

    @pytest.mark.parametrize(
        "entities",
        [
            pytest.param(
                [{"name": "default_pool", "slots": 128, "description": "changed"}],
                id="default_pool_only",
            ),
            pytest.param(
                [{"name": "default_pool", "slots": 128, "team_name": "test"}],
                id="default_pool_team_name",
            ),
            pytest.param(
                [
                    {"name": POOL1_NAME, "slots": 7, "description": "changed"},
                    {"name": "default_pool", "slots": 128, "description": "changed"},
                ],
                id="default_pool_with_other_pool",
            ),
        ],
    )
    @conf_vars({("core", "multi_team"): "True"})
    def test_bulk_create_overwrite_rejects_default_pool_restricted_fields(
        self, test_client, session, entities
    ):
        self.create_pools()
        before = {
            pool.pool: (pool.slots, pool.description, pool.team_name)
            for pool in session.scalars(select(Pool).where(Pool.pool.in_([e["name"] for e in entities])))
        }

        response = test_client.patch(
            "/pools",
            json={
                "actions": [{"action": "create", "action_on_existence": "overwrite", "entities": entities}]
            },
        )

        assert response.status_code == 200
        assert response.json()["create"] == {
            "success": [],
            "errors": [
                {
                    "error": "Only slots and included_deferred can be modified on Default Pool",
                    "status_code": 400,
                }
            ],
        }
        session.expire_all()
        after = {
            pool.pool: (pool.slots, pool.description, pool.team_name)
            for pool in session.scalars(select(Pool).where(Pool.pool.in_([e["name"] for e in entities])))
        }
        assert after == before

    def test_bulk_create_overwrite_accepts_default_pool_with_unchanged_restricted_fields(
        self, test_client, session
    ):
        self.create_pools()
        default_pool = session.scalar(select(Pool).where(Pool.pool == Pool.DEFAULT_POOL_NAME))
        description = default_pool.description
        entity = {
            "name": Pool.DEFAULT_POOL_NAME,
            "slots": default_pool.slots + 1,
            "description": description,
            "include_deferred": not default_pool.include_deferred,
            "team_name": None,
        }

        response = test_client.patch(
            "/pools",
            json={
                "actions": [{"action": "create", "action_on_existence": "overwrite", "entities": [entity]}]
            },
        )

        assert response.status_code == 200
        assert response.json()["create"] == {"success": [Pool.DEFAULT_POOL_NAME], "errors": []}
        session.expire_all()
        default_pool = session.scalar(select(Pool).where(Pool.pool == Pool.DEFAULT_POOL_NAME))
        assert default_pool.slots == entity["slots"]
        assert default_pool.include_deferred == entity["include_deferred"]
        assert default_pool.description == description
        assert default_pool.team_name is None

    @pytest.mark.parametrize(
        ("pool_count"),
        [5, 10, 20],
    )
    def test_bulk_delete_query_count_is_independent_of_pool_count(self, test_client, session, pool_count):
        # Regression guard for the N+1 fix in BulkPoolService.handle_bulk_delete:
        # the query count for a bulk delete must be the same regardless of how
        # many pools are deleted. A regression that re-queries each pool inside
        # the loop would add one SELECT per pool, so the larger run would issue
        # strictly more queries than the smaller one.

        EXPECTED_QUERY_COUNT = 4

        pool_names = [f"perf_pool_{pool_count}_{i}" for i in range(pool_count)]
        session.add_all(Pool(pool=name, slots=1, include_deferred=False) for name in pool_names)
        session.commit()

        request_body = {
            "actions": [{"action": "delete", "entities": pool_names, "action_on_non_existence": "fail"}]
        }

        with count_queries() as result:
            response = test_client.patch("/pools", json=request_body)

        assert response.status_code == 200
        assert sorted(response.json()["delete"]["success"]) == sorted(pool_names)
        assert session.scalars(select(Pool).where(Pool.pool.in_(pool_names))).all() == []

        query_count = sum(result.values())

        assert query_count == EXPECTED_QUERY_COUNT, (
            f"Bulk-delete query count {query_count} does not match expected {EXPECTED_QUERY_COUNT}. "
            f"A regression that re-queries pools inside the loop would add one SELECT per pool."
        )

    @pytest.mark.parametrize(
        ("pool_count"),
        [5, 10, 20],
    )
    def test_bulk_update_query_count_is_independent_of_pool_count(self, test_client, session, pool_count):
        # Regression guard for the N+1 fix in BulkPoolService.handle_bulk_update:
        # the query count for a bulk update must be the same regardless of how
        # many pools are updated. A regression that re-queries each pool inside
        # the loop would add one SELECT per pool, so the larger run would issue
        # strictly more queries than the smaller one.

        EXPECTED_QUERY_COUNT = 4

        pool_names = [f"perf_update_pool_{pool_count}_{i}" for i in range(pool_count)]
        session.add_all(Pool(pool=name, slots=1, include_deferred=False) for name in pool_names)
        session.commit()

        request_body = {
            "actions": [
                {
                    "action": "update",
                    "entities": [
                        {"name": name, "slots": 99, "include_deferred": False} for name in pool_names
                    ],
                    "action_on_non_existence": "fail",
                }
            ]
        }

        with count_queries() as result:
            response = test_client.patch("/pools", json=request_body)

        assert response.status_code == 200
        assert sorted(response.json()["update"]["success"]) == sorted(pool_names)

        query_count = sum(result.values())

        assert query_count == EXPECTED_QUERY_COUNT, (
            f"Bulk-update query count {query_count} does not match expected {EXPECTED_QUERY_COUNT}. "
            f"A regression that re-queries pools inside the loop would add one SELECT per pool."
        )

    def test_should_respond_401(self, unauthenticated_test_client):
        response = unauthenticated_test_client.patch("/pools", json={})
        assert response.status_code == 401

    def test_should_respond_403(self, unauthorized_test_client):
        response = unauthorized_test_client.patch(
            "/pools",
            json={
                "actions": [
                    {
                        "action": "create",
                        "entities": [
                            {"pool": "pool1", "slots": 1},
                        ],
                    },
                ]
            },
        )
        assert response.status_code == 403

    @conf_vars({("core", "multi_team"): "False"})
    def test_bulk_rejects_team_name_when_multi_team_is_disabled(self, test_client):
        actions = {
            "actions": [
                {
                    "action": "create",
                    "entities": [
                        {
                            "name": "pool_1",
                            "slots": 1,
                            "description": "description",
                        },
                        {
                            "name": "pool_2",
                            "slots": 2,
                            "description": "description_2",
                            "team_name": "test_team",
                        },
                    ],
                },
                {
                    "action": "update",
                    "entities": [
                        {
                            "name": "pool_3",
                            "slots": 3,
                            "description": "updated_description",
                            "team_name": "test_team",
                        },
                        {
                            "name": "pool_4",
                            "slots": 4,
                            "description": "updated_description_2",
                        },
                    ],
                },
            ]
        }
        response = test_client.patch("/pools", json=actions)
        assert response.status_code == 422
        detail = response.json()["detail"]

        assert all(
            "team_name cannot be set when multi_team mode is disabled. Please contact your administrator."
            in err["msg"]
            for err in detail
        ), f"Unexpected errors in detail: {detail}"

        expected_error_names = {err["input"]["name"] for err in detail}
        assert sorted(expected_error_names) == ["pool_2", "pool_3"]

    @pytest.mark.parametrize("action", ["create", "update"])
    @pytest.mark.parametrize("name", ["", " ", "\t"])
    def test_bulk_rejects_blank_name(self, test_client, session, action, name):
        # The bulk endpoint validates its entities as PoolBody, so it picks up the same
        # constraint as POST. One bad entity rejects the whole request before any action runs.
        self.create_pools()
        n_pools = session.scalar(select(func.count()).select_from(Pool))
        response = test_client.patch(
            "/pools",
            json={
                "actions": [
                    {
                        "action": action,
                        "entities": [
                            {"name": POOL1_NAME, "slots": 1, "include_deferred": False},
                            {"name": name, "slots": 1, "include_deferred": False},
                        ],
                    }
                ]
            },
        )
        assert response.status_code == 422
        assert session.scalar(select(func.count()).select_from(Pool)) == n_pools

    @conf_vars({("core", "multi_team"): "True"})
    def test_bulk_create_overwrite_preserves_unset_team_name(self, test_client, session):
        """A bulk create+overwrite that omits ``team_name`` must NOT reset an existing pool's
        ``team_name`` to ``None``.

        ``POOL1_NAME`` is owned by team ``test``. Overwriting it with a body that changes only
        ``slots`` (no ``team_name``) previously clobbered every unset field back to its default via
        ``model_dump()`` — silently nulling the pool's multi-team ownership. With
        ``model_dump(exclude_unset=True)`` the omitted ``team_name`` keeps its current value.
        """
        self.create_pools()
        before = session.scalar(select(Pool).where(Pool.pool == POOL1_NAME))
        assert before.team_name == "test"

        response = test_client.patch(
            "/pools",
            json={
                "actions": [
                    {
                        "action": "create",
                        "action_on_existence": "overwrite",
                        "entities": [{"name": POOL1_NAME, "slots": 99}],
                    }
                ]
            },
        )
        assert response.status_code == 200
        assert response.json()["create"]["success"] == [POOL1_NAME]

        session.expire_all()
        after = session.scalar(select(Pool).where(Pool.pool == POOL1_NAME))
        assert after.slots == 99  # the field that WAS provided is applied
        assert after.team_name == "test", (
            "bulk overwrite that omitted team_name must preserve existing ownership, "
            f"got team_name={after.team_name!r}"
        )

    @conf_vars({("core", "multi_team"): "True"})
    def test_bulk_create_overwrite_applies_explicit_team_name(self, test_client, session):
        """An explicitly-provided ``team_name`` on a bulk overwrite is still applied (the fix only
        skips *omitted* fields, it must not skip fields the request actually set)."""
        _create_team()
        session.add(Team(name="other"))
        session.commit()
        _create_pools()  # POOL1 owned by team "test"

        response = test_client.patch(
            "/pools",
            json={
                "actions": [
                    {
                        "action": "create",
                        "action_on_existence": "overwrite",
                        "entities": [{"name": POOL1_NAME, "slots": 7, "team_name": "other"}],
                    }
                ]
            },
        )
        assert response.status_code == 200

        session.expire_all()
        after = session.scalar(select(Pool).where(Pool.pool == POOL1_NAME))
        assert after.team_name == "other"
        assert after.slots == 7
