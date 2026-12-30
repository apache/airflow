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

from typing import TYPE_CHECKING
from unittest import mock
from uuid import UUID

import pytest
from sqlalchemy import delete

from airflow.providers.edge3.models.edge_job import EdgeJobModel
from airflow.providers.edge3.models.edge_worker import EdgeWorkerModel, EdgeWorkerState
from airflow.utils.state import TaskInstanceState

from tests_common.test_utils.version_compat import AIRFLOW_V_3_1_PLUS

if AIRFLOW_V_3_1_PLUS:
    from airflow.api_fastapi.auth.managers.base_auth_manager import BaseAuthManager
    from airflow.api_fastapi.auth.managers.models.base_user import BaseUser
    from airflow.providers.edge3.worker_api.routes.ui import jobs

if TYPE_CHECKING:
    from sqlalchemy.orm import Session

pytestmark = pytest.mark.db_test


@pytest.mark.skipif(not AIRFLOW_V_3_1_PLUS, reason="Plugin endpoint is not used in Airflow 3.0+")
class TestUiApiRoutes:
    @pytest.fixture(autouse=True)
    def setup_test_cases(self, session: Session):
        session.execute(delete(EdgeWorkerModel))
        session.execute(delete(EdgeJobModel))
        session.add(EdgeWorkerModel(worker_name="worker1", queues=["default"], state=EdgeWorkerState.RUNNING))
        session.commit()

    @pytest.fixture
    def auth_manager(self):
        """Auth manager of the jobs route; set ``get_authorized_dag_ids.return_value`` to the readable Dags."""
        auth_manager = mock.create_autospec(BaseAuthManager, instance=True)
        with mock.patch(
            "airflow.providers.edge3.worker_api.routes.ui.get_auth_manager",
            autospec=True,
            return_value=auth_manager,
        ):
            yield auth_manager

    def test_worker(self, session: Session):
        from airflow.providers.edge3.worker_api.routes.ui import worker

        worker_response = worker(session=session)
        assert worker_response is not None
        assert worker_response.total_entries == 1
        assert len(worker_response.workers) == 1
        assert worker_response.workers[0].worker_name == "worker1"

    def test_jobs_preserves_same_coordinate_attempts_and_legacy_identity(
        self, session: Session, auth_manager
    ):
        auth_manager.get_authorized_dag_ids.return_value = {"ui_identity"}
        attempts = {str(UUID(int=1)): "first", str(UUID(int=2)): "second", "": "legacy"}
        session.add_all(
            EdgeJobModel(
                dag_id="ui_identity",
                task_id="task",
                run_id="run",
                map_index=-1,
                try_number=1,
                task_instance_id=task_instance_id,
                state=TaskInstanceState.RUNNING,
                queue="default",
                concurrency_slots=1,
                command="unused",
                edge_worker=worker,
            )
            for task_instance_id, worker in attempts.items()
        )
        session.flush()

        response = jobs(
            session=session, user=mock.create_autospec(BaseUser, instance=True), dag_id_pattern="ui_identity"
        ).model_dump(mode="json")

        assert response["total_entries"] == 3
        assert {job["task_instance_id"]: job["edge_worker"] for job in response["jobs"]} == attempts

    @pytest.mark.parametrize(
        ("readable", "dag_id_pattern", "expected"),
        [
            pytest.param({"dag_a", "dag_b"}, None, {"dag_a", "dag_b"}, id="all"),
            pytest.param({"dag_a"}, None, {"dag_a"}, id="one"),
            pytest.param({"dag_a"}, "dag_b", set(), id="filter_on_unreadable_dag"),
            pytest.param(set(), None, set(), id="none"),
        ],
    )
    def test_jobs_lists_only_readable_dags(
        self, session: Session, auth_manager, readable, dag_id_pattern, expected
    ):
        auth_manager.get_authorized_dag_ids.return_value = readable
        user = mock.create_autospec(BaseUser, instance=True)
        session.add_all(
            EdgeJobModel(
                dag_id=dag_id,
                task_id="task",
                run_id="run",
                map_index=-1,
                try_number=1,
                task_instance_id=str(UUID(int=number)),
                state=TaskInstanceState.RUNNING,
                queue="default",
                concurrency_slots=1,
                command="unused",
                edge_worker="worker1",
            )
            for number, dag_id in enumerate(("dag_a", "dag_b"), start=1)
        )
        session.flush()

        response = jobs(session=session, user=user, dag_id_pattern=dag_id_pattern)

        assert {job.dag_id for job in response.jobs} == expected
        assert response.total_entries == len(expected)
        auth_manager.get_authorized_dag_ids.assert_called_once_with(user=user, method="GET")

    @pytest.mark.parametrize("tag", ["ExecuteCallback", "TestConnection"])
    def test_jobs_lists_jobs_without_a_dag(self, session: Session, auth_manager, tag):
        """A callback or connection test is listed, but not a task of an unreadable Dag named like it."""
        auth_manager.get_authorized_dag_ids.return_value = set()
        session.add_all(
            EdgeJobModel(
                dag_id=tag,
                task_id=task_id,
                run_id=run_id,
                map_index=-1,
                try_number=try_number,
                state=TaskInstanceState.RUNNING,
                queue="default",
                concurrency_slots=1,
                command="unused",
            )
            for task_id, run_id, try_number in (("some-id", f"{tag}-some-id", 0), ("task", "run", 1))
        )
        session.flush()

        response = jobs(session=session, user=mock.create_autospec(BaseUser, instance=True))

        assert [job.task_id for job in response.jobs] == ["some-id"]
        assert response.total_entries == 1

    def test_set_worker_concurrency_limit(self, session: Session):
        from airflow.providers.edge3.worker_api.datamodels_ui import ConcurrencyRequest
        from airflow.providers.edge3.worker_api.routes.ui import set_worker_concurrency_limit

        set_worker_concurrency_limit(
            worker_name="worker1",
            concurrency_request=ConcurrencyRequest(concurrency=4),
            session=session,
        )
        worker_model = session.get(EdgeWorkerModel, "worker1")
        assert worker_model is not None
        assert worker_model.concurrency == 4

    def test_set_worker_concurrency_limit_not_found(self, session: Session):
        from fastapi import HTTPException

        from airflow.providers.edge3.worker_api.datamodels_ui import ConcurrencyRequest
        from airflow.providers.edge3.worker_api.routes.ui import set_worker_concurrency_limit

        with pytest.raises(HTTPException) as exc_info:
            set_worker_concurrency_limit(
                worker_name="nonexistent_worker",
                concurrency_request=ConcurrencyRequest(concurrency=4),
                session=session,
            )
        assert exc_info.value.status_code == 404
