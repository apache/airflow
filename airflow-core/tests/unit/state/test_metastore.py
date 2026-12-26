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
from __future__ import annotations

from contextlib import contextmanager
from datetime import timedelta
from typing import TYPE_CHECKING
from unittest.mock import patch
from uuid import UUID, uuid4

import pytest
import pytest_asyncio
from sqlalchemy import Delete, select

from airflow import settings
from airflow._shared.state import AssetStateStoreWriterKind
from airflow._shared.timezones import timezone
from airflow.configuration import conf
from airflow.exceptions import DagRunNotFound
from airflow.models.asset import AssetModel
from airflow.models.asset_state_store import AssetStateStoreModel
from airflow.models.dagrun import DagRun, DagRunType
from airflow.models.task_state_store import TaskStateStoreModel
from airflow.state import AssetScope, TaskScope, resolve_state_backend
from airflow.state.metastore import MetastoreBackend
from airflow.utils.session import create_session, create_session_async

from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.db import clear_db_assets, clear_db_dags, clear_db_runs

if TYPE_CHECKING:
    from sqlalchemy.orm import Session

pytestmark = pytest.mark.db_test

DAG_ID = "test_dag"
TASK_ID = "test_task"
RUN_ID = "scheduled__2026-04-24"


@pytest.fixture(autouse=True)
def clean_tables():
    clear_db_dags()
    clear_db_runs()
    clear_db_assets()
    yield
    clear_db_dags()
    clear_db_runs()
    clear_db_assets()


@pytest.fixture
def backend() -> MetastoreBackend:
    return MetastoreBackend()


@pytest.fixture
def dag_run(session: Session) -> DagRun:
    run = DagRun(
        dag_id=DAG_ID,
        run_id=RUN_ID,
        run_type=DagRunType.SCHEDULED,
        logical_date=timezone.datetime(2026, 4, 24),
        run_after=timezone.datetime(2026, 4, 24),
    )
    session.add(run)
    session.flush()
    return run


@pytest.fixture
def dag_run_committed() -> DagRun:
    """DagRun committed to DB so async sessions (which open their own connections) can see it."""
    with create_session() as session:
        run = DagRun(
            dag_id=DAG_ID,
            run_id=RUN_ID,
            run_type=DagRunType.SCHEDULED,
            logical_date=timezone.datetime(2026, 4, 24),
            run_after=timezone.datetime(2026, 4, 24),
        )
        session.add(run)
        session.flush()
        session.expunge(run)
    return run


@pytest.fixture
def asset(session: Session) -> AssetModel:
    a = AssetModel(uri="s3://bucket/prefix", name="test_asset", group="test")
    session.add(a)
    session.flush()
    return a


@pytest.fixture
def asset_committed() -> AssetModel:
    """AssetModel committed to DB so async sessions (which open their own connections) can see it."""
    with create_session() as session:
        a = AssetModel(uri="s3://bucket/prefix", name="test_asset", group="test")
        session.add(a)
        session.flush()
        session.expunge(a)
    return a


class TestMetastoreBackendTaskScope:
    @pytest.mark.parametrize("operation", ["update", "delete", "clear_index", "clear_region"])
    def test_operations_isolate_colliding_regions(self, session, backend, dag_run, operation):
        regions = [UUID(int=0), uuid4(), uuid4()]
        expected = {
            (
                TaskScope(DAG_ID, RUN_ID, TASK_ID, region_index=index, region_id=region),
                key,
            ): f"{region}:{index}:{key}"
            for region in regions
            for index in (0, 1)
            for key in ("value", "other")
        }
        for (scope, key), value in expected.items():
            backend.set(scope, key, value, session=session)
        target = TaskScope(DAG_ID, RUN_ID, TASK_ID, 0, region_id=regions[1])
        missing = TaskScope(DAG_ID, RUN_ID, TASK_ID, 0, region_id=uuid4())
        assert backend.get(missing, "value", session=session) is None

        if operation == "update":
            backend.set(target, "value", "updated", session=session)
            expected[target, "value"] = "updated"
        elif operation == "delete":
            backend.delete(target, "value", session=session)
            expected[target, "value"] = None
        else:
            all_indices = operation == "clear_region"
            backend.clear(target, all_map_indices=all_indices, session=session)
            for scope, key in expected:
                if scope.region_id == target.region_id and (all_indices or scope.map_index == 0):
                    expected[scope, key] = None
        for (scope, key), value in expected.items():
            assert backend.get(scope, key, session=session) == value

    def test_get_returns_none_for_missing_key(
        self, session: Session, backend: MetastoreBackend, dag_run: DagRun
    ):
        scope = TaskScope(dag_id=DAG_ID, run_id=RUN_ID, task_id=TASK_ID)
        assert backend.get(scope, "missing", session=session) is None

    def test_set_and_get_roundtrip(self, session: Session, backend: MetastoreBackend, dag_run: DagRun):
        scope = TaskScope(dag_id=DAG_ID, run_id=RUN_ID, task_id=TASK_ID)
        backend.set(scope, "job_id", "app_1234", session=session)
        session.flush()
        assert backend.get(scope, "job_id", session=session) == "app_1234"

    @pytest.mark.backend("postgres", "mysql", "sqlite")
    def test_set_twice_overrides_existing_value(
        self, session: Session, backend: MetastoreBackend, dag_run: DagRun
    ):
        """Calling set twice on the same key updates the value in place."""
        scope = TaskScope(dag_id=DAG_ID, run_id=RUN_ID, task_id=TASK_ID)
        backend.set(scope, "job_id", "app_try1", session=session)
        session.flush()
        backend.set(scope, "job_id", "app_try2", session=session)
        session.flush()
        assert backend.get(scope, "job_id", session=session) == "app_try2"

    def test_set_stores_dag_run_id_fk(self, session: Session, backend: MetastoreBackend, dag_run: DagRun):
        """set resolves dag_run_id from (dag_id, run_id) and persists it as the FK."""
        scope = TaskScope(dag_id=DAG_ID, run_id=RUN_ID, task_id=TASK_ID)
        backend.set(scope, "job_id", "app_1234", session=session)
        session.flush()

        row = session.scalar(
            select(TaskStateStoreModel).where(
                TaskStateStoreModel.dag_id == DAG_ID,
                TaskStateStoreModel.task_id == TASK_ID,
                TaskStateStoreModel.key == "job_id",
            )
        )
        assert row is not None
        assert row.dag_run_id == dag_run.id

    def test_delete_removes_key(self, session: Session, backend: MetastoreBackend, dag_run: DagRun):
        scope = TaskScope(dag_id=DAG_ID, run_id=RUN_ID, task_id=TASK_ID)
        backend.set(scope, "job_id", "app_1234", session=session)
        backend.set(scope, "checkpoint", "step_3", session=session)
        session.flush()

        backend.delete(scope, "job_id", session=session)
        session.flush()

        assert backend.get(scope, "job_id", session=session) is None
        assert backend.get(scope, "checkpoint", session=session) == "step_3"

    def test_delete_is_noop_for_missing_key(
        self, session: Session, backend: MetastoreBackend, dag_run: DagRun
    ):
        scope = TaskScope(dag_id=DAG_ID, run_id=RUN_ID, task_id=TASK_ID)
        backend.delete(scope, "nonexistent", session=session)

    def test_clear_removes_all_keys(self, session: Session, backend: MetastoreBackend, dag_run: DagRun):
        """clear removes every key under the given task scope."""
        scope = TaskScope(dag_id=DAG_ID, run_id=RUN_ID, task_id=TASK_ID)
        for key in ("job_id", "checkpoint", "watermark"):
            backend.set(scope, key, f"val_{key}", session=session)
        session.flush()

        backend.clear(scope, session=session)
        session.flush()

        for key in ("job_id", "checkpoint", "watermark"):
            assert backend.get(scope, key, session=session) is None

    def test_map_index_isolation(self, session: Session, backend: MetastoreBackend, dag_run: DagRun):
        """Mapped task instances with different map_index values have isolated namespaces."""
        scope0 = TaskScope(dag_id=DAG_ID, run_id=RUN_ID, task_id=TASK_ID, map_index=0)
        scope1 = TaskScope(dag_id=DAG_ID, run_id=RUN_ID, task_id=TASK_ID, map_index=1)

        backend.set(scope0, "job_id", "app_0", session=session)
        backend.set(scope1, "job_id", "app_1", session=session)
        session.flush()

        assert backend.get(scope0, "job_id", session=session) == "app_0"
        assert backend.get(scope1, "job_id", session=session) == "app_1"

    def test_set_raises_for_missing_dag_run(self, session: Session, backend: MetastoreBackend):
        scope = TaskScope(dag_id="nonexistent_dag", run_id="nonexistent_run", task_id=TASK_ID)
        with pytest.raises(DagRunNotFound, match="No DagRun found"):
            backend.set(scope, "job_id", "app_1234", session=session)

    def test_clear_scoped_to_map_index(self, session: Session, backend: MetastoreBackend, dag_run: DagRun):
        """clear for map_index=0 does not remove state belonging to map_index=1."""
        scope0 = TaskScope(dag_id=DAG_ID, run_id=RUN_ID, task_id=TASK_ID, map_index=0)
        scope1 = TaskScope(dag_id=DAG_ID, run_id=RUN_ID, task_id=TASK_ID, map_index=1)

        backend.set(scope0, "job_id", "app_0", session=session)
        backend.set(scope1, "job_id", "app_1", session=session)
        session.flush()

        backend.clear(scope0, session=session)
        session.flush()

        assert backend.get(scope0, "job_id", session=session) is None
        assert backend.get(scope1, "job_id", session=session) == "app_1"

    def test_clear_with_all_map_indices_flag_wipes_wide(
        self, session: Session, backend: MetastoreBackend, dag_run: DagRun
    ):
        """clear(scope, all_map_indices=True) removes state for every map index of the task."""
        scope0 = TaskScope(dag_id=DAG_ID, run_id=RUN_ID, task_id=TASK_ID, map_index=0)
        scope1 = TaskScope(dag_id=DAG_ID, run_id=RUN_ID, task_id=TASK_ID, map_index=1)

        backend.set(scope0, "job_id", "app_0", session=session)
        backend.set(scope1, "job_id", "app_1", session=session)
        session.flush()

        backend.clear(scope0, all_map_indices=True, session=session)
        session.flush()

        assert backend.get(scope0, "job_id", session=session) is None
        assert backend.get(scope1, "job_id", session=session) is None

    def test_set_without_expires_at_stores_null(
        self, session: Session, backend: MetastoreBackend, dag_run: DagRun
    ):
        """set() without expires_at stores NULL — the worker is responsible for computing expiry."""
        scope = TaskScope(dag_id=DAG_ID, run_id=RUN_ID, task_id=TASK_ID)
        backend.set(scope, "job_id", "app_1234", session=session)
        session.flush()

        row = session.scalar(select(TaskStateStoreModel).where(TaskStateStoreModel.key == "job_id"))
        assert row is not None
        assert row.expires_at is None

    def test_set_expires_at_none_stores_null(
        self, session: Session, backend: MetastoreBackend, dag_run: DagRun
    ):
        """expires_at=None stores NULL — the key never expires regardless of global config."""
        scope = TaskScope(dag_id=DAG_ID, run_id=RUN_ID, task_id=TASK_ID)
        backend.set(scope, "job_id", "app_1234", session=session)
        session.flush()

        row = session.scalar(select(TaskStateStoreModel).where(TaskStateStoreModel.key == "job_id"))
        assert row is not None
        assert row.expires_at is None

    def test_cleanup_removes_expired_rows(self, session: Session, backend: MetastoreBackend, dag_run: DagRun):
        scope = TaskScope(dag_id=DAG_ID, run_id=RUN_ID, task_id=TASK_ID)
        backend.set(scope, "old_key", "old_value", session=session)
        backend.set(scope, "new_key", "new_value", session=session)
        session.flush()

        # Backdate expires_at on old_key to simulate it having expired
        old_row = session.scalar(
            select(TaskStateStoreModel).where(
                TaskStateStoreModel.dag_id == DAG_ID, TaskStateStoreModel.key == "old_key"
            )
        )
        assert old_row is not None
        old_row.expires_at = timezone.utcnow() - timedelta(hours=1)
        session.flush()
        session.commit()

        backend.cleanup()

        session.expire_all()
        assert session.scalar(select(TaskStateStoreModel).where(TaskStateStoreModel.key == "old_key")) is None
        assert (
            session.scalar(select(TaskStateStoreModel).where(TaskStateStoreModel.key == "new_key"))
            is not None
        )

    def test_cleanup_removes_expires_at_rows(
        self, session: Session, backend: MetastoreBackend, dag_run: DagRun
    ):
        scope = TaskScope(dag_id=DAG_ID, run_id=RUN_ID, task_id=TASK_ID)
        backend.set(scope, "short_lived", "value", session=session)
        session.flush()

        row = session.scalar(
            select(TaskStateStoreModel).where(
                TaskStateStoreModel.dag_id == DAG_ID, TaskStateStoreModel.key == "short_lived"
            )
        )
        assert row is not None
        row.expires_at = timezone.utcnow() - timedelta(hours=1)
        session.flush()
        session.commit()

        backend.cleanup()

        session.expire_all()

        # cleaned up via expires_at, even though updated_at is recent
        assert (
            session.scalar(select(TaskStateStoreModel).where(TaskStateStoreModel.key == "short_lived"))
            is None
        )

    @conf_vars({("state_store", "state_cleanup_batch_size"): "2"})
    def test_cleanup_batches_deletes(self, session: Session, backend: MetastoreBackend, dag_run: DagRun):
        """cleanup() issues one DELETE per batch, not one DELETE for all rows at once.

        Verifying this is not straightforward because cleanup() creates its own internal session,
        so we cannot simply inspect it from outside, so what we do is:

        1. Patch `create_session` in the metastore module with a thin wrapper (`tracking_cs`) that
           yields the real session but replaces `session.execute` with a spy.
        2. The spy checks whether the statement being executed is a sqla Delete object and
           records it if so.
        3. After cleanup() returns, we assert that exactly ceil(<number of rows>/<batch size>).
        """
        import airflow.state.metastore as metastore_mod

        scope = TaskScope(dag_id=DAG_ID, run_id=RUN_ID, task_id=TASK_ID)
        for key in ("k1", "k2", "k3", "k4", "k5"):
            backend.set(scope, key, "v", session=session)
            session.flush()

        session.execute(
            TaskStateStoreModel.__table__.update().values(expires_at=timezone.utcnow() - timedelta(hours=1))
        )
        session.commit()

        deletes = []
        original_cs = metastore_mod.create_session

        @contextmanager
        def tracking_cs(*args, **kwargs):
            with original_cs(*args, **kwargs) as s:
                orig_execute = s.execute

                def tracked(stmt, *a, **kw):
                    if isinstance(stmt, Delete):
                        deletes.append(stmt)
                    return orig_execute(stmt, *a, **kw)

                s.execute = tracked
                yield s

        with patch.object(metastore_mod, "create_session", side_effect=tracking_cs):
            backend.cleanup()

        session.expire_all()

        # batch_size=2, 5 rows -> delete runs 3 times (2+2+1)
        assert len(deletes) == 3


class TestMetastoreBackendAssetScope:
    def test_get_value_without_session(self, backend: MetastoreBackend, asset_committed: AssetModel):
        scope = AssetScope(asset_id=asset_committed.id)
        backend.set(scope, "watermark", '"2026-04-29"')

        assert backend.get_value(scope, "watermark") == "2026-04-29"
        assert backend.get_value(scope, "missing") is None

    def test_get_returns_none_for_missing_key(
        self, session: Session, backend: MetastoreBackend, asset: AssetModel
    ):
        scope = AssetScope(asset_id=asset.id)
        assert backend.get(scope, "missing", session=session) is None

    def test_set_and_get_roundtrip(self, session: Session, backend: MetastoreBackend, asset: AssetModel):
        scope = AssetScope(asset_id=asset.id)
        backend.set(scope, "watermark", "2026-04-24T00:00:00Z", session=session)
        session.flush()
        assert backend.get(scope, "watermark", session=session) == "2026-04-24T00:00:00Z"

    @pytest.mark.backend("postgres", "mysql", "sqlite")
    def test_set_twice_overwrites_existing_value(
        self, session: Session, backend: MetastoreBackend, asset: AssetModel
    ):
        scope = AssetScope(asset_id=asset.id)
        backend.set(scope, "watermark", "2026-04-01T00:00:00Z", session=session)
        session.flush()
        backend.set(scope, "watermark", "2026-04-24T00:00:00Z", session=session)
        session.flush()
        assert backend.get(scope, "watermark", session=session) == "2026-04-24T00:00:00Z"

    def test_delete_removes_key(self, session: Session, backend: MetastoreBackend, asset: AssetModel):
        scope = AssetScope(asset_id=asset.id)
        backend.set(scope, "watermark", "2026-04-24T00:00:00Z", session=session)
        backend.set(scope, "file_count", "42", session=session)
        session.flush()

        backend.delete(scope, "watermark", session=session)
        session.flush()

        assert backend.get(scope, "watermark", session=session) is None
        assert backend.get(scope, "file_count", session=session) == "42"

    def test_delete_is_noop_for_missing_key(
        self, session: Session, backend: MetastoreBackend, asset: AssetModel
    ):
        scope = AssetScope(asset_id=asset.id)
        backend.delete(scope, "nonexistent", session=session)

    def test_clear_removes_all_keys(self, session: Session, backend: MetastoreBackend, asset: AssetModel):
        scope = AssetScope(asset_id=asset.id)
        for key in ("watermark", "file_count", "last_error"):
            backend.set(scope, key, f"val_{key}", session=session)
        session.flush()

        backend.clear(scope, session=session)
        session.flush()

        for key in ("watermark", "file_count", "last_error"):
            assert backend.get(scope, key, session=session) is None

    def test_different_assets_are_isolated(
        self, session: Session, backend: MetastoreBackend, asset: AssetModel
    ):
        asset2 = AssetModel(uri="s3://bucket/other", name="other_asset", group="test")
        session.add(asset2)
        session.flush()

        scope1 = AssetScope(asset_id=asset.id)
        scope2 = AssetScope(asset_id=asset2.id)

        backend.set(scope1, "watermark", "asset1_value", session=session)
        session.flush()

        assert backend.get(scope2, "watermark", session=session) is None

    def test_set_asset_state_store_writes_writer(
        self, backend: MetastoreBackend, asset_committed: AssetModel, create_task_instance
    ):
        ti = create_task_instance()
        scope = AssetScope(asset_id=asset_committed.id)
        backend.set_asset_state_store(
            scope,
            "watermark",
            "v",
            kind=AssetStateStoreWriterKind.TASK,
            dag_id=ti.dag_id,
            run_id=ti.run_id,
            task_id=ti.task_id,
            map_index=ti.map_index,
        )

        with create_session() as s:
            row = s.scalar(
                select(AssetStateStoreModel).where(AssetStateStoreModel.asset_id == asset_committed.id)
            )
        assert row is not None
        assert row.last_updated_by_kind == AssetStateStoreWriterKind.TASK.value
        assert row.last_updated_by_dag_id == ti.dag_id
        assert row.last_updated_by_run_id == ti.run_id
        assert row.last_updated_by_task_id == ti.task_id
        assert row.last_updated_by_map_index == ti.map_index

    @pytest.mark.backend("postgres", "mysql", "sqlite")
    def test_set_asset_state_store_upsert_updates_writer(
        self, backend: MetastoreBackend, asset_committed: AssetModel, create_task_instance
    ):
        ti1 = create_task_instance(task_id="task1", dag_id="dag1")
        ti2 = create_task_instance(task_id="task2", dag_id="dag2")
        scope = AssetScope(asset_id=asset_committed.id)
        backend.set_asset_state_store(
            scope,
            "watermark",
            "v1",
            kind=AssetStateStoreWriterKind.TASK,
            dag_id=ti1.dag_id,
            run_id=ti1.run_id,
            task_id=ti1.task_id,
            map_index=ti1.map_index,
        )
        backend.set_asset_state_store(
            scope,
            "watermark",
            "v2",
            kind=AssetStateStoreWriterKind.TASK,
            dag_id=ti2.dag_id,
            run_id=ti2.run_id,
            task_id=ti2.task_id,
            map_index=ti2.map_index,
        )

        with create_session() as s:
            row = s.scalar(
                select(AssetStateStoreModel).where(AssetStateStoreModel.asset_id == asset_committed.id)
            )
        assert row is not None
        assert row.value == "v2"
        assert row.last_updated_by_dag_id == ti2.dag_id
        assert row.last_updated_by_task_id == ti2.task_id

    @pytest.mark.backend("postgres", "mysql", "sqlite")
    @pytest.mark.xfail(
        reason="Issue #77755: production watcher state still shares asset scope",
        strict=True,
        raises=AssertionError,
    )
    def test_watcher_watermark_is_not_overwritten_by_task(
        self, backend: MetastoreBackend, asset_committed: AssetModel, create_task_instance
    ):
        ti = create_task_instance()
        scope = AssetScope(asset_id=asset_committed.id)

        backend.set_asset_state_store(
            scope,
            "watermark",
            "100",
            kind=AssetStateStoreWriterKind.WATCHER,
        )

        assert backend.get_value(scope, "watermark") == 100

        backend.set_asset_state_store(
            scope,
            "watermark",
            "50",
            kind=AssetStateStoreWriterKind.TASK,
            dag_id=ti.dag_id,
            run_id=ti.run_id,
            task_id=ti.task_id,
            map_index=ti.map_index,
        )

        # An unrelated task write must not change the watcher's watermark.
        assert backend.get_value(scope, "watermark") == 100

    def test_set_stores_null_writer(self, session: Session, backend: MetastoreBackend, asset: AssetModel):
        scope = AssetScope(asset_id=asset.id)
        backend.set(scope, "watermark", "v", session=session)
        session.flush()

        row = session.scalar(select(AssetStateStoreModel).where(AssetStateStoreModel.asset_id == asset.id))
        assert row is not None
        assert row.last_updated_by_kind is None
        assert row.last_updated_by_dag_id is None
        assert row.last_updated_by_task_id is None

    def test_set_asset_state_store_task_kind_requires_all_fields(
        self, backend: MetastoreBackend, asset_committed: AssetModel, create_task_instance
    ):
        ti = create_task_instance()
        scope = AssetScope(asset_id=asset_committed.id)
        with pytest.raises(ValueError, match="kind='task' requires"):
            backend.set_asset_state_store(
                scope,
                "watermark",
                "v",
                kind=AssetStateStoreWriterKind.TASK,
                dag_id=ti.dag_id,
                run_id=ti.run_id,
                task_id=None,
                map_index=ti.map_index,
            )

    def test_set_asset_state_store_watcher_kind_rejects_task_fields(
        self, backend: MetastoreBackend, asset_committed: AssetModel, create_task_instance
    ):
        ti = create_task_instance()
        scope = AssetScope(asset_id=asset_committed.id)
        with pytest.raises(ValueError, match="kind='watcher' must not carry task fields"):
            backend.set_asset_state_store(
                scope,
                "watermark",
                "v",
                kind=AssetStateStoreWriterKind.WATCHER,
                dag_id=ti.dag_id,
                run_id=None,
                task_id=None,
                map_index=None,
            )

    def test_set_asset_state_store_api_kind_rejects_task_fields(
        self, backend: MetastoreBackend, asset_committed: AssetModel, create_task_instance
    ):
        ti = create_task_instance()
        scope = AssetScope(asset_id=asset_committed.id)
        with pytest.raises(ValueError, match="kind='api' must not carry task fields"):
            backend.set_asset_state_store(
                scope,
                "watermark",
                "v",
                kind=AssetStateStoreWriterKind.API,
                dag_id=ti.dag_id,
                run_id=None,
                task_id=None,
                map_index=None,
            )

    def test_cleanup_does_not_touch_asset_state(
        self, session: Session, backend: MetastoreBackend, asset: AssetModel
    ):
        scope = AssetScope(asset_id=asset.id)
        backend.set(scope, "watermark", "2026-01-01", session=session)
        session.flush()
        session.commit()

        backend.cleanup()

        session.expire_all()
        assert (
            session.scalar(select(AssetStateStoreModel).where(AssetStateStoreModel.asset_id == asset.id))
            is not None
        )


@pytest_asyncio.fixture(scope="class", loop_scope="class")
async def dispose_async_engine():
    yield
    await settings.dispose_async_engine()


@pytest.mark.usefixtures("dispose_async_engine")
@pytest.mark.asyncio(loop_scope="class")
class TestMetastoreBackendAsync:
    @pytest.mark.parametrize("async_writer", [False, True])
    @pytest.mark.parametrize("missing", ["task_instance_id", "region_id", "region_index", "try_number"])
    async def test_rejects_partial_execution_identity(self, backend, asset_committed, async_writer, missing):
        scope = AssetScope(asset_id=asset_committed.id)
        identity = dict(task_instance_id=uuid4(), region_id=uuid4(), region_index=2, try_number=3)
        identity.pop(missing)
        fields = dict(
            kind=AssetStateStoreWriterKind.TASK,
            dag_id="dag",
            run_id="run",
            task_id="task",
            map_index=-1,
            **identity,
        )
        if async_writer:
            with pytest.raises(ValueError, match="Task execution identity requires"):
                await backend.aset_asset_state_store(scope, "watermark", "v", **fields)
        else:
            with pytest.raises(ValueError, match="Task execution identity requires"):
                backend.set_asset_state_store(scope, "watermark", "v", **fields)

    @pytest.mark.parametrize("async_writer", [False, True])
    @pytest.mark.parametrize("kind", [AssetStateStoreWriterKind.WATCHER, AssetStateStoreWriterKind.API])
    async def test_rejects_non_task_execution_identity(self, backend, asset_committed, async_writer, kind):
        scope = AssetScope(asset_id=asset_committed.id)
        identity = dict(task_instance_id=uuid4(), region_id=uuid4(), region_index=2, try_number=3)
        if async_writer:
            with pytest.raises(ValueError, match="Only task writers"):
                await backend.aset_asset_state_store(scope, "watermark", "v", kind=kind, **identity)
        else:
            with pytest.raises(ValueError, match="Only task writers"):
                backend.set_asset_state_store(scope, "watermark", "v", kind=kind, **identity)

    @pytest.mark.parametrize("async_writer", [False, True])
    @pytest.mark.parametrize(
        "replacement_kind", [AssetStateStoreWriterKind.WATCHER, AssetStateStoreWriterKind.API]
    )
    async def test_non_task_write_clears_exact_task_attribution(
        self, backend, asset_committed, async_writer, replacement_kind
    ):
        scope = AssetScope(asset_id=asset_committed.id)
        identity = dict(task_instance_id=uuid4(), region_id=uuid4(), region_index=2, try_number=3)
        task_fields = dict(
            kind=AssetStateStoreWriterKind.TASK,
            dag_id="dag",
            run_id="run",
            task_id="task",
            map_index=-1,
            **identity,
        )
        if async_writer:
            await backend.aset_asset_state_store(scope, "watermark", "first", **task_fields)
        else:
            backend.set_asset_state_store(scope, "watermark", "first", **task_fields)
        with create_session() as session:
            row = session.get(AssetStateStoreModel, (asset_committed.id, "watermark"))
            assert {name: getattr(row, f"last_updated_by_{name}") for name in identity} == identity

        if async_writer:
            await backend.aset_asset_state_store(scope, "watermark", "second", kind=replacement_kind)
        else:
            backend.set_asset_state_store(scope, "watermark", "second", kind=replacement_kind)

        with create_session() as session:
            row = session.get(AssetStateStoreModel, (asset_committed.id, "watermark"))
            assert row.value == "second"
            assert row.last_updated_by_kind == replacement_kind.value
            assert all(getattr(row, f"last_updated_by_{name}") is None for name in identity)

    @pytest.mark.parametrize("operation", ["update", "delete", "clear_index", "clear_region"])
    async def test_operations_isolate_colliding_regions(self, backend, dag_run_committed, operation):
        regions = [UUID(int=0), uuid4(), uuid4()]
        expected = {
            (
                TaskScope(DAG_ID, RUN_ID, TASK_ID, region_index=index, region_id=region),
                key,
            ): f"{region}:{index}:{key}"
            for region in regions
            for index in (0, 1)
            for key in ("value", "other")
        }
        for (scope, key), value in expected.items():
            await backend.aset(scope, key, value)
        target = TaskScope(DAG_ID, RUN_ID, TASK_ID, 0, region_id=regions[1])
        missing = TaskScope(DAG_ID, RUN_ID, TASK_ID, 0, region_id=uuid4())
        assert await backend.aget(missing, "value") is None

        if operation == "update":
            await backend.aset(target, "value", "updated")
            expected[target, "value"] = "updated"
        elif operation == "delete":
            await backend.adelete(target, "value")
            expected[target, "value"] = None
        else:
            all_indices = operation == "clear_region"
            await backend.aclear(target, all_map_indices=all_indices)
            for scope, key in expected:
                if scope.region_id == target.region_id and (all_indices or scope.map_index == 0):
                    expected[scope, key] = None
        for (scope, key), value in expected.items():
            assert await backend.aget(scope, key) == value

    async def test_aset_and_aget_task_roundtrip(self, backend: MetastoreBackend, dag_run_committed: DagRun):
        scope = TaskScope(dag_id=DAG_ID, run_id=RUN_ID, task_id=TASK_ID)
        await backend.aset(scope, "job_id", "app_async")
        result = await backend.aget(scope, "job_id")
        assert result == "app_async"

    async def test_adelete_task_removes_key(self, backend: MetastoreBackend, dag_run_committed: DagRun):
        scope = TaskScope(dag_id=DAG_ID, run_id=RUN_ID, task_id=TASK_ID)
        await backend.aset(scope, "job_id", "app_async")
        await backend.adelete(scope, "job_id")
        assert await backend.aget(scope, "job_id") is None

    async def test_aclear_task_removes_all_keys(self, backend: MetastoreBackend, dag_run_committed: DagRun):
        scope = TaskScope(dag_id=DAG_ID, run_id=RUN_ID, task_id=TASK_ID)
        await backend.aset(scope, "job_id", "app_async")
        await backend.aset(scope, "checkpoint", "step_1")
        await backend.aclear(scope)
        assert await backend.aget(scope, "job_id") is None
        assert await backend.aget(scope, "checkpoint") is None

    async def test_aclear_with_all_map_indices_flag_wipes_fleet(
        self, backend: MetastoreBackend, dag_run_committed: DagRun
    ):
        """aclear(scope, all_map_indices=True) removes state for every map index of the task."""
        scope0 = TaskScope(dag_id=DAG_ID, run_id=RUN_ID, task_id=TASK_ID, map_index=0)
        scope1 = TaskScope(dag_id=DAG_ID, run_id=RUN_ID, task_id=TASK_ID, map_index=1)

        await backend.aset(scope0, "job_id", "app_0")
        await backend.aset(scope1, "job_id", "app_1")

        await backend.aclear(scope0, all_map_indices=True)

        assert await backend.aget(scope0, "job_id") is None
        assert await backend.aget(scope1, "job_id") is None

    async def test_aset_and_aget_asset_roundtrip(
        self, backend: MetastoreBackend, asset_committed: AssetModel
    ):
        scope = AssetScope(asset_id=asset_committed.id)
        await backend.aset(scope, "watermark", "2026-04-27T00:00:00Z")
        result = await backend.aget(scope, "watermark")
        assert result == "2026-04-27T00:00:00Z"

    async def test_adelete_asset_removes_key(self, backend: MetastoreBackend, asset_committed: AssetModel):
        scope = AssetScope(asset_id=asset_committed.id)
        await backend.aset(scope, "watermark", "2026-04-27T00:00:00Z")
        await backend.adelete(scope, "watermark")
        assert await backend.aget(scope, "watermark") is None

    async def test_aclear_asset_removes_all_keys(
        self, backend: MetastoreBackend, asset_committed: AssetModel
    ):
        scope = AssetScope(asset_id=asset_committed.id)
        await backend.aset(scope, "watermark", "2026-04-27T00:00:00Z")
        await backend.aset(scope, "file_count", "42")
        await backend.aclear(scope)
        assert await backend.aget(scope, "watermark") is None
        assert await backend.aget(scope, "file_count") is None

    async def test_aset_asset_state_store_writes_writer(
        self, backend: MetastoreBackend, asset_committed: AssetModel, create_task_instance
    ):
        ti = create_task_instance()
        scope = AssetScope(asset_id=asset_committed.id)
        await backend.aset_asset_state_store(
            scope,
            "watermark",
            "v",
            kind=AssetStateStoreWriterKind.TASK,
            dag_id=ti.dag_id,
            run_id=ti.run_id,
            task_id=ti.task_id,
            map_index=ti.map_index,
        )

        async with create_session_async() as s:
            row = await s.scalar(
                select(AssetStateStoreModel).where(AssetStateStoreModel.asset_id == asset_committed.id)
            )
        assert row is not None
        assert row.last_updated_by_kind == AssetStateStoreWriterKind.TASK.value
        assert row.last_updated_by_dag_id == ti.dag_id
        assert row.last_updated_by_task_id == ti.task_id

    async def test_aset_task_raises_for_missing_dag_run(self, backend: MetastoreBackend):
        scope = TaskScope(dag_id="nonexistent_dag", run_id="nonexistent_run", task_id=TASK_ID)
        with pytest.raises(DagRunNotFound, match="No DagRun found"):
            await backend.aset(scope, "job_id", "app_async")

    async def test_aset_and_aget_with_provided_session(
        self, backend: MetastoreBackend, dag_run_committed: DagRun
    ):
        """async methods use a provided AsyncSession when one is given."""
        scope = TaskScope(dag_id=DAG_ID, run_id=RUN_ID, task_id=TASK_ID)
        async with create_session_async() as session:
            await backend.aset(scope, "job_id", "app_with_session", session=session)
            result = await backend.aget(scope, "job_id", session=session)
        assert result == "app_with_session"


class TestStateStoreConfig:
    def test_defaults(self):
        assert conf.getint("state_store", "default_retention_days") == 30
        assert conf.getint("state_store", "state_cleanup_batch_size") == 0

    @conf_vars(
        {("state_store", "default_retention_days"): "7", ("state_store", "state_cleanup_batch_size"): "50"}
    )
    def test_overrides(self):
        assert conf.getint("state_store", "default_retention_days") == 7
        assert conf.getint("state_store", "state_cleanup_batch_size") == 50


class TestResolveStoreBackend:
    @conf_vars({("state_store", "backend"): "airflow.state.metastore.MetastoreBackend"})
    def test_resolve_returns_configured_backend(self):
        """resolve_state_backend() imports and returns the explicitly configured backend class."""
        assert resolve_state_backend() is MetastoreBackend

    @conf_vars({("state_store", "backend"): ""})
    def test_empty_backend_raises_value_error(self):
        """resolve_state_backend() raises ValueError when backend is explicitly set to empty string."""
        with pytest.raises(ValueError, match="state_store.backend is not configured"):
            resolve_state_backend()

    @conf_vars({("state_store", "backend"): "airflow.models.dagrun.DagRun"})
    def test_invalid_backend_raises_type_error(self):
        """resolve_state_backend() raises TypeError when the configured class is not a BaseStoreBackend subclass."""
        with pytest.raises(TypeError, match="not a subclass of `BaseStoreBackend`"):
            resolve_state_backend()
