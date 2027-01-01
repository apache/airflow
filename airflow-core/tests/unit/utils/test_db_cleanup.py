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

import re
import threading
import time
from contextlib import contextmanager, suppress
from datetime import UTC, timedelta
from importlib import import_module
from io import StringIO
from unittest.mock import MagicMock, mock_open, patch
from uuid import uuid4

import pendulum
import pytest
import sqlalchemy as sa
import time_machine
from sqlalchemy import (
    Column,
    Integer,
    MetaData,
    Table,
    delete,
    event,
    func,
    insert,
    inspect,
    literal,
    select,
    text,
    update,
)
from sqlalchemy.exc import IntegrityError, OperationalError, SQLAlchemyError
from sqlalchemy.ext.declarative import DeclarativeMeta
from sqlalchemy.orm import Session

from airflow import DAG, settings
from airflow._shared.timezones import timezone
from airflow.exceptions import AirflowException
from airflow.models import DagModel, DagRun, TaskInstance
from airflow.models.asset import (
    AssetAliasModel,
    AssetDagRunQueue,
    AssetEvent,
    AssetModel,
    DagScheduleAssetReference,
    asset_alias_asset_event_association_table,
    association_table,
)
from airflow.models.dag_bundle_manifest import DagBundleManifest, DagBundleManifestRef
from airflow.models.dag_version import DagVersion
from airflow.models.dagbundle import DagBundleModel
from airflow.models.deadline import Deadline
from airflow.models.dynamic_region import DynamicRegion
from airflow.models.serialized_dag import SerializedDagModel
from airflow.models.task_state_store import TaskStateStoreModel
from airflow.models.taskinstance import LegacyTaskDataOwner
from airflow.models.taskreschedule import TaskReschedule
from airflow.models.xcom import XComModel, XComModelV1, XComModelV2
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk.definitions.callback import AsyncCallback
from airflow.serialization.serialized_objects import LazyDeserializedDAG
from airflow.utils.db import reflect_tables
from airflow.utils.db_cleanup import (
    ARCHIVE_TABLE_PREFIX,
    CreateTableAs,
    _build_query,
    _cleanup_table,
    _confirm_drop_archives,
    _do_delete,
    _dump_table_to_file,
    _effective_table_names,
    _get_archived_table_names,
    _IndirectDagScope,
    _TableConfig,
    config_dict,
    drop_archived_tables,
    export_archived_records,
    run_cleanup,
)
from airflow.utils.session import create_session
from airflow.utils.sqlalchemy import CompactUUID
from airflow.utils.state import DagRunState
from airflow.utils.types import DagRunType

from tests_common.test_utils.attempt_ownership import (
    COORDINATES,
    CURRENT_ID,
    HISTORY_ID,
    NOW,
    ownership_session as ownership_session,
    table,
)
from tests_common.test_utils.db import (
    clear_db_assets,
    clear_db_callbacks,
    clear_db_dag_bundles,
    clear_db_dags,
    clear_db_deadline,
    clear_db_runs,
    drop_tables_with_prefix,
)
from tests_common.test_utils.taskinstance import create_task_instance

pytestmark = pytest.mark.db_test


@contextmanager
def capture_sql_statements(session):
    statements = []
    bind = session.get_bind()

    def capture(_conn, _cursor, statement, _parameters, _context, _executemany):
        statements.append(statement)

    event.listen(bind, "before_cursor_execute", capture)
    try:
        yield statements
    finally:
        event.remove(bind, "before_cursor_execute", capture)


@pytest.fixture(autouse=True)
def clean_database():
    """Fixture that cleans the database before and after every test."""
    clear_db_runs()
    clear_db_assets()
    clear_db_dags()
    clear_db_dag_bundles()
    yield  # Test runs here
    clear_db_dags()
    clear_db_assets()
    clear_db_runs()
    clear_db_dag_bundles()


class TestDBCleanup:
    @pytest.fixture(autouse=True)
    def clear_airflow_tables(self):
        drop_tables_with_prefix("_airflow_")

    @pytest.mark.parametrize(
        ("kwargs", "called"),
        [
            pytest.param(dict(confirm=True), True, id="true"),
            pytest.param(dict(), True, id="not supplied"),
            pytest.param(dict(confirm=False), False, id="false"),
        ],
    )
    @patch("airflow.utils.db_cleanup._cleanup_table", new=MagicMock())
    @patch("airflow.utils.db_cleanup._confirm_delete")
    def test_run_cleanup_confirm(self, confirm_delete_mock, kwargs, called):
        """Test that delete confirmation input is called when appropriate"""
        run_cleanup(
            clean_before_timestamp=None,
            table_names=None,
            dry_run=None,
            verbose=None,
            **kwargs,
        )
        if called:
            confirm_delete_mock.assert_called()
        else:
            confirm_delete_mock.assert_not_called()

    @pytest.mark.parametrize(
        ("kwargs", "should_skip"),
        [
            pytest.param(dict(skip_archive=True), True, id="true"),
            pytest.param(dict(), False, id="not supplied"),
            pytest.param(dict(skip_archive=False), False, id="false"),
        ],
    )
    @patch("airflow.utils.db_cleanup._cleanup_table")
    def test_run_cleanup_skip_archive(self, cleanup_table_mock, kwargs, should_skip):
        """Test that delete confirmation input is called when appropriate"""
        run_cleanup(
            clean_before_timestamp=None,
            table_names=["log"],
            dry_run=None,
            verbose=None,
            confirm=False,
            **kwargs,
        )
        assert cleanup_table_mock.call_args.kwargs["skip_archive"] is should_skip

    @patch("airflow.utils.db_cleanup._cleanup_table")
    def test_run_cleanup_batch_size_propagation(self, cleanup_table_mock):
        """Ensure batch_size is forwarded from run_cleanup to _cleanup_table."""
        run_cleanup(
            clean_before_timestamp=None,
            table_names=["log"],
            dry_run=None,
            verbose=None,
            confirm=False,
            batch_size=1234,
        )
        cleanup_table_mock.assert_called_once()
        assert cleanup_table_mock.call_args.kwargs["batch_size"] == 1234

    @patch("airflow.utils.db_cleanup.reflect_tables")
    @patch("airflow.utils.db_cleanup._cleanup_table")
    def test_run_cleanup_does_not_commit_after_cleanup_table(self, cleanup_table_mock, reflect_tables_mock):
        """run_cleanup should not add an extra commit after _cleanup_table handles its own transaction."""
        reflect_tables_mock.return_value.tables = {"log": object()}
        session = MagicMock()

        run_cleanup(
            clean_before_timestamp=None,
            table_names=["log"],
            dry_run=False,
            verbose=False,
            confirm=False,
            session=session,
        )

        cleanup_table_mock.assert_called_once()
        session.commit.assert_not_called()

    @pytest.mark.parametrize(
        ("table_names", "expected_count"),
        [
            (["xcom", "log"], 3),
            (None, None),
        ],
    )
    @patch("airflow.utils.db_cleanup._cleanup_table")
    @patch("airflow.utils.db_cleanup._confirm_delete", new=MagicMock())
    def test_run_cleanup_tables(self, clean_table_mock, table_names, expected_count):
        """
        ``_cleanup_table`` should be called for each table in subset if one
        is provided else should be called for all tables.
        """
        base_kwargs = dict(
            clean_before_timestamp=None,
            dry_run=None,
            verbose=None,
        )
        run_cleanup(**base_kwargs, table_names=table_names)
        if expected_count is None:
            existing = set(inspect(settings.engine).get_table_names())
            expected_count = len(config_dict.keys() & existing)
        assert clean_table_mock.call_count == expected_count

    @pytest.mark.parametrize(
        ("requested", "selected", "archive_source"),
        [
            ("xcom", ["xcom_v1", "xcom_v2"], "xcom"),
            ("xcom_v2", ["xcom_v2"], "xcom"),
            ("task_instance_history", ["task_instance_history"], "task_instance_history"),
        ],
    )
    def test_legacy_table_names_select_current_physical_tables_and_archives(
        self, requested, selected, archive_source
    ):
        names, _ = _effective_table_names(table_names=[requested])
        assert set(names) == set(selected)

        with create_session() as session:
            archive = f"{ARCHIVE_TABLE_PREFIX}{archive_source}__20260929"
            with patch("airflow.utils.db_cleanup.inspect", autospec=True) as inspect_mock:
                inspect_mock.return_value.get_table_names.return_value = [archive]
                assert _get_archived_table_names([requested], session) == [archive]

    def test_history_alias_selects_only_history_archives(self):
        history_archive = f"{ARCHIVE_TABLE_PREFIX}task_instance_history__20260929"
        attempt_archives = [
            f"{ARCHIVE_TABLE_PREFIX}{name}__20261005"
            for name in ("task_instance", "xcom_v2", "rtif_v2", "task_instance_note", "hitl_detail")
        ]

        with create_session() as session:
            with patch("airflow.utils.db_cleanup.inspect", autospec=True) as inspect_mock:
                inspect_mock.return_value.get_table_names.return_value = [history_archive, *attempt_archives]
                assert _get_archived_table_names(["task_instance_history"], session) == [history_archive]
                assert set(_get_archived_table_names(["task_instance"], session)) == {
                    history_archive,
                    *attempt_archives,
                }

    def test_task_instance_history_alias_cleans_only_older_tries(self, ownership_session):
        session = ownership_session
        session.execute(
            sa.update(TaskInstance).values(start_date=NOW).execution_options(include_all_attempts=True)
        )
        session.commit()

        run_cleanup(
            clean_before_timestamp=NOW + timedelta(days=1),
            table_names=["task_instance_history"],
            confirm=False,
            skip_archive=True,
            session=session,
            error_on_cleanup_failure=True,
        )

        assert session.get(TaskInstance, HISTORY_ID) is None
        assert session.get(TaskInstance, CURRENT_ID) is not None

    def test_xcom_v2_cleanup_removes_shadowed_legacy_value(self, ownership_session):
        session = ownership_session
        XComModel.set_for_attempt(
            task_instance_id=CURRENT_ID, key="return_value", value={"new": True}, session=session
        )
        session.execute(sa.update(XComModelV2).values(timestamp=NOW))
        session.execute(
            sa.text("UPDATE xcom_v1 SET timestamp = :future"), {"future": NOW + timedelta(days=30)}
        )
        session.commit()

        run_cleanup(
            clean_before_timestamp=NOW + timedelta(days=1),
            table_names=["xcom_v2"],
            confirm=False,
            session=session,
            error_on_cleanup_failure=True,
        )

        assert session.scalar(sa.text("SELECT count(*) FROM xcom_v1")) == 0
        assert session.scalar(sa.text("SELECT count(*) FROM xcom_v2")) == 0
        archives = _get_archived_table_names(["xcom_v2"], session)
        assert any(name.startswith(f"{ARCHIVE_TABLE_PREFIX}xcom_v1__") for name in archives)

    @patch("airflow.utils.db_cleanup._cleanup_table")
    @patch("airflow.utils.db_cleanup._confirm_delete")
    def test_validate_tables_all_invalid(self, confirm_delete_mock, clean_table_mock):
        """If only invalid tables are provided, don't try cleaning anything"""
        base_kwargs = dict(
            clean_before_timestamp=None,
            dry_run=None,
            verbose=None,
        )
        with pytest.raises(SystemExit) as execinfo:
            run_cleanup(**base_kwargs, table_names=["all", "fake"])
        assert "No tables selected for db cleanup" in str(execinfo.value)
        confirm_delete_mock.assert_not_called()

    @pytest.mark.parametrize(
        "dry_run",
        [None, True, False],
    )
    @patch("airflow.utils.db_cleanup._build_query", MagicMock())
    @patch("airflow.utils.db_cleanup._confirm_delete", MagicMock())
    @patch("airflow.utils.db_cleanup._check_for_rows")
    @patch("airflow.utils.db_cleanup._do_delete")
    def test_run_cleanup_dry_run(self, do_delete, check_rows_mock, dry_run):
        """Delete should only be called when not dry_run"""
        check_rows_mock.return_value = 10
        base_kwargs = dict(
            table_names=["log"],
            clean_before_timestamp=None,
            dry_run=dry_run,
            verbose=None,
        )
        run_cleanup(
            **base_kwargs,
        )
        if dry_run:
            do_delete.assert_not_called()
        else:
            do_delete.assert_called()

    @pytest.mark.parametrize(
        ("table_name", "date_add_kwargs", "expected_to_delete", "run_type"),
        [
            pytest.param("task_instance", dict(days=0), 0, DagRunType.SCHEDULED, id="beginning"),
            pytest.param("task_instance", dict(days=4), 4, DagRunType.SCHEDULED, id="middle"),
            pytest.param("task_instance", dict(days=9), 9, DagRunType.SCHEDULED, id="end_exactly"),
            pytest.param(
                "task_instance", dict(days=9, microseconds=1), 10, DagRunType.SCHEDULED, id="beyond_end"
            ),
            pytest.param(
                "dag_run", dict(days=9, microseconds=1), 9, DagRunType.SCHEDULED, id="beyond_end_dr"
            ),
            pytest.param(
                "dag_run", dict(days=9, microseconds=1), 10, DagRunType.MANUAL, id="beyond_end_dr_external"
            ),
        ],
    )
    def test__build_query(self, table_name, date_add_kwargs, expected_to_delete, run_type):
        """
        Verify that ``_build_query`` produces a query that would delete the right
        task instance records depending on the value of ``clean_before_timestamp``.

        DagRun is a special case where we always keep the last dag run even if
        the ``clean_before_timestamp`` is in the future, except for
        externally-triggered dag runs. That is, only the last non-externally-triggered
        dag run is kept.

        """
        base_date = pendulum.DateTime(2022, 1, 1, tzinfo=pendulum.timezone("UTC"))
        create_tis(
            base_date=base_date,
            num_tis=10,
            run_type=run_type,
        )
        target_table_name = "_airflow_temp_table_name"
        with create_session() as session:
            clean_before_date = base_date.add(**date_add_kwargs)
            query = _build_query(
                **config_dict[table_name].__dict__,
                clean_before_timestamp=clean_before_date,
                session=session,
            )
            stmt = CreateTableAs(target_table_name, query.selectable)
            session.execute(stmt)
            res = session.execute(text(f"SELECT COUNT(1) FROM {target_table_name}"))
            for row in res:
                assert row[0] == expected_to_delete

    @pytest.mark.parametrize(
        ("table_name", "date_add_kwargs", "expected_to_delete", "run_type"),
        [
            pytest.param("task_instance", dict(days=0), 0, DagRunType.SCHEDULED, id="beginning"),
            pytest.param("task_instance", dict(days=4), 4, DagRunType.SCHEDULED, id="middle"),
            pytest.param("task_instance", dict(days=9), 9, DagRunType.SCHEDULED, id="end_exactly"),
            pytest.param(
                "task_instance", dict(days=9, microseconds=1), 10, DagRunType.SCHEDULED, id="beyond_end"
            ),
            pytest.param(
                "dag_run", dict(days=9, microseconds=1), 9, DagRunType.SCHEDULED, id="beyond_end_dr"
            ),
            pytest.param(
                "dag_run", dict(days=9, microseconds=1), 10, DagRunType.MANUAL, id="beyond_end_dr_external"
            ),
        ],
    )
    def test__cleanup_table(self, table_name, date_add_kwargs, expected_to_delete, run_type):
        """
        Verify that _cleanup_table actually deletes the rows it should.

        TaskInstance represents the "normal" case.  DagRun is the odd case where we want
        to keep the last non-externally-triggered DagRun record even if it should be
        deleted according to the provided timestamp.

        We also verify that the "on delete cascade" behavior is as expected.  Some tables
        have foreign keys defined so for example if we delete a dag run, all its associated
        task instances should be purged as well.  But if we delete task instances the
        associated dag runs should remain.

        """
        base_date = pendulum.DateTime(2022, 1, 1, tzinfo=pendulum.timezone("UTC"))
        num_tis = 10
        create_tis(
            base_date=base_date,
            num_tis=num_tis,
            run_type=run_type,
        )
        with create_session() as session:
            clean_before_date = base_date.add(**date_add_kwargs)
            _cleanup_table(
                **config_dict[table_name].__dict__,
                clean_before_timestamp=clean_before_date,
                dry_run=False,
                session=session,
                table_names=["dag_run", "task_instance"],
            )
            model = config_dict[table_name].orm_model
            expected_remaining = num_tis - expected_to_delete
            assert session.scalar(select(func.count()).select_from(model)) == expected_remaining
            if model.name == "task_instance":
                assert session.scalar(select(func.count()).select_from(DagRun)) == num_tis
            elif model.name == "dag_run":
                assert session.scalar(select(func.count()).select_from(TaskInstance)) == expected_remaining
            else:
                raise Exception("unexpected")

    @pytest.mark.parametrize(
        ("table_name", "expected_archived"),
        [
            (
                "dag_run",
                {"dag_run", "task_instance"},  # Only these are populated
            ),
        ],
    )
    def test_run_cleanup_archival_integration(self, table_name, expected_archived):
        """
        Integration test that verifies:
        1. Recursive FK-dependent tables are resolved via _effective_table_names().
        2. run_cleanup() archives only tables with data.
        3. Archive tables are not created for empty dependent tables.
        """
        base_date = pendulum.datetime(2022, 1, 1, tz="UTC")
        num_tis = 5

        # Create test data for DAG Run and TIs
        if table_name in {"dag_run", "task_instance"}:
            create_tis(base_date=base_date, num_tis=num_tis, run_type=DagRunType.MANUAL)

        clean_before_date = base_date.add(days=10)

        with create_session() as session:
            run_cleanup(
                clean_before_timestamp=clean_before_date,
                table_names=[table_name],
                dry_run=False,
                confirm=False,
                session=session,
            )

            # Inspect archive tables created
            inspector = inspect(session.bind)
            archive_tables = {
                name for name in inspector.get_table_names() if name.startswith(ARCHIVE_TABLE_PREFIX)
            }
            actual_archived = {t.split("__", 1)[-1].split("__")[0] for t in archive_tables}

            assert expected_archived <= actual_archived, (
                f"Expected archive tables not found: {expected_archived - actual_archived}"
            )

    @pytest.mark.parametrize(
        ("dag_ids", "exclude_dag_ids", "expected_remaining_dag_ids"),
        [
            pytest.param(["dag1"], None, {"dag2", "dag3"}, id="include_single_dag"),
            pytest.param(["dag1", "dag2"], None, {"dag3"}, id="include_multiple_dags"),
            pytest.param(None, ["dag3"], {"dag3"}, id="exclude_single_dag"),
            pytest.param(None, ["dag2", "dag3"], {"dag2", "dag3"}, id="exclude_multiple_dags"),
            pytest.param(["dag1", "dag2"], ["dag2"], {"dag2", "dag3"}, id="include_and_exclude"),
            pytest.param(None, None, set(), id="no_filtering_all_deleted"),
        ],
    )
    def test_cleanup_with_dag_id_filtering(self, dag_ids, exclude_dag_ids, expected_remaining_dag_ids):
        """
        Verify that dag_ids and exclude_dag_ids parameters correctly include/exclude
        specific DAGs during cleanup
        """
        base_date = pendulum.DateTime(2022, 1, 1, tzinfo=pendulum.timezone("UTC"))

        with create_session() as session:
            bundle_name = "testing"
            session.add(DagBundleModel(name=bundle_name))
            session.flush()

            for dag_id in ["dag1", "dag2", "dag3"]:
                dag = DAG(dag_id=dag_id)
                dm = DagModel(dag_id=dag_id, bundle_name=bundle_name)
                session.add(dm)
                SerializedDagModel.write_dag(LazyDeserializedDAG.from_dag(dag), bundle_name=bundle_name)
                dag_version = DagVersion.get_latest_version(dag.dag_id)

                start_date = base_date
                dag_run = DagRun(
                    dag.dag_id,
                    run_id=f"{dag_id}_run",
                    run_type=DagRunType.MANUAL,
                    start_date=start_date,
                )
                ti = create_task_instance(
                    PythonOperator(task_id="dummy-task", python_callable=print),
                    run_id=dag_run.run_id,
                    dag_version_id=dag_version.id,
                )
                ti.dag_id = dag.dag_id
                ti.start_date = start_date
                session.add(dag_run)
                session.add(ti)
            session.commit()

            clean_before_date = base_date.add(days=10)
            run_cleanup(
                clean_before_timestamp=clean_before_date,
                table_names=["task_instance"],
                dag_ids=dag_ids,
                exclude_dag_ids=exclude_dag_ids,
                dry_run=False,
                confirm=False,
                session=session,
            )

            remaining_tis = session.scalars(select(TaskInstance)).all()
            remaining_dag_ids = {ti.dag_id for ti in remaining_tis}

            assert remaining_dag_ids == expected_remaining_dag_ids, (
                f"Expected {expected_remaining_dag_ids} to remain, but got {remaining_dag_ids}"
            )

    @pytest.mark.parametrize(
        ("dag_ids", "exclude_dag_ids", "expected_remaining"),
        [
            pytest.param(["dag1"], None, {"dag2", None}, id="include_scopes_through_dag_run"),
            pytest.param(None, ["dag1"], {"dag1"}, id="exclude_keeps_only_that_dags_deadlines"),
            pytest.param(["dag1", "dag2"], ["dag2"], {"dag2", None}, id="include_and_exclude"),
            pytest.param(None, None, set(), id="unfiltered_purges_everything"),
        ],
    )
    def test_deadline_cleanup_is_scoped_through_its_dag_run(
        self, dag_ids, exclude_dag_ids, expected_remaining
    ):
        """
        ``deadline`` has carried no ``dag_id`` since 3.1.0, so it is scoped via ``dagrun_id``.

        A deadline with no dag run belongs to no Dag: ``--dag-ids`` must not claim it, and
        ``--exclude-dag-ids`` must not shield it.
        """
        base_date = pendulum.DateTime(2022, 1, 1, tzinfo=pendulum.timezone("UTC"))

        with create_session() as session:
            bundle_name = "testing"
            session.add(DagBundleModel(name=bundle_name))
            session.flush()

            runs_by_dag = {}
            for dag_id in ["dag1", "dag2"]:
                dag = DAG(dag_id=dag_id)
                session.add(DagModel(dag_id=dag_id, bundle_name=bundle_name))
                SerializedDagModel.write_dag(LazyDeserializedDAG.from_dag(dag), bundle_name=bundle_name)
                dag_run = DagRun(
                    dag_id,
                    run_id=f"{dag_id}_run",
                    run_type=DagRunType.MANUAL,
                    start_date=base_date,
                )
                session.add(dag_run)
                session.flush()
                runs_by_dag[dag_id] = dag_run.id

            for run_id in runs_by_dag.values():
                session.add(
                    Deadline(
                        deadline_time=base_date,
                        callback=AsyncCallback("tests.unit.models.test_deadline.callback_for_deadline"),
                        dagrun_id=run_id,
                        deadline_alert_id=None,
                    )
                )
            # A deadline attached to no dag run at all.
            session.add(
                Deadline(
                    deadline_time=base_date,
                    callback=AsyncCallback("tests.unit.models.test_deadline.callback_for_deadline"),
                    dagrun_id=None,
                    deadline_alert_id=None,
                )
            )
            session.commit()

            run_cleanup(
                clean_before_timestamp=base_date.add(days=10),
                table_names=["deadline"],
                dag_ids=dag_ids,
                exclude_dag_ids=exclude_dag_ids,
                dry_run=False,
                confirm=False,
                session=session,
            )

            run_id_to_dag = {run_id: dag_id for dag_id, run_id in runs_by_dag.items()}
            remaining = {
                run_id_to_dag.get(deadline.dagrun_id) for deadline in session.scalars(select(Deadline)).all()
            }
            assert remaining == expected_remaining

        # The deadline with no dag run has nothing to cascade from, and callback rows are only
        # reachable deadline -> callback, so neither is removed by the dag/run clears in
        # clean_database. Left behind they leak into whatever runs next against this database.
        clear_db_deadline()
        clear_db_callbacks()

    @pytest.mark.parametrize(
        ("skip_archive", "batch_size", "expected_archives"),
        [
            pytest.param(True, None, 0, id="skip_archive"),
            pytest.param(True, 2, 0, id="skip_archive_batched"),
            pytest.param(False, None, 1, id="do_archive"),
        ],
    )
    def test__skip_archive(self, skip_archive, batch_size, expected_archives, capsys):
        base_date = pendulum.DateTime(2022, 1, 1, tzinfo=pendulum.timezone("UTC"))
        num_tis = 10
        create_tis(
            base_date=base_date,
            num_tis=num_tis,
        )
        with create_session() as session:
            # cleanup any existing archived tables
            for name in _get_archived_table_names(["dag_run"], session):
                session.execute(text(f"DROP TABLE IF EXISTS {name}"))
            clean_before_date = base_date.add(days=5)
            with capture_sql_statements(session) as statements:
                _cleanup_table(
                    **config_dict["dag_run"].__dict__,
                    clean_before_timestamp=clean_before_date,
                    dry_run=False,
                    session=session,
                    table_names=["dag_run"],
                    skip_archive=skip_archive,
                    batch_size=batch_size,
                )
            model = config_dict["dag_run"].orm_model
            assert session.scalar(select(func.count()).select_from(model)) == 5
            archives = [
                name
                for name in _get_archived_table_names(["dag_run"], session)
                if name.startswith(f"{ARCHIVE_TABLE_PREFIX}dag_run__")
            ]
            assert len(archives) == expected_archives

        output = capsys.readouterr().out
        archive_statements = [sql for sql in statements if ARCHIVE_TABLE_PREFIX in sql]
        if skip_archive:
            assert archive_statements == []
            assert "Moving data from dag_run to table" not in output
            if batch_size:
                assert "Performing Delete from dag_run (batch 3, max 2 rows)..." in output
        else:
            assert archive_statements
            assert "Moving data from dag_run to table" in output

    def test_skip_archive_keeps_latest_dag_run_per_dag(self):
        base_date = pendulum.DateTime(2022, 1, 1, tzinfo=pendulum.timezone("UTC"))
        bundle_name = f"testing-{uuid4()}"
        dag_ids = [f"test-dag-{uuid4()}", f"test-dag-{uuid4()}"]

        with create_session() as session:
            session.add(DagBundleModel(name=bundle_name))
            session.flush()
            for dag_id in dag_ids:
                session.add(DagModel(dag_id=dag_id, bundle_name=bundle_name))
                for day in range(3):
                    session.add(
                        DagRun(
                            dag_id,
                            run_id=f"{dag_id}-{day}",
                            run_type=DagRunType.SCHEDULED,
                            start_date=base_date.add(days=day),
                        )
                    )
            session.commit()

            _cleanup_table(
                **config_dict["dag_run"].__dict__,
                clean_before_timestamp=base_date.add(days=10),
                dry_run=False,
                session=session,
                table_names=["dag_run"],
                skip_archive=True,
            )

            remaining = session.execute(
                select(DagRun.dag_id, DagRun.start_date).where(DagRun.dag_id.in_(dag_ids))
            ).all()

        assert set(remaining) == {(dag_id, base_date.add(days=2)) for dag_id in dag_ids}

    @pytest.mark.parametrize(
        ("cutoff_days", "runs", "expected"),
        [
            pytest.param(
                0,
                [
                    ("a", "started_old", DagRunType.MANUAL, DagRunState.SUCCESS, -1, 1, 1, 1),
                    ("a", "started_new", DagRunType.MANUAL, DagRunState.SUCCESS, 1, 1, -1, -1),
                    ("a", "failed_end_old", DagRunType.MANUAL, DagRunState.FAILED, None, -1, 1, 1),
                    ("a", "failed_end_new", DagRunType.MANUAL, DagRunState.FAILED, None, 1, -1, -1),
                    ("a", "success_unstarted_old", DagRunType.MANUAL, DagRunState.SUCCESS, None, -1, 1, 1),
                    ("a", "cancelled_created_old", DagRunType.MANUAL, DagRunState.FAILED, None, None, -1, 1),
                    ("a", "cancelled_created_new", DagRunType.MANUAL, DagRunState.FAILED, None, None, 1, -1),
                    ("a", "pre_3_2_old", DagRunType.MANUAL, DagRunState.FAILED, None, None, None, -1),
                    ("a", "pre_3_2_new", DagRunType.MANUAL, DagRunState.FAILED, None, None, None, 1),
                    ("a", "queued_old", DagRunType.MANUAL, DagRunState.QUEUED, None, None, -1, -1),
                ],
                {
                    ("a", "started_new"),
                    ("a", "failed_end_new"),
                    ("a", "cancelled_created_new"),
                    ("a", "pre_3_2_new"),
                    ("a", "queued_old"),
                },
                id="cutoff_precedence",
            ),
            pytest.param(
                10,
                [
                    ("unstarted", "failed_0", DagRunType.SCHEDULED, DagRunState.FAILED, None, 0, 0, 0),
                    ("unstarted", "cancelled_1", DagRunType.SCHEDULED, DagRunState.FAILED, None, None, 1, 0),
                    ("unstarted", "manual_started", DagRunType.MANUAL, DagRunState.SUCCESS, 0, 1, 0, 0),
                    ("unstarted", "queued_2", DagRunType.SCHEDULED, DagRunState.QUEUED, None, None, 5, 5),
                    ("mixed", "started_0", DagRunType.SCHEDULED, DagRunState.SUCCESS, 0, 3, 0, 0),
                    ("mixed", "failed_later", DagRunType.SCHEDULED, DagRunState.FAILED, None, 1, 0, 0),
                    ("mixed", "cancelled_later", DagRunType.SCHEDULED, DagRunState.FAILED, None, None, 2, 0),
                    ("mixed", "queued_1", DagRunType.SCHEDULED, DagRunState.QUEUED, None, None, 5, 5),
                ],
                {
                    ("unstarted", "cancelled_1"),
                    ("unstarted", "queued_2"),
                    ("mixed", "started_0"),
                    ("mixed", "queued_1"),
                },
                id="keep_last_precedence",
            ),
        ],
    )
    def test_dag_run_without_start_date_cleanup_and_keep_last(self, cutoff_days, runs, expected):
        base = pendulum.DateTime(2022, 1, 1, tzinfo=pendulum.timezone("UTC"))
        dag_ids = {key: f"test-dag-{key}-{uuid4()}" for key in {run[0] for run in runs}}

        def at(days):
            return None if days is None else base.add(days=days)

        with create_session() as session:
            bundle_name = f"testing-{uuid4()}"
            session.add(DagBundleModel(name=bundle_name))
            session.flush()
            session.add_all(DagModel(dag_id=dag_id, bundle_name=bundle_name) for dag_id in dag_ids.values())
            session.add_all(
                DagRun(dag_ids[key], run_id=run_id, run_type=run_type, run_after=at(run_after))
                for key, run_id, run_type, *_, run_after in runs
            )
            session.flush()
            # Bypass DagRun.set_state (overwrites start_date/end_date) and created_at's INSERT default.
            for key, run_id, _, state, start, end, created, _ in runs:
                session.execute(
                    sa.update(DagRun)
                    .where(DagRun.dag_id == dag_ids[key], DagRun.run_id == run_id)
                    .values(state=state, start_date=at(start), end_date=at(end), created_at=at(created))
                )
            session.commit()

            _cleanup_table(
                **config_dict["dag_run"].__dict__,
                clean_before_timestamp=base.add(days=cutoff_days),
                dry_run=False,
                session=session,
                skip_archive=True,
            )

            remaining = set(
                session.execute(
                    select(DagRun.dag_id, DagRun.run_id).where(DagRun.dag_id.in_(dag_ids.values()))
                ).all()
            )

        assert remaining == {(dag_ids[key], run_id) for key, run_id in expected}

    def test_run_cleanup_deletes_failed_and_cancelled_queued_runs_and_keeps_requeued_run(self):
        created = pendulum.DateTime(2022, 1, 1, tzinfo=pendulum.timezone("UTC"))
        bundle_name = f"testing-{uuid4()}"
        dag_id = f"test-dag-{uuid4()}"

        with create_session() as session:
            session.add(DagBundleModel(name=bundle_name))
            session.flush()
            session.add(DagModel(dag_id=dag_id, bundle_name=bundle_name))
            with time_machine.travel(created, tick=False):
                failed, cancelled, requeued = (
                    DagRun(
                        dag_id,
                        run_id=run_id,
                        run_type=DagRunType.MANUAL,
                        state=DagRunState.QUEUED,
                        run_after=created,
                    )
                    for run_id in ("failed_while_queued", "cancelled_backfill", "requeued")
                )
                session.add_all([failed, cancelled, requeued])
                session.flush()
                failed.state = DagRunState.FAILED
                session.execute(
                    sa.update(DagRun)
                    .where(
                        DagRun.dag_id == dag_id,
                        DagRun.run_id == "cancelled_backfill",
                        DagRun.state == DagRunState.QUEUED,
                    )
                    .values(state=DagRunState.FAILED)
                    .execution_options(synchronize_session=False)
                )
                for state in (DagRunState.RUNNING, DagRunState.SUCCESS, DagRunState.QUEUED):
                    requeued.state = state
            session.commit()

            run_cleanup(
                clean_before_timestamp=created.add(years=1),
                table_names=["dag_run"],
                confirm=False,
                skip_archive=True,
                session=session,
                error_on_cleanup_failure=True,
            )

            remaining = set(session.scalars(select(DagRun.run_id).where(DagRun.dag_id == dag_id)))

        assert remaining == {"requeued"}

    @pytest.mark.parametrize(
        "batch_size",
        [pytest.param(None, id="unbatched"), pytest.param(2, id="batched")],
    )
    def test_skip_archive_deletes_xcom_rows_with_composite_primary_key(self, batch_size):
        base_date = pendulum.DateTime(2022, 1, 1, tzinfo=pendulum.timezone("UTC"))
        create_tis(base_date=base_date, num_tis=3)

        with create_session() as session:
            task_instances = session.scalars(select(TaskInstance).order_by(TaskInstance.start_date)).all()
            session.add_all(
                LegacyTaskDataOwner(
                    dag_id=task_instance.dag_id,
                    task_id=task_instance.task_id,
                    run_id=task_instance.run_id,
                    map_index=task_instance.map_index,
                    task_instance_id=task_instance.id,
                )
                for task_instance in task_instances
            )
            session.flush()
            for index, task_instance in enumerate(task_instances):
                session.add(
                    XComModelV1(
                        dag_run_id=task_instance.dag_run.id,
                        task_id=task_instance.task_id,
                        map_index=task_instance.map_index,
                        key=f"key-{index}",
                        dag_id=task_instance.dag_id,
                        run_id=task_instance.run_id,
                        value=index,
                        timestamp=base_date.add(days=index),
                    )
                )
            session.commit()

            _cleanup_table(
                **config_dict["xcom_v1"].__dict__,
                clean_before_timestamp=base_date.add(days=10),
                dry_run=False,
                session=session,
                table_names=["xcom_v1"],
                skip_archive=True,
                batch_size=batch_size,
            )

            assert session.scalar(select(func.count()).select_from(XComModelV1)) == 0
            assert not any(
                table_name.startswith(ARCHIVE_TABLE_PREFIX)
                for table_name in _get_archived_table_names(["xcom_v1"], session)
            )

    @pytest.mark.parametrize(
        ("batch_size", "clean_before_days", "expected_found_line", "expected_delete_lines"),
        [
            pytest.param(
                None,
                5,
                "Found 5 rows in table dag_run meeting deletion criteria.",
                [
                    "Performing Delete from dag_run...",
                    "Deleted 5 rows from dag_run.",
                ],
                id="unbatched",
            ),
            pytest.param(
                2,
                5,
                "Found 5 rows in table dag_run meeting deletion criteria.",
                [
                    "Performing Delete from dag_run (batch 1, max 2 rows)...",
                    "Deleted 2 rows from dag_run (batch 1).",
                    "Performing Delete from dag_run (batch 2, max 2 rows)...",
                    "Deleted 2 rows from dag_run (batch 2).",
                    "Performing Delete from dag_run (batch 3, max 2 rows)...",
                    "Deleted 1 row from dag_run (batch 3).",
                ],
                id="batched",
            ),
            pytest.param(
                None,
                1,
                "Found 1 row in table dag_run meeting deletion criteria.",
                [
                    "Performing Delete from dag_run...",
                    "Deleted 1 row from dag_run.",
                ],
                id="singular",
            ),
        ],
    )
    def test_cleanup_progress_names_table(
        self, batch_size, clean_before_days, expected_found_line, expected_delete_lines, capsys
    ):
        base_date = pendulum.DateTime(2022, 1, 1, tzinfo=pendulum.timezone("UTC"))
        create_tis(base_date=base_date, num_tis=10)

        with create_session() as session:
            for name in _get_archived_table_names(["dag_run"], session):
                session.execute(text(f"DROP TABLE IF EXISTS {name}"))

            capsys.readouterr()
            _cleanup_table(
                **config_dict["dag_run"].__dict__,
                clean_before_timestamp=base_date.add(days=clean_before_days),
                dry_run=False,
                session=session,
                table_names=["dag_run"],
                skip_archive=False,
                batch_size=batch_size,
            )

        output_lines = capsys.readouterr().out.splitlines()
        assert expected_found_line in output_lines
        for line in expected_delete_lines:
            assert line in output_lines
        moving_lines = [line for line in output_lines if line.startswith("Moving data")]
        assert moving_lines
        assert all(
            line.startswith(f"Moving data from dag_run to table {ARCHIVE_TABLE_PREFIX}dag_run__")
            for line in moving_lines
        )
        assert output_lines[-1] == "Finished Performing Delete from dag_run"

    @patch("airflow.utils.db_cleanup._build_query", autospec=True)
    def test_cleanup_progress_uses_schema_qualified_table_name(self, build_query_mock, capsys):
        build_query_mock.return_value = select(literal(1))
        orm_model = Table("log", MetaData(), schema="audit")

        with create_session() as session:
            _cleanup_table(
                orm_model=orm_model,
                recency_column=None,
                keep_last=False,
                keep_last_filters=None,
                keep_last_group_by=None,
                clean_before_timestamp=pendulum.DateTime(2022, 1, 1, tzinfo=UTC),
                dry_run=True,
                session=session,
            )

        assert "Found 1 row in table audit.log meeting deletion criteria." in capsys.readouterr().out

    @pytest.mark.parametrize("skip_archive", [False, True])
    @pytest.mark.parametrize("batch_size", [None, 1])
    def test_dag_cleanup_preserves_never_started_task_instances(self, skip_archive, batch_size):
        base_date = pendulum.datetime(2022, 1, 1, tz="UTC")
        bundle_name = f"cleanup-{uuid4()}"
        pinned_dag_id = f"pinned-{uuid4()}"
        removable_dag_id = f"removable-{uuid4()}"
        with create_session() as session:
            session.add(DagBundleModel(name=bundle_name))
            session.flush()
            session.add_all(
                DagModel(
                    dag_id=dag_id,
                    bundle_name=bundle_name,
                    last_parsed_time=base_date,
                    is_paused=True,
                    is_stale=True,
                )
                for dag_id in (pinned_dag_id, removable_dag_id)
            )
            session.flush()
            versions = [
                DagVersion(
                    dag_id=dag_id,
                    version_number=number,
                    bundle_name=bundle_name,
                    created_at=base_date.add(minutes=number),
                    last_updated=base_date.add(minutes=number),
                )
                for dag_id in (pinned_dag_id, removable_dag_id)
                for number in (1, 2)
            ]
            session.add_all(versions)
            session.flush()
            pinned_version_id = versions[0].id
            dag_run = DagRun(pinned_dag_id, run_id="never-started", run_type=DagRunType.MANUAL)
            dag_run.state = "queued"
            dag_run.start_date = None
            ti = create_task_instance(
                PythonOperator(task_id="task", python_callable=print),
                run_id=dag_run.run_id,
                dag_version_id=pinned_version_id,
            )
            ti.dag_id = pinned_dag_id
            ti.state = None
            ti.start_date = None
            session.add_all([dag_run, ti])
            session.commit()
            ti_id = ti.id

            run_cleanup(
                clean_before_timestamp=base_date.add(days=10),
                table_names=["task_instance", "dag_run", "dag_version", "dag"],
                dry_run=False,
                confirm=False,
                skip_archive=skip_archive,
                batch_size=batch_size,
                session=session,
            )
            session.expire_all()
            assert set(session.scalars(select(DagModel.dag_id))) == {pinned_dag_id}
            assert session.get(DagVersion, pinned_version_id) is not None
            assert session.get(TaskInstance, ti_id).start_date is None
            assert session.scalar(select(DagRun).where(DagRun.dag_id == pinned_dag_id)).state == "queued"
            assert not session.scalars(select(DagVersion).where(DagVersion.dag_id == removable_dag_id)).all()
            archives = [
                name
                for name in _get_archived_table_names(["dag"], session)
                if name.startswith(f"{ARCHIVE_TABLE_PREFIX}dag__")
            ]
            assert len(archives) == (0 if skip_archive else 1)
            if archives:
                assert session.execute(text(f"SELECT dag_id FROM {archives[0]}")).scalars().all() == [
                    removable_dag_id
                ]

    @pytest.mark.parametrize("skip_archive", [False, True])
    @patch("airflow.utils.db_cleanup.reflect_tables", autospec=True)
    def test_dag_cleanup_rechecks_references_before_delete(self, mock_reflect, skip_archive):
        base_date = pendulum.datetime(2022, 1, 1, tz="UTC")
        bundle_name = f"cleanup-race-{uuid4()}"
        dag_id = f"cleanup-race-{uuid4()}"
        with create_session() as session:
            session.add(DagBundleModel(name=bundle_name))
            session.flush()
            session.add(DagModel(dag_id=dag_id, bundle_name=bundle_name, last_parsed_time=base_date))
            session.flush()
            version = DagVersion(dag_id=dag_id, version_number=1, bundle_name=bundle_name)
            session.add(version)
            session.commit()
            version_id = version.id
            raced = False

            def reflect_and_add_reference(tables, session, **kwargs):
                nonlocal raced
                # Reflection happens after candidate selection, immediately before DELETE.
                if not raced and tables[0] == "dag" and len(tables) == (1 if skip_archive else 2):
                    raced = True
                    dag_run = DagRun(dag_id, run_id="race", run_type=DagRunType.MANUAL)
                    ti = create_task_instance(
                        PythonOperator(task_id="task", python_callable=print),
                        run_id=dag_run.run_id,
                        dag_version_id=version_id,
                    )
                    ti.dag_id = dag_id
                    session.add_all([dag_run, ti])
                    session.commit()
                return reflect_tables(tables, session, **kwargs)

            mock_reflect.side_effect = reflect_and_add_reference
            _cleanup_table(
                **config_dict["dag"].__dict__,
                clean_before_timestamp=base_date.add(days=10),
                dry_run=False,
                skip_archive=skip_archive,
                batch_size=1,
                session=session,
            )
            session.expire_all()
            assert raced
            assert session.get(DagModel, dag_id) is not None
            assert session.get(DagVersion, version_id) is not None
            assert session.scalar(select(func.count()).select_from(TaskInstance)) == 1

    def test_dag_version_cleanup_skips_versions_pinned_by_task_instance(self):
        """db clean must skip dag_version rows still referenced by a task instance.

        ``task_instance.dag_version_id`` is ``ON DELETE RESTRICT``, so deleting a referenced
        ``dag_version`` fails the foreign key. Cleanup must skip those rows while still pruning
        genuinely orphaned older versions.
        """
        base_date = pendulum.DateTime(2022, 1, 1, tzinfo=pendulum.timezone("UTC"))
        bundle_name = f"testing-{uuid4()}"
        dag_id = f"test_dag_{uuid4()}"

        with create_session() as session:
            session.add(DagBundleModel(name=bundle_name))
            session.flush()
            session.add(DagModel(dag_id=dag_id, bundle_name=bundle_name))
            session.flush()

            pinned_old = DagVersion(
                dag_id=dag_id,
                version_number=1,
                bundle_name=bundle_name,
                created_at=base_date,
                last_updated=base_date,
            )
            orphan_old = DagVersion(
                dag_id=dag_id,
                version_number=2,
                bundle_name=bundle_name,
                created_at=base_date.add(minutes=1),
                last_updated=base_date.add(minutes=1),
            )
            latest = DagVersion(
                dag_id=dag_id,
                version_number=3,
                bundle_name=bundle_name,
                created_at=base_date.add(minutes=2),
                last_updated=base_date.add(minutes=2),
            )
            session.add_all([pinned_old, orphan_old, latest])
            session.flush()

            dag = DAG(dag_id=dag_id)
            dag_run = DagRun(dag_id, run_id="run-1", run_type=DagRunType.MANUAL, start_date=base_date)
            ti = create_task_instance(
                PythonOperator(task_id="dummy-task", python_callable=print),
                run_id=dag_run.run_id,
                dag_version_id=pinned_old.id,
            )
            ti.dag_id = dag.dag_id
            ti.start_date = base_date
            session.add_all([dag_run, ti])
            session.commit()

            pinned_id, orphan_id, latest_id = pinned_old.id, orphan_old.id, latest.id

            # Previously this raised an IntegrityError on the FK; it must now succeed.
            _cleanup_table(
                **config_dict["dag_version"].__dict__,
                clean_before_timestamp=base_date.add(days=10),
                dry_run=False,
                session=session,
                table_names=["dag_version"],
                skip_archive=True,
            )

            remaining = set(session.scalars(select(DagVersion.id).where(DagVersion.dag_id == dag_id)).all())

        assert pinned_id in remaining  # still referenced by a task instance -> skipped
        assert latest_id in remaining  # kept by keep_last
        assert orphan_id not in remaining  # old and unreferenced -> pruned

    @pytest.mark.parametrize(
        ("skip_archive", "extra_unreferenced", "expected_count"),
        [
            pytest.param(True, 0, None, id="direct-whole-batch-skipped"),
            pytest.param(True, 1, None, id="direct-partial-skip"),
            pytest.param(False, 0, "1 of 1", id="archive-whole-batch-skipped"),
            pytest.param(False, 1, "1 of 2", id="archive-partial-skip"),
        ],
    )
    def test_do_delete_skip_if_referenced_guards_against_race(
        self, skip_archive, extra_unreferenced, expected_count, cap_structlog
    ):
        """_do_delete must not issue a DELETE that violates an ON DELETE RESTRICT FK.

        Reproduces the real race: the dag_version row passes the SELECT filter and is
        selected, and only then does a task_instance referencing it appear. The
        skip_if_referenced guard must skip the row instead of failing with IntegrityError,
        and the loop must still drain because the next SELECT pass re-evaluates the same
        NOT EXISTS guard and excludes it.

        Parametrized over how many *unreferenced* rows share the pass, because the guard
        skipping part of a batch is not the same as it skipping all of it.  The archive has
        already committed a copy of every row the SELECT found, so a skipped row is both
        archived and still live and must be reported either way. The direct-delete path
        instead re-evaluates the selection inside the DELETE and never copies the row.
        """
        from airflow.utils.db import reflect_tables

        base_date = pendulum.DateTime(2020, 1, 1, tzinfo=pendulum.timezone("UTC"))
        bundle_name = f"race-test-{uuid4()}"
        dag_id = f"race_dag_{uuid4()}"

        with create_session() as session:
            session.add(DagBundleModel(name=bundle_name))
            session.flush()
            session.add(DagModel(dag_id=dag_id, bundle_name=bundle_name))
            session.flush()

            # The first is the row the race pins mid-pass; any extras are unreferenced and
            # must still be deleted in the same pass, which is what makes the skip partial.
            eligible = [
                DagVersion(
                    dag_id=dag_id,
                    version_number=n + 1,
                    bundle_name=bundle_name,
                    created_at=base_date.add(minutes=n),
                    last_updated=base_date.add(minutes=n),
                )
                for n in range(1 + extra_unreferenced)
            ]
            # dag_version is keep_last per dag_id, so the newest version is always the
            # keep_last survivor and is never eligible for deletion.  It is what leaves
            # the versions above as deletion candidates.
            latest = DagVersion(
                dag_id=dag_id,
                version_number=len(eligible) + 1,
                bundle_name=bundle_name,
                created_at=base_date.add(minutes=len(eligible)),
                last_updated=base_date.add(minutes=len(eligible)),
            )
            session.add_all([*eligible, latest])
            session.flush()
            raced_old_id = eligible[0].id
            unreferenced_ids = {version.id for version in eligible[1:]}
            latest_id = latest.id

            # Query built while nothing references raced_old, so the first SELECT pass
            # returns it.
            cfg = config_dict["dag_version"]
            query = _build_query(
                **cfg.__dict__,
                clean_before_timestamp=base_date.add(days=10),
                session=session,
            )

            dag_run = DagRun(dag_id, run_id="race-run", run_type=DagRunType.MANUAL, start_date=base_date)
            ti = create_task_instance(
                PythonOperator(task_id="dummy-task", python_callable=print),
                run_id=dag_run.run_id,
                dag_version_id=raced_old_id,
            )
            ti.dag_id = dag_id
            ti.start_date = base_date

            raced = False

            def reflect_and_race(tables, session, **kwargs):
                nonlocal raced
                direct_delete_seam = skip_archive and tables == ["dag_version"]
                archive_delete_seam = not skip_archive and len(tables) == 2
                if not raced and (direct_delete_seam or archive_delete_seam):
                    raced = True
                    session.add_all([dag_run, ti])
                    session.commit()
                return reflect_tables(tables, session, **kwargs)

            with patch("airflow.utils.db_cleanup.reflect_tables", side_effect=reflect_and_race):
                _do_delete(
                    query=query,
                    orm_model=cfg.orm_model,
                    skip_archive=skip_archive,
                    session=session,
                    batch_size=None,
                    skip_if_referenced=cfg.skip_if_referenced,
                    referenced_pk_column=cfg.referenced_pk_column,
                )

            remaining = set(session.scalars(select(DagVersion.id).where(DagVersion.dag_id == dag_id)).all())

        assert raced, "the TI was never inserted mid-pass; the race was not reproduced"
        assert raced_old_id in remaining, "dag_version referenced by a task_instance must not be deleted"
        assert latest_id in remaining, "the keep_last survivor must not be deleted"
        assert not unreferenced_ids & remaining, "unreferenced dag_versions must still be deleted"
        if expected_count is not None:
            # The count distinguishes a partial skip from a whole-batch one. The partial
            # case is what a ``deleted == 0`` condition stays silent for.
            assert {
                "event": re.compile(rf"{expected_count} rows from dag_version are still referenced"),
                "log_level": "warning",
            } in cap_structlog, cap_structlog.entries

    def test_table_config_skip_if_referenced_requires_pk_column(self):
        """A misconfigured skip_if_referenced (pk not in columns) must fail fast at construction."""
        with pytest.raises(ValueError, match="referenced_pk_column"):
            _TableConfig(
                table_name="dag_version",
                recency_column_name="created_at",
                dag_id_column_name="dag_id",
                skip_if_referenced=[("task_instance", "dag_version_id")],
                # "id" intentionally omitted from extra_columns
            )

    def test_table_config_rejects_both_dag_id_column_and_scope(self):
        """A table reaches its Dag one way or the other, so naming both ways must fail fast."""
        with pytest.raises(ValueError, match="both dag_id_column_name and"):
            _TableConfig(
                table_name="deadline",
                recency_column_name="deadline_time",
                dag_id_column_name="dag_id",
                dag_id_scope=_IndirectDagScope(fk_column="dagrun_id", referenced_table="dag_run"),
                # present, so this fails on the conflict rather than on a missing fk_column
                extra_columns=["dagrun_id"],
            )

    def test_table_config_dag_id_scope_requires_fk_column(self):
        """A dag_id_scope whose fk_column is not selected must fail fast at construction."""
        with pytest.raises(ValueError, match="fk_column"):
            _TableConfig(
                table_name="deadline",
                recency_column_name="deadline_time",
                dag_id_scope=_IndirectDagScope(fk_column="dagrun_id", referenced_table="dag_run"),
                # "dagrun_id" intentionally omitted from extra_columns
            )

    def test_do_delete_checks_batch_existence_without_counting_rows(self):
        session = MagicMock(spec=Session)
        session.get_bind.return_value.dialect.name = "sqlite"
        session.scalars.return_value.one.return_value = False
        _, source_table, _, query = _build_do_delete_test_objects()

        _do_delete(
            query=query,
            orm_model=source_table,
            skip_archive=False,
            session=session,
            batch_size=100,
        )

        existence_query = session.scalars.call_args.args[0]
        compiled_query = str(existence_query.compile()).lower()
        assert "exists" in compiled_query
        assert "count(" not in compiled_query
        session.execute.assert_not_called()

    @patch("airflow.utils.db_cleanup.reflect_tables", autospec=True)
    def test_do_delete_reflects_direct_source_once_across_batches(self, reflect_tables_mock):
        session = MagicMock(spec=Session)
        session.get_bind.return_value.dialect.name = "sqlite"
        session.scalars.return_value.one.side_effect = [True, True, False]
        metadata, source_table, _, query = _build_do_delete_test_objects()
        reflect_tables_mock.return_value = metadata

        _do_delete(
            query=query,
            orm_model=source_table,
            skip_archive=True,
            session=session,
            batch_size=100,
        )

        reflect_tables_mock.assert_called_once_with(["dag_version"], session)
        assert session.commit.call_count == 2

    def test_do_delete_directly_rolls_back_on_failure(self):
        session = MagicMock(spec=Session)
        session.get_bind.return_value.dialect.name = "mysql"
        session.scalars.return_value.one.return_value = 1

        metadata, source_table, _target_table, query = _build_do_delete_test_objects()
        delete_failure = IntegrityError("DELETE FROM dag_version", {}, Exception("fk violation"))
        session.execute.side_effect = delete_failure

        with patch("airflow.utils.db_cleanup.reflect_tables", return_value=metadata):
            with pytest.raises(IntegrityError) as exc_info:
                _do_delete(
                    query=query,
                    orm_model=source_table,
                    skip_archive=True,
                    session=session,
                    batch_size=None,
                )

        assert exc_info.value is delete_failure
        session.rollback.assert_called_once_with()
        assert session.get_bind.call_count == 1

    def test_do_delete_propagates_original_error_when_rollback_fails(self):
        session = MagicMock(spec=Session)
        session.get_bind.return_value.dialect.name = "mysql"
        session.scalars.return_value.one.return_value = 1

        metadata, source_table, _target_table, query = _build_do_delete_test_objects()
        delete_failure = IntegrityError("DELETE FROM dag_version", {}, Exception("fk violation"))
        session.execute.side_effect = delete_failure
        session.rollback.side_effect = OperationalError("ROLLBACK", {}, Exception("connection lost"))

        with patch("airflow.utils.db_cleanup.reflect_tables", return_value=metadata):
            with pytest.raises(IntegrityError) as exc_info:
                _do_delete(
                    query=query,
                    orm_model=source_table,
                    skip_archive=True,
                    session=session,
                    batch_size=None,
                )

        assert exc_info.value is delete_failure
        session.rollback.assert_called_once_with()

    @pytest.mark.parametrize(
        ("skip_archive", "expected_commit_count"),
        [pytest.param(True, 1, id="skip_archive"), pytest.param(False, 2, id="keep_archive")],
    )
    def test_do_delete_success_does_not_call_rollback(self, skip_archive, expected_commit_count):
        session = MagicMock(spec=Session)
        session.get_bind.return_value.dialect.name = "mysql"
        session.scalars.return_value.one.side_effect = [1, 0]
        if skip_archive:
            session.execute.side_effect = [MagicMock(rowcount=1)]
        else:
            session.execute.side_effect = [None, None, MagicMock(rowcount=1)]

        metadata, source_table, _target_table, query = _build_do_delete_test_objects()

        with (
            patch("airflow.utils.db_cleanup.reflect_tables", return_value=metadata),
            patch("airflow.utils.db_cleanup.timezone.utcnow", return_value=_delete_test_timestamp()),
        ):
            _do_delete(
                query=query,
                orm_model=source_table,
                skip_archive=skip_archive,
                session=session,
                batch_size=None,
            )

        session.rollback.assert_not_called()
        assert session.commit.call_count == expected_commit_count
        session.connection.assert_not_called()

    @patch("airflow.utils.db_cleanup.reflect_tables")
    def test_skip_archive_failure_does_not_create_archive_table(self, reflect_tables_mock):
        reflect_tables_mock.side_effect = SQLAlchemyError("Deletion failed")
        base_date = pendulum.DateTime(2022, 1, 1, tzinfo=pendulum.timezone("UTC"))
        num_tis = 10
        create_tis(
            base_date=base_date,
            num_tis=num_tis,
        )
        try:
            with create_session() as session:
                # cleanup any existing archived tables
                for name in _get_archived_table_names(["dag_run"], session):
                    session.execute(text(f"DROP TABLE IF EXISTS {name}"))
                clean_before_date = base_date.add(days=5)
                _cleanup_table(
                    **config_dict["dag_run"].__dict__,
                    clean_before_timestamp=clean_before_date,
                    dry_run=False,
                    session=session,
                    table_names=["dag_run"],
                    skip_archive=True,
                )
        except SQLAlchemyError:
            pass
        archived_table_names = _get_archived_table_names(["dag_run"], session)
        assert len(archived_table_names) == 0

    @pytest.mark.backend("mysql")
    def test_db_clean_does_not_deadlock_on_fk_violation_mysql(self):
        clean_before_date = _create_pinned_dag_version_cleanup_data(
            base_date=pendulum.DateTime(2022, 1, 1, tzinfo=pendulum.timezone("UTC"))
        )
        timeout_seconds = 15
        finished = threading.Event()
        result: dict[str, BaseException] = {}

        def cleanup_in_thread():
            try:
                with create_session() as session:
                    _cleanup_table(
                        **_dag_version_config_without_row_exclusion(),
                        clean_before_timestamp=clean_before_date,
                        dry_run=False,
                        session=session,
                        table_names=["dag_version"],
                        skip_archive=True,
                    )
            except BaseException as exc:
                result["exception"] = exc
            finally:
                finished.set()

        worker = threading.Thread(target=cleanup_in_thread, daemon=True)
        start_time = time.monotonic()
        worker.start()

        assert finished.wait(timeout_seconds), (
            "dag_version cleanup timed out after "
            f"{time.monotonic() - start_time:.2f} seconds waiting for the FK violation to surface"
        )

        worker.join(timeout=1)
        assert not worker.is_alive()
        assert isinstance(result.get("exception"), IntegrityError)

        with create_session() as session:
            assert _get_dag_version_archive_table_names(session=session) == []

    @pytest.mark.backend("postgres")
    def test_db_clean_failure_path_does_not_break_postgres(self):
        clean_before_date = _create_pinned_dag_version_cleanup_data(
            base_date=pendulum.DateTime(2022, 1, 1, tzinfo=pendulum.timezone("UTC"))
        )

        with pytest.raises(IntegrityError):
            with create_session() as session:
                _cleanup_table(
                    **_dag_version_config_without_row_exclusion(),
                    clean_before_timestamp=clean_before_date,
                    dry_run=False,
                    session=session,
                    table_names=["dag_version"],
                    skip_archive=True,
                )

        with create_session() as session:
            assert _get_dag_version_archive_table_names(session=session) == []

    def test_no_models_missing(self):
        """
        1. Verify that for all tables in `airflow.models`, we either have them enabled in db cleanup,
        or documented in the exclusion list in this test.
        2. Verify that no table is enabled for db cleanup and also in exclusion list.
        """
        import pkgutil

        import airflow.models

        # Walk the package's own __path__ rather than rebuilding it from this file's
        # location: a path guessed relative to the test resolves to nothing once the
        # sources move, leaving the assertions below with an empty set to check.
        mods = [f"airflow.models.{name}" for _, name, _ in pkgutil.iter_modules(airflow.models.__path__)]

        all_models = {}
        for mod_name in mods:
            mod = import_module(mod_name)

            for class_ in mod.__dict__.values():
                if isinstance(class_, DeclarativeMeta):
                    with suppress(AttributeError):
                        all_models.update({class_.__tablename__: class_})
        exclusion_list = {
            "backfill",  # todo: AIP-78
            "backfill_dag_run",  # todo: AIP-78
            "ab_user",
            "variable",  # leave alone
            "asset_active",  # not good way to know if "stale"
            "asset",  # not good way to know if "stale"
            "asset_alias",  # not good way to know if "stale"
            "serialized_dag",  # handled through FK to Dag
            "log_template",  # not a significant source of data; age not indicative of staleness
            "dag_tag",  # not a significant source of data; age not indicative of staleness,
            "dag_owner_attributes",  # not a significant source of data; age not indicative of staleness,
            "dag_code",  # self-maintaining
            "dag_warning",  # self-maintaining
            "connection",  # leave alone
            "slot_pool",  # leave alone
            "dag_schedule_asset_reference",  # leave alone for now
            "dag_schedule_asset_alias_reference",  # leave alone for now
            "dag_schedule_asset_name_reference",  # leave alone for now
            "dag_schedule_asset_uri_reference",  # leave alone for now
            "task_outlet_asset_reference",  # leave alone for now
            "asset_dag_run_queue",  # self-managed
            "asset_event_dag_run",  # foreign keys
            "task_instance_note",  # foreign keys
            "dag_run_note",  # foreign keys
            "dag_priority_parsing_request",  # Records are purged once per DAG Processing loop, not a
            # significant source of data.
            "dag_bundle",  # leave alone - not appropriate for cleanup
            "dag_bundle_manifest_ref",  # leave alone - one row per bundle, replaced in place
            "team",  # leave alone - team configuration, not run data
            # leave alone - per-asset key/value state, upserted in place (PK is asset_id+key),
            # so it is bounded and current, not accumulating history; removed with its asset
            "asset_state_store",
            # Purged indirectly: each of these hangs off a cleaned table by an
            # ON DELETE CASCADE foreign key, so the rows go when the parent does.
            # cascade from dag_run once the partition run has fired; while it is still
            # pending its created_dag_run_id is NULL, so those rows are not cleaned
            "asset_partition_dag_run",
            "asset_watcher",  # cascade from trigger
            "dag_favorite",  # cascade from dag
            "dag_processor_publication_receipt",  # cascade from job
            "dag_processor_work_claim",  # cascade from job
            "deadline_alert",  # cascade from serialized_dag, which cascades from dag_version
            "dynamic_region",  # cascade from dag_run; archived with it, never aged out on its own
            "hitl_detail",  # cascade from task_instance
            "hitl_detail_history",  # cascade from task_instance_history
            "job_team",  # cascade from job
            "legacy_task_data_owner",  # cascade from task_instance
            "rtif_v1",  # cascade from legacy_task_data_owner
            "rtif_v2",  # cascade from task_instance
            "task_inlet_asset_reference",  # cascade from dag
        }

        from airflow.utils.db_cleanup import config_dict

        print(f"all_models={set(all_models)}")
        print(f"excl+conf={exclusion_list.union(config_dict)}")
        # Without this the two assertions below hold trivially for an empty set,
        # which is how a table can go unnoticed by this check for several releases.
        assert all_models, "discovered no models, so this check would pass vacuously"
        assert set(all_models) - exclusion_list.union(config_dict) == set()
        assert exclusion_list.isdisjoint(config_dict)

    def test_dag_id_column_name_matches_schema(self):
        """
        Regression guard: every dag_id_column_name in config_dict must be an actual column in its
        database table, so that --dag-ids filtering never raises UndefinedColumn.
        """
        with create_session() as session:
            insp = inspect(session.bind)
            existing_tables = set(insp.get_table_names())
            for table_name, cfg in config_dict.items():
                if cfg.dag_id_column_name is None or table_name not in existing_tables:
                    continue
                db_columns = {col["name"] for col in insp.get_columns(table_name)}
                assert cfg.dag_id_column_name in db_columns, (
                    f"config_dict[{table_name!r}].dag_id_column_name={cfg.dag_id_column_name!r} "
                    f"is not a column of table {table_name!r} in the database"
                )

    @pytest.mark.parametrize(
        ("dag_ids", "exclude_dag_ids"),
        [
            pytest.param(None, None, id="unfiltered"),
            pytest.param(["some_dag"], None, id="include"),
            pytest.param(None, ["some_dag"], id="exclude"),
            pytest.param(["some_dag"], ["other_dag"], id="include_and_exclude"),
        ],
    )
    def test_no_failure_warnings(self, dag_ids, exclude_dag_ids):
        """
        Ensure every table we have configured (and that is present in the db) can be cleaned successfully.
        For example, this checks that the recency column is actually a column.

        The Dag-scoped parametrizations matter as much as the unfiltered one: the Dag filter is the
        only thing that dereferences ``dag_id_column_name`` / ``dag_id_scope``, so a config naming a
        column a migration has dropped compiles fine without them. Three tables drifted that way
        across 3.0.0 and 3.1.0 before this was covered.
        """
        with patch("airflow.utils.db_cleanup.logger") as mock_logger:
            run_cleanup(
                clean_before_timestamp=timezone.utcnow(),
                dag_ids=dag_ids,
                exclude_dag_ids=exclude_dag_ids,
                dry_run=True,
            )
            for call in mock_logger.warning.call_args_list:
                assert "Encountered error when attempting to clean table" not in str(call)

        # Lets check we have the right error message just in case
        with (
            patch("airflow.utils.db_cleanup.logger") as mock_logger,
            patch("airflow.utils.db_cleanup._cleanup_table", side_effect=OperationalError("oops", {}, None)),
        ):
            run_cleanup(clean_before_timestamp=timezone.utcnow(), table_names=["task_instance"], dry_run=True)
            mock_logger.warning.assert_any_call(
                "Encountered error when attempting to clean table '%s'. ", "task_instance"
            )

    @pytest.mark.parametrize(
        "drop_archive",
        [True, False],
    )
    @patch("airflow.utils.db_cleanup._dump_table_to_file")
    @patch("airflow.utils.db_cleanup._confirm_drop_archives")
    @patch("airflow.utils.db_cleanup.inspect")
    def test_confirm_drop_called_when_drop_archives_is_true_and_archive_exists(
        self, inspect_mock, confirm_drop_mock, _dump_table_to_file_mock, drop_archive
    ):
        """Test that drop confirmation input is called when appropriate"""
        inspector = inspect_mock.return_value
        inspector.get_table_names.return_value = [f"{ARCHIVE_TABLE_PREFIX}dag_run__233"]
        export_archived_records(
            export_format="csv", output_path="path", drop_archives=drop_archive, session=MagicMock()
        )
        if drop_archive:
            confirm_drop_mock.assert_called()
        else:
            confirm_drop_mock.assert_not_called()

    @pytest.mark.parametrize(
        "tables",
        [
            ["table1", "table2"],
            ["table1", "table2", "table3"],
            ["table1", "table2", "table3", "table4"],
        ],
    )
    @patch("airflow.utils.db_cleanup.ask_yesno")
    def test_confirm_drop_archives(self, mock_ask_yesno, tables):
        expected = (
            f"You have requested that we drop the following archived tables: {', '.join(tables)}.\n"
            "This is irreversible. Consider backing up the tables first."
        )
        if len(tables) > 3:
            expected = (
                f"You have requested that we drop {len(tables)} archived tables prefixed with "
                f"_airflow_deleted__.\n"
                "This is irreversible. Consider backing up the tables first.\n"
            )
            for table_name in tables:
                expected += f"\n  {table_name}"

        mock_ask_yesno.return_value = True
        with (
            patch("sys.stdout", new=StringIO()) as fake_out,
            patch("builtins.input", side_effect=["drop archived tables"]),
        ):
            _confirm_drop_archives(tables=tables)
            output = fake_out.getvalue().strip()

        assert output == expected

    def test_user_did_not_confirm(self):
        tables = ["table1", "table2"]
        with (
            pytest.raises(SystemExit) as cm,
            patch("builtins.input", side_effect=["not drop archived tables"]),
        ):
            _confirm_drop_archives(tables=tables)
        assert str(cm.value) == "User did not confirm; exiting."

    @pytest.mark.parametrize("drop_archive", [True, False])
    @patch("airflow.utils.db_cleanup._dump_table_to_file")
    @patch("airflow.utils.db_cleanup.inspect")
    @patch("builtins.input", side_effect=["drop archived tables"])
    def test_export_archived_records_only_archived_tables(
        self, mock_input, inspect_mock, dump_mock, caplog, drop_archive
    ):
        """Test export_archived_records and show that only tables with the archive prefix are exported."""
        session_mock = MagicMock()
        inspector = inspect_mock.return_value
        inspector.get_table_names.return_value = [f"{ARCHIVE_TABLE_PREFIX}dag_run__233", "task_instance"]
        export_archived_records(
            export_format="csv", output_path="path", drop_archives=drop_archive, session=session_mock
        )
        dump_mock.assert_called_once_with(
            target_table=f"{ARCHIVE_TABLE_PREFIX}dag_run__233",
            file_path=f"path/{ARCHIVE_TABLE_PREFIX}dag_run__233.csv",
            export_format="csv",
            session=session_mock,
        )
        assert f"Exporting table {ARCHIVE_TABLE_PREFIX}dag_run__233" in caplog.text

        if drop_archive:
            assert "Total exported tables: 1, Total dropped tables: 1" in caplog.text
        else:
            assert "Total exported tables: 1, Total dropped tables: 0" in caplog.text

    @pytest.mark.parametrize("drop_archive", [True, False])
    @patch("airflow.utils.db_cleanup._dump_table_to_file")
    @patch("airflow.utils.db_cleanup.inspect")
    @patch("airflow.utils.db_cleanup._confirm_drop_archives")
    @patch("builtins.input", side_effect=["drop archived tables"])
    def test_export_archived_no_confirm_if_no_tables(
        self, mock_input, mock_confirm, inspect_mock, dump_mock, caplog, drop_archive
    ):
        """Test no confirmation if no archived tables found"""
        session_mock = MagicMock()
        inspector = inspect_mock.return_value
        # No tables with the archive prefix
        inspector.get_table_names.return_value = ["dag_run", "task_instance"]
        export_archived_records(
            export_format="csv", output_path="path", drop_archives=drop_archive, session=session_mock
        )
        mock_confirm.assert_not_called()
        dump_mock.assert_not_called()
        assert "Total exported tables: 0, Total dropped tables: 0" in caplog.text

    @patch("airflow.utils.db_cleanup.csv")
    def test_dump_table_to_file_function_for_csv(self, mock_csv):
        mockopen = mock_open()
        mock_cursor = MagicMock()
        mock_session = MagicMock()
        mock_session.execute.return_value = mock_cursor
        mock_cursor.keys.return_value = ["test-col-1", "test-col-2"]
        mock_cursor.fetchmany.side_effect = [
            [("testval-1.1", "testval-1.2"), ("testval-2.1", "testval-2.2")],
            [],
        ]
        with patch("airflow.utils.db_cleanup.open", mockopen, create=True):
            _dump_table_to_file(
                target_table="mytable", file_path="dags/myfile.csv", export_format="csv", session=mock_session
            )
            mockopen.assert_called_once_with("dags/myfile.csv", "w")
            writer = mock_csv.writer
            writer.assert_called_once()
            writer.return_value.writerow.assert_called_once_with(["test-col-1", "test-col-2"])
            writer.return_value.writerows.assert_called_once_with(
                [("testval-1.1", "testval-1.2"), ("testval-2.1", "testval-2.2")]
            )

    def test_dump_table_to_file_raises_if_format_not_supported(self):
        with pytest.raises(AirflowException) as exc_info:
            _dump_table_to_file(
                target_table="mytable",
                file_path="dags/myfile.json",
                export_format="json",
                session=MagicMock(),
            )
        assert "Export format json is not supported" in str(exc_info.value)

    @pytest.mark.parametrize("tables", [["log", "dag"], ["dag_run", "task_instance"]])
    @patch("airflow.utils.db_cleanup._confirm_drop_archives")
    @patch("airflow.utils.db_cleanup.inspect")
    def test_drop_archived_tables_no_confirm_if_no_archived_tables(
        self, inspect_mock, mock_confirm, tables, caplog
    ):
        """
        Test no confirmation if no archived tables found.
        Archived tables starts with a prefix defined in ARCHIVE_TABLE_PREFIX.
        """
        inspector = inspect_mock.return_value
        inspector.get_table_names.return_value = tables
        drop_archived_tables(tables, needs_confirm=True, session=MagicMock())
        mock_confirm.assert_not_called()
        assert "Total dropped tables: 0" in caplog.text

    @pytest.mark.parametrize("confirm", [True, False])
    @patch("airflow.utils.db_cleanup.inspect")
    @patch("airflow.utils.db_cleanup._confirm_drop_archives")
    @patch("builtins.input", side_effect=["drop archived tables"])
    def test_drop_archived_tables(self, mock_input, confirm_mock, inspect_mock, caplog, confirm):
        """Test drop_archived_tables"""
        archived_table = f"{ARCHIVE_TABLE_PREFIX}dag_run__233"
        normal_table = "dag_run"
        inspector = inspect_mock.return_value
        inspector.get_table_names.return_value = [archived_table, normal_table]
        drop_archived_tables([normal_table], needs_confirm=confirm, session=MagicMock())
        assert f"Dropping archived table {archived_table}" in caplog.text
        assert f"Dropping archived table {normal_table}" not in caplog.text
        assert "Total dropped tables: 1" in caplog.text
        if confirm:
            confirm_mock.assert_called()
        else:
            confirm_mock.assert_not_called()

    @patch(
        "airflow.utils.db_cleanup._cleanup_table",
        side_effect=OperationalError("", {}, Exception("mock db error")),
    )
    def test_error_on_cleanup_failure_raises_when_flag_set(self, cleanup_table_mock):
        """When error_on_cleanup_failure=True and a table fails, RuntimeError should be raised."""
        with patch("airflow.utils.db_cleanup.logger") as mock_logger:
            with pytest.raises(RuntimeError, match="airflow db clean encountered errors"):
                run_cleanup(
                    clean_before_timestamp=None,
                    table_names=["log"],
                    dry_run=False,
                    verbose=False,
                    confirm=False,
                    error_on_cleanup_failure=True,
                )

            mock_logger.warning.assert_any_call(
                "Encountered error when attempting to clean table '%s'. ", "log"
            )
            assert (
                "The following tables were not cleaned due to errors: %s. Check the logs above for details.",
                ["log"],
            ) not in [call.args for call in mock_logger.warning.call_args_list]

    @patch(
        "airflow.utils.db_cleanup._cleanup_table",
        side_effect=OperationalError("", {}, Exception("mock db error")),
    )
    def test_error_on_cleanup_failure_no_raise_by_default(self, cleanup_table_mock):
        """When error_on_cleanup_failure=False (default) and a table fails, no exception is raised."""
        with patch("airflow.utils.db_cleanup.logger") as mock_logger:
            run_cleanup(
                clean_before_timestamp=None,
                table_names=["log"],
                dry_run=False,
                verbose=False,
                confirm=False,
                error_on_cleanup_failure=False,
            )
            mock_logger.warning.assert_any_call(
                "The following tables were not cleaned due to errors: %s. Check the logs above for details.",
                ["log"],
            )

    @patch(
        "airflow.utils.db_cleanup._cleanup_table",
        side_effect=OperationalError("", {}, Exception("mock db error")),
    )
    def test_error_on_cleanup_failure_lists_failed_tables_in_warning(self, cleanup_table_mock):
        """A warning naming the failed tables is emitted when error_on_cleanup_failure is not set."""
        with patch("airflow.utils.db_cleanup.logger") as mock_logger:
            run_cleanup(
                clean_before_timestamp=None,
                table_names=["log"],
                dry_run=False,
                verbose=False,
                confirm=False,
            )
            mock_logger.warning.assert_any_call(
                "The following tables were not cleaned due to errors: %s. Check the logs above for details.",
                ["log"],
            )

    @patch("airflow.utils.db_cleanup._cleanup_table")
    def test_error_on_cleanup_failure_propagated_from_run_cleanup(self, cleanup_table_mock):
        """Ensure error_on_cleanup_failure is accepted by run_cleanup without errors when no failures occur."""
        run_cleanup(
            clean_before_timestamp=None,
            table_names=["log"],
            dry_run=False,
            verbose=False,
            confirm=False,
            error_on_cleanup_failure=True,
        )
        cleanup_table_mock.assert_called_once()

    @pytest.mark.parametrize(
        ("parent", "dry_run", "skip_archive"),
        [
            pytest.param("task_instance", False, False, id="task_instance"),
            pytest.param("dag_run", False, False, id="dag_run"),
            pytest.param("task_instance", True, False, id="dry_run"),
            pytest.param("task_instance", False, True, id="skip_archive"),
        ],
    )
    @pytest.mark.execution_timeout(10)
    def test_cleanup_archives_owned_data_newer_than_parent_cutoff(
        self, ownership_session, parent, dry_run, skip_archive
    ):
        session = ownership_session
        session.execute(
            sa.update(TaskInstance).values(start_date=NOW).execution_options(include_all_attempts=True)
        )
        XComModel.set_for_attempt(task_instance_id=CURRENT_ID, key="new", value=123, session=session)
        session.execute(sa.update(XComModelV2).values(timestamp=NOW + timedelta(days=30)))
        session.execute(
            sa.text("UPDATE xcom_v1 SET timestamp = :future"), {"future": NOW + timedelta(days=30)}
        )
        session.commit()
        owned_tables = [
            "task_instance",
            "xcom_v1",
            "xcom_v2",
            "rtif_v1",
            "legacy_task_data_owner",
            "task_reschedule",
            "task_instance_note",
            "hitl_detail",
        ]
        rows = {
            name: [dict(row) for row in session.execute(sa.text(f"SELECT * FROM {name}")).mappings()]
            for name in owned_tables
        }

        run_cleanup(
            clean_before_timestamp=NOW + timedelta(days=1),
            table_names=[parent],
            dry_run=dry_run,
            skip_archive=skip_archive,
            confirm=False,
            session=session,
            error_on_cleanup_failure=True,
        )

        archived = not (dry_run or skip_archive)
        archive_names = _get_archived_table_names([parent], session)
        for name, expected in rows.items():
            assert session.scalar(sa.text(f"SELECT count(*) FROM {name}")) == (
                len(expected) if dry_run else 0
            )
            archives = [
                archive for archive in archive_names if archive.startswith(f"{ARCHIVE_TABLE_PREFIX}{name}__")
            ]
            archived_rows = [
                dict(row)
                for archive in archives
                for row in session.execute(sa.text(f"SELECT * FROM {archive}")).mappings()
            ]
            assert sorted(archived_rows, key=repr) == sorted(expected if archived else [], key=repr), (
                name,
                archives,
            )
            if not archived:
                assert archives == []

    @pytest.mark.execution_timeout(10)
    def test_cleanup_reuses_child_archives_across_parent_batches(self, ownership_session):
        session = ownership_session
        session.execute(
            sa.update(TaskInstance).values(start_date=NOW).execution_options(include_all_attempts=True)
        )
        for attempt in session.scalars(sa.select(TaskInstance)):
            XComModel.set_for_attempt(
                task_instance_id=attempt.id, key="per_attempt", value=str(attempt.id), session=session
            )
        session.commit()
        expected = {
            name: session.scalar(sa.text(f"SELECT count(*) FROM {name}"))
            for name in ("xcom_v1", "xcom_v2", "rtif_v1", "legacy_task_data_owner")
        }

        run_cleanup(
            clean_before_timestamp=NOW + timedelta(days=1),
            table_names=["task_instance"],
            batch_size=1,
            confirm=False,
            session=session,
            error_on_cleanup_failure=True,
        )

        archives = _get_archived_table_names(["task_instance"], session)
        parent_archives = [
            archive for archive in archives if archive.startswith(f"{ARCHIVE_TABLE_PREFIX}task_instance__")
        ]
        assert len(parent_archives) == 2
        for name, count in expected.items():
            child_archives = [
                archive
                for archive in archives
                if archive.startswith(f"{ARCHIVE_TABLE_PREFIX}{name}__")
                and re.fullmatch(r"[0-9a-f]{16}", archive.rsplit("__", 1)[-1])
            ]
            assert len(child_archives) == 1
            all_archives = [
                archive for archive in archives if archive.startswith(f"{ARCHIVE_TABLE_PREFIX}{name}__")
            ]
            assert (
                sum(
                    session.scalar(sa.select(sa.func.count()).select_from(sa.table(archive)))
                    for archive in all_archives
                )
                == count
            )

    @pytest.mark.execution_timeout(10)
    def test_dag_run_cleanup_archives_its_regions(self, ownership_session):
        session = ownership_session
        region_id = uuid4()
        session.execute(
            sa.insert(DynamicRegion).values(
                id=region_id,
                dag_id=COORDINATES["dag_id"],
                run_id=COORDINATES["run_id"],
                node_id="loop",
                family_root_id=region_id,
                path=b"",
                created_at=NOW - timedelta(days=100),
            )
        )
        session.execute(sa.update(TaskInstance).values(region_id=region_id))
        session.commit()

        run_cleanup(
            clean_before_timestamp=NOW + timedelta(days=1),
            table_names=["dag_run"],
            confirm=False,
            session=session,
            error_on_cleanup_failure=True,
        )

        assert session.scalar(sa.select(sa.func.count()).select_from(DynamicRegion)) == 0
        archived = [
            archive
            for archive in _get_archived_table_names(["dag_run"], session)
            if archive.startswith(f"{ARCHIVE_TABLE_PREFIX}dynamic_region__")
        ]
        archived_ids = [
            row[0]
            for archive in archived
            for row in session.execute(sa.text(f"SELECT id FROM {archive}").columns(id=CompactUUID()))
        ]
        assert archived_ids == [region_id]

    @pytest.mark.parametrize("include", [True, False])
    @pytest.mark.execution_timeout(10)
    def test_cleanup_scopes_attempt_cascade_to_selected_dag(self, ownership_session, include):
        session = ownership_session
        other_id = uuid4()
        session.execute(
            table(session.connection(), "dag_run")
            .insert()
            .values(
                id=42,
                dag_id="other",
                run_id="manual",
                run_type="manual",
                run_after=NOW,
                state="success",
                start_date=NOW,
            )
        )
        session.execute(
            table(session.connection(), "task_instance", "id")
            .insert()
            .values(
                id=other_id,
                dag_id="other",
                task_id="task",
                run_id="manual",
                region_index=-1,
                state="success",
                try_number=1,
                working_set=True,
                pool="default_pool",
                pool_slots=1,
                start_date=NOW,
            )
        )
        session.execute(sa.update(TaskInstance).where(TaskInstance.id == CURRENT_ID).values(start_date=NOW))
        for attempt_id in (CURRENT_ID, other_id):
            XComModel.set_for_attempt(task_instance_id=attempt_id, key="new", value=123, session=session)
        session.commit()

        run_cleanup(
            clean_before_timestamp=NOW + timedelta(days=1),
            table_names=["dag_run"],
            dag_ids=["ownership"] if include else None,
            exclude_dag_ids=None if include else ["other"],
            confirm=False,
            session=session,
            error_on_cleanup_failure=True,
        )

        assert (
            session.scalar(
                sa.select(sa.func.count()).select_from(TaskInstance).where(TaskInstance.id == CURRENT_ID)
            )
            == 0
        )
        assert (
            session.scalar(
                sa.select(sa.func.count())
                .select_from(XComModelV2)
                .where(XComModelV2.task_instance_id == CURRENT_ID)
            )
            == 0
        )
        assert (
            session.scalar(
                sa.select(sa.func.count()).select_from(TaskInstance).where(TaskInstance.id == other_id)
            )
            == 1
        )
        assert (
            session.scalar(
                sa.select(sa.func.count())
                .select_from(XComModelV2)
                .where(XComModelV2.task_instance_id == other_id)
            )
            == 1
        )


class TestAssetEventCleanup:
    CUTOFF = pendulum.datetime(2024, 1, 2, tz="UTC")

    @pytest.fixture
    def asset_events(self, session):
        drop_tables_with_prefix(ARCHIVE_TABLE_PREFIX)
        assets = [AssetModel(name=f"asset-{i}", uri=f"test://asset-{i}") for i in range(3)]
        session.add_all(assets)
        session.flush()
        asset_ids = [asset.id for asset in assets]
        events = [
            AssetEvent(asset_id=asset_id, source_dag_id=source, timestamp=self.CUTOFF.add(days=offset))
            for asset_id in asset_ids
            for source in ("producer", "other", None)
            for offset in (-1, 0, 1)
        ]
        session.add_all(events)
        session.flush()
        rows = {event.id: (event.asset_id, event.source_dag_id, event.timestamp) for event in events}
        session.commit()
        yield asset_ids, rows
        drop_tables_with_prefix(ARCHIVE_TABLE_PREFIX)

    @pytest.mark.parametrize(
        ("dry_run", "skip_archive", "batch_size", "dag_ids", "exclude_dag_ids", "sources"),
        [
            pytest.param(False, False, None, None, None, {"producer", "other", None}, id="archive"),
            pytest.param(False, False, 2, None, None, {"producer", "other", None}, id="batched-archive"),
            pytest.param(False, True, 2, None, None, {"producer", "other", None}, id="batched-skip-archive"),
            pytest.param(True, False, 2, None, None, {"producer", "other", None}, id="dry-run"),
            pytest.param(False, True, 2, ["producer"], None, {"producer"}, id="include-dag"),
            pytest.param(False, True, 2, None, ["other"], {"producer", None}, id="exclude-dag"),
            pytest.param(
                False, True, 2, ["producer", "other"], ["other"], {"producer"}, id="intersect-dag-filters"
            ),
        ],
    )
    def test_cleanup_selected_assets(
        self,
        asset_events,
        session,
        dag_maker,
        capsys,
        dry_run,
        skip_archive,
        batch_size,
        dag_ids,
        exclude_dag_ids,
        sources,
    ):
        asset_ids, rows = asset_events
        selected_assets = asset_ids[:2]
        with dag_maker("asset_cleanup_consumer", session=session):
            pass
        dag_run = dag_maker.create_dagrun()
        dag_run_id, dag_id = dag_run.id, dag_run.dag_id
        alias = AssetAliasModel(name="cleanup-alias")
        session.add(alias)
        session.flush()
        alias_id = alias.id
        session.add_all(DagScheduleAssetReference(asset_id=asset_id, dag_id=dag_id) for asset_id in asset_ids)
        session.add_all(
            AssetDagRunQueue(asset_event_id=event_id, asset_id=row[0], target_dag_id=dag_id)
            for event_id, row in rows.items()
        )
        session.execute(
            association_table.insert(),
            [{"dag_run_id": dag_run_id, "event_id": event_id} for event_id in rows],
        )
        session.execute(
            asset_alias_asset_event_association_table.insert(),
            [{"alias_id": alias_id, "event_id": event_id} for event_id in rows],
        )
        session.commit()
        matching = {
            event_id
            for event_id, (asset_id, source, timestamp) in rows.items()
            if asset_id in selected_assets and source in sources and timestamp < self.CUTOFF
        }

        run_cleanup(
            clean_before_timestamp=self.CUTOFF,
            table_names=["asset_event"],
            asset_ids=selected_assets,
            dag_ids=dag_ids,
            exclude_dag_ids=exclude_dag_ids,
            dry_run=dry_run,
            skip_archive=skip_archive,
            batch_size=batch_size,
            confirm=False,
            error_on_cleanup_failure=True,
            session=session,
        )

        remaining = set(rows) if dry_run else set(rows) - matching
        assert set(session.scalars(select(AssetEvent.id))) == remaining
        assert set(session.scalars(select(AssetDagRunQueue.asset_event_id))) == remaining
        assert set(session.scalars(select(association_table.c.event_id))) == remaining
        assert set(session.scalars(select(asset_alias_asset_event_association_table.c.event_id))) == remaining
        assert set(session.scalars(select(AssetModel.id))) == set(asset_ids)
        assert session.scalar(select(DagModel.dag_id).where(DagModel.dag_id == dag_id)) == dag_id
        assert session.scalar(select(DagRun.id).where(DagRun.id == dag_run_id)) == dag_run_id
        assert session.scalar(select(AssetAliasModel.id)) == alias_id
        assert set(session.scalars(select(DagScheduleAssetReference.asset_id))) == set(asset_ids)

        archives = [
            name
            for name in _get_archived_table_names(["asset_event"], session)
            if name.startswith(f"{ARCHIVE_TABLE_PREFIX}asset_event__")
        ]
        if dry_run or skip_archive:
            assert archives == []
        else:
            archived_ids = {
                event_id
                for name in archives
                for event_id in session.scalars(select(sa.column("id")).select_from(sa.table(name)))
            }
            assert archived_ids == matching
            assert len(archives) == (len(matching) // batch_size if batch_size else 1)
        if dry_run:
            output = capsys.readouterr().out
            assert f"Restricting cleanup to asset IDs {selected_assets!r}." in output
            assert f"Found {len(matching)} rows in table asset_event meeting deletion criteria." in output

    @pytest.mark.parametrize("empty_selection", [False, True])
    def test_asset_filter_is_request_local(self, asset_events, session, empty_selection):
        asset_ids, rows = asset_events
        selected = [] if empty_selection else asset_ids[:1]
        run_cleanup(
            clean_before_timestamp=self.CUTOFF,
            table_names=["asset_event"],
            asset_ids=selected,
            skip_archive=True,
            confirm=False,
            error_on_cleanup_failure=True,
            session=session,
        )
        deleted = {
            event_id
            for event_id, (asset_id, _, timestamp) in rows.items()
            if asset_id in selected and timestamp < self.CUTOFF
        }
        assert set(session.scalars(select(AssetEvent.id))) == set(rows) - deleted

        run_cleanup(
            clean_before_timestamp=self.CUTOFF,
            table_names=["asset_event"],
            asset_ids=None,
            skip_archive=True,
            confirm=False,
            error_on_cleanup_failure=True,
            session=session,
        )
        assert set(session.scalars(select(AssetEvent.id))) == {
            event_id for event_id, (_, _, timestamp) in rows.items() if timestamp >= self.CUTOFF
        }

    @patch("builtins.input", autospec=True, return_value="cancel")
    def test_confirmation_includes_asset_ids(self, mock_input, capsys):
        with pytest.raises(SystemExit, match="User did not confirm"):
            run_cleanup(
                clean_before_timestamp=self.CUTOFF,
                table_names=["asset_event"],
                asset_ids=[1, 2],
            )
        assert "for asset IDs [1, 2]" in capsys.readouterr().out


def create_tis(base_date, num_tis, run_type=DagRunType.SCHEDULED):
    from tests_common.test_utils.taskinstance import create_task_instance

    with create_session() as session:
        bundle_name = "testing"
        session.add(DagBundleModel(name=bundle_name))
        session.flush()

        dag_id = f"test-dag_{uuid4()}"
        dag = DAG(dag_id=dag_id)
        dm = DagModel(dag_id=dag_id, bundle_name=bundle_name)
        session.add(dm)
        SerializedDagModel.write_dag(LazyDeserializedDAG.from_dag(dag), bundle_name=bundle_name)
        dag_version = DagVersion.get_latest_version(dag.dag_id)
        for num in range(num_tis):
            start_date = base_date.add(days=num)
            dag_run = DagRun(
                dag.dag_id,
                run_id=f"abc_{num}",
                run_type=run_type,
                start_date=start_date,
            )
            ti = create_task_instance(
                PythonOperator(task_id="dummy-task", python_callable=print),
                run_id=dag_run.run_id,
                dag_version_id=dag_version.id,
            )
            ti.dag_id = dag.dag_id
            ti.start_date = start_date
            session.add(dag_run)
            session.add(ti)
        session.commit()


@pytest.mark.db_test
class TestTaskStoreCleanup:
    def test_expired_rows_deleted(self):
        cfg = config_dict["task_state_store"]
        now = pendulum.now(tz="UTC")
        past = now.subtract(days=30)
        future = now.add(days=30)

        with create_session() as session:
            bundle = DagBundleModel(name="ts_test_bundle")
            session.add(bundle)
            session.flush()

            dag = DAG(dag_id="ts_test_dag")
            dm = DagModel(dag_id="ts_test_dag", bundle_name="ts_test_bundle")
            session.add(dm)
            SerializedDagModel.write_dag(LazyDeserializedDAG.from_dag(dag), bundle_name="ts_test_bundle")

            dag_run = DagRun(
                "ts_test_dag",
                run_id="ts_test_run",
                run_type=DagRunType.SCHEDULED,
                start_date=past,
            )
            session.add(dag_run)
            session.flush()

            expired = TaskStateStoreModel(
                dag_run_id=dag_run.id,
                task_id="t1",
                region_index=-1,
                key="job_id",
                dag_id="ts_test_dag",
                run_id="ts_test_run",
                value="job-expired",
                updated_at=past,
                expires_at=past.subtract(days=1),
            )
            never_expire = TaskStateStoreModel(
                dag_run_id=dag_run.id,
                task_id="t1",
                region_index=-1,
                key="result",
                dag_id="ts_test_dag",
                run_id="ts_test_run",
                value="job-never-expire",
                updated_at=past,
                expires_at=None,
            )
            not_yet_expired = TaskStateStoreModel(
                dag_run_id=dag_run.id,
                task_id="t1",
                region_index=-1,
                key="future_key",
                dag_id="ts_test_dag",
                run_id="ts_test_run",
                value="job-future",
                updated_at=past,
                expires_at=future,
            )
            session.add_all([expired, never_expire, not_yet_expired])
            session.commit()

        cutoff = now.subtract(hours=1)
        with create_session() as session:
            _cleanup_table(
                **cfg.__dict__,
                clean_before_timestamp=cutoff,
                dry_run=False,
                verbose=False,
                confirm=False,
                skip_archive=True,
                session=session,
            )

        with create_session() as session:
            not_deleted = {
                row.key
                for row in session.scalars(
                    select(TaskStateStoreModel).where(TaskStateStoreModel.dag_id == "ts_test_dag")
                ).all()
            }

        assert "job_id" not in not_deleted, "expired row should be deleted"
        assert "result" in not_deleted, "NEVER_EXPIRE row (expires_at=NULL) must survive"
        assert "future_key" in not_deleted, "not-yet-expired row must survive"


@pytest.mark.db_test
class TestConnectionTestRequestCleanup:
    """Verify db_cleanup never deletes in-flight connection tests (kaxil r3169602754)."""

    def setup_method(self):
        from tests_common.test_utils.db import clear_db_connection_tests

        clear_db_connection_tests()

    def teardown_method(self):
        from tests_common.test_utils.db import clear_db_connection_tests

        clear_db_connection_tests()

    def test_extra_filters_keep_in_flight_rows(self):
        """Even past the cutoff, PENDING/QUEUED/RUNNING rows survive cleanup; SUCCESS/FAILED don't."""

        import uuid6

        from airflow.models.connection_test import ConnectionTestRequest, ConnectionTestState
        from airflow.utils.db_cleanup import config_dict
        from airflow.utils.session import create_session

        cfg = config_dict["connection_test_request"]
        old = pendulum.now(tz="UTC").subtract(days=30)
        seeded: dict[str, str] = {}
        with create_session() as s:
            for state in ConnectionTestState:
                ct = ConnectionTestRequest(connection_id=f"cleanup_probe_{state.value}", conn_type="http")
                ct.id = uuid6.uuid7()
                ct.state = state
                ct.updated_at = old.in_timezone(UTC)
                s.add(ct)
                seeded[state.value] = str(ct.id)
            s.commit()

        # Run cleanup with a cutoff well past every seeded row.
        cutoff = pendulum.now(tz="UTC").subtract(days=1)
        with create_session() as session:
            _cleanup_table(
                **cfg.__dict__,
                clean_before_timestamp=cutoff,
                dry_run=False,
                verbose=False,
                confirm=False,
                skip_archive=True,
                session=session,
            )

        with create_session() as s:
            survivors = {
                str(row.id)
                for row in s.scalars(
                    select(ConnectionTestRequest).where(
                        ConnectionTestRequest.connection_id.like("cleanup_probe_%")
                    )
                ).all()
            }

        # In-flight states must still be present; terminal states must be gone.
        for state in ("pending", "queued", "running"):
            assert seeded[state] in survivors, f"{state} row should NOT be cleaned up"
        for state in ("success", "failed"):
            assert seeded[state] not in survivors, f"{state} row should be cleaned up"


class TestCallbackCleanupConfig:
    """The callback table is registered under the name it actually has in the schema."""

    def test_callback_is_configured_under_its_current_name(self):
        # The table was renamed from callback_request to callback; a config entry naming a
        # table that does not exist is skipped with a warning, so the rows are never purged.
        assert "callback" in config_dict
        assert "callback_request" not in config_dict

    def test_removed_tables_are_not_configured(self):
        assert "sla_miss" not in config_dict

    def test_cleaning_callback_pulls_in_its_dependent_deadline_rows(self):
        # deadline.callback_id cascades from callback, so deadline has to be cleaned
        # (and archived) first, or those rows would vanish unrecorded.
        selected, _ = _effective_table_names(table_names=["callback"])
        assert selected == ["deadline", "callback"]


@pytest.mark.db_test
class TestCallbackCleanup:
    """Cleanup must purge finished callbacks without disturbing ones that can still run."""

    def setup_method(self):
        from tests_common.test_utils.db import clear_db_callbacks, clear_db_deadline

        clear_db_deadline()
        clear_db_callbacks()
        with create_session() as session:
            for name in _get_archived_table_names(["callback", "deadline"], session):
                session.execute(text(f"DROP TABLE {name}"))
            session.commit()

    def teardown_method(self):
        from tests_common.test_utils.db import clear_db_callbacks, clear_db_deadline

        clear_db_deadline()
        clear_db_callbacks()
        with create_session() as session:
            for name in _get_archived_table_names(["callback", "deadline"], session):
                session.execute(text(f"DROP TABLE {name}"))
            session.commit()

    @staticmethod
    def _add_callback(session, state, created_at):
        from airflow.executors.workloads.callback import CallbackFetchMethod
        from airflow.models.callback import Callback

        callback = Callback(priority_weight=1)
        callback.fetch_method = CallbackFetchMethod.IMPORT_PATH
        callback.state = state
        callback.created_at = created_at
        session.add(callback)
        session.flush()
        return callback.id

    @staticmethod
    def _count_callbacks(session, callback_id):
        from airflow.models.callback import Callback

        return session.scalar(select(func.count()).select_from(Callback).where(Callback.id == callback_id))

    @staticmethod
    def _clean_callbacks(cutoff):
        with create_session() as session:
            _cleanup_table(
                **config_dict["callback"].__dict__,
                clean_before_timestamp=cutoff,
                dry_run=False,
                verbose=False,
                confirm=False,
                skip_archive=True,
                session=session,
            )

    @pytest.mark.parametrize(
        ("state", "should_survive"),
        [
            ("success", False),
            ("failed", False),
            (None, False),
            ("scheduled", False),
            ("pending", True),
            ("queued", True),
            ("running", True),
        ],
        ids=[
            "success",
            "failed",
            "dag-processor-null-state",
            "scheduled-orphan",
            "pending",
            "queued",
            "running",
        ],
    )
    def test_only_finished_callbacks_are_purged(self, state, should_survive):
        old = pendulum.now(tz="UTC").subtract(days=30)
        cutoff = pendulum.now(tz="UTC").subtract(days=1)

        with create_session() as session:
            callback_id = self._add_callback(session, state, old)
            session.commit()

        self._clean_callbacks(cutoff)

        with create_session() as session:
            survived = self._count_callbacks(session, callback_id)

        assert bool(survived) is should_survive

    def test_unfired_deadline_callback_and_its_deadline_survive(self, dag_maker):
        from airflow.utils.state import CallbackState

        old = pendulum.now(tz="UTC").subtract(days=30)
        cutoff = pendulum.now(tz="UTC").subtract(days=1)
        with dag_maker("test_db_clean_unfired_deadline"):
            pass
        dag_run = dag_maker.create_dagrun()

        with create_session() as session:
            deadline = Deadline(
                deadline_time=pendulum.now(tz="UTC").add(days=10),
                callback=AsyncCallback("tests.unit.models.test_deadline.callback_for_deadline"),
                dagrun_id=dag_run.id,
                deadline_alert_id=None,
            )
            session.add(deadline)
            session.flush()
            deadline.callback.created_at = old
            assert deadline.callback.state == CallbackState.SCHEDULED
            deadline_id, callback_id = deadline.id, deadline.callback.id

        self._clean_callbacks(cutoff)

        with create_session() as session:
            assert self._count_callbacks(session, callback_id) == 1
            assert (
                session.scalar(select(func.count()).select_from(Deadline).where(Deadline.id == deadline_id))
                == 1
            )

    def test_recent_finished_callback_is_kept(self):
        recent = pendulum.now(tz="UTC")
        cutoff = pendulum.now(tz="UTC").subtract(days=1)

        with create_session() as session:
            callback_id = self._add_callback(session, "success", recent)
            session.commit()

        self._clean_callbacks(cutoff)

        with create_session() as session:
            assert self._count_callbacks(session, callback_id) == 1

    def test_finished_callbacks_are_archived_not_just_deleted(self):
        """Archiving is the default path, so the purged rows must be recoverable."""
        from airflow.models.callback import Callback

        old = pendulum.now(tz="UTC").subtract(days=30)
        cutoff = pendulum.now(tz="UTC").subtract(days=1)

        with create_session() as session:
            self._add_callback(session, "success", old)
            session.commit()

        with create_session() as session:
            _cleanup_table(
                **config_dict["callback"].__dict__,
                clean_before_timestamp=cutoff,
                dry_run=False,
                verbose=False,
                confirm=False,
                skip_archive=False,
                session=session,
            )

        with create_session() as session:
            archives = _get_archived_table_names(["callback"], session)
            assert archives, "no archive table was created"
            archived = sum(
                session.execute(text(f"SELECT count(*) FROM {name}")).scalar() for name in archives
            )
            assert archived == 1
            assert session.scalar(select(func.count()).select_from(Callback)) == 0

    def test_deadline_of_a_runnable_callback_is_not_cascade_deleted(self):
        """deadline.callback_id is ON DELETE CASCADE, so purging a live callback would drop its deadline."""
        old = pendulum.now(tz="UTC").subtract(days=30)
        cutoff = pendulum.now(tz="UTC").subtract(days=1)
        future = pendulum.now(tz="UTC").add(days=365)

        with create_session() as session:
            callback_id = self._add_callback(session, "scheduled", old)
            session.execute(
                insert(Deadline.__table__).values(
                    id=uuid4(),
                    deadline_time=future,
                    callback_id=callback_id,
                    created_at=old,
                    last_updated_at=old,
                    missed=False,
                )
            )
            session.commit()

        self._clean_callbacks(cutoff)

        with create_session() as session:
            assert session.scalar(select(func.count()).select_from(Deadline)) == 1


@pytest.mark.db_test
class TestPartitionedAssetKeyLogCleanup:
    """Only orphaned key-log rows may go: live ones drive pending partition-run evaluation."""

    def setup_method(self):
        with create_session() as session:
            session.execute(text("DELETE FROM partitioned_asset_key_log"))
            session.execute(text("DELETE FROM asset_partition_dag_run"))
            session.commit()

    teardown_method = setup_method

    @staticmethod
    def _add_key_log(session, apdr_id, created_at):
        from airflow.models.asset import PartitionedAssetKeyLog

        row = PartitionedAssetKeyLog(
            asset_id=1,
            asset_event_id=1,
            asset_partition_dag_run_id=apdr_id,
            source_partition_key="2024-01-01",
            target_dag_id="cleanup_probe_dag",
            target_partition_key="2024-01-01",
        )
        row.created_at = created_at
        session.add(row)
        session.flush()
        return row.id

    def test_only_orphaned_key_log_rows_are_purged(self):
        from airflow.models.asset import AssetPartitionDagRun, PartitionedAssetKeyLog

        old = pendulum.now(tz="UTC").subtract(days=30)
        cutoff = pendulum.now(tz="UTC").subtract(days=1)

        with create_session() as session:
            apdr = AssetPartitionDagRun(target_dag_id="cleanup_probe_dag", partition_key="2024-01-01")
            session.add(apdr)
            session.flush()
            ids = {
                "old orphan": self._add_key_log(session, apdr_id=apdr.id + 1000, created_at=old),
                "old but live": self._add_key_log(session, apdr_id=apdr.id, created_at=old),
                "recent orphan": self._add_key_log(
                    session, apdr_id=apdr.id + 1000, created_at=pendulum.now(tz="UTC")
                ),
            }
            session.commit()

        with create_session() as session:
            _cleanup_table(
                **config_dict["partitioned_asset_key_log"].__dict__,
                clean_before_timestamp=cutoff,
                dry_run=False,
                verbose=False,
                confirm=False,
                skip_archive=True,
                session=session,
            )

        with create_session() as session:
            surviving = set(session.scalars(select(PartitionedAssetKeyLog.id)).all())

        assert ids["old orphan"] not in surviving
        assert ids["old but live"] in surviving, "evidence for a pending partition run must not be deleted"
        assert ids["recent orphan"] in surviving, "age filter still applies to orphans"


@pytest.mark.db_test
class TestBundleManifestCleanup:
    """A manifest is purged only if it is old and no Dag, Dag run, Dag version or current release names it."""

    def setup_method(self):
        with create_session() as session:
            session.execute(text("DELETE FROM dag_bundle_manifest_ref"))
            session.execute(text("DELETE FROM dag_bundle_manifest"))
            for name in _get_archived_table_names(["dag_bundle_manifest"], session):
                session.execute(text(f"DROP TABLE {name}"))
            session.commit()

    teardown_method = setup_method

    @staticmethod
    def _clean_manifests(cutoff, *, skip_archive=True):
        with create_session() as session:
            _cleanup_table(
                **config_dict["dag_bundle_manifest"].__dict__,
                clean_before_timestamp=cutoff,
                dry_run=False,
                verbose=False,
                confirm=False,
                skip_archive=skip_archive,
                session=session,
            )

    @staticmethod
    def _get_surviving_manifests():
        with create_session() as session:
            return set(
                session.execute(select(DagBundleManifest.bundle_name, DagBundleManifest.bundle_version)).all()
            )

    def test_only_unreferenced_old_manifests_are_purged(self, dag_maker):
        now = pendulum.now(tz="UTC")
        old = now.subtract(days=30)
        cutoff = now.subtract(days=1)
        with dag_maker("bundle_manifest_cleanup_probe"):
            PythonOperator(task_id="probe", python_callable=print)
        dag_run = dag_maker.create_dagrun()
        dag_run.bundle_version = "dag_run"
        dag_run.created_dag_version.bundle_version = "dag_version"
        dag_maker.dag_model.bundle_version = "dag"

        with create_session() as session:
            session.add_all(
                [
                    DagBundleManifest(bundle_name=bundle, bundle_version=version, manifest={}, created_at=old)
                    for bundle in ("b", "other")
                    for version in (
                        "unreferenced",
                        "dag_run",
                        "dag_version",
                        "dag",
                        "dag_bundle_manifest_ref",
                    )
                ]
                + [
                    DagBundleManifest(bundle_name="b", bundle_version="recent", manifest={}, created_at=now),
                    DagBundleManifestRef(
                        bundle_name="b", bundle_version="dag_bundle_manifest_ref", payload={}, revision=1
                    ),
                    DagBundleManifestRef(
                        bundle_name="unversioned", bundle_version=None, payload={}, revision=1
                    ),
                ]
            )
            session.commit()

        self._clean_manifests(cutoff)

        # A version is kept whichever bundle the Dag, Dag run, Dag version or reference names.
        assert self._get_surviving_manifests() == {
            ("b", "dag_run"),
            ("b", "dag_version"),
            ("b", "dag"),
            ("b", "dag_bundle_manifest_ref"),
            ("b", "recent"),
            ("other", "dag_run"),
            ("other", "dag_version"),
            ("other", "dag"),
            ("other", "dag_bundle_manifest_ref"),
        }

    def test_manifest_is_purged_once_the_release_reference_moves_off_it(self):
        now = pendulum.now(tz="UTC")
        old = now.subtract(days=30)
        with create_session() as session:
            session.add_all(
                [
                    DagBundleManifest(bundle_name="x", bundle_version="first", manifest={}, created_at=old),
                    DagBundleManifest(bundle_name="x", bundle_version="second", manifest={}, created_at=old),
                    DagBundleManifest(bundle_name="y", bundle_version="second", manifest={}, created_at=old),
                    DagBundleManifestRef(bundle_name="x", bundle_version="first", payload={}, revision=1),
                    DagBundleManifestRef(bundle_name="y", bundle_version="second", payload={}, revision=1),
                ]
            )
            session.commit()

        self._clean_manifests(now.subtract(days=1))
        assert self._get_surviving_manifests() == {("x", "first"), ("x", "second"), ("y", "second")}

        with create_session() as session:
            session.execute(
                update(DagBundleManifestRef)
                .where(DagBundleManifestRef.bundle_name == "x")
                .values(bundle_version="second", revision=2)
            )
            session.commit()

        self._clean_manifests(now.subtract(days=1))
        assert self._get_surviving_manifests() == {("x", "second"), ("y", "second")}

    def test_a_reference_needs_its_manifest_and_keeps_it(self):
        with create_session() as session:
            session.add_all(
                [
                    DagBundleManifest(bundle_name="b", bundle_version="named", manifest={}),
                    DagBundleManifestRef(bundle_name="b", bundle_version="named", payload={}, revision=1),
                ]
            )
            session.commit()

        with pytest.raises(IntegrityError), create_session() as session:
            session.execute(delete(DagBundleManifest))
        with pytest.raises(IntegrityError), create_session() as session:
            session.add(
                DagBundleManifestRef(bundle_name="c", bundle_version="missing", payload={}, revision=1)
            )

    @patch("airflow.utils.db_cleanup.reflect_tables", autospec=True)
    def test_archived_manifest_named_by_a_reference_added_before_the_delete_is_not_deleted(
        self, reflect_tables_mock
    ):
        now = pendulum.now(tz="UTC")
        old = now.subtract(days=30)
        with create_session() as session:
            session.add_all(
                [
                    DagBundleManifest(bundle_name="b", bundle_version="raced", manifest={}, created_at=old),
                    DagBundleManifest(bundle_name="b", bundle_version="gone", manifest={}, created_at=old),
                ]
            )
            session.commit()

        raced = False

        def reflect_and_race(tables, session, **kwargs):
            nonlocal raced
            if not raced and len(tables) == 2:
                raced = True
                with create_session() as other_session:
                    other_session.add(
                        DagBundleManifestRef(bundle_name="b", bundle_version="raced", payload={}, revision=1)
                    )
            return reflect_tables(tables, session, **kwargs)

        reflect_tables_mock.side_effect = reflect_and_race

        self._clean_manifests(now.subtract(days=1), skip_archive=False)

        assert raced, "the reference was never added mid-pass; the race was not reproduced"
        assert self._get_surviving_manifests() == {("b", "raced")}


def _delete_test_timestamp():
    return pendulum.DateTime(2024, 1, 2, 3, 4, 5, tzinfo=pendulum.timezone("UTC"))


def _build_do_delete_test_objects():
    metadata = MetaData()
    source_table = Table("dag_version", metadata, Column("id", Integer, primary_key=True))
    target_table = Table(
        f"{ARCHIVE_TABLE_PREFIX}{source_table.name}__20240102030405",
        metadata,
        Column("id", Integer, primary_key=True),
    )
    query = select(literal(1).label("id"))
    return metadata, source_table, target_table, query


def _create_pinned_dag_version_cleanup_data(*, base_date):
    bundle_name = f"testing-{uuid4()}"
    dag_id = f"test-dag_{uuid4()}"

    with create_session() as session:
        session.add(DagBundleModel(name=bundle_name))
        session.flush()

        dag = DAG(dag_id=dag_id)
        session.add(DagModel(dag_id=dag_id, bundle_name=bundle_name))

        old_dag_version = DagVersion(
            dag_id=dag_id,
            version_number=1,
            bundle_name=bundle_name,
            created_at=base_date,
            last_updated=base_date,
        )
        new_dag_version = DagVersion(
            dag_id=dag_id,
            version_number=2,
            bundle_name=bundle_name,
            created_at=base_date.add(minutes=1),
            last_updated=base_date.add(minutes=1),
        )
        session.add_all([old_dag_version, new_dag_version])
        session.flush()

        dag_run = DagRun(
            dag_id,
            run_id="run-1",
            run_type=DagRunType.MANUAL,
            start_date=base_date,
        )
        task = PythonOperator(task_id="dummy-task", dag=dag, python_callable=print)
        ti = create_task_instance(task, run_id=dag_run.run_id, dag_version_id=old_dag_version.id)
        ti.dag_id = dag_id
        ti.start_date = base_date

        session.add_all([dag_run, ti])
        session.commit()

    return base_date.add(days=1)


def _get_dag_version_archive_table_names(*, session):
    return [
        table_name
        for table_name in _get_archived_table_names(["dag_version"], session)
        if table_name.startswith(f"{ARCHIVE_TABLE_PREFIX}dag_version__")
    ]


def _dag_version_config_without_row_exclusion():
    """Live dag_version cleanup config with row-exclusion filters disabled.

    The backend regression tests above pin ``_do_delete``'s rollback-before-drop
    behaviour, which requires the
    DELETE to actually hit the ``task_instance.dag_version_id`` FK violation.
    The live config may exclude FK-pinned rows from the deletion query (see
    PR #68339), which would turn these tests into no-ops -- so strip any such
    filters from a copy of the config.
    """
    config = dict(config_dict["dag_version"].__dict__)
    for key in ("extra_filters", "skip_if_referenced"):
        if key in config:
            config[key] = None
    return config


class TestSchemaQualifiedTableConfig:
    """
    ``_TableConfig`` / ``reflect_tables`` support for schema-qualified table names.

    A table config may be schema-qualified with ``schema.table`` dot notation so that
    ``airflow db clean`` can reach a table living in a schema other than the metadata
    connection's default (for example a result backend provisioned into its own schema),
    instead of silently skipping it.
    """

    def test_table_config_parses_schema_qualified_table_name(self):
        config = _TableConfig(table_name="my_schema.some_table", recency_column_name="date_done")
        assert config.schema_name == "my_schema"
        assert config.bare_table_name == "some_table"
        assert config.table_name == "my_schema.some_table"
        assert config.orm_model.schema == "my_schema"
        assert config.orm_model.name == "some_table"

    def test_table_config_without_schema_prefix(self):
        config = _TableConfig(table_name="some_table", recency_column_name="date_done")
        assert config.schema_name is None
        assert config.bare_table_name == "some_table"
        assert config.table_name == "some_table"
        assert config.orm_model.schema is None


@pytest.mark.db_test
class TestTaskRescheduleCleanup:
    @pytest.fixture(autouse=True)
    def clear_airflow_tables(self):
        drop_tables_with_prefix("_airflow_")
        yield
        drop_tables_with_prefix("_airflow_")

    def test_cleanup_task_reschedule(self):
        base_date = pendulum.DateTime(2023, 1, 1, tzinfo=pendulum.timezone("UTC"))
        bundle_name = "testing"
        with create_session() as session:
            session.add(DagBundleModel(name=bundle_name))
            session.flush()

            dag_id = f"test-tr-cleanup_{uuid4()}"
            dag = DAG(dag_id=dag_id)
            dm = DagModel(dag_id=dag_id, bundle_name=bundle_name)
            session.add(dm)
            SerializedDagModel.write_dag(LazyDeserializedDAG.from_dag(dag), bundle_name=bundle_name)
            dag_version = DagVersion.get_latest_version(dag.dag_id)

            dag_run = DagRun(
                dag.dag_id,
                run_id="run_1",
                run_type=DagRunType.SCHEDULED,
                start_date=base_date,
            )
            ti = create_task_instance(
                PythonOperator(task_id="dummy-task", python_callable=print),
                run_id=dag_run.run_id,
                dag_version_id=dag_version.id,
            )
            ti.dag_id = dag.dag_id
            ti.start_date = base_date
            session.add(dag_run)
            session.add(ti)
            session.flush()

            tr_old = TaskReschedule(
                ti_id=ti.id,
                start_date=base_date,
                end_date=base_date.add(minutes=1),
                reschedule_date=base_date.add(minutes=5),
            )
            tr_new = TaskReschedule(
                ti_id=ti.id,
                start_date=base_date.add(days=10),
                end_date=base_date.add(days=10, minutes=1),
                reschedule_date=base_date.add(days=10, minutes=5),
            )
            session.add_all([tr_old, tr_new])
            session.commit()

            run_cleanup(
                clean_before_timestamp=base_date.add(days=5),
                table_names=["task_reschedule"],
                dry_run=False,
                confirm=False,
                session=session,
            )

            remaining = session.scalars(select(TaskReschedule)).all()
            assert len(remaining) == 1
            assert remaining[0].id == tr_new.id

    def test_cleanup_task_reschedule_as_task_instance_dependent(self):
        base_date = pendulum.DateTime(2023, 1, 1, tzinfo=pendulum.timezone("UTC"))
        bundle_name = "testing"
        with create_session() as session:
            session.add(DagBundleModel(name=bundle_name))
            session.flush()

            dag_id = f"test-tr-cascade_{uuid4()}"
            dag = DAG(dag_id=dag_id)
            dm = DagModel(dag_id=dag_id, bundle_name=bundle_name)
            session.add(dm)
            SerializedDagModel.write_dag(LazyDeserializedDAG.from_dag(dag), bundle_name=bundle_name)
            dag_version = DagVersion.get_latest_version(dag.dag_id)

            dag_run = DagRun(
                dag.dag_id,
                run_id="run_1",
                run_type=DagRunType.SCHEDULED,
                start_date=base_date,
            )
            ti = create_task_instance(
                PythonOperator(task_id="dummy-task", python_callable=print),
                run_id=dag_run.run_id,
                dag_version_id=dag_version.id,
            )
            ti.dag_id = dag.dag_id
            ti.start_date = base_date
            session.add(dag_run)
            session.add(ti)
            session.flush()

            tr = TaskReschedule(
                ti_id=ti.id,
                start_date=base_date,
                end_date=base_date.add(minutes=1),
                reschedule_date=base_date.add(minutes=5),
            )
            session.add(tr)
            session.commit()

            run_cleanup(
                clean_before_timestamp=base_date.add(days=5),
                table_names=["task_instance"],
                dry_run=False,
                confirm=False,
                session=session,
            )

            assert session.scalar(select(func.count(TaskInstance.id))) == 0
            assert session.scalar(select(func.count(TaskReschedule.id))) == 0
            archives = _get_archived_table_names(["task_reschedule"], session)
            assert len(archives) == 2


@pytest.mark.backend("postgres")
class TestSchemaQualifiedTableCleanupIntegration:
    """
    End-to-end db clean + archive + export/drop against a schema-qualified table config --
    the scenario a table provisioned into a non-default schema (e.g. a schema-split result
    backend) hits.
    """

    SCHEMA = "test_schema_qualified_cleanup"
    TABLE = "schema_qualified_cleanup_test"

    def setup_method(self):
        with create_session() as session:
            session.execute(text(f"DROP SCHEMA IF EXISTS {self.SCHEMA} CASCADE"))
            session.execute(text(f"CREATE SCHEMA {self.SCHEMA}"))
            session.execute(
                text(
                    f"CREATE TABLE {self.SCHEMA}.{self.TABLE} "
                    "(id serial primary key, task_id varchar(155), date_done timestamp)"
                )
            )
            session.commit()

    def teardown_method(self):
        with create_session() as session:
            session.execute(text(f"DROP SCHEMA IF EXISTS {self.SCHEMA} CASCADE"))
            session.commit()

    def test_clean_archive_export_and_drop_schema_qualified_table(self, tmp_path):
        old_date = pendulum.now("UTC").subtract(days=400)
        new_date = pendulum.now("UTC")
        with create_session() as session:
            session.execute(
                text(
                    f"INSERT INTO {self.SCHEMA}.{self.TABLE} (task_id, date_done) "
                    "VALUES ('old-task', :old_date), ('new-task', :new_date)"
                ),
                {"old_date": old_date, "new_date": new_date},
            )
            session.commit()

        qualified_name = f"{self.SCHEMA}.{self.TABLE}"
        # Register a schema-qualified table config for the duration of the test rather than
        # relying on any provider-specific configuration -- this exercises the generic
        # schema-qualified support directly.
        test_config = _TableConfig(table_name=qualified_name, recency_column_name="date_done")
        with patch.dict(config_dict, {qualified_name: test_config}):
            assert qualified_name in config_dict

            with create_session() as session:
                run_cleanup(
                    clean_before_timestamp=pendulum.now("UTC").subtract(days=300),
                    table_names=[qualified_name],
                    dry_run=False,
                    confirm=False,
                    session=session,
                )

                remaining = session.execute(text(f"SELECT task_id FROM {qualified_name}")).scalars().all()
                assert remaining == ["new-task"]

                archived = _get_archived_table_names([qualified_name], session)
                assert len(archived) == 1
                assert archived[0].startswith(f"{self.SCHEMA}.")

                archived_rows = session.execute(text(f"SELECT task_id FROM {archived[0]}")).scalars().all()
                assert archived_rows == ["old-task"]

                export_archived_records(
                    export_format="csv",
                    output_path=str(tmp_path),
                    table_names=[qualified_name],
                    drop_archives=True,
                    needs_confirm=False,
                    session=session,
                )
                # export_archived_records takes a caller-owned session and does not commit it;
                # commit here so the reflection-based existence check below, which may use a
                # separate connection, observes the DROP TABLE.
                session.commit()

                assert _get_archived_table_names([qualified_name], session) == []
