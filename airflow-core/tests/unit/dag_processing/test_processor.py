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

import inspect
import json
import logging
import os
import pathlib
import sys
import textwrap
import time
import typing
import uuid
import zipfile
from collections.abc import Callable, Iterable
from concurrent.futures import ThreadPoolExecutor
from socket import SHUT_RDWR, socket, socketpair
from typing import TYPE_CHECKING, Any, BinaryIO
from unittest.mock import ANY, MagicMock, PropertyMock, call, patch

import httpx2
import pytest
import structlog
from pydantic import TypeAdapter, ValidationError
from sqlalchemy import select
from structlog.typing import FilteringBoundLogger

from airflow._shared.timezones import timezone
from airflow.api_fastapi.execution_api.datamodels.taskinstance import (
    DagRun as DRDataModel,
    TaskInstance as TIDataModel,
    TIRunContext,
)
from airflow.callbacks.callback_requests import (
    CallbackRequest,
    DagCallbackRequest,
    DagRunContext,
    EmailRequest,
    TaskCallbackRequest,
)
from airflow.dag_processing.api_client import DagProcessorAPIClient
from airflow.dag_processing.bundles.base import BundleParseContext
from airflow.dag_processing.dagbag import DagBag
from airflow.dag_processing.manager import process_parse_results
from airflow.dag_processing.processor import (
    BaseDagFileProcessorProcess,
    DagCallbacksNotFound,
    DagCallbacksStarted,
    DagFileParseRequest,
    DagFileParsingResult,
    DagFileProcessorProcess,
    ToDagProcessor,
    ToManager,
    _execute_callbacks,
    _execute_dag_callbacks,
    _execute_email_callbacks,
    _execute_task_callbacks,
    _parse_file,
    _parse_file_entrypoint,
    _pre_import_airflow_modules,
    _serialize_dags,
)
from airflow.models import DagRun
from airflow.models.dagwarning import DagWarning
from airflow.models.pool import Pool
from airflow.sdk import DAG, BaseOperator, task_group
from airflow.sdk.api.client import Client
from airflow.sdk.api.datamodels._generated import ConnectionResponse, DagRunState, VariableResponse
from airflow.sdk.definitions._internal.loop import create_loop
from airflow.sdk.exceptions import ErrorType
from airflow.sdk.execution_time import comms, supervisor, task_runner
from airflow.sdk.execution_time.comms import (
    CommsDecoder,
    GetConnection,
    GetTaskStates,
    GetTICount,
    GetVariable,
    GetXCom,
    GetXComSequenceSlice,
    TaskStatesResult,
    TICount,
    ToSupervisor,
    ToTask,
    VariableResult,
    XComResult,
    XComSequenceSliceResult,
)
from airflow.sdk.execution_time.schema import get_schema_version_migrator
from airflow.sdk.execution_time.task_runner import RuntimeTaskInstance
from airflow.sdk.importers import DagImporterRegistry, DagSourceCode
from airflow.serialization.serialized_objects import DagSerialization
from airflow.utils.session import create_session
from airflow.utils.state import TaskInstanceState

from tests_common.test_utils.config import conf_vars, env_vars
from tests_common.test_utils.xcom_backends import SerializeValueOnlyXCom

if TYPE_CHECKING:
    from kgb import SpyAgency

pytestmark = pytest.mark.db_test


@pytest.fixture(autouse=True)
def _force_bare_fork(monkeypatch):
    """
    Keep the parsing child on a bare ``os.fork`` on every platform.

    On macOS the DAG processor forks+execs a clean interpreter for fork-safety
    (see ``DagFileProcessorProcess.start``).  Forcing bare fork keeps local macOS
    runs aligned with Linux/CI behavior.
    """
    monkeypatch.setattr(supervisor, "_should_use_exec", lambda: False)


DEFAULT_DATE = timezone.datetime(2016, 1, 1)

# Filename to be used for dags that are created in an ad-hoc manner and can be removed/
# created at runtime
TEST_DAG_FOLDER = pathlib.Path(__file__).parents[1].resolve() / "dags"


@pytest.fixture(scope="class")
def disable_load_example():
    with conf_vars({("core", "load_examples"): "false"}):
        with env_vars({"AIRFLOW__CORE__LOAD_EXAMPLES": "false"}):
            yield


@pytest.fixture
def inprocess_client(in_process_execution_api):
    """Provides an in-process Client backed by a single API server."""
    client = Client(base_url=None, token="", dry_run=True, transport=in_process_execution_api.transport)
    client.base_url = "http://in-process.invalid/"
    return client


@pytest.mark.usefixtures("disable_load_example")
class TestDagFileProcessor:
    def _process_file(
        self, file_path, callback_requests: list[CallbackRequest] | None = None
    ) -> DagFileParsingResult | None:
        return _parse_file(
            DagFileParseRequest(
                file=file_path,
                bundle_path=TEST_DAG_FOLDER,
                bundle_name="testing",
                callback_requests=callback_requests or [],
            ),
            log=structlog.get_logger(),
        )

    def test_dagbag_import_errors_captured(self, spy_agency: SpyAgency):
        @spy_agency.spy_for(DagBag.collect_dags, owner=DagBag)
        def fake_collect_dags(dagbag: DagBag, *args, **kwargs):
            dagbag.import_errors["a.py"] = "Import error"

        resp = self._process_file("a.py")
        assert resp is not None
        assert not resp.serialized_dags
        assert resp.import_errors is not None
        assert "a.py" in resp.import_errors

    def test_top_level_variable_access(
        self,
        spy_agency: SpyAgency,
        tmp_path: pathlib.Path,
        monkeypatch: pytest.MonkeyPatch,
        inprocess_client,
    ):
        logger = MagicMock(spec=FilteringBoundLogger)
        logger_filehandle = MagicMock(spec=BinaryIO)

        def dag_in_a_fn():
            from airflow.sdk import DAG, Variable

            with DAG(f"test_{Variable.get('myvar')}"):
                ...

        path = write_dag_in_a_fn_to_file(dag_in_a_fn, tmp_path)

        monkeypatch.setenv("AIRFLOW_VAR_MYVAR", "abc")
        proc = DagFileProcessorProcess.start(
            id=1,
            path=path,
            bundle_path=tmp_path,
            bundle_name="testing",
            dag_file_rel_path=str(path.relative_to(tmp_path)),
            callbacks=[],
            logger=logger,
            logger_filehandle=logger_filehandle,
            client=inprocess_client,
        )

        while not proc.is_ready:
            proc._service_subprocess(0.1)

        result = proc.parsing_result
        assert result is not None
        assert result.import_errors == {}
        assert result.serialized_dags[0].dag_id == "test_abc"

    def test_top_level_variable_access_not_found(
        self,
        spy_agency: SpyAgency,
        tmp_path: pathlib.Path,
        monkeypatch: pytest.MonkeyPatch,
        inprocess_client,
    ):
        logger = MagicMock(spec=FilteringBoundLogger)
        logger_filehandle = MagicMock(spec=BinaryIO)

        def dag_in_a_fn():
            from airflow.sdk import DAG, Variable

            with DAG(f"test_{Variable.get('myvar')}"):
                ...

        path = write_dag_in_a_fn_to_file(dag_in_a_fn, tmp_path)
        proc = DagFileProcessorProcess.start(
            id=1,
            path=path,
            bundle_path=tmp_path,
            bundle_name="testing",
            dag_file_rel_path=str(path.relative_to(tmp_path)),
            callbacks=[],
            logger=logger,
            logger_filehandle=logger_filehandle,
            client=inprocess_client,
        )

        while not proc.is_ready:
            proc._service_subprocess(0.1)

        result = proc.parsing_result
        assert result is not None
        assert result.import_errors != {}
        if result.import_errors:
            assert "VARIABLE_NOT_FOUND" in next(iter(result.import_errors.values()))

    @pytest.mark.enable_redact
    def test_import_error_does_not_show_values_the_file_read(
        self, tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch, inprocess_client
    ):
        def dag_in_a_fn():
            from airflow.sdk import Connection, Variable

            conn = Connection.get("my_conn")
            raise ValueError(f"cannot use {Variable.get('api_token')} or {conn.password} on {conn.host}")

        path = write_dag_in_a_fn_to_file(dag_in_a_fn, tmp_path)
        monkeypatch.setenv("AIRFLOW_VAR_API_TOKEN", "value-of-the-token")
        monkeypatch.setenv("AIRFLOW_CONN_MY_CONN", "http://user:value-of-the-password@some-host")
        proc = DagFileProcessorProcess.start(
            id=1,
            path=path,
            bundle_path=tmp_path,
            bundle_name="testing",
            dag_file_rel_path=str(path.relative_to(tmp_path)),
            callbacks=[],
            logger=MagicMock(spec=FilteringBoundLogger),
            logger_filehandle=MagicMock(spec=BinaryIO),
            client=inprocess_client,
        )

        while not proc.is_ready:
            proc._service_subprocess(0.1)

        assert proc.parsing_result is not None
        [error] = (proc.parsing_result.import_errors or {}).values()
        assert "ValueError: cannot use *** or *** on some-host" in error
        assert "value-of-the" not in error

    @pytest.mark.parametrize(
        ("variable_response", "retry_requested"),
        [
            pytest.param(httpx2.Response(400, json={"detail": "rejected"}), True, id="api-request-failed"),
            pytest.param(
                httpx2.Response(404, json={"detail": {"reason": "not_found"}}), False, id="variable-missing"
            ),
        ],
    )
    def test_callback_process_requests_redelivery_after_api_failure(
        self, tmp_path: pathlib.Path, variable_response, retry_requested
    ):
        def dag_in_a_fn():
            from airflow.sdk import DAG, Variable

            with DAG(f"test_{Variable.get('myvar')}"):
                ...

        path = write_dag_in_a_fn_to_file(dag_in_a_fn, tmp_path)
        proc = DagFileProcessorProcess.start(
            id=1,
            path=path,
            bundle_path=tmp_path,
            bundle_name="testing",
            dag_file_rel_path=str(path.relative_to(tmp_path)),
            callbacks_require_ack=True,
            callbacks=[
                DagCallbackRequest(
                    filepath=str(path.relative_to(tmp_path)),
                    dag_id="test_abc",
                    run_id="run",
                    bundle_name="testing",
                    bundle_version=None,
                )
            ],
            logger=MagicMock(spec=FilteringBoundLogger),
            logger_filehandle=MagicMock(spec=BinaryIO),
            client=Client(
                base_url=None,
                token="",
                dry_run=True,
                transport=httpx2.MockTransport(lambda request: variable_response),
            ),
        )

        while not proc.is_ready:
            proc._service_subprocess(0.1)

        assert proc.callback_retry_requested is retry_requested
        assert (proc._exit_code == 0) is not retry_requested

    def test_top_level_variable_set(self, tmp_path: pathlib.Path, inprocess_client):
        from airflow.models.variable import Variable as VariableORM

        logger = MagicMock(spec=FilteringBoundLogger)
        logger_filehandle = MagicMock(spec=BinaryIO)

        def dag_in_a_fn():
            from airflow.sdk import DAG, Variable

            Variable.set(key="mykey", value="myvalue")
            with DAG(f"test_{Variable.get('mykey')}"):
                ...

        path = write_dag_in_a_fn_to_file(dag_in_a_fn, tmp_path)
        proc = DagFileProcessorProcess.start(
            id=1,
            path=path,
            bundle_path=tmp_path,
            bundle_name="testing",
            dag_file_rel_path=str(path.relative_to(tmp_path)),
            callbacks=[],
            logger=logger,
            logger_filehandle=logger_filehandle,
            client=inprocess_client,
        )

        while not proc.is_ready:
            proc._service_subprocess(0.1)

        with create_session() as session:
            result = proc.parsing_result
            assert result is not None
            assert result.import_errors == {}
            assert result.serialized_dags[0].dag_id == "test_myvalue"

            all_vars = session.scalars(select(VariableORM)).all()
            assert len(all_vars) == 1
            assert all_vars[0].key == "mykey"

    def test_top_level_variable_delete(self, tmp_path: pathlib.Path, inprocess_client):
        from airflow.models.variable import Variable as VariableORM

        logger = MagicMock(spec=FilteringBoundLogger)
        logger_filehandle = MagicMock(spec=BinaryIO)

        def dag_in_a_fn():
            from airflow.sdk import DAG, Variable

            Variable.set(key="mykey", value="myvalue")
            Variable.delete(key="mykey")
            try:
                v = Variable.get(key="mykey")
            except Exception:
                v = "not-found"

            with DAG(v):
                ...

        path = write_dag_in_a_fn_to_file(dag_in_a_fn, tmp_path)
        proc = DagFileProcessorProcess.start(
            id=1,
            path=path,
            bundle_path=tmp_path,
            bundle_name="testing",
            dag_file_rel_path=str(path.relative_to(tmp_path)),
            callbacks=[],
            logger=logger,
            logger_filehandle=logger_filehandle,
            client=inprocess_client,
        )

        while not proc.is_ready:
            proc._service_subprocess(0.1)

        with create_session() as session:
            result = proc.parsing_result
            assert result is not None
            assert result.import_errors == {}
            assert result.serialized_dags[0].dag_id == "not-found"

            all_vars = session.scalars(select(VariableORM)).all()
            assert len(all_vars) == 0

    def test_top_level_connection_access(
        self, tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch, inprocess_client
    ):
        logger = MagicMock(spec=FilteringBoundLogger)
        logger_filehandle = MagicMock(spec=BinaryIO)

        def dag_in_a_fn():
            from airflow.sdk import DAG, BaseHook

            with DAG(f"test_{BaseHook.get_connection(conn_id='my_conn').conn_id}"):
                ...

        path = write_dag_in_a_fn_to_file(dag_in_a_fn, tmp_path)

        monkeypatch.setenv("AIRFLOW_CONN_MY_CONN", '{"conn_type": "aws"}')
        proc = DagFileProcessorProcess.start(
            id=1,
            path=path,
            bundle_path=tmp_path,
            bundle_name="testing",
            dag_file_rel_path=str(path.relative_to(tmp_path)),
            callbacks=[],
            logger=logger,
            logger_filehandle=logger_filehandle,
            client=inprocess_client,
        )

        while not proc.is_ready:
            proc._service_subprocess(0.1)

        result = proc.parsing_result
        assert result is not None
        assert result.import_errors == {}
        assert result.serialized_dags[0].dag_id == "test_my_conn"

    def test_top_level_connection_access_not_found(self, tmp_path: pathlib.Path, inprocess_client):
        logger = MagicMock(spec=FilteringBoundLogger)
        logger_filehandle = MagicMock(spec=BinaryIO)

        def dag_in_a_fn():
            from airflow.sdk import DAG, BaseHook

            with DAG(f"test_{BaseHook.get_connection(conn_id='my_conn').conn_id}"):
                ...

        path = write_dag_in_a_fn_to_file(dag_in_a_fn, tmp_path)
        proc = DagFileProcessorProcess.start(
            id=1,
            path=path,
            bundle_path=tmp_path,
            bundle_name="testing",
            dag_file_rel_path=str(path.relative_to(tmp_path)),
            callbacks=[],
            logger=logger,
            logger_filehandle=logger_filehandle,
            client=inprocess_client,
        )

        while not proc.is_ready:
            proc._service_subprocess(0.1)

        result = proc.parsing_result
        assert result is not None
        assert result.import_errors != {}
        if result.import_errors:
            assert "The conn_id `my_conn` isn't defined" in next(iter(result.import_errors.values()))

    def test_import_module_in_bundle_root(self, tmp_path: pathlib.Path, inprocess_client):
        tmp_path.joinpath("util.py").write_text("NAME = 'dag_name'")

        dag1_path = tmp_path.joinpath("dag1.py")
        dag1_code = """
        from util import NAME

        from airflow.sdk import DAG

        with DAG(NAME):
            pass
        """
        dag1_path.write_text(textwrap.dedent(dag1_code))

        proc = DagFileProcessorProcess.start(
            id=1,
            path=dag1_path,
            bundle_path=tmp_path,
            bundle_name="testing",
            dag_file_rel_path=str(dag1_path.relative_to(tmp_path)),
            callbacks=[],
            logger=MagicMock(spec=FilteringBoundLogger),
            logger_filehandle=MagicMock(spec=BinaryIO),
            client=inprocess_client,
        )
        while not proc.is_ready:
            proc._service_subprocess(0.1)

        result = proc.parsing_result
        assert result is not None
        assert result.import_errors == {}
        assert result.serialized_dags[0].dag_id == "dag_name"

    @staticmethod
    def _write_dag_that_kills_itself(folder: pathlib.Path, signal_name: str) -> pathlib.Path:
        path = folder / "dag_that_kills_itself.py"
        path.write_text(
            textwrap.dedent(
                f"""\
                import os
                import signal

                from airflow.sdk import DAG

                os.kill(os.getpid(), signal.{signal_name})
                DAG("never_defined")
                """
            )
        )
        return path

    @pytest.mark.parametrize("signal_name", ["SIGSEGV", "SIGBUS", "SIGILL", "SIGFPE", "SIGABRT"])
    def test_parse_killed_by_a_crash_signal_is_an_import_error(
        self, tmp_path: pathlib.Path, inprocess_client, signal_name
    ):
        path = self._write_dag_that_kills_itself(tmp_path, signal_name)
        proc = DagFileProcessorProcess.start(
            id=1,
            path=path,
            bundle_path=tmp_path,
            bundle_name="testing",
            dag_file_rel_path=str(path.relative_to(tmp_path)),
            callbacks=[],
            logger=MagicMock(spec=FilteringBoundLogger),
            logger_filehandle=MagicMock(spec=BinaryIO),
            client=inprocess_client,
        )
        while not proc.is_ready:
            proc._service_subprocess(0.1)

        assert proc.parsing_result == DagFileParsingResult(
            fileloc=str(path),
            serialized_dags=[],
            import_errors={
                "dag_that_kills_itself.py": f"The Dag file parsing process was killed by {signal_name} before it "
                "reported a parse result; see the Dag processor logs for this file."
            },
        )

    @pytest.mark.parametrize(
        ("signal_name", "callbacks"),
        [
            pytest.param("SIGKILL", [], id="not-a-crash-signal"),
            pytest.param(
                "SIGSEGV",
                [
                    DagCallbackRequest(
                        filepath="dag_that_kills_itself.py",
                        msg="Message",
                        dag_id="never_defined",
                        run_id="b",
                        bundle_name="testing",
                        bundle_version=None,
                    )
                ],
                id="callback-run",
            ),
        ],
    )
    def test_parse_killed_by_signal_reports_no_parse_result(
        self, tmp_path: pathlib.Path, inprocess_client, signal_name, callbacks
    ):
        path = self._write_dag_that_kills_itself(tmp_path, signal_name)
        proc = DagFileProcessorProcess.start(
            id=1,
            path=path,
            bundle_path=tmp_path,
            bundle_name="testing",
            dag_file_rel_path=str(path.relative_to(tmp_path)),
            callbacks=callbacks,
            logger=MagicMock(spec=FilteringBoundLogger),
            logger_filehandle=MagicMock(spec=BinaryIO),
            client=inprocess_client,
        )
        while not proc.is_ready:
            proc._service_subprocess(0.1)

        assert proc.parsing_result is None

    def test__pre_import_airflow_modules_when_disabled(self):
        logger = MagicMock(spec=FilteringBoundLogger)
        with (
            env_vars({"AIRFLOW__DAG_PROCESSOR__PARSING_PRE_IMPORT_MODULES": "false"}),
            patch("airflow.dag_processing.processor.iter_airflow_imports") as mock_iter,
        ):
            _pre_import_airflow_modules("test.py", logger)

        mock_iter.assert_not_called()
        logger.warning.assert_not_called()

    def test__pre_import_airflow_modules_when_enabled(self):
        logger = MagicMock(spec=FilteringBoundLogger)
        with (
            env_vars({"AIRFLOW__DAG_PROCESSOR__PARSING_PRE_IMPORT_MODULES": "true"}),
            patch("airflow.dag_processing.processor.iter_airflow_imports", return_value=["airflow.models"]),
            patch("airflow.dag_processing.processor.importlib.import_module") as mock_import,
        ):
            _pre_import_airflow_modules("test.py", logger)

        mock_import.assert_called_once_with("airflow.models")
        logger.warning.assert_not_called()

    @pytest.mark.parametrize(
        "exception",
        [
            ModuleNotFoundError("module not found"),
            RuntimeError("import failed"),
            ImportError("import error"),
        ],
    )
    def test__pre_import_airflow_modules_warns_on_import_errors(self, exception):
        """Test that pre-import logs warnings for any import exception type."""
        logger = MagicMock(spec=FilteringBoundLogger)
        with (
            env_vars({"AIRFLOW__DAG_PROCESSOR__PARSING_PRE_IMPORT_MODULES": "true"}),
            patch("airflow.dag_processing.processor.iter_airflow_imports", return_value=["some_module"]),
            patch("airflow.dag_processing.processor.importlib.import_module", side_effect=exception),
        ):
            _pre_import_airflow_modules("test.py", logger)

        logger.warning.assert_called_once()
        warning_args = logger.warning.call_args[0]
        assert "Error when trying to pre-import module" in warning_args[0]
        assert "some_module" in warning_args[1]
        assert "test.py" in warning_args[2]

    def test__pre_import_airflow_modules_partial_success_and_warning(self):
        logger = MagicMock(spec=FilteringBoundLogger)
        with (
            env_vars({"AIRFLOW__DAG_PROCESSOR__PARSING_PRE_IMPORT_MODULES": "true"}),
            patch(
                "airflow.dag_processing.processor.iter_airflow_imports",
                return_value=["airflow.models", "non_existent_module"],
            ),
            patch(
                "airflow.dag_processing.processor.importlib.import_module",
                side_effect=[None, ModuleNotFoundError()],
            ),
        ):
            _pre_import_airflow_modules("test.py", logger)

        assert logger.warning.call_count == 1


@pytest.mark.parametrize(
    ("platform_uses_exec", "target", "expected_use_exec"),
    [
        (True, _parse_file_entrypoint, True),
        (False, _parse_file_entrypoint, False),
        (True, lambda: None, False),
    ],
)
def test_start_opts_into_fork_exec(monkeypatch, mocker, platform_uses_exec, target, expected_use_exec):
    """start() forks+execs only for the real parse entry point on fork-unsafe platforms."""
    monkeypatch.setattr(supervisor, "_should_use_exec", lambda: platform_uses_exec)
    base_start = mocker.patch(
        "airflow.sdk.execution_time.supervisor.WatchedSubprocess.start", return_value=MagicMock()
    )
    mocker.patch("airflow.dag_processing.processor._pre_import_airflow_modules")

    DagFileProcessorProcess.start(
        path="some_dag.py",
        bundle_path=pathlib.Path("/tmp/bundle"),
        bundle_name="testing",
        dag_file_rel_path="some_dag.py",
        callbacks=[],
        client=MagicMock(spec=Client),
        target=target,
        logger=MagicMock(),
    )

    assert base_start.call_args.kwargs["use_exec"] is expected_use_exec


@pytest.mark.parametrize("option_value", ["True", "False"])
def test_start_ignores_execute_tasks_new_python_interpreter(mocker, option_value):
    """
    ``[core] execute_tasks_new_python_interpreter`` is a task-process opt-in and must not reach the
    parsing child, which only follows the platform gate (pinned to bare fork by ``_force_bare_fork``).
    """
    base_start = mocker.patch(
        "airflow.sdk.execution_time.supervisor.WatchedSubprocess.start", return_value=MagicMock()
    )
    mocker.patch("airflow.dag_processing.processor._pre_import_airflow_modules")

    with conf_vars({("core", "execute_tasks_new_python_interpreter"): option_value}):
        DagFileProcessorProcess.start(
            path="some_dag.py",
            bundle_path=pathlib.Path("/tmp/bundle"),
            bundle_name="testing",
            dag_file_rel_path="some_dag.py",
            callbacks=[],
            client=MagicMock(spec=Client),
            target=_parse_file_entrypoint,
            logger=MagicMock(),
        )

    assert base_start.call_args.kwargs["use_exec"] is False


@pytest.mark.parametrize("use_exec", [False, True], ids=["fork", "fresh_interpreter"])
@pytest.mark.parametrize("team_name", [None, "payments"])
def test_parser_uses_accepted_importers_and_team_when_source_is_unavailable(
    use_exec, team_name, tmp_path, monkeypatch, mocker, inprocess_client
):
    monkeypatch.setattr(supervisor, "_should_use_exec", lambda: use_exec)
    config = BundleParseContext(
        importers=[{"classpath": "airflow.sdk.importers.PythonDagImporter", "extensions": [".custom"]}],
        team_name=team_name,
    )
    registry = DagImporterRegistry.from_config("payments", bundle_importers=config.importers)
    registry.warm_importers()
    mocker.patch.object(
        DagImporterRegistry,
        "from_config",
        autospec=True,
        side_effect=AssertionError("forked parser must reuse the warmed registry"),
    )
    monkeypatch.setenv("AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST", "invalid JSON")
    monkeypatch.setenv("AIRFLOW__CORE__MULTI_TEAM", "True")
    path = tmp_path / "dag.custom"
    path.write_text(
        "from airflow.sdk import DAG\n"
        "from airflow.providers.standard.operators.empty import EmptyOperator\n"
        "with DAG('accepted_importers', schedule=None):\n"
        "    EmptyOperator(task_id='run')\n"
    )
    proc = DagFileProcessorProcess.start(
        id=uuid.uuid4(),
        path=path,
        bundle_path=tmp_path,
        bundle_name="payments",
        dag_file_rel_path=path.name,
        callbacks=[],
        bundle_config=config,
        importer_registry=registry,
        client=inprocess_client,
        logger=structlog.get_logger(),
        logger_filehandle=MagicMock(spec=BinaryIO),
    )
    try:
        deadline = time.monotonic() + 60
        while not proc.is_ready:
            assert time.monotonic() < deadline, "parser did not finish"
            proc._service_subprocess(0.1)
        result = proc.parsing_result
        assert result is not None
        assert result.import_errors == {}
        [dag] = result.serialized_dags
        assert dag.dag_id == "accepted_importers"
        expected_pool = Pool.get_default_team_pool_name(team_name) if team_name else Pool.DEFAULT_POOL_NAME
        assert dag.data["dag"]["tasks"][0]["__var"].get("pool", Pool.DEFAULT_POOL_NAME) == expected_pool
    finally:
        proc.close()


def write_dag_in_a_fn_to_file(fn: Callable[[], None], folder: pathlib.Path) -> pathlib.Path:
    # Create the dag in a fn, and use inspect.getsource to write it to a file so that
    # a) the test dag is directly viewable here in the tests
    # b) that it shows to IDEs/mypy etc.
    assert folder.is_dir()
    name = fn.__name__
    path = folder.joinpath(name + ".py")
    path.write_text(textwrap.dedent(inspect.getsource(fn)) + f"\n\n{name}()")

    return path


@pytest.fixture
def disable_capturing():
    old_in, old_out, old_err = sys.stdin, sys.stdout, sys.stderr

    sys.stdin = sys.__stdin__
    sys.stdout = sys.__stdout__
    sys.stderr = sys.__stderr__
    yield
    sys.stdin, sys.stdout, sys.stderr = old_in, old_out, old_err


def test_serialize_dags_reports_loop_dag_with_legacy_xcom_backend_as_import_error(monkeypatch):
    @task_group
    def body():
        BaseOperator(task_id="work")

    with DAG("loop_dag", schedule=None) as dag:
        create_loop(body, max_iterations=2)
    dag.relative_fileloc = "loop_dag.py"
    bag = MagicMock(spec=DagBag)
    bag.dags = {dag.dag_id: dag}
    monkeypatch.setattr("airflow.sdk.execution_time.task_runner.XCom", SerializeValueOnlyXCom)

    serialized_dags, import_errors = _serialize_dags(bag, structlog.get_logger())

    assert serialized_dags == []
    assert "uses a loop" in import_errors["loop_dag.py"]


@pytest.mark.usefixtures("testing_dag_bundle")
@pytest.mark.usefixtures("disable_capturing")
def test_parse_file_entrypoint_parses_dag_callbacks(mocker):
    r, w = socketpair()

    frame = comms._ResponseFrame(
        id=1,
        body={
            "file": "/files/dags/wait.py",
            "bundle_path": "/files/dags",
            "bundle_name": "testing",
            "callback_requests": [
                {
                    "filepath": "wait.py",
                    "bundle_name": "testing",
                    "bundle_version": None,
                    "msg": "task_failure",
                    "dag_id": "wait_to_fail",
                    "run_id": "manual__2024-12-30T21:02:55.203691+00:00",
                    "is_failure_callback": True,
                    "type": "DagCallbackRequest",
                }
            ],
            "type": "DagFileParseRequest",
        },
    )
    bytes = frame.as_bytes()
    w.sendall(bytes)

    decoder = comms.CommsDecoder[DagFileParseRequest, DagFileParsingResult](
        socket=r,
        body_decoder=TypeAdapter[DagFileParseRequest](DagFileParseRequest),
    )

    msg = decoder._get_response()
    assert isinstance(msg, DagFileParseRequest)
    assert msg.file == "/files/dags/wait.py"
    assert msg.callbacks_require_ack is False
    assert msg.team_name is None
    assert msg.callback_requests == [
        DagCallbackRequest(
            filepath="wait.py",
            msg="task_failure",
            dag_id="wait_to_fail",
            run_id="manual__2024-12-30T21:02:55.203691+00:00",
            is_failure_callback=True,
            bundle_name="testing",
            bundle_version=None,
        )
    ]


def test_parse_request_callback_fields_follow_supervisor_version():
    request = DagFileParseRequest(
        file="a.py",
        bundle_path=".",
        bundle_name="testing",
        callbacks_require_ack=True,
        team_name="team_alpha",
    )
    migrator = get_schema_version_migrator()
    older = migrator.downgrade(request, "2026-10-30").model_dump()
    current = migrator.downgrade(request, "2027-02-28").model_dump()
    assert "callbacks_require_ack" not in older
    assert "team_name" not in older
    assert current["callbacks_require_ack"] is True
    assert current["team_name"] == "team_alpha"


def test_parse_file_with_dag_callbacks(spy_agency):
    from airflow import DAG

    called = False

    def on_failure(context):
        nonlocal called
        called = True

    dag = DAG(dag_id="a", on_failure_callback=on_failure)

    def fake_collect_dags(self, *args, **kwargs):
        self.dags[dag.dag_id] = dag

    spy_agency.spy_on(DagBag.collect_dags, call_fake=fake_collect_dags, owner=DagBag)

    requests = [
        DagCallbackRequest(
            filepath="A",
            msg="Message",
            dag_id="a",
            run_id="b",
            bundle_name="testing",
            bundle_version=None,
        )
    ]
    _parse_file(
        DagFileParseRequest(
            file="A", bundle_path="no matter", bundle_name="testing", callback_requests=requests
        ),
        log=structlog.get_logger(),
    )

    assert called is True


def test_parse_file_with_task_callbacks(spy_agency):
    called = False

    def on_failure(context):
        nonlocal called
        called = True

    with DAG(dag_id="a", on_failure_callback=on_failure) as dag:
        BaseOperator(task_id="b", on_failure_callback=on_failure)

    def fake_collect_dags(self, *args, **kwargs):
        self.dags[dag.dag_id] = dag

    spy_agency.spy_on(DagBag.collect_dags, call_fake=fake_collect_dags, owner=DagBag)

    # Create a minimal TaskInstance for the request
    ti_data = TIDataModel(
        id=uuid.uuid4(),
        dag_id="a",
        task_id="b",
        run_id="test_run",
        map_index=-1,
        try_number=1,
        dag_version_id=uuid.uuid4(),
    )

    requests = [
        TaskCallbackRequest(
            filepath="A",
            msg="Message",
            ti=ti_data,
            bundle_name="testing",
            bundle_version=None,
        )
    ]
    _parse_file(
        DagFileParseRequest(file="A", bundle_path="test", bundle_name="testing", callback_requests=requests),
        log=structlog.get_logger(),
    )

    assert called is True


def _make_callback_request(dag_id: str, task_id: str | None) -> CallbackRequest:
    if task_id is None:
        return DagCallbackRequest(
            filepath="A",
            msg="Message",
            dag_id=dag_id,
            run_id="run",
            bundle_name="testing",
            bundle_version=None,
        )
    ti = TIDataModel(
        id=uuid.uuid4(),
        dag_id=dag_id,
        task_id=task_id,
        run_id="run",
        map_index=-1,
        try_number=1,
        dag_version_id=uuid.uuid4(),
    )
    return TaskCallbackRequest(filepath="A", msg="Message", ti=ti, bundle_name="testing", bundle_version=None)


@pytest.mark.parametrize(
    (
        "loaded_dag_ids",
        "targets",
        "import_failed",
        "api_request_failed",
        "exits",
        "expected_calls",
        "expected_sends",
    ),
    [
        pytest.param([], [("a", None), ("a", "t")], False, True, True, [], [], id="dag-not-loaded"),
        pytest.param(["a"], [("a", "missing")], False, True, True, [], [], id="task-not-loaded"),
        pytest.param(
            ["a"],
            [("a", None), ("b", None)],
            False,
            True,
            True,
            ["a"],
            [DagCallbacksStarted(request_index=0)],
            id="one-of-two-dags-loaded",
        ),
        pytest.param(
            [],
            [("a", None), ("b", None)],
            False,
            False,
            False,
            [],
            [DagCallbacksNotFound(request_index=0), DagCallbacksNotFound(request_index=1)],
            id="no-api-request-failed",
        ),
        pytest.param(
            ["a"],
            [("b", None), ("a", None)],
            False,
            False,
            False,
            ["a"],
            [DagCallbacksStarted(request_index=1), DagCallbacksNotFound(request_index=0)],
            id="missing-and-started-without-api-failure",
        ),
        pytest.param(
            [],
            [("a", None), ("a", "t")],
            True,
            False,
            False,
            [],
            [DagCallbacksNotFound(request_index=0), DagCallbacksNotFound(request_index=1)],
            id="import-failed-without-api-failure",
        ),
        pytest.param(
            ["a"],
            [("a", None), ("b", None)],
            True,
            False,
            False,
            ["a"],
            [DagCallbacksStarted(request_index=0), DagCallbacksNotFound(request_index=1)],
            id="partial-import-without-api-failure",
        ),
        pytest.param([], [("a", None)], True, True, True, [], [], id="import-failed-with-api-failure"),
    ],
)
def test_parse_file_retries_requests_whose_target_may_be_hidden_by_api_failure(
    spy_agency,
    monkeypatch,
    loaded_dag_ids,
    targets,
    import_failed,
    api_request_failed,
    exits,
    expected_calls,
    expected_sends,
):
    calls: list[str] = []
    with DAG(dag_id="a", on_failure_callback=lambda context: calls.append("a")) as dag_a:
        BaseOperator(task_id="t", on_failure_callback=lambda context: calls.append("a.t"))
    dag_b = DAG(dag_id="b", on_failure_callback=lambda context: calls.append("b"))
    dags = {"a": dag_a, "b": dag_b}

    def fake_collect_dags(self, *args, **kwargs):
        for dag_id in loaded_dag_ids:
            self.dags[dag_id] = dags[dag_id]
        if import_failed:
            self.import_errors["A"] = "SyntaxError"

    spy_agency.spy_on(DagBag.collect_dags, call_fake=fake_collect_dags, owner=DagBag)
    comms_decoder = MagicMock(
        spec=CommsDecoder, has_api_errors=api_request_failed, has_pending_requests=False
    )
    comms_decoder.send.return_value = comms.OKResponse(ok=True)
    monkeypatch.setattr(task_runner, "SUPERVISOR_COMMS", comms_decoder, raising=False)
    msg = DagFileParseRequest(
        file="A",
        bundle_path="test",
        bundle_name="testing",
        callbacks_require_ack=True,
        callback_requests=[_make_callback_request(dag_id, task_id) for dag_id, task_id in targets],
    )

    if exits:
        with pytest.raises(SystemExit) as exit_info:
            _parse_file(msg, log=structlog.get_logger())
        assert exit_info.value.code == os.EX_TEMPFAIL
    else:
        assert _parse_file(msg, log=structlog.get_logger()) is None
    assert calls == expected_calls
    assert comms_decoder.send.call_args_list == [call(message) for message in expected_sends]


def test_parse_file_retries_instead_of_asking_to_start_while_a_reply_is_unread(spy_agency, monkeypatch):
    calls: list[str] = []
    dag = DAG(dag_id="a", on_failure_callback=lambda context: calls.append("a"))

    def fake_collect_dags(self, *args, **kwargs):
        self.dags["a"] = dag

    spy_agency.spy_on(DagBag.collect_dags, call_fake=fake_collect_dags, owner=DagBag)
    comms_decoder = MagicMock(spec=CommsDecoder, has_api_errors=False, has_pending_requests=True)
    monkeypatch.setattr(task_runner, "SUPERVISOR_COMMS", comms_decoder, raising=False)
    msg = DagFileParseRequest(
        file="A",
        bundle_path="test",
        bundle_name="testing",
        callbacks_require_ack=True,
        callback_requests=[_make_callback_request("a", None)],
    )

    with pytest.raises(SystemExit) as exit_info:
        _parse_file(msg, log=structlog.get_logger())

    assert exit_info.value.code == os.EX_TEMPFAIL
    assert calls == []
    comms_decoder.send.assert_not_called()


@patch("airflow.dag_processing.processor.BundleDagBag", autospec=True)
def test_recreated_checkout_retries_when_child_locked_an_unlinked_tracking_file(
    dagbag, monkeypatch, tmp_path
):
    from airflow.dag_processing.bundles.base import BundleVersionLock

    tracking_path = tmp_path / "tracking"
    with tracking_path.open("w+") as tracking:
        tracking_path.unlink()
        lock = MagicMock(spec=BundleVersionLock)
        lock.lock_file = tracking
        monkeypatch.setattr("airflow.dag_processing.processor.BundleVersionLock", lambda **kwargs: lock)
        monkeypatch.setattr(task_runner, "SUPERVISOR_COMMS", MagicMock(spec=CommsDecoder), raising=False)
        callback = _make_callback_request("a", None).model_copy(update={"bundle_version": "rev"})
        request = DagFileParseRequest(
            file=str(tmp_path / "a.py"),
            bundle_path=tmp_path,
            bundle_name="testing",
            callbacks_require_ack=True,
            callback_requests=[callback],
        )
        with pytest.raises(SystemExit) as failure:
            _parse_file(request, log=structlog.get_logger())
        assert failure.value.code == os.EX_TEMPFAIL
        dagbag.assert_not_called()
        lock.release.assert_called_once_with()


@patch.object(RuntimeTaskInstance, "get_template_context", autospec=True, side_effect=TimeoutError)
@patch("airflow.dag_processing.processor.BundleDagBag", autospec=True)
def test_callback_context_failure_leaves_only_its_request_unstarted(dagbag, get_context, monkeypatch):
    task_callback = MagicMock(spec=lambda context: None)
    dag_callback = MagicMock(spec=lambda context: None)
    with DAG("a", on_failure_callback=dag_callback) as dag:
        BaseOperator(task_id="t", on_failure_callback=task_callback)
    dagbag.return_value.dags = {"a": dag}
    dagbag.return_value.import_errors = {}
    decoder = MagicMock(spec=CommsDecoder, has_api_errors=False, has_pending_requests=False)
    decoder.send.return_value = comms.OKResponse(ok=True)
    monkeypatch.setattr(task_runner, "SUPERVISOR_COMMS", decoder, raising=False)
    request = DagFileParseRequest(
        file="A",
        bundle_path="test",
        bundle_name="testing",
        callbacks_require_ack=True,
        callback_requests=[_make_callback_request("a", "t"), _make_callback_request("a", None)],
    )

    assert _parse_file(request, log=structlog.get_logger()) is None

    decoder.send.assert_called_once_with(DagCallbacksStarted(request_index=1))
    task_callback.assert_not_called()
    dag_callback.assert_called_once_with(ANY)


@pytest.mark.parametrize("response", ["error", "empty", "denied", "granted"])
@patch("airflow.dag_processing.processor.BundleDagBag", autospec=True)
def test_callbacks_wait_for_start_acknowledgment(dagbag, monkeypatch, response):
    execute = MagicMock(spec=lambda context: None)
    dagbag.return_value.dags = {"a": DAG("a", on_failure_callback=execute)}
    dagbag.return_value.import_errors = {}
    request = DagFileParseRequest(
        file="A",
        bundle_path="test",
        bundle_name="testing",
        callbacks_require_ack=True,
        callback_requests=[_make_callback_request("a", None)],
    )
    child, parent = socketpair()
    with child, parent, ThreadPoolExecutor(max_workers=1) as executor:
        child.settimeout(2)
        parent.settimeout(2)
        decoder = CommsDecoder(socket=child, body_decoder=TypeAdapter[ToDagProcessor](ToDagProcessor))
        monkeypatch.setattr(task_runner, "SUPERVISOR_COMMS", decoder, raising=False)
        result = executor.submit(_parse_file, request, structlog.get_logger())
        try:
            assert b"DagCallbacksStarted" in parent.recv(4096)
            execute.assert_not_called()
            parent.sendall(
                comms._ResponseFrame(
                    id=0,
                    body=comms.OKResponse(ok=response == "granted").model_dump()
                    if response in {"denied", "granted"}
                    else None,
                    error=comms.ErrorResponse(error=ErrorType.GENERIC_ERROR).model_dump()
                    if response == "error"
                    else None,
                ).as_bytes()
            )
            if response == "granted":
                assert result.result(timeout=2) is None
                execute.assert_called_once_with(ANY)
            elif response == "error":
                # The request stays unstarted, so the manager retries it.
                assert result.result(timeout=2) is None
                execute.assert_not_called()
            else:
                with pytest.raises(SystemExit) as failure:
                    result.result(timeout=2)
                assert failure.value.code == os.EX_TEMPFAIL
                execute.assert_not_called()
        finally:
            # CommsDecoder uses blocking reads, including when an assertion above fails before the response.
            parent.shutdown(SHUT_RDWR)


@pytest.mark.parametrize("require_ack", [True, False])
def test_callback_import_timeout_with_unanswered_api_request_requests_redelivery(
    tmp_path, monkeypatch, configure_testing_dag_bundle, require_ack
):
    dag_file = tmp_path / "blocked_variable.py"
    dag_file.write_text(
        "from airflow.sdk import DAG, Variable\n"
        "value = Variable.get('blocked_variable')\n"
        "dag = DAG('blocked_variable', on_failure_callback=lambda context: None)\n"
    )
    request = DagFileParseRequest(
        file=str(dag_file),
        bundle_path=str(tmp_path),
        bundle_name="testing",
        callbacks_require_ack=require_ack,
        callback_requests=[
            DagCallbackRequest(
                filepath=dag_file.name,
                bundle_name="testing",
                bundle_version=None,
                dag_id="blocked_variable",
                run_id="run",
            )
        ],
    )
    child, parent = socketpair()
    with (
        child,
        parent,
        configure_testing_dag_bundle(tmp_path),
        conf_vars(
            {
                ("core", "dagbag_import_timeout"): "0.1",
                ("core", "load_examples"): "False",
            }
        ),
    ):
        decoder = CommsDecoder(socket=child)
        monkeypatch.setattr(task_runner, "SUPERVISOR_COMMS", decoder, raising=False)
        if require_ack:
            with pytest.raises(SystemExit) as exit_info:
                _parse_file(request, log=structlog.get_logger())
            assert exit_info.value.code == os.EX_TEMPFAIL
        else:
            assert _parse_file(request, log=structlog.get_logger()) is None
        parent.settimeout(1)
        assert b"blocked_variable" in parent.recv(4096)


@conf_vars({("dag_processor", "dag_version_inflation_check_level"): "error"})
def test_parse_file_static_check_with_error():
    result = _parse_file(
        DagFileParseRequest(
            file=f"{TEST_DAG_FOLDER}/test_dag_version_inflation_check.py",
            bundle_path=TEST_DAG_FOLDER,
            bundle_name="testing",
        ),
        log=structlog.get_logger(),
    )

    assert result.serialized_dags == []
    assert list(result.import_errors.keys()) == ["test_dag_version_inflation_check.py"]
    assert result.warnings is None
    assert "Don't use the variables as arguments" in next(iter(result.import_errors.values()))


@conf_vars({("dag_processor", "dag_version_inflation_check_level"): "error"})
def test_parse_file_static_check_error_still_executes_callbacks(spy_agency):
    """Callbacks for already-scheduled runs must run even when the stability check blocks parsing."""
    from airflow import DAG

    called = False

    def on_failure(context):
        nonlocal called
        called = True

    dag = DAG(dag_id="a", on_failure_callback=on_failure)

    def fake_collect_dags(self, *args, **kwargs):
        self.dags[dag.dag_id] = dag

    spy_agency.spy_on(DagBag.collect_dags, call_fake=fake_collect_dags, owner=DagBag)

    requests = [
        DagCallbackRequest(
            filepath="test_dag_version_inflation_check.py",
            msg="Message",
            dag_id="a",
            run_id="b",
            bundle_name="testing",
            bundle_version=None,
        )
    ]
    result = _parse_file(
        DagFileParseRequest(
            file=f"{TEST_DAG_FOLDER}/test_dag_version_inflation_check.py",
            bundle_path=TEST_DAG_FOLDER,
            bundle_name="testing",
            callback_requests=requests,
        ),
        log=structlog.get_logger(),
    )

    assert result is None
    assert called is True


def test_parse_file_static_check_with_default_warning():
    result = _parse_file(
        DagFileParseRequest(
            file=f"{TEST_DAG_FOLDER}/test_dag_version_inflation_check.py",
            bundle_path=TEST_DAG_FOLDER,
            bundle_name="testing",
        ),
        log=structlog.get_logger(),
    )

    assert len(result.serialized_dags) > 0
    assert len(result.warnings) == len(result.serialized_dags)
    assert all(
        warning.get("dag_id") and warning.get("warning_type") and warning.get("message")
        for warning in result.warnings
    )


@patch.object(DagBag, "dag_warnings", new_callable=PropertyMock)
def test_parse_file_reports_definitions_source_codes_and_dag_warnings(mock_dag_warnings, tmp_path):
    source = "from airflow.sdk import DAG\n\ndag = DAG('member', schedule=None)\n"
    with zipfile.ZipFile(tmp_path / "dags.zip", "w") as zf:
        zf.writestr("member.py", source)
    mock_dag_warnings.return_value = {DagWarning("member", "test:deprecated_field", "Deprecated field")}

    result = _parse_file(
        DagFileParseRequest(
            file=os.fspath(tmp_path / "dags.zip"), bundle_path=tmp_path, bundle_name="testing"
        ),
        log=structlog.get_logger(),
    )

    assert result.parsed_definitions == ["dags.zip/member.py"]
    assert result.dag_source_codes == {"member": DagSourceCode(source_code=source, language="python")}
    assert result.warnings == [
        {"dag_id": "member", "warning_type": "test:deprecated_field", "message": "Deprecated field"}
    ]


TASK_GROUP_CYCLE_DAGS = """
from airflow.sdk import DAG, BaseOperator, TaskGroup

for dag_id in ("cyclic", "acyclic", "unserializable"):
    with DAG(dag_id, schedule=None):
        with TaskGroup("group") as group:
            a = BaseOperator(task_id="a")
            b = BaseOperator(task_id="b")
        a >> BaseOperator(task_id="bridge", task_group=group if dag_id == "acyclic" else None) >> b
"""


def test_parse_file_task_group_cycle_warning(tmp_path):
    dag_file = tmp_path / "task_group_cycle_dags.py"
    dag_file.write_text(TASK_GROUP_CYCLE_DAGS)
    to_dict = DagSerialization.to_dict

    def fail_to_serialize_unserializable(dag):
        if dag.dag_id == "unserializable":
            raise ValueError("serialization failed")
        return to_dict(dag)

    with patch.object(
        DagSerialization, "to_dict", autospec=True, side_effect=fail_to_serialize_unserializable
    ):
        result = _parse_file(
            DagFileParseRequest(file=str(dag_file), bundle_path=tmp_path, bundle_name="testing"),
            log=structlog.get_logger(),
        )

    assert [(warning["dag_id"], warning["warning_type"]) for warning in result.warnings] == [
        ("cyclic", "task group cycle")
    ]


def test_callback_processing_does_not_update_timestamps():
    """Callback processing should not update last_finish_time to prevent stale DAG detection."""
    stat = process_parse_results(
        run_duration=1.0,
        finish_time=timezone.utcnow(),
        run_count=5,
        bundle_name="test",
        parsing_result=None,
        is_callback_only=True,
    )

    assert stat.last_finish_time is None
    assert stat.run_count == 5


def test_normal_parsing_updates_timestamps():
    """last_finish_time should be updated when parsing a dag file."""
    finish_time = timezone.utcnow()

    stat = process_parse_results(
        run_duration=2.0,
        finish_time=finish_time,
        run_count=3,
        bundle_name="test-bundle",
        parsing_result=DagFileParsingResult(fileloc="test.py", serialized_dags=[]),
        is_callback_only=False,
    )

    assert stat.last_finish_time == finish_time
    assert stat.run_count == 4
    assert stat.import_errors == 0


def test_import_error_updates_timestamps():
    """last_finish_time should be updated when parsing a dag file results in import errors."""
    finish_time = timezone.utcnow()

    stat = process_parse_results(
        run_duration=1.5,
        finish_time=finish_time,
        run_count=2,
        bundle_name="test-bundle",
        parsing_result=None,
        is_callback_only=False,
    )

    assert stat.last_finish_time == finish_time
    assert stat.run_count == 3
    assert stat.import_errors == 1


class TestExecuteCallbacks:
    def test_execute_callbacks_locks_bundle_version(self):
        callbacks = [
            DagCallbackRequest(
                filepath="test.py",
                dag_id="test_dag",
                run_id="test_run",
                bundle_name="testing",
                bundle_version="some_commit_hash",
                is_failure_callback=False,
                msg=None,
            )
        ]
        log = MagicMock(spec=FilteringBoundLogger)
        dagbag = MagicMock(spec=DagBag)

        with (
            patch("airflow.dag_processing.processor.BundleVersionLock") as mock_lock,
            patch("airflow.dag_processing.processor._execute_dag_callbacks") as mock_execute,
        ):
            _execute_callbacks(dagbag, callbacks, log)

        mock_lock.assert_called_once_with(bundle_name="testing", bundle_version="some_commit_hash")
        mock_lock.return_value.__enter__.assert_called_once()
        mock_lock.return_value.__exit__.assert_called_once()
        mock_execute.assert_called_once_with(dagbag, callbacks[0], log, team_name=None, before_execute=None)

    def test_execute_callbacks_continues_after_failed_request(self, spy_agency):
        """A request for a removed Dag must not abort the remaining requests in the batch."""
        called = False

        def on_failure(context):
            nonlocal called
            called = True

        dag = DAG(dag_id="a", on_failure_callback=on_failure)

        def fake_collect_dags(self, *args, **kwargs):
            self.dags[dag.dag_id] = dag

        spy_agency.spy_on(DagBag.collect_dags, call_fake=fake_collect_dags, owner=DagBag)
        dagbag = DagBag()
        dagbag.collect_dags()

        def make_request(dag_id):
            return DagCallbackRequest(
                filepath="test.py",
                dag_id=dag_id,
                run_id="test_run",
                bundle_name="testing",
                bundle_version=None,
                is_failure_callback=True,
                msg="Message",
            )

        log = MagicMock(spec=FilteringBoundLogger)
        _execute_callbacks(dagbag, [make_request("removed_dag"), make_request("a")], log)

        assert called is True
        log.exception.assert_called_once()
        assert log.exception.call_args.kwargs["dag_id"] == "removed_dag"
        assert "context_from_server" not in log.exception.call_args.kwargs["request"]


class TestExecuteDagCallbacks:
    """Test the _execute_dag_callbacks function with context_from_server"""

    def test_execute_dag_callbacks_with_context_from_server(self, spy_agency):
        """Test _execute_dag_callbacks uses RuntimeTaskInstance context when context_from_server is provided"""
        called = False
        context_received = None

        def on_failure(context):
            nonlocal called, context_received
            called = True
            context_received = context

        with DAG(dag_id="test_dag", on_failure_callback=on_failure) as dag:
            BaseOperator(task_id="test_task")

        def fake_collect_dags(self, *args, **kwargs):
            self.dags[dag.dag_id] = dag

        spy_agency.spy_on(DagBag.collect_dags, call_fake=fake_collect_dags, owner=DagBag)

        dagbag = DagBag()
        dagbag.collect_dags()

        current_time = timezone.utcnow()
        dag_run_data = DRDataModel(
            dag_id="test_dag",
            run_id="test_run",
            logical_date=current_time,
            data_interval_start=current_time,
            data_interval_end=current_time,
            run_after=current_time,
            start_date=current_time,
            end_date=None,
            run_type="manual",
            state="running",
            consumed_asset_events=[],
            partition_key=None,
        )

        ti_data = TIDataModel(
            id=uuid.uuid4(),
            dag_id="test_dag",
            task_id="test_task",
            run_id="test_run",
            map_index=-1,
            try_number=1,
            dag_version_id=uuid.uuid4(),
        )

        context_from_server = DagRunContext(dag_run=dag_run_data, last_ti=ti_data)

        request = DagCallbackRequest(
            filepath="test.py",
            dag_id="test_dag",
            run_id="test_run",
            bundle_name="testing",
            bundle_version=None,
            context_from_server=context_from_server,
            is_failure_callback=True,
            msg="Test failure message",
        )

        log = structlog.get_logger()
        _execute_dag_callbacks(dagbag, request, log)

        assert called is True
        assert context_received is not None
        # When context_from_server is provided, we get a full RuntimeTaskInstance context
        assert "dag_run" in context_received
        assert "logical_date" in context_received
        assert "reason" in context_received
        assert context_received["reason"] == "Test failure message"
        # Check that we have template context variables from RuntimeTaskInstance
        assert "ts" in context_received
        assert "params" in context_received
        from airflow.sdk.definitions.context import CallbackSource

        assert context_received["callback"].source is CallbackSource.DAG

    def test_execute_dag_callbacks_missing_last_ti_task_falls_back_to_minimal_context(self, spy_agency):
        """A removed last_ti task must not drop the callback; it runs with the minimal context."""
        called = False
        context_received = None

        def on_failure(context):
            nonlocal called, context_received
            called = True
            context_received = context

        with DAG(dag_id="test_dag", on_failure_callback=on_failure) as dag:
            BaseOperator(task_id="test_task")

        def fake_collect_dags(self, *args, **kwargs):
            self.dags[dag.dag_id] = dag

        spy_agency.spy_on(DagBag.collect_dags, call_fake=fake_collect_dags, owner=DagBag)
        dagbag = DagBag()
        dagbag.collect_dags()

        current_time = timezone.utcnow()
        dag_run_data = DRDataModel(
            dag_id="test_dag",
            run_id="test_run",
            logical_date=current_time,
            data_interval_start=current_time,
            data_interval_end=current_time,
            run_after=current_time,
            start_date=current_time,
            end_date=None,
            run_type="manual",
            state="running",
            consumed_asset_events=[],
            partition_key=None,
        )
        ti_data = TIDataModel(
            id=uuid.uuid4(),
            dag_id="test_dag",
            task_id="removed_task",
            run_id="test_run",
            map_index=-1,
            try_number=1,
            dag_version_id=uuid.uuid4(),
        )

        request = DagCallbackRequest(
            filepath="test.py",
            dag_id="test_dag",
            run_id="test_run",
            bundle_name="testing",
            bundle_version=None,
            context_from_server=DagRunContext(dag_run=dag_run_data, last_ti=ti_data),
            is_failure_callback=True,
            msg="Test failure message",
        )

        _execute_dag_callbacks(dagbag, request, structlog.get_logger())

        assert called is True
        assert context_received is not None
        assert context_received["dag"] is dag
        assert context_received["run_id"] == "test_run"
        assert context_received["reason"] == "Test failure message"
        # The rich template context requires the task; the fallback has none of it
        assert "ts" not in context_received

    def test_execute_dag_callbacks_without_context_from_server(self, spy_agency):
        """Test _execute_dag_callbacks falls back to simple context when context_from_server is None"""
        called = False
        context_received = None

        def on_failure(context):
            nonlocal called, context_received
            called = True
            context_received = context

        with DAG(dag_id="test_dag", on_failure_callback=on_failure) as dag:
            BaseOperator(task_id="test_task")

        def fake_collect_dags(self, *args, **kwargs):
            self.dags[dag.dag_id] = dag

        spy_agency.spy_on(DagBag.collect_dags, call_fake=fake_collect_dags, owner=DagBag)

        dagbag = DagBag()
        dagbag.collect_dags()

        request = DagCallbackRequest(
            filepath="test.py",
            dag_id="test_dag",
            run_id="test_run",
            bundle_name="testing",
            bundle_version=None,
            context_from_server=None,  # No context from server
            is_failure_callback=True,
            msg="Test failure message",
        )

        log = structlog.get_logger()
        _execute_dag_callbacks(dagbag, request, log)

        assert called is True
        assert context_received is not None
        # When context_from_server is None, we get simple context
        assert context_received["dag"] == dag
        assert context_received["run_id"] == "test_run"
        assert context_received["reason"] == "Test failure message"
        # Should not have template context variables
        assert "ts" not in context_received
        assert "params" not in context_received
        from airflow.sdk.definitions.context import CallbackSource

        assert context_received["callback"].source is CallbackSource.DAG

    def test_execute_dag_callbacks_success_callback(self, spy_agency):
        """Test _execute_dag_callbacks executes success callback with context_from_server"""
        called = False
        context_received = None

        def on_success(context):
            nonlocal called, context_received
            called = True
            context_received = context

        with DAG(dag_id="test_dag", on_success_callback=on_success) as dag:
            BaseOperator(task_id="test_task")

        def fake_collect_dags(self, *args, **kwargs):
            self.dags[dag.dag_id] = dag

        spy_agency.spy_on(DagBag.collect_dags, call_fake=fake_collect_dags, owner=DagBag)

        dagbag = DagBag()
        dagbag.collect_dags()

        # Create test data
        current_time = timezone.utcnow()
        dag_run_data = DRDataModel(
            dag_id="test_dag",
            run_id="test_run",
            logical_date=current_time,
            data_interval_start=current_time,
            data_interval_end=current_time,
            run_after=current_time,
            start_date=current_time,
            end_date=None,
            run_type="manual",
            state="success",
            consumed_asset_events=[],
            partition_key=None,
        )

        ti_data = TIDataModel(
            id=uuid.uuid4(),
            dag_id="test_dag",
            task_id="test_task",
            run_id="test_run",
            map_index=-1,
            try_number=1,
            dag_version_id=uuid.uuid4(),
        )

        context_from_server = DagRunContext(dag_run=dag_run_data, last_ti=ti_data)

        request = DagCallbackRequest(
            filepath="test.py",
            dag_id="test_dag",
            run_id="test_run",
            bundle_name="testing",
            bundle_version=None,
            context_from_server=context_from_server,
            is_failure_callback=False,  # Success callback
            msg="Test success message",
        )

        log = structlog.get_logger()
        _execute_dag_callbacks(dagbag, request, log)

        assert called is True
        assert context_received is not None
        assert "dag_run" in context_received
        assert context_received["reason"] == "Test success message"

    def test_execute_dag_callbacks_multiple_callbacks(self, spy_agency):
        """Test _execute_dag_callbacks executes multiple callbacks"""
        call_count = 0

        def on_failure_1(context):
            nonlocal call_count
            call_count += 1

        def on_failure_2(context):
            nonlocal call_count
            call_count += 1

        with DAG(dag_id="test_dag", on_failure_callback=[on_failure_1, on_failure_2]) as dag:
            BaseOperator(task_id="test_task")

        def fake_collect_dags(self, *args, **kwargs):
            self.dags[dag.dag_id] = dag

        spy_agency.spy_on(DagBag.collect_dags, call_fake=fake_collect_dags, owner=DagBag)

        dagbag = DagBag()
        dagbag.collect_dags()

        request = DagCallbackRequest(
            filepath="test.py",
            dag_id="test_dag",
            run_id="test_run",
            bundle_name="testing",
            bundle_version=None,
            is_failure_callback=True,
            msg="Test failure message",
        )

        log = structlog.get_logger()
        _execute_dag_callbacks(dagbag, request, log)

        assert call_count == 2

    def test_execute_dag_callbacks_no_callback_defined(self, spy_agency):
        """Test _execute_dag_callbacks when no callback is defined"""
        with DAG(dag_id="test_dag") as dag:  # No callbacks defined
            BaseOperator(task_id="test_task")

        def fake_collect_dags(self, *args, **kwargs):
            self.dags[dag.dag_id] = dag

        spy_agency.spy_on(DagBag.collect_dags, call_fake=fake_collect_dags, owner=DagBag)

        dagbag = DagBag()
        dagbag.collect_dags()

        request = DagCallbackRequest(
            filepath="test.py",
            dag_id="test_dag",
            run_id="test_run",
            bundle_name="testing",
            bundle_version=None,
            is_failure_callback=True,
            msg="Test failure message",
        )

        log = MagicMock(spec=FilteringBoundLogger)
        _execute_dag_callbacks(dagbag, request, log)

        # Should log warning about no callback found
        log.warning.assert_called_once_with("Callback requested, but dag didn't have any", dag_id="test_dag")

    def test_execute_dag_callbacks_missing_dag(self):
        """Test _execute_dag_callbacks raises ValueError for missing DAG"""
        dagbag = DagBag()

        request = DagCallbackRequest(
            filepath="test.py",
            dag_id="missing_dag",
            run_id="test_run",
            bundle_name="testing",
            bundle_version=None,
            is_failure_callback=True,
            msg="Test failure message",
        )

        log = structlog.get_logger()

        with pytest.raises(ValueError, match="DAG 'missing_dag' not found in DagBag"):
            _execute_dag_callbacks(dagbag, request, log)

    def test_execute_dag_callbacks_native_dag(self, tmp_path):
        dagbag = DagBag(dag_folder=tmp_path)
        native_dag = DAG("native_dag", schedule=None)
        dagbag.dags["native_dag"] = DagSerialization.from_dict(DagSerialization.to_dict(native_dag))
        request = DagCallbackRequest(
            filepath="dags.native",
            dag_id="native_dag",
            run_id="test_run",
            bundle_name="testing",
            bundle_version=None,
            is_failure_callback=True,
        )

        with pytest.raises(ValueError, match="DAG 'native_dag' is a native Lang-SDK Dag"):
            _execute_dag_callbacks(dagbag, request, structlog.get_logger())

    @pytest.mark.parametrize(
        ("xcom_operation", "expected_message_type", "expected_message", "mock_response"),
        [
            (
                lambda ti, task_ids: ti.xcom_pull(key="report_df", task_ids=task_ids),
                "GetXComSequenceSlice",
                GetXComSequenceSlice(
                    key="report_df",
                    dag_id="test_dag",
                    run_id="test_run",
                    task_id="test_task",
                    start=None,
                    stop=None,
                    step=None,
                    include_prior_dates=False,
                ),
                XComSequenceSliceResult(root=["test data"]),
            ),
            (
                lambda ti, task_ids: ti.xcom_pull(key="single_value", task_ids=["test_task"]),
                "GetXComSequenceSlice",
                GetXComSequenceSlice(
                    key="single_value",
                    dag_id="test_dag",
                    run_id="test_run",
                    task_id="test_task",
                    start=None,
                    stop=None,
                    step=None,
                    include_prior_dates=False,
                ),
                XComSequenceSliceResult(root=["test data"]),
            ),
            (
                lambda ti, task_ids: ti.xcom_pull(key="direct_value", task_ids="test_task", map_indexes=None),
                "GetXCom",
                GetXCom(
                    key="direct_value",
                    dag_id="test_dag",
                    run_id="test_run",
                    task_id="test_task",
                    map_index=None,
                    include_prior_dates=False,
                ),
                XComResult(
                    key="direct_value",
                    value="test",
                ),
            ),
        ],
    )
    def test_notifier_xcom_operations_send_correct_messages(
        self,
        spy_agency,
        mock_supervisor_comms,
        xcom_operation,
        expected_message_type,
        expected_message,
        mock_response,
    ):
        """Test that different XCom operations send correct message types"""

        mock_supervisor_comms.send.return_value = mock_response

        class TestNotifier:
            def __call__(self, context):
                ti = context["ti"]
                dag = context["dag"]
                task_ids = list(dag.task_dict)
                xcom_operation(ti, task_ids)

        with DAG(dag_id="test_dag", on_success_callback=TestNotifier()) as dag:
            BaseOperator(task_id="test_task")

        def fake_collect_dags(self, *args, **kwargs):
            self.dags[dag.dag_id] = dag

        spy_agency.spy_on(DagBag.collect_dags, call_fake=fake_collect_dags, owner=DagBag)

        dagbag = DagBag()
        dagbag.collect_dags()

        current_time = timezone.utcnow()
        request = DagCallbackRequest(
            filepath="test.py",
            dag_id="test_dag",
            run_id="test_run",
            bundle_name="testing",
            bundle_version=None,
            context_from_server=DagRunContext(
                dag_run=DRDataModel(
                    dag_id="test_dag",
                    run_id="test_run",
                    logical_date=current_time,
                    data_interval_start=current_time,
                    data_interval_end=current_time,
                    run_after=current_time,
                    start_date=current_time,
                    end_date=None,
                    run_type="manual",
                    state="success",
                    consumed_asset_events=[],
                    partition_key=None,
                ),
                last_ti=TIDataModel(
                    id=uuid.uuid4(),
                    dag_id="test_dag",
                    task_id="test_task",
                    run_id="test_run",
                    map_index=-1,
                    try_number=1,
                    dag_version_id=uuid.uuid4(),
                ),
            ),
            is_failure_callback=False,
            msg="Test success message",
        )

        _execute_dag_callbacks(dagbag, request, structlog.get_logger())

        mock_supervisor_comms.send.assert_called_once_with(msg=expected_message)

    @pytest.mark.parametrize(
        ("request_operation", "operation_type", "mock_response", "operation_response"),
        [
            (
                lambda context: context["task_instance"].get_ti_count(dag_id="test_dag"),
                GetTICount(dag_id="test_dag"),
                TICount(count=2),
                "Got response 2",
            ),
            (
                lambda context: context["task_instance"].get_task_states(
                    dag_id="test_dag", task_ids=["test_task"]
                ),
                GetTaskStates(
                    dag_id="test_dag",
                    task_ids=["test_task"],
                ),
                TaskStatesResult(task_states={"test_run": {"task1": "running"}}),
                "Got response {'test_run': {'task1': 'running'}}",
            ),
        ],
    )
    def test_dagfileprocessorprocess_request_handler_operations(
        self,
        spy_agency,
        mock_supervisor_comms,
        request_operation,
        operation_type,
        mock_response,
        operation_response,
        caplog,
    ):
        """Test that DagFileProcessorProcess Request Handler Operations"""

        mock_supervisor_comms.send.return_value = mock_response

        def callback_fn(context):
            log = structlog.get_logger()
            log.info("Callback started..")
            log.info("Got response %s", request_operation(context))

        with DAG(dag_id="test_dag", on_success_callback=callback_fn) as dag:
            BaseOperator(task_id="test_task")

        def fake_collect_dags(self, *args, **kwargs):
            self.dags[dag.dag_id] = dag

        spy_agency.spy_on(DagBag.collect_dags, call_fake=fake_collect_dags, owner=DagBag)

        dagbag = DagBag()
        dagbag.collect_dags()

        current_time = timezone.utcnow()
        request = DagCallbackRequest(
            filepath="test.py",
            dag_id="test_dag",
            run_id="test_run",
            bundle_name="testing",
            bundle_version=None,
            context_from_server=DagRunContext(
                dag_run=DRDataModel(
                    dag_id="test_dag",
                    run_id="test_run",
                    logical_date=current_time,
                    data_interval_start=current_time,
                    data_interval_end=current_time,
                    run_after=current_time,
                    start_date=current_time,
                    end_date=None,
                    run_type="manual",
                    state="success",
                    consumed_asset_events=[],
                    partition_key=None,
                ),
                last_ti=TIDataModel(
                    id=uuid.uuid4(),
                    dag_id="test_dag",
                    task_id="test_task",
                    run_id="test_run",
                    map_index=-1,
                    try_number=1,
                    dag_version_id=uuid.uuid4(),
                ),
            ),
            is_failure_callback=False,
            msg="Test success message",
        )

        _execute_dag_callbacks(dagbag, request, structlog.get_logger())

        mock_supervisor_comms.send.assert_called_once_with(msg=operation_type)
        assert operation_response in caplog.text


class TestExecuteTaskCallbacks:
    """Test the _execute_task_callbacks function"""

    def test_execute_task_callbacks_failure_callback(self, spy_agency):
        """Test _execute_task_callbacks executes failure callbacks"""
        called = False
        context_received = None

        def on_failure(context):
            nonlocal called, context_received
            called = True
            context_received = context

        with DAG(dag_id="test_dag") as dag:
            BaseOperator(task_id="test_task", on_failure_callback=on_failure)

        def fake_collect_dags(self, *args, **kwargs):
            self.dags[dag.dag_id] = dag

        spy_agency.spy_on(DagBag.collect_dags, call_fake=fake_collect_dags, owner=DagBag)

        dagbag = DagBag()
        dagbag.collect_dags()

        ti_data = TIDataModel(
            id=uuid.uuid4(),
            dag_id="test_dag",
            task_id="test_task",
            run_id="test_run",
            try_number=1,
            dag_version_id=uuid.uuid4(),
        )

        request = TaskCallbackRequest(
            filepath="test.py",
            msg="Task failed",
            ti=ti_data,
            bundle_name="testing",
            bundle_version=None,
            task_callback_type=TaskInstanceState.FAILED,
        )

        log = structlog.get_logger()
        _execute_task_callbacks(dagbag, request, log)

        assert called is True
        assert context_received is not None
        assert context_received["dag"] == dag
        assert "ti" in context_received
        from airflow.sdk.definitions.context import CallbackSource

        assert context_received["callback"].source is CallbackSource.TASK

    def test_execute_task_callbacks_retry_callback(self, spy_agency):
        """Test _execute_task_callbacks executes retry callbacks"""
        called = False
        context_received = None

        def on_retry(context):
            nonlocal called, context_received
            called = True
            context_received = context

        with DAG(dag_id="test_dag") as dag:
            BaseOperator(task_id="test_task", on_retry_callback=on_retry)

        def fake_collect_dags(self, *args, **kwargs):
            self.dags[dag.dag_id] = dag

        spy_agency.spy_on(DagBag.collect_dags, call_fake=fake_collect_dags, owner=DagBag)

        dagbag = DagBag()
        dagbag.collect_dags()

        ti_data = TIDataModel(
            id=uuid.uuid4(),
            dag_id="test_dag",
            task_id="test_task",
            run_id="test_run",
            map_index=-1,
            try_number=1,
            dag_version_id=uuid.uuid4(),
            state=TaskInstanceState.UP_FOR_RETRY,
        )

        request = TaskCallbackRequest(
            filepath="test.py",
            msg="Task retrying",
            ti=ti_data,
            bundle_name="testing",
            bundle_version=None,
            task_callback_type=TaskInstanceState.UP_FOR_RETRY,
        )

        log = structlog.get_logger()
        _execute_task_callbacks(dagbag, request, log)

        assert called is True
        assert context_received is not None
        assert context_received["dag"] == dag
        assert "ti" in context_received

    def test_execute_task_callbacks_with_context_from_server(self, spy_agency):
        """Test _execute_task_callbacks with context_from_server creates full context"""
        called = False
        context_received = None

        def on_failure(context):
            nonlocal called, context_received
            called = True
            context_received = context

        with DAG(dag_id="test_dag") as dag:
            BaseOperator(task_id="test_task", on_failure_callback=on_failure)

        def fake_collect_dags(self, *args, **kwargs):
            self.dags[dag.dag_id] = dag

        spy_agency.spy_on(DagBag.collect_dags, call_fake=fake_collect_dags, owner=DagBag)

        dagbag = DagBag()
        dagbag.collect_dags()

        dag_run = DagRun(
            dag_id="test_dag",
            run_id="test_run",
            logical_date=timezone.utcnow(),
            start_date=timezone.utcnow(),
            run_type="manual",
            state=DagRunState.RUNNING,
        )
        dag_run.run_after = timezone.utcnow()

        ti_data = TIDataModel(
            id=uuid.uuid4(),
            dag_id="test_dag",
            task_id="test_task",
            run_id="test_run",
            try_number=1,
            dag_version_id=uuid.uuid4(),
        )

        context_from_server = TIRunContext(
            dag_run=dag_run,
            max_tries=3,
        )

        request = TaskCallbackRequest(
            filepath="test.py",
            msg="Task failed",
            ti=ti_data,
            bundle_name="testing",
            bundle_version=None,
            task_callback_type=TaskInstanceState.FAILED,
            context_from_server=context_from_server,
        )

        log = structlog.get_logger()
        _execute_task_callbacks(dagbag, request, log)

        assert called is True
        assert context_received is not None
        # When context_from_server is provided, we get a full RuntimeTaskInstance context
        assert "dag_run" in context_received
        assert "logical_date" in context_received

    def test_execute_task_callbacks_not_failure_callback(self, spy_agency):
        """Test _execute_task_callbacks when request is not a failure callback"""
        called = False

        def on_failure(context):
            nonlocal called
            called = True

        with DAG(dag_id="test_dag") as dag:
            BaseOperator(task_id="test_task", on_failure_callback=on_failure)

        def fake_collect_dags(self, *args, **kwargs):
            self.dags[dag.dag_id] = dag

        spy_agency.spy_on(DagBag.collect_dags, call_fake=fake_collect_dags, owner=DagBag)

        dagbag = DagBag()
        dagbag.collect_dags()

        ti_data = TIDataModel(
            id=uuid.uuid4(),
            dag_id="test_dag",
            task_id="test_task",
            run_id="test_run",
            try_number=1,
            dag_version_id=uuid.uuid4(),
            state=TaskInstanceState.SUCCESS,
        )

        request = TaskCallbackRequest(
            filepath="test.py",
            msg="Task succeeded",
            ti=ti_data,
            bundle_name="testing",
            bundle_version=None,
            task_callback_type=TaskInstanceState.SUCCESS,
        )

        log = structlog.get_logger()
        _execute_task_callbacks(dagbag, request, log)

        # Should not call the callback since it's not a failure callback
        assert called is False

    def test_execute_task_callbacks_multiple_callbacks(self, spy_agency):
        """Test _execute_task_callbacks with multiple callbacks"""
        call_count = 0

        def on_failure_1(context):
            nonlocal call_count
            call_count += 1

        def on_failure_2(context):
            nonlocal call_count
            call_count += 1

        with DAG(dag_id="test_dag") as dag:
            BaseOperator(task_id="test_task", on_failure_callback=[on_failure_1, on_failure_2])

        def fake_collect_dags(self, *args, **kwargs):
            self.dags[dag.dag_id] = dag

        spy_agency.spy_on(DagBag.collect_dags, call_fake=fake_collect_dags, owner=DagBag)

        dagbag = DagBag()
        dagbag.collect_dags()

        ti_data = TIDataModel(
            id=uuid.uuid4(),
            dag_id="test_dag",
            task_id="test_task",
            run_id="test_run",
            try_number=1,
            dag_version_id=uuid.uuid4(),
            state=TaskInstanceState.FAILED,
        )

        request = TaskCallbackRequest(
            filepath="test.py",
            msg="Task failed",
            ti=ti_data,
            bundle_name="testing",
            bundle_version=None,
            task_callback_type=TaskInstanceState.FAILED,
        )

        log = structlog.get_logger()
        _execute_task_callbacks(dagbag, request, log)

        assert call_count == 2

    @pytest.mark.parametrize(
        ("dag_exists", "task_exists", "expected_error"),
        [
            (False, False, "DAG 'missing_dag' not found in DagBag"),
            (True, False, "Task 'missing_task' not found in DAG 'test_dag'"),
        ],
    )
    def test_execute_task_callbacks_missing_dag_or_task(
        self, spy_agency, dag_exists, task_exists, expected_error
    ):
        """Test _execute_task_callbacks raises ValueError for missing DAG or task"""
        if dag_exists:
            with DAG(dag_id="test_dag") as dag:
                BaseOperator(task_id="existing_task")

            def fake_collect_dags(self, *args, **kwargs):
                self.dags[dag.dag_id] = dag

            spy_agency.spy_on(DagBag.collect_dags, call_fake=fake_collect_dags, owner=DagBag)

            dagbag = DagBag()
            dagbag.collect_dags()
            dag_id = "test_dag"
            task_id = "missing_task"
        else:
            dagbag = DagBag()
            dag_id = "missing_dag"
            task_id = "test_task"

        ti_data = TIDataModel(
            id=uuid.uuid4(),
            dag_id=dag_id,
            task_id=task_id,
            run_id="test_run",
            try_number=1,
            dag_version_id=uuid.uuid4(),
        )

        request = TaskCallbackRequest(
            filepath="test.py",
            msg="Task failed",
            ti=ti_data,
            bundle_name="testing",
            bundle_version=None,
            task_callback_type=TaskInstanceState.FAILED,
        )

        log = structlog.get_logger()

        with pytest.raises(ValueError, match=expected_error):
            _execute_task_callbacks(dagbag, request, log)


def _recording_email_backend(
    to: list[str] | Iterable[str],
    subject: str,
    html_content: str,
    files: list[str] | None = None,
    dryrun: bool = False,
    cc: str | Iterable[str] | None = None,
    bcc: str | Iterable[str] | None = None,
    mime_subtype: str = "mixed",
    mime_charset: str = "utf-8",
    conn_id: str | None = None,
    custom_headers: dict[str, Any] | None = None,
    **kwargs,
) -> None:
    """Legacy ``[email] email_backend`` stub, patched with a spec'd mock in tests."""
    raise AssertionError("should be patched in the test")


class TestExecuteEmailCallbacks:
    """Test the email callback execution functionality."""

    @patch("airflow.dag_processing.processor._send_error_email_notification")
    def test_execute_email_callbacks_failure(self, mock_send_email):
        """Test email callback execution for task failure."""
        dagbag = MagicMock(spec=DagBag)
        with DAG(dag_id="test_dag") as dag:
            task = BaseOperator(task_id="test_task", email="test@example.com")
        dagbag.dags = {"test_dag": dag}

        # Create TI data
        ti_data = TIDataModel(
            id=str(uuid.uuid4()),
            task_id="test_task",
            dag_id="test_dag",
            run_id="test_run",
            logical_date="2023-01-01T00:00:00Z",
            try_number=1,
            attempt_number=1,
            state="failed",
            dag_version_id=str(uuid.uuid4()),
        )

        current_time = timezone.utcnow()
        request = EmailRequest(
            filepath="/path/to/dag.py",
            bundle_name="test_bundle",
            bundle_version="1.0.0",
            ti=ti_data,
            context_from_server=TIRunContext(
                dag_run=DRDataModel(
                    dag_id="test_dag",
                    run_id="test_run",
                    logical_date="2023-01-01T00:00:00Z",
                    data_interval_start=current_time,
                    data_interval_end=current_time,
                    run_after=current_time,
                    start_date=current_time,
                    end_date=None,
                    run_type="manual",
                    state="running",
                    consumed_asset_events=[],
                    partition_key=None,
                ),
                max_tries=2,
            ),
            email_type="failure",
            msg="Task failed",
        )

        log = MagicMock(spec=FilteringBoundLogger)
        runtime_ti = RuntimeTaskInstance.model_construct(
            **request.ti.model_dump(exclude_unset=True),
            task=task,
            _ti_context_from_server=request.context_from_server,
            max_tries=request.context_from_server.max_tries,
        )

        # Execute email callbacks
        _execute_email_callbacks(dagbag, request, log)

        # Verify email was sent
        mock_send_email.assert_called_once()
        call_args = mock_send_email.call_args[0]

        assert call_args[0] == task
        assert call_args[1].task_id == runtime_ti.task_id
        assert call_args[1].dag_id == runtime_ti.dag_id
        assert call_args[2] is not None  # context
        assert isinstance(call_args[3], Exception)
        assert call_args[3].args[0] == request.msg
        assert call_args[4] == log

    @patch("airflow.dag_processing.processor._send_error_email_notification")
    def test_execute_email_callbacks_retry(self, mock_send_email):
        """Test email callback execution for task retry."""
        dagbag = MagicMock(spec=DagBag)
        with DAG(dag_id="test_dag") as dag:
            task = BaseOperator(task_id="test_task", email=["test@example.com"])
        dagbag.dags = {"test_dag": dag}

        ti_data = TIDataModel(
            id=str(uuid.uuid4()),
            task_id="test_task",
            dag_id="test_dag",
            run_id="test_run",
            logical_date="2023-01-01T00:00:00Z",
            try_number=2,
            attempt_number=2,
            state="up_for_retry",
            dag_version_id=str(uuid.uuid4()),
        )

        current_time = timezone.utcnow()

        request = EmailRequest(
            filepath="/path/to/dag.py",
            bundle_name="test_bundle",
            bundle_version="1.0.0",
            ti=ti_data,
            email_type="retry",
            context_from_server=TIRunContext(
                dag_run=DRDataModel(
                    dag_id="test_dag",
                    run_id="test_run",
                    logical_date="2023-01-01T00:00:00Z",
                    data_interval_start=current_time,
                    data_interval_end=current_time,
                    run_after=current_time,
                    start_date=current_time,
                    end_date=None,
                    run_type="manual",
                    state="running",
                    consumed_asset_events=[],
                    partition_key=None,
                ),
                max_tries=2,
            ),
            msg="Task retry",
        )

        log = MagicMock(spec=FilteringBoundLogger)
        runtime_ti = RuntimeTaskInstance.model_construct(
            **request.ti.model_dump(exclude_unset=True),
            task=task,
            _ti_context_from_server=request.context_from_server,
            max_tries=request.context_from_server.max_tries,
        )

        # Execute email callbacks
        _execute_email_callbacks(dagbag, request, log)

        mock_send_email.assert_called_once()
        call_args = mock_send_email.call_args[0]

        assert call_args[0] == task
        assert call_args[1].task_id == runtime_ti.task_id
        assert call_args[1].dag_id == runtime_ti.dag_id
        assert call_args[2] is not None  # context
        assert isinstance(call_args[3], Exception)
        assert call_args[3].args[0] == request.msg
        assert call_args[4] == log

    @patch("airflow.dag_processing.processor._send_error_email_notification")
    def test_execute_email_callbacks_no_email_configured(self, mock_send_email):
        """Test email callback when no email is configured."""
        dagbag = MagicMock(spec=DagBag)
        with DAG(dag_id="test_dag") as dag:
            BaseOperator(task_id="test_task", email=None)
        dagbag.dags = {"test_dag": dag}

        ti_data = TIDataModel(
            id=str(uuid.uuid4()),
            task_id="test_task",
            dag_id="test_dag",
            run_id="test_run",
            logical_date="2023-01-01T00:00:00Z",
            try_number=1,
            attempt_number=1,
            state="failed",
            dag_version_id=str(uuid.uuid4()),
        )

        current_time = timezone.utcnow()
        request = EmailRequest(
            filepath="/path/to/dag.py",
            bundle_name="test_bundle",
            bundle_version="1.0.0",
            ti=ti_data,
            context_from_server=TIRunContext(
                dag_run=DRDataModel(
                    dag_id="test_dag",
                    run_id="test_run",
                    logical_date="2023-01-01T00:00:00Z",
                    data_interval_start=current_time,
                    data_interval_end=current_time,
                    run_after=current_time,
                    start_date=current_time,
                    end_date=None,
                    run_type="manual",
                    state="running",
                    consumed_asset_events=[],
                    partition_key=None,
                ),
                max_tries=2,
            ),
            email_type="failure",
        )

        log = MagicMock(spec=FilteringBoundLogger)

        # Execute email callbacks - should not raise exception
        _execute_email_callbacks(dagbag, request, log)

        # Verify warning was logged
        log.warning.assert_called_once()
        warning_call = log.warning.call_args[0][0]
        assert "Email callback requested but no email configured" in warning_call
        mock_send_email.assert_not_called()

    def test_execute_email_callbacks_email_disabled_for_type(self):
        """Test email callback when email is disabled for the specific type."""
        dagbag = MagicMock(spec=DagBag)
        with DAG(dag_id="test_dag") as dag:
            BaseOperator(task_id="test_task", email=["test@example.com"], email_on_failure=False)
        dagbag.dags = {"test_dag": dag}

        ti_data = TIDataModel(
            id=str(uuid.uuid4()),
            task_id="test_task",
            dag_id="test_dag",
            run_id="test_run",
            logical_date="2023-01-01T00:00:00Z",
            try_number=1,
            attempt_number=1,
            state="failed",
            dag_version_id=str(uuid.uuid4()),
        )

        current_time = timezone.utcnow()

        # Create request for failure (but email_on_failure is False)
        request = EmailRequest(
            filepath="/path/to/dag.py",
            bundle_name="test_bundle",
            bundle_version="1.0.0",
            ti=ti_data,
            context_from_server=TIRunContext(
                dag_run=DRDataModel(
                    dag_id="test_dag",
                    run_id="test_run",
                    logical_date="2023-01-01T00:00:00Z",
                    data_interval_start=current_time,
                    data_interval_end=current_time,
                    run_after=current_time,
                    start_date=current_time,
                    end_date=None,
                    run_type="manual",
                    state="running",
                    consumed_asset_events=[],
                    partition_key=None,
                ),
                max_tries=2,
            ),
            email_type="failure",
        )

        log = MagicMock(spec=FilteringBoundLogger)

        # Execute email callbacks
        _execute_email_callbacks(dagbag, request, log)

        # Verify info log about email being disabled
        log.info.assert_called_once()
        info_call = log.info.call_args[0][0]
        assert "Email not sent - task configured with email_on_" in info_call

    @pytest.mark.parametrize(
        ("dag_exists", "task_exists", "expected_error"),
        [
            (False, False, "DAG 'missing_dag' not found in DagBag"),
            (True, False, "Task 'missing_task' not found in DAG 'test_dag'"),
        ],
    )
    def test_execute_email_callbacks_missing_dag_or_task(
        self, spy_agency, dag_exists, task_exists, expected_error
    ):
        """Test _execute_email_callbacks raises ValueError for missing DAG or task"""
        if dag_exists:
            with DAG(dag_id="test_dag") as dag:
                BaseOperator(task_id="existing_task", email="test@example.com")

            def fake_collect_dags(self, *args, **kwargs):
                self.dags[dag.dag_id] = dag

            spy_agency.spy_on(DagBag.collect_dags, call_fake=fake_collect_dags, owner=DagBag)

            dagbag = DagBag()
            dagbag.collect_dags()
            dag_id = "test_dag"
            task_id = "missing_task"
        else:
            dagbag = DagBag()
            dag_id = "missing_dag"
            task_id = "test_task"

        ti_data = TIDataModel(
            id=uuid.uuid4(),
            dag_id=dag_id,
            task_id=task_id,
            run_id="test_run",
            try_number=1,
            dag_version_id=uuid.uuid4(),
        )

        current_time = timezone.utcnow()
        request = EmailRequest(
            filepath="test.py",
            bundle_name="testing",
            bundle_version=None,
            ti=ti_data,
            context_from_server=TIRunContext(
                dag_run=DRDataModel(
                    dag_id=dag_id,
                    run_id="test_run",
                    logical_date=current_time,
                    data_interval_start=current_time,
                    data_interval_end=current_time,
                    run_after=current_time,
                    start_date=current_time,
                    end_date=None,
                    run_type="manual",
                    state="running",
                    consumed_asset_events=[],
                    partition_key=None,
                ),
                max_tries=2,
            ),
            email_type="failure",
            msg="Task failed",
        )

        log = structlog.get_logger()

        with pytest.raises(ValueError, match=expected_error):
            _execute_email_callbacks(dagbag, request, log)

    def test_parse_file_passes_bundle_name_to_dagbag(self):
        """Test that _parse_file() creates BundleDagBag with correct bundle_name parameter"""
        # Mock the BundleDagBag constructor to capture its arguments
        with patch("airflow.dag_processing.processor.BundleDagBag") as mock_dagbag_class:
            # Create a mock instance with proper attributes for Pydantic validation
            mock_dagbag_instance = MagicMock()
            mock_dagbag_instance.dags = {}
            mock_dagbag_instance.import_errors = {}  # Must be a dict, not MagicMock for Pydantic validation
            mock_dagbag_instance.parsed_definitions = []
            mock_dagbag_instance.dag_source_codes = {}
            mock_dagbag_class.return_value = mock_dagbag_instance

            request = DagFileParseRequest(
                file="/test/dag.py",
                bundle_path=pathlib.Path("/test"),
                bundle_name="test_bundle",
                callback_requests=[],
            )

            _parse_file(request, log=structlog.get_logger())

            # Verify BundleDagBag was called with correct bundle_name
            mock_dagbag_class.assert_called_once()
            call_kwargs = mock_dagbag_class.call_args.kwargs
            assert call_kwargs["bundle_name"] == "test_bundle"

    def test_execute_email_callbacks_uses_custom_email_backend(self):
        """The Dag-processor path honours a custom ``[email] email_backend``, like the worker path."""
        backend = MagicMock(spec=_recording_email_backend)
        dagbag = MagicMock(spec=DagBag)
        with DAG(dag_id="test_dag") as dag:
            BaseOperator(task_id="test_task", email=["test@example.com"])
        dagbag.dags = {"test_dag": dag}

        current_time = timezone.utcnow()
        request = EmailRequest(
            filepath="/path/to/dag.py",
            bundle_name="test_bundle",
            bundle_version="1.0.0",
            ti=TIDataModel(
                id=str(uuid.uuid4()),
                task_id="test_task",
                dag_id="test_dag",
                run_id="test_run",
                logical_date="2023-01-01T00:00:00Z",
                try_number=1,
                attempt_number=1,
                state="failed",
                dag_version_id=str(uuid.uuid4()),
            ),
            context_from_server=TIRunContext(
                dag_run=DRDataModel(
                    dag_id="test_dag",
                    run_id="test_run",
                    logical_date="2023-01-01T00:00:00Z",
                    data_interval_start=current_time,
                    data_interval_end=current_time,
                    run_after=current_time,
                    start_date=current_time,
                    end_date=None,
                    run_type="manual",
                    state="running",
                    consumed_asset_events=[],
                    partition_key=None,
                ),
                max_tries=2,
            ),
            email_type="failure",
            msg="Task failed",
        )

        conf_overrides = {
            ("email", "email_backend"): f"{__name__}._recording_email_backend",
            ("email", "email_conn_id"): "my_smtp",
            ("email", "from_email"): "from@airflow",
        }
        with conf_vars(conf_overrides):
            with patch(f"{__name__}._recording_email_backend", backend):
                with patch(
                    "airflow.providers.smtp.notifications.smtp.SmtpNotifier", autospec=True
                ) as mock_smtp_notifier:
                    _execute_email_callbacks(dagbag, request, MagicMock(spec=FilteringBoundLogger))

        mock_smtp_notifier.assert_not_called()
        backend.assert_called_once()
        args, kwargs = backend.call_args
        assert args[0] == ["test@example.com"]
        assert kwargs["conn_id"] == "my_smtp"
        assert kwargs["from_email"] == "from@airflow"


class TestDagProcessingMessageTypes:
    def test_message_types_in_dag_processor(self):
        """
        Test that ToSupervisor is a superset of ToManager and ToTask is a superset of ToDagProcessor.

        This test ensures that when new message types are added to ToSupervisor or ToTask,
        they are also properly handled in ToManager and ToDagProcessor.
        """

        def get_type_names(union_type):
            union_args = typing.get_args(union_type.__args__[0])
            return {arg.__name__ for arg in union_args}

        supervisor_types = get_type_names(ToSupervisor)
        task_types = get_type_names(ToTask)

        manager_types = get_type_names(ToManager)
        dag_processor_types = get_type_names(ToDagProcessor)

        in_supervisor_but_not_in_manager = {
            "AwaitInputTask",
            "DeferTask",
            "DeleteXCom",
            "GetAssetByName",
            "GetAssetByUri",
            "GetAssetsByAlias",
            "GetAssetEventByAsset",
            "GetAssetEventByAssetAlias",
            "GetDagRun",
            "GetDagRunState",
            "GetDag",
            "GetDRCount",
            "GetTaskBreadcrumbs",
            "GetTaskRescheduleStartDate",
            "GetTICount",
            "GetTaskStates",
            "RescheduleTask",
            "RetryTask",
            "SetRenderedFields",
            "SetXCom",
            "SkipDownstreamTasks",
            "SucceedTask",
            "ValidateInletsAndOutlets",
            "TaskState",
            "TriggerDagRun",
            "ResendLoggingFD",
            "CreateHITLDetailPayload",
            "UpdateHITLDetail",
            "GetHITLDetailResponse",
            "SetRenderedMapIndex",
            "SetExecutionTimeout",
            # AIP-103 task/asset store — Dag processor has no task execution context.
            "GetTaskStateStore",
            "SetTaskStateStore",
            "DeleteTaskStateStore",
            "ClearTaskStateStore",
            "GetAssetStateStoreByName",
            "GetAssetStateStoreByUri",
            "SetAssetStateStoreByName",
            "SetAssetStateStoreByUri",
            "DeleteAssetStateStoreByName",
            "DeleteAssetStateStoreByUri",
            "ClearAssetStateStoreByName",
            "ClearAssetStateStoreByUri",
            "UpdateDagRunNote",
            # A language SDK runtime asks its supervisor's Python sidecar to resolve a mapped task.
            "ResolveArgBindings",
            # A language SDK runtime asks its supervisor to evaluate a retry policy, and the supervisor
            # runs it in the Python sidecar.
            "EvaluateRetryPolicy",
        }

        in_task_runner_but_not_in_dag_processing_process = {
            "ArgBindingsFailed",
            "ArgBindingsResult",
            "RetryDecisionResult",
            "AssetResult",
            "AssetsByAliasResult",
            "AssetEventsResult",
            "DagResult",
            "DagRunResult",
            "DagRunStateResult",
            "DRCount",
            "SentFDs",
            "StartupDetails",
            "TaskBreadcrumbsResult",
            "TaskRescheduleStartDate",
            "TICount",
            "TaskStatesResult",
            "InactiveAssetsResult",
            "CreateHITLDetailPayload",
            "HITLDetailRequestResult",
            "HITLDetailResponseResult",
            # AIP-103 task/asset store results — worker-only responses to the above messages.
            "TaskStateStoreResult",
            "AssetStateStoreResult",
        }

        supervisor_diff = supervisor_types - manager_types - in_supervisor_but_not_in_manager
        task_diff = task_types - dag_processor_types - in_task_runner_but_not_in_dag_processing_process

        assert not supervisor_diff, (
            f"New message types in ToSupervisor not handled in ToManager: "
            f"{len(supervisor_diff)} types found:\n"
            + "\n".join(f"  - {t}" for t in sorted(supervisor_diff))
            + "\n\nEither handle these types in ToManager or update in_supervisor_but_not_in_manager list."
        )

        assert not task_diff, (
            f"New message types in ToTask not handled in ToDagProcessor: "
            f"{len(task_diff)} types found:\n"
            + "\n".join(f"  - {t}" for t in sorted(task_diff))
            + "\n\nEither handle these types in ToDagProcessor or update in_task_runner_but_not_in_dag_processing_process list."
        )


class TestDagFileProcessorProcess:
    def test_registered_message_types(self):
        expected = set(typing.get_args(typing.get_args(ToManager)[0]))
        assert set(DagFileProcessorProcess._request_handlers) == expected

    @pytest.mark.parametrize(
        "message_type",
        sorted(
            set(typing.get_args(typing.get_args(ToManager)[0]))
            - {
                DagCallbacksStarted,
                DagCallbacksNotFound,
                DagFileParsingResult,
                comms.GetPrevSuccessfulDagRun,
            },
            key=str,
        ),
        ids=lambda message_type: message_type.__name__,
    )
    def test_reuses_shared_request_handlers(self, message_type):
        handler = DagFileProcessorProcess._request_handlers[message_type]
        assert handler is supervisor.ActivitySubprocess._request_handlers[message_type]
        assert handler is supervisor.WatchedSubprocess._shared_request_handlers[message_type]

    @patch.object(DagFileProcessorProcess, "send_msg", autospec=True)
    @pytest.mark.parametrize(
        "message_type",
        sorted(
            set(typing.get_args(typing.get_args(ToSupervisor)[0]))
            - set(typing.get_args(typing.get_args(ToManager)[0])),
            key=str,
        ),
        ids=lambda message_type: message_type.__name__,
    )
    def test_rejects_task_only_messages(self, send_msg, proc, message_type):
        proc._handle_request(message_type.model_construct(), structlog.get_logger(), req_id=42)

        send_msg.assert_called_once_with(
            proc,
            None,
            request_id=42,
            error=comms.ErrorResponse(detail={"status_code": 400, "message": "Unhandled request"}),
        )
        assert not proc.client.mock_calls

    @patch.object(DagFileProcessorProcess, "send_msg", autospec=True)
    @pytest.mark.parametrize(
        "message_type",
        DagFileProcessorProcess._client_request_types,
        ids=lambda message_type: message_type.__name__,
    )
    def test_client_requests_get_an_error_without_a_client(self, send_msg, proc, message_type):
        proc.client = None
        proc._handle_request(message_type.model_construct(), structlog.get_logger(), req_id=42)

        send_msg.assert_called_once_with(
            proc,
            None,
            request_id=42,
            error=comms.ErrorResponse(
                detail={"message": f"{message_type.__name__} is answered only in the Dag processor"}
            ),
        )

    @patch("airflow.sdk.execution_time.request_handlers.mask_secret", autospec=True)
    @patch.object(DagFileProcessorProcess, "send_msg", autospec=True)
    def test_a_secret_is_masked_without_a_client(self, send_msg, mock_mask_secret, proc):
        proc.client = None
        proc._handle_request(comms.MaskSecret(value="secret", name="conn"), structlog.get_logger(), req_id=42)

        mock_mask_secret.assert_called_once_with("secret", "conn")
        send_msg.assert_called_once_with(proc, None, request_id=42, error=None)

    @patch.object(DagFileProcessorProcess, "send_msg", autospec=True)
    def test_dispatch_parsing_result(self, send_msg, proc):
        result = DagFileParsingResult(fileloc="test_dag.py", serialized_dags=[])
        proc._handle_request(result, structlog.get_logger(), req_id=42)

        assert proc.parsing_result is result
        send_msg.assert_called_once_with(proc, None, request_id=42, error=None)

    @patch.object(DagFileProcessorProcess, "send_msg", autospec=True)
    def test_callback_start_is_recorded_once_its_permission_is_sent(self, send_msg, proc, tmp_path):
        assert not proc.started_callbacks

        def acknowledge(processor, message, **kwargs):
            assert not processor.started_callbacks

        send_msg.side_effect = acknowledge
        with DagProcessorAPIClient(
            base_url="http://unused/", token_file=tmp_path / "missing-token", hostname="processor-1"
        ) as client:
            proc.client = client
            message = TypeAdapter[ToManager](ToManager).validate_json(
                '{"type":"DagCallbacksStarted","request_index":2}'
            )
            proc._handle_request(message, structlog.get_logger(), req_id=42)

        send_msg.assert_called_once_with(proc, comms.OKResponse(ok=True), request_id=42)
        assert proc.started_callbacks == {2}
        assert client.job_id is None
        assert proc._api_parse_context is None

    @patch.object(DagFileProcessorProcess, "send_msg", autospec=True, side_effect=BrokenPipeError)
    def test_callback_start_is_not_recorded_when_its_permission_cannot_be_sent(self, send_msg, proc):
        with pytest.raises(BrokenPipeError):
            proc._handle_request(DagCallbacksStarted(request_index=0), structlog.get_logger(), req_id=42)

        send_msg.assert_called_once_with(proc, comms.OKResponse(ok=True), request_id=42)
        assert not proc.started_callbacks

    @patch.object(DagFileProcessorProcess, "send_msg", autospec=True)
    def test_callback_start_is_denied_while_stopping(self, send_msg, proc):
        proc.accept_callback_starts = False
        proc._handle_request(DagCallbacksStarted(request_index=0), structlog.get_logger(), req_id=42)

        assert not proc.started_callbacks
        send_msg.assert_called_once_with(proc, comms.OKResponse(ok=False), request_id=42, error=None)

    @pytest.mark.parametrize("accept_starts", [False, True])
    @patch.object(DagFileProcessorProcess, "send_msg", autospec=True)
    def test_missing_callback_targets_are_recorded_even_while_stopping(self, send_msg, proc, accept_starts):
        proc.accept_callback_starts = accept_starts
        proc._handle_request(DagCallbacksNotFound(request_index=1), structlog.get_logger(), req_id=42)

        assert proc.missing_callbacks == {1}
        assert not proc.started_callbacks
        send_msg.assert_called_once_with(proc, comms.OKResponse(ok=True), request_id=42, error=None)

    @patch.object(DagFileProcessorProcess, "send_msg", autospec=True)
    def test_previous_successful_run_is_answered_locally(self, send_msg, proc):
        proc._handle_request(
            comms.GetPrevSuccessfulDagRun(ti_id=uuid.uuid4()), structlog.get_logger(), req_id=42
        )

        assert not proc.client.mock_calls
        send_msg.assert_called_once_with(
            proc, comms.PrevSuccessfulDagRunResult(), request_id=42, error=None, exclude_unset=True
        )

    @patch.object(supervisor.WatchedSubprocess, "_handle_request", autospec=True)
    def test_default_mode_requests_do_not_load_the_api_client(self, handle_request, proc, monkeypatch):
        monkeypatch.setitem(sys.modules, "airflow.dag_processing.api_client", None)
        msg = GetVariable(key="my_key")

        proc._handle_request(msg, structlog.get_logger(), req_id=42)

        handle_request.assert_called_once_with(proc, msg, ANY, 42)

    @patch.object(DagFileProcessorProcess, "send_msg", autospec=True)
    def test_api_client_requests_are_made_for_the_files_bundle(
        self, send_msg, proc, tmp_path, make_registration_response, make_parse_token_response
    ):
        token_file = tmp_path / "processor.jwt"
        token_file.write_text("session-token")
        parse_response = make_parse_token_response(
            sub=str(proc.id), dag_bundles=[proc.bundle_name], relative_fileloc=proc.dag_file_rel_path
        )
        parse_token = parse_response.json()["token"]
        requests = []

        def handle(request):
            requests.append(request)
            if request.url.path.endswith("/jobs"):
                return make_registration_response()
            if request.url.path.endswith("/parse-token"):
                return parse_response
            return httpx2.Response(200, json={"key": "my_key", "value": "my_value"})

        with DagProcessorAPIClient(
            base_url="http://api/execution/",
            token_file=token_file,
            hostname="processor-1",
            transport=httpx2.MockTransport(handle),
        ) as client:
            client.register_job()
            proc.client = client
            proc._handle_request(GetVariable(key="my_key"), structlog.get_logger(), req_id=42)
            proc._handle_request(GetVariable(key="my_key"), structlog.get_logger(), req_id=43)

        assert requests[-1].url.path == "/execution/variables/my_key"
        assert requests[-1].headers["Airflow-Dag-Bundle"] == "mybundle"
        assert requests[-1].headers["Authorization"] == f"Bearer {parse_token}"
        assert json.loads(requests[1].content) == {
            "attempt_id": str(proc.id),
            "bundle_name": proc.bundle_name,
            "relative_fileloc": proc.dag_file_rel_path,
        }
        assert sum(request.url.path.endswith("/parse-token") for request in requests) == 1
        assert send_msg.call_count == 2
        send_msg.assert_any_call(
            proc,
            VariableResult(key="my_key", value="my_value"),
            request_id=42,
            error=None,
            exclude_unset=True,
        )

    @pytest.mark.parametrize(
        ("variable_response", "expected_error"),
        [
            pytest.param(
                httpx2.ReadError("Connection reset"), "GetVariable (ReadError)", id="transport-error"
            ),
            pytest.param(httpx2.Response(503), "GetVariable (HTTP 503)", id="unavailable"),
            pytest.param(
                httpx2.Response(400, json={"detail": "Bad request"}), "GetVariable (HTTP 400)", id="bad"
            ),
            pytest.param(httpx2.Response(200, text="<html>"), "GetVariable (ValidationError)", id="not-json"),
            pytest.param(httpx2.Response(404, json={"detail": {"reason": "not_found"}}), None, id="missing"),
            pytest.param(httpx2.Response(403, json={"detail": {"reason": "denied"}}), None, id="denied"),
        ],
    )
    @patch.object(DagFileProcessorProcess, "send_msg", autospec=True)
    def test_unanswered_api_requests_mark_the_parse(
        self,
        send_msg,
        proc,
        tmp_path,
        make_registration_response,
        make_parse_token_response,
        variable_response,
        expected_error,
    ):
        token_file = tmp_path / "processor.jwt"
        token_file.write_text("session-token")
        parse_response = make_parse_token_response(
            sub=str(proc.id), dag_bundles=[proc.bundle_name], relative_fileloc=proc.dag_file_rel_path
        )

        def handle(request):
            if request.url.path.endswith("/jobs"):
                return make_registration_response()
            if request.url.path.endswith("/parse-token"):
                return parse_response
            if isinstance(variable_response, Exception):
                raise variable_response
            return variable_response

        with DagProcessorAPIClient(
            base_url="http://api/execution/",
            token_file=token_file,
            hostname="processor-1",
            transport=httpx2.MockTransport(handle),
        ) as client:
            client.register_job()
            proc.client = client
            if expected_error:
                with pytest.raises((httpx2.HTTPError, ValidationError)):
                    proc._handle_request(GetVariable(key="my_key"), structlog.get_logger(), req_id=42)
                send_msg.assert_not_called()
            else:
                proc._handle_request(GetVariable(key="my_key"), structlog.get_logger(), req_id=42)
                send_msg.assert_called_once()

        assert proc.api_request_error == expected_error

    @patch.object(DagFileProcessorProcess, "send_msg", autospec=True)
    def test_local_parse_messages_do_not_require_a_token_exchange(self, send_msg, proc, tmp_path):
        with DagProcessorAPIClient(
            base_url="http://unused/", token_file=tmp_path / "missing-token", hostname="processor-1"
        ) as client:
            proc.client = client
            proc._handle_request(
                comms.GetPrevSuccessfulDagRun(ti_id=uuid.uuid4()), structlog.get_logger(), req_id=42
            )

        assert client.job_id is None
        send_msg.assert_called_once_with(
            proc, comms.PrevSuccessfulDagRunResult(), request_id=42, error=None, exclude_unset=True
        )

    @pytest.fixture
    def proc(self):
        from socket import socketpair
        from unittest.mock import MagicMock

        proc_mock = MagicMock()
        proc_mock.create_time.return_value = 0.0
        r, w = socketpair()
        instance = DagFileProcessorProcess(
            process_log=structlog.get_logger().bind(),
            id=uuid.uuid4(),
            pid=1234,
            process=proc_mock,
            stdin=w,
            logger_filehandle=MagicMock(spec=BinaryIO),
            client=MagicMock(spec=Client),
            bundle_name="mybundle",
            dag_file_rel_path="dags/my_dag.py",
        )
        instance._open_sockets.clear()
        r.close()
        w.close()
        return instance

    @patch.object(DagFileProcessorProcess, "cleanup_sockets_after_kill", autospec=True)
    def test_close_without_log_file(self, mock_cleanup_sockets, proc):
        proc.logger_filehandle = None

        proc.close()

        mock_cleanup_sockets.assert_called_once_with(proc)

    def test_create_log_forwarder_rewrites_task_prefix_to_dag_processor(self, proc):
        from airflow.sdk.execution_time.supervisor import WatchedSubprocess

        with patch.object(WatchedSubprocess, "_create_log_forwarder") as mock_base:
            proc._create_log_forwarder((), "task.stdout", data=b"")
        mock_base.assert_called_once_with((), "dag_processor.stdout", data=b"", log_level=logging.INFO)

    def test_handle_request_get_connection_masks_password_and_extra(self, proc):
        proc.client.connections.get.return_value = ConnectionResponse(
            conn_id="test_conn",
            conn_type="mysql",
            password="super-secret-password",
            extra='{"api_key":"super-secret-extra"}',
            host=None,
            schema=None,
            login=None,
            port=None,
        )

        with (
            patch(
                "airflow.sdk.execution_time.request_handlers.mask_secret", autospec=True
            ) as mock_mask_secret,
            patch.object(DagFileProcessorProcess, "send_msg", autospec=True) as mock_send_msg,
        ):
            proc._handle_request(
                GetConnection(conn_id="test_conn"),
                structlog.get_logger(),
                req_id=123,
            )

        proc.client.connections.get.assert_called_once_with("test_conn")
        mock_mask_secret.assert_any_call("super-secret-password")
        mock_mask_secret.assert_any_call('{"api_key":"super-secret-extra"}')
        assert mock_mask_secret.call_count == 2

        mock_send_msg.assert_called_once()
        _, args, kwargs = mock_send_msg.mock_calls[0]
        assert args[0] is proc
        msg = args[1]
        assert kwargs["request_id"] == 123
        assert kwargs["error"] is None
        assert kwargs["exclude_unset"] is True
        assert kwargs["by_alias"] is True
        assert msg.model_dump(by_alias=True, exclude_unset=True) == {
            "conn_id": "test_conn",
            "conn_type": "mysql",
            "password": "super-secret-password",
            "extra": '{"api_key":"super-secret-extra"}',
            "host": None,
            "schema": None,
            "login": None,
            "port": None,
            "type": "ConnectionResult",
        }

    def test_handle_request_get_variable_masks_value_with_key(self, proc):
        proc.client.variables.get.return_value = VariableResponse(
            key="test_key",
            value="super-secret-value",
        )

        with (
            patch(
                "airflow.sdk.execution_time.request_handlers.mask_secret", autospec=True
            ) as mock_mask_secret,
            patch.object(DagFileProcessorProcess, "send_msg", autospec=True) as mock_send_msg,
        ):
            proc._handle_request(
                GetVariable(key="test_key"),
                structlog.get_logger(),
                req_id=456,
            )

        proc.client.variables.get.assert_called_once_with("test_key")
        mock_mask_secret.assert_called_once_with("super-secret-value", "test_key")

        mock_send_msg.assert_called_once()
        _, args, kwargs = mock_send_msg.mock_calls[0]
        assert args[0] is proc
        msg = args[1]
        assert kwargs["request_id"] == 456
        assert kwargs["error"] is None
        assert kwargs["exclude_unset"] is True
        assert msg.model_dump(exclude_unset=True) == {
            "key": "test_key",
            "value": "super-secret-value",
            "type": "VariableResult",
        }


class TestBaseDagFileProcessorProcess:
    @patch.object(BaseDagFileProcessorProcess, "cleanup_sockets_after_kill", autospec=True)
    def test_without_a_parse_log_the_output_goes_to_devnull_and_close_closes_it(self, mock_cleanup):
        proc = BaseDagFileProcessorProcess(
            process_log=structlog.get_logger(),
            id=uuid.uuid4(),
            pid=1234,
            process=MagicMock(spec=supervisor.ProcessTracker),
            stdin=MagicMock(spec=socket),
            bundle_name="mybundle",
            dag_file_rel_path="dags/my_dag.py",
        )
        logger_filehandle = proc.logger_filehandle

        proc.close()

        assert logger_filehandle.name == os.devnull
        assert logger_filehandle.closed
        mock_cleanup.assert_called_once_with(proc)


@pytest.mark.parametrize("team_name", ["team_alpha", None])
@conf_vars({("core", "multi_team"): "False"})
@patch("airflow.dag_processing.processor.stats.incr", autospec=True)
def test_callback_exception_uses_team_from_parse_request(mock_incr, spy_agency, monkeypatch, team_name):
    def failing_callback(context):
        raise RuntimeError("boom")

    dag = DAG("test_dag", on_failure_callback=failing_callback)

    def collect_dags(self, *args, **kwargs):
        self.dags[dag.dag_id] = dag

    spy_agency.spy_on(DagBag.collect_dags, call_fake=collect_dags, owner=DagBag)
    decoder = MagicMock(spec=CommsDecoder)
    monkeypatch.setattr(task_runner, "SUPERVISOR_COMMS", decoder, raising=False)
    request = DagFileParseRequest(
        file="A",
        bundle_path="test",
        bundle_name="testing",
        team_name=team_name,
        callbacks_require_ack=False,
        callback_requests=[_make_callback_request(dag.dag_id, None)],
    )

    _parse_file(request, log=structlog.get_logger())

    decoder.send.assert_not_called()
    tags = {"dag_id": dag.dag_id}
    if team_name is not None:
        tags["team_name"] = team_name
    mock_incr.assert_called_once_with("dag.callback_exceptions", tags=tags)
