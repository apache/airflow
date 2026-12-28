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
"""How the Lang SDK Dag processor sends the requests of a Dag file to the parse-time Python sidecar."""

from __future__ import annotations

import atexit
import os
import selectors
import signal
import socket
import time
import uuid
from pathlib import Path
from typing import Any, BinaryIO, cast
from unittest.mock import MagicMock, patch

import pytest
import structlog
from structlog.typing import FilteringBoundLogger

from airflow.dag_processing import lang_sdk_processor
from airflow.dag_processing.lang_sdk_processor import (
    _IMPORT_TIMEOUT_SETTING,
    _PROCESSOR_TIMEOUT_SETTING,
    LangSDKDagFileProcessorProcess,
)
from airflow.dag_processing.post_parse import DagRequests, PostParseContext, RawDagStep, collect_requests
from airflow.dag_processing.processor import (
    BaseDagFileProcessorProcess,
    DagFileParseRequest,
    DagFileParsingResult,
)
from airflow.sdk import DAG, BaseOperator
from airflow.sdk.coordinators._sidecar.comms import SidecarCallFailed
from airflow.sdk.coordinators._sidecar.jobs.parse import (
    BuildPartitionMapperRef,
    BuildTimetableRef,
    NormalizeAsset,
    NormalizedAsset,
    RequestError,
    ResolvedPythonValues,
    ResolvePythonValues,
)
from airflow.sdk.coordinators._sidecar.process import EXIT_TIMEOUT
from airflow.sdk.execution_time.supervisor import PsutilTracker
from airflow.serialization.serialized_objects import DagSerialization, LazyDeserializedDAG

from tests_common.test_utils.config import conf_vars
from unit.dag_processing.fake_lang_sdk import (
    FakeCoordinator,
    fake_coordinator,
    play_runtime,
    write_native_file,
)

BUNDLE_NAME = "testing"


def _serialize_dag(dag_id: str, uris: str = "") -> LazyDeserializedDAG:
    """Make a Dag whose description lists the URIs that ``NormalizeDescriptionUris`` asks about."""
    with DAG(dag_id, schedule=None, description=uris or None) as dag:
        BaseOperator(task_id="extract")
    return LazyDeserializedDAG(data=DagSerialization.to_dict(dag))


def _read_uris(data: dict[str, Any]) -> list[str]:
    return [uri for uri in (data["dag"].get("description") or "").split(",") if uri]


def _location(position: int) -> str:
    return f"/description/{position}"


def _normalized(uri: str) -> NormalizedAsset:
    return NormalizedAsset(asset={"uri": uri})


class NormalizeDescriptionUris(RawDagStep):
    """A step that has the sidecar normalize each URI in the Dag description, and writes the answers back."""

    def collect_sidecar_requests(self, data: dict[str, Any], requests: DagRequests) -> None:
        for position, uri in enumerate(_read_uris(data)):
            requests.add(NormalizeAsset, _location(position), {"uri": uri})
        if data["dag"]["dag_id"] == "unreadable":
            raise ValueError("cannot read the URIs")

    def apply(self, data: dict[str, Any], ctx: PostParseContext) -> None:
        if uris := _read_uris(data):
            answers = [ctx.sidecar_result(_location(n), NormalizedAsset) for n in range(len(uris))]
            data["dag"]["description"] = ",".join(answer.asset["uri"] for answer in answers)


@pytest.fixture(autouse=True)
def _description_step(monkeypatch):
    monkeypatch.setattr(lang_sdk_processor, "PRE_VALIDATE_STEPS", [NormalizeDescriptionUris()])


class FakeSidecarClient:
    """Stands in for ``ParseSidecarClient``: keeps the call, and lets the test decide when and how it ends."""

    instances: list[FakeSidecarClient] = []

    def __init__(self, **kwargs: Any):
        self.kwargs = kwargs
        self.calls: list[tuple[ResolvePythonValues, Any]] = []
        self.deadline_checks = 0
        self.closed = False
        self.killed = False
        self.has_exited = True
        FakeSidecarClient.instances.append(self)

    def call(self, call, finish) -> None:
        self.calls.append((call, finish))

    def check_deadlines(self) -> None:
        self.deadline_checks += 1

    def try_close(self) -> bool:
        self.closed = True
        return self.has_exited

    def kill(self) -> None:
        self.killed = True

    @property
    def call_sent(self) -> ResolvePythonValues:
        [(call, _)] = self.calls
        return call

    def answer(self, outcome: ResolvedPythonValues | SidecarCallFailed) -> None:
        [(_, finish)] = self.calls
        finish(outcome)


@pytest.fixture
def fake_sidecar(monkeypatch) -> list[FakeSidecarClient]:
    FakeSidecarClient.instances = []
    monkeypatch.setattr(lang_sdk_processor, "ParseSidecarClient", FakeSidecarClient)
    return FakeSidecarClient.instances


def _make_process(**kwargs) -> LangSDKDagFileProcessorProcess:
    return LangSDKDagFileProcessorProcess(
        id=uuid.uuid4(),
        pid=1,
        process=MagicMock(spec=PsutilTracker),
        logger_filehandle=MagicMock(spec=BinaryIO),
        stdin=MagicMock(spec=socket.socket),
        process_log=MagicMock(spec=FilteringBoundLogger),
        selector=MagicMock(spec=selectors.BaseSelector),
        bundle_name=BUNDLE_NAME,
        dag_file_rel_path="dag.native",
        listeners={},
        parse_request=DagFileParseRequest(
            file="/b/dag.native", bundle_path=Path("/b"), bundle_name=BUNDLE_NAME
        ),
        **kwargs,
    )


def _send_result(proc: LangSDKDagFileProcessorProcess, *dags: LazyDeserializedDAG, req_id: int = 1) -> None:
    proc._handle_request(
        DagFileParsingResult(fileloc="/b/dag.native", serialized_dags=list(dags)),
        MagicMock(spec=FilteringBoundLogger),
        req_id,
    )


def _descriptions(proc: LangSDKDagFileProcessorProcess) -> dict[str, str | None]:
    assert proc.parsing_result is not None
    return {dag.dag_id: dag.data["dag"].get("description") for dag in proc.parsing_result.serialized_dags}


@pytest.fixture
def runtime_exited():
    with patch.object(
        LangSDKDagFileProcessorProcess, "_check_subprocess_exit", autospec=True, return_value=0
    ):
        yield


class TestExchange:
    def test_no_sidecar_starts_when_no_step_asks_for_a_request(self, fake_sidecar):
        proc = _make_process()

        _send_result(proc, _serialize_dag("plain"))

        assert fake_sidecar == []
        assert proc.parsing_result.import_errors is None
        assert _descriptions(proc) == {"plain": None}

    def test_the_requests_of_every_dag_go_in_one_call_without_duplicates(self, fake_sidecar):
        proc = _make_process()

        _send_result(
            proc,
            _serialize_dag("north", "gs://b/k/,gs://b/k/,gs://b/k/"),
            _serialize_dag("south", "gs://b/k/,gs://b/other/"),
            _serialize_dag("east", "gs://b/k/"),
        )

        [client] = fake_sidecar
        assert client.kwargs["selector"] is proc.selector
        assert client.kwargs["id"] == proc.id
        assert client.call_sent.requests == [
            NormalizeAsset(uri="gs://b/k/", location=_location(0)),
            NormalizeAsset(uri="gs://b/other/", location=_location(1)),
        ]
        assert proc.parsing_result is None

    def test_each_location_gets_the_answer_to_its_request(self, fake_sidecar):
        proc = _make_process()
        _send_result(
            proc,
            _serialize_dag("north", "gs://b/k/,gs://b/k/"),
            _serialize_dag("south", "gs://b/other/,gs://b/k/"),
        )

        fake_sidecar[0].answer(
            ResolvedPythonValues(results=[_normalized("gs://b/k"), _normalized("gs://b/other")])
        )
        with patch.object(
            LangSDKDagFileProcessorProcess, "_check_subprocess_exit", autospec=True, return_value=None
        ):
            assert not proc.is_ready

        assert _descriptions(proc) == {"north": "gs://b/k,gs://b/k", "south": "gs://b/other,gs://b/k"}
        assert proc.parsing_result.import_errors is None
        assert fake_sidecar[0].closed

    @pytest.mark.usefixtures("runtime_exited")
    def test_a_file_whose_runtime_exited_is_ready_only_once_the_reply_arrives(self, fake_sidecar):
        proc = _make_process()
        _send_result(proc, _serialize_dag("north", "gs://b/k/"))

        assert not proc.is_ready
        assert not proc.is_ready
        assert proc.parsing_result is None
        assert not fake_sidecar[0].closed

        fake_sidecar[0].answer(ResolvedPythonValues(results=[_normalized("gs://b/k")]))

        assert proc.is_ready
        assert _descriptions(proc) == {"north": "gs://b/k"}
        assert proc.parsing_result.import_errors is None

    @pytest.mark.usefixtures("runtime_exited")
    def test_an_exited_runtime_with_a_result_is_not_an_exit_without_a_result(self, fake_sidecar):
        proc = _make_process()
        _send_result(proc, _serialize_dag("north", "gs://b/k/"))

        assert not proc.is_ready

        assert proc.parsing_result is None

    def test_the_deadlines_of_the_sidecar_are_checked_while_the_exchange_runs(self, fake_sidecar):
        proc = _make_process()
        _send_result(proc, _serialize_dag("north", "gs://b/k/"))

        with patch.object(
            LangSDKDagFileProcessorProcess, "_check_subprocess_exit", autospec=True, return_value=None
        ):
            assert not proc.is_ready
            assert not proc.is_ready

        assert fake_sidecar[0].deadline_checks == 2

    def test_a_request_error_is_an_import_error_for_its_dag_only(self, fake_sidecar):
        proc = _make_process()
        _send_result(
            proc,
            _serialize_dag("bad", "airflow://reserved/"),
            _serialize_dag("good", "gs://b/k/"),
        )

        fake_sidecar[0].answer(
            ResolvedPythonValues(
                results=[
                    RequestError(error="ValueError: Asset scheme 'airflow' is reserved"),
                    _normalized("gs://b/k"),
                ]
            )
        )
        with patch.object(
            LangSDKDagFileProcessorProcess, "_check_subprocess_exit", autospec=True, return_value=None
        ):
            proc.is_ready

        assert _descriptions(proc) == {"good": "gs://b/k"}
        assert proc.parsing_result.import_errors == {
            "dag.native": "ValueError: Invalid asset at /description/0: ValueError: Asset scheme 'airflow' is reserved"
        }

    def test_every_error_of_a_dag_is_reported_at_once_and_fails_its_dag_only(self, fake_sidecar):
        proc = _make_process()
        _send_result(
            proc,
            _serialize_dag("unreadable", "airflow://one,gs://b/k/,airflow://two"),
            _serialize_dag("good", "gs://b/k/"),
        )

        assert [request.uri for request in fake_sidecar[0].call_sent.requests] == [
            "airflow://one",
            "gs://b/k/",
            "airflow://two",
        ]
        fake_sidecar[0].answer(
            ResolvedPythonValues(
                results=[
                    RequestError(error="ValueError: no one"),
                    _normalized("gs://b/k"),
                    RequestError(error="ValueError: no two"),
                ]
            )
        )
        with patch.object(
            LangSDKDagFileProcessorProcess, "_check_subprocess_exit", autospec=True, return_value=None
        ):
            proc.is_ready

        assert _descriptions(proc) == {"good": "gs://b/k"}
        assert proc.parsing_result.import_errors == {
            "dag.native": "ValueError: ValueError: cannot read the URIs\n"
            "Invalid asset at /description/0: ValueError: no one\n"
            "Invalid asset at /description/2: ValueError: no two"
        }

    @pytest.mark.parametrize(
        "results",
        [
            pytest.param([], id="too-few"),
            pytest.param([_normalized("a"), _normalized("b")], id="too-many"),
        ],
    )
    def test_a_reply_that_does_not_answer_every_request_is_an_import_error_for_the_file(
        self, fake_sidecar, results
    ):
        proc = _make_process()
        _send_result(proc, _serialize_dag("north", "gs://b/k/"))

        fake_sidecar[0].answer(ResolvedPythonValues(results=results))
        with patch.object(
            LangSDKDagFileProcessorProcess, "_check_subprocess_exit", autospec=True, return_value=None
        ):
            proc.is_ready

        assert proc.parsing_result.serialized_dags == []
        assert proc.parsing_result.import_errors == {
            "dag.native": f"The parse-time Python sidecar failed: Got {len(results)} results for 1 requests"
        }
        assert fake_sidecar[0].closed

    def test_a_failed_call_is_one_import_error_for_the_file(self, fake_sidecar):
        proc = _make_process()
        _send_result(proc, _serialize_dag("north", "gs://b/k/"), _serialize_dag("south", "gs://b/j/"))

        fake_sidecar[0].answer(SidecarCallFailed(error="The Python sidecar exited before it answered"))
        with patch.object(
            LangSDKDagFileProcessorProcess, "_check_subprocess_exit", autospec=True, return_value=None
        ):
            proc.is_ready

        assert proc.parsing_result.serialized_dags == []
        assert proc.parsing_result.import_errors == {
            "dag.native": "The parse-time Python sidecar failed: The Python sidecar exited before it answered"
        }
        assert fake_sidecar[0].closed

    def test_a_failed_deadline_check_is_one_import_error_for_the_file(self, fake_sidecar):
        proc = _make_process()
        _send_result(proc, _serialize_dag("north", "gs://b/k/"))

        with (
            patch.object(
                fake_sidecar[0], "check_deadlines", autospec=True, side_effect=RuntimeError("no process")
            ),
            patch.object(
                LangSDKDagFileProcessorProcess, "_check_subprocess_exit", autospec=True, return_value=None
            ),
        ):
            proc.is_ready

        assert proc.parsing_result.import_errors == {
            "dag.native": "The parse-time Python sidecar failed: RuntimeError: no process"
        }
        assert fake_sidecar[0].closed

    @pytest.mark.usefixtures("runtime_exited")
    @pytest.mark.parametrize("import_timeout", [None, 30.0])
    def test_a_sidecar_that_cannot_be_created_is_one_import_error_for_the_file(self, import_timeout):
        with patch.object(
            lang_sdk_processor, "ParseSidecarClient", autospec=True, side_effect=OSError("cannot spawn")
        ):
            proc = _make_process()
            proc._import_timeout = import_timeout

            _send_result(proc, _serialize_dag("north", "gs://b/k/"))

        assert proc._parse_exchange is None
        assert proc.is_ready
        assert proc.parsing_result.serialized_dags == []
        assert proc.parsing_result.import_errors == {
            "dag.native": "The parse-time Python sidecar failed: OSError: cannot spawn"
        }

    @pytest.mark.usefixtures("runtime_exited")
    @pytest.mark.parametrize("import_timeout", [None, 30.0])
    def test_a_call_that_cannot_be_made_is_one_import_error_for_the_file(self, fake_sidecar, import_timeout):
        proc = _make_process()
        proc._import_timeout = import_timeout

        with patch.object(
            FakeSidecarClient, "call", autospec=True, side_effect=ValueError("cannot encode the call")
        ):
            _send_result(proc, _serialize_dag("north", "gs://b/k/"))

        assert proc._parse_exchange is None
        assert proc.is_ready
        assert proc.parsing_result.import_errors == {
            "dag.native": "The parse-time Python sidecar failed: ValueError: cannot encode the call"
        }
        assert fake_sidecar[0].closed

    @pytest.mark.parametrize(
        "failure", [None, "ResolvePythonValues did not finish within its timeout of 4.0s"]
    )
    def test_a_sidecar_past_the_deadline_is_a_timeout_naming_the_setting(self, fake_sidecar, failure):
        proc = _make_process()
        proc._import_timeout = 5.0
        _send_result(proc, _serialize_dag("north", "gs://b/k/"))
        proc._parse_exchange.deadline = time.monotonic() - 1
        if failure:
            fake_sidecar[0].answer(SidecarCallFailed(error=failure))

        with patch.object(
            LangSDKDagFileProcessorProcess, "_check_subprocess_exit", autospec=True, return_value=None
        ):
            proc.is_ready

        assert proc.parsing_result.import_errors == {
            "dag.native": "The parse-time Python sidecar did not answer within 5.0s, "
            f"the limit set by {_IMPORT_TIMEOUT_SETTING}"
        }
        assert fake_sidecar[0].killed

    def test_the_call_has_what_is_left_of_the_import_timeout(self, fake_sidecar):
        proc = _make_process()
        proc._import_timeout = 30.0

        _send_result(proc, _serialize_dag("north", "gs://b/k/"))

        assert 0 < fake_sidecar[0].call_sent.timeout <= 30.0
        assert proc._parse_exchange.deadline == proc.start_time + 30.0

    def test_the_call_has_no_timeout_without_an_import_timeout(self, fake_sidecar):
        proc = _make_process()

        _send_result(proc, _serialize_dag("north", "gs://b/k/"))

        assert fake_sidecar[0].call_sent.timeout is None
        assert proc._parse_exchange.deadline is None

    @patch.object(LangSDKDagFileProcessorProcess, "send_msg", autospec=True)
    def test_a_result_read_past_the_import_timeout_is_kept_when_it_needs_no_sidecar(
        self, mock_send_msg, fake_sidecar
    ):
        proc = _make_process()
        proc._import_timeout = 5.0
        proc.start_time = time.monotonic() - 10

        _send_result(proc, _serialize_dag("north", ""))

        assert fake_sidecar == []
        assert [dag.data["dag"]["dag_id"] for dag in proc.parsing_result.serialized_dags] == ["north"]
        assert proc.parsing_result.import_errors is None

    @patch.object(LangSDKDagFileProcessorProcess, "send_msg", autospec=True)
    def test_a_result_past_the_import_timeout_that_needs_the_sidecar_is_an_import_error(
        self, mock_send_msg, fake_sidecar
    ):
        proc = _make_process()
        proc._import_timeout = 5.0
        proc.start_time = time.monotonic() - 10

        with patch.object(LangSDKDagFileProcessorProcess, "_kill_runtime", autospec=True) as mock_kill:
            _send_result(proc, _serialize_dag("north", "gs://b/k/"))

        assert fake_sidecar == []
        assert proc.parsing_result.serialized_dags == []
        mock_send_msg.assert_not_called()
        assert proc.parsing_result.import_errors == {
            "dag.native": f"The Lang-SDK runtime did not parse /b/dag.native within 5.0s, "
            f"the limit set by {_IMPORT_TIMEOUT_SETTING}"
        }
        mock_kill.assert_called_once_with(proc)

    @patch.object(LangSDKDagFileProcessorProcess, "send_msg", autospec=True)
    def test_a_second_parse_result_is_rejected_while_the_exchange_runs(self, mock_send_msg, fake_sidecar):
        proc = _make_process()
        _send_result(proc, _serialize_dag("north", "gs://b/k/"))

        _send_result(proc, _serialize_dag("south", "gs://b/j/"), req_id=2)

        assert len(fake_sidecar) == 1
        assert [r.uri for r in fake_sidecar[0].call_sent.requests] == ["gs://b/k/"]
        assert mock_send_msg.call_args.kwargs["error"].detail == {
            "message": "A parse result was already received"
        }

    @patch.object(LangSDKDagFileProcessorProcess, "_kill_runtime", autospec=True)
    def test_an_invalid_message_while_the_exchange_runs_keeps_the_exchange(self, mock_kill, fake_sidecar):
        proc = _make_process()
        _send_result(proc, _serialize_dag("north", "gs://b/k/"))

        proc._fail_on_invalid_message("not a message")

        assert proc.parsing_result is None
        proc.process_log.warning.assert_called_once_with(
            "Ignoring an invalid message from the Lang-SDK runtime after its parse result",
            error="not a message",
        )
        fake_sidecar[0].answer(ResolvedPythonValues(results=[_normalized("gs://b/k")]))
        with patch.object(
            LangSDKDagFileProcessorProcess, "_check_subprocess_exit", autospec=True, return_value=None
        ):
            proc.is_ready

        assert _descriptions(proc) == {"north": "gs://b/k"}
        assert proc.parsing_result.import_errors is None
        mock_kill.assert_called_once_with(proc)

    @patch.object(LangSDKDagFileProcessorProcess, "_kill_runtime", autospec=True)
    def test_the_import_timeout_stops_the_exchange_and_kills_the_runtime(self, mock_kill, fake_sidecar):
        proc = _make_process()
        _send_result(proc, _serialize_dag("north", "gs://b/k/"))

        proc._time_out(5.0, _IMPORT_TIMEOUT_SETTING)

        assert proc.parsing_result.import_errors == {
            "dag.native": f"The parse-time Python sidecar did not answer within 5.0s, "
            f"the limit set by {_IMPORT_TIMEOUT_SETTING}"
        }
        assert fake_sidecar[0].killed
        mock_kill.assert_called_once_with(proc)

    @pytest.mark.usefixtures("runtime_exited")
    def test_a_file_is_ready_only_once_its_sidecar_has_exited(self, fake_sidecar):
        proc = _make_process()
        _send_result(proc, _serialize_dag("north", "gs://b/k/"))
        fake_sidecar[0].has_exited = False
        fake_sidecar[0].answer(ResolvedPythonValues(results=[_normalized("gs://b/k")]))

        assert not proc.is_ready
        assert _descriptions(proc) == {"north": "gs://b/k"}
        assert not fake_sidecar[0].killed

        fake_sidecar[0].has_exited = True

        assert proc.is_ready
        assert proc._sidecar_client is None

    def test_a_sidecar_that_cannot_be_told_to_exit_is_killed(self, fake_sidecar):
        proc = _make_process()
        _send_result(proc, _serialize_dag("north", "gs://b/k/"))
        fake_sidecar[0].answer(ResolvedPythonValues(results=[_normalized("gs://b/k")]))

        with (
            patch.object(fake_sidecar[0], "try_close", autospec=True, side_effect=RuntimeError("stuck")),
            patch.object(
                LangSDKDagFileProcessorProcess, "_check_subprocess_exit", autospec=True, return_value=None
            ),
        ):
            proc.is_ready

        assert fake_sidecar[0].killed
        assert _descriptions(proc) == {"north": "gs://b/k"}
        proc.process_log.exception.assert_called_once_with("Failed to stop the parse-time Python sidecar")

    def test_closing_the_process_stops_the_sidecar(self, fake_sidecar):
        proc = _make_process()
        _send_result(proc, _serialize_dag("north", "gs://b/k/"))

        proc.close()
        proc.close()

        assert fake_sidecar[0].killed

    @pytest.mark.parametrize("exit_code", [None, 0], ids=["running", "exited"])
    def test_killing_the_process_stops_the_sidecar(self, fake_sidecar, exit_code):
        proc = _make_process()
        _send_result(proc, _serialize_dag("north", "gs://b/k/"))
        proc._exit_code = exit_code

        with patch.object(BaseDagFileProcessorProcess, "kill", autospec=True) as mock_kill:
            proc.kill(signal.SIGTERM, escalation_delay=1.0)

        assert fake_sidecar[0].killed
        mock_kill.assert_called_once_with(proc, signal.SIGTERM, 1.0, False)

    def test_a_sidecar_that_cannot_be_stopped_does_not_stop_the_close(self, fake_sidecar):
        proc = _make_process()
        _send_result(proc, _serialize_dag("north", "gs://b/k/"))

        with patch.object(fake_sidecar[0], "kill", autospec=True, side_effect=RuntimeError("stuck")):
            proc.close()

        proc.process_log.exception.assert_called_once_with("Failed to stop the parse-time Python sidecar")


class TestPostParseContext:
    @staticmethod
    def _make_context(**results: Any) -> PostParseContext:
        return PostParseContext(
            bundle_name=BUNDLE_NAME, dag_file_rel_path="dag.native", sidecar_results=results
        )

    def test_returns_the_answer_to_the_request_at_a_location(self):
        ctx = self._make_context(here=_normalized("gs://b/k"))

        assert ctx.sidecar_result("here", NormalizedAsset) == _normalized("gs://b/k")

    def test_names_a_request_that_nobody_made(self):
        with pytest.raises(KeyError, match="No Python sidecar request at /timetable"):
            self._make_context().sidecar_result("/timetable", NormalizedAsset)

    def test_refuses_an_answer_of_another_type(self):
        ctx = self._make_context(here=RequestError(error="no"))

        with pytest.raises(TypeError, match="request at here with a RequestError, not a NormalizedAsset"):
            ctx.sidecar_result("here", NormalizedAsset)


def _nest(depth: int) -> Any:
    value: Any = 1
    for _ in range(depth):
        value = [value]
    return value


class AskForAsset(RawDagStep):
    """A step that asks for an asset, with the extra that the test gives each Dag."""

    def __init__(self, **extras: Any):
        self.extras = extras

    def collect_sidecar_requests(self, data: dict[str, Any], requests: DagRequests) -> None:
        requests.add(NormalizeAsset, "/a", {"name": "a", "extra": self.extras[data["dag"]["dag_id"]]})

    def apply(self, data: dict[str, Any], ctx: PostParseContext) -> None:
        pass


class TestCollectRequests:
    def test_gives_each_dag_and_location_the_answer_to_one_of_the_distinct_requests(self):
        north = _serialize_dag("north", "gs://b/k/,gs://b/j/")
        south = _serialize_dag("south", "gs://b/j/")

        batch = collect_requests([north, south], [NormalizeDescriptionUris()])

        assert [request.uri for request in batch.requests] == ["gs://b/k/", "gs://b/j/"]
        results = [_normalized("gs://b/k"), _normalized("gs://b/j")]
        assert batch.get_dag_results(0, results) == {
            "/description/0": _normalized("gs://b/k"),
            "/description/1": _normalized("gs://b/j"),
        }
        assert batch.get_dag_results(1, results) == {"/description/0": _normalized("gs://b/j")}

    def test_two_dags_with_one_id_get_their_own_answers(self):
        dags = [_serialize_dag("same", "gs://b/k/"), _serialize_dag("same", "gs://b/j/")]

        batch = collect_requests(dags, [NormalizeDescriptionUris()])

        results = [_normalized("gs://b/k"), _normalized("gs://b/j")]
        assert batch.get_dag_results(0, results) == {"/description/0": _normalized("gs://b/k")}
        assert batch.get_dag_results(1, results) == {"/description/0": _normalized("gs://b/j")}

    @pytest.mark.parametrize(
        ("south", "distinct"),
        [
            pytest.param({"b": [1, 2], "a": 1}, 1, id="another key order"),
            pytest.param({"b": [2, 1], "a": 1}, 2, id="another value"),
        ],
    )
    def test_only_requests_for_equal_values_are_sent_once(self, south, distinct):
        step = AskForAsset(north={"a": 1, "b": [1, 2]}, south=south)

        batch = collect_requests([_serialize_dag("north"), _serialize_dag("south")], [step])

        assert len(batch.requests) == distinct

    @pytest.mark.parametrize(
        "extra",
        [
            pytest.param({"key": b"\xff\xfe"}, id="bytes"),
            pytest.param({"key": _nest(300)}, id="deep"),
        ],
    )
    def test_a_value_that_cannot_be_sent_is_an_error_of_its_dag_only(self, extra):
        dags = [_serialize_dag("bad"), _serialize_dag("good")]

        batch = collect_requests(dags, [AskForAsset(bad=extra, good={})])

        assert len(batch.requests) == 1
        assert batch.get_dag_results(1, [_normalized("x")]) == {"/a": _normalized("x")}
        with pytest.raises(ValueError, match="^Invalid asset at /a/extra/key"):
            batch.get_dag_results(0, [_normalized("x")])

    def test_requests_of_another_type_for_equal_values_are_sent_apart(self):
        class AskForPluginClasses(NormalizeDescriptionUris):
            def collect_sidecar_requests(self, data, requests):
                requests.add(BuildTimetableRef, "/timetable", {"__type": "pkg.C"})
                requests.add(BuildPartitionMapperRef, "/mapper", {"__type": "pkg.C"})

        batch = collect_requests([_serialize_dag("north")], [AskForPluginClasses()])

        assert [type(request) for request in batch.requests] == [BuildTimetableRef, BuildPartitionMapperRef]

    def test_reports_every_value_that_cannot_be_asked_about(self):
        requests = DagRequests()

        requests.add(NormalizeAsset, "/a", {"name": 5, "uri": ["x"]})
        requests.add(NormalizeAsset, "/b", {"uri": "gs://b/k/"})
        requests.add(NormalizeAsset, "/b", {"uri": "gs://b/j/"})
        requests.add(NormalizeAsset, "/c", "gs://b/j/")

        assert "\n".join(requests.errors).splitlines() == [
            "Invalid asset at /a/name: Input should be a valid string",
            "Invalid asset at /a/uri: Input should be a valid string",
            "Two Python sidecar requests point at /b",
            "Invalid asset at /c: Input should be a valid dictionary or instance of NormalizeAsset",
        ]
        assert list(requests.by_location) == ["/b"]


@pytest.fixture(autouse=False)
def _coordinator():
    with fake_coordinator():
        yield


def _get_open_fds() -> set[int]:
    # Without /proc, as on macOS, this is empty, so the leak check passes trivially.
    return {int(fd) for fd in os.listdir("/proc/self/fd")} if os.path.isdir("/proc/self/fd") else set()


def _run(tmp_path: Path, *dags: LazyDeserializedDAG) -> LangSDKDagFileProcessorProcess:
    """Parse ``dag.native`` outside the Dag processor, and return the process once it is closed."""
    fds_before = _get_open_fds()
    with patch.object(FakeCoordinator, "parse_dag", autospec=True) as mock_parse_dag:

        def reply(request, comms):
            return DagFileParsingResult(fileloc=request.file, serialized_dags=list(dags))

        mock_parse_dag.side_effect = play_runtime(reply)
        with patch.object(
            LangSDKDagFileProcessorProcess,
            "close",
            autospec=True,
            side_effect=LangSDKDagFileProcessorProcess.close,
        ) as mock_close:
            LangSDKDagFileProcessorProcess.run(
                path=write_native_file(tmp_path / "dag.native"),
                bundle_path=tmp_path,
                bundle_name=BUNDLE_NAME,
                dag_file_rel_path="dag.native",
                logger=structlog.get_logger(),
            )
    [proc] = [c.args[0] for c in mock_close.call_args_list]
    assert _get_open_fds() <= fds_before
    return proc


@pytest.mark.usefixtures("_coordinator")
class TestRealSidecar:
    """A real parse-time sidecar process, which the forked test process inherits the patches of."""

    def test_the_uris_of_a_file_are_normalized_by_the_sidecar(self, tmp_path):
        proc = _run(
            tmp_path,
            _serialize_dag("north", "HTTP://example.com/a/?b=2&a=1,gs://b/k/"),
            _serialize_dag("south", "gs://b/k/,x-custom://Anything/"),
        )

        assert proc.parsing_result.import_errors is None
        assert _descriptions(proc) == {
            "north": "http://example.com/a?a=1&b=2,gs://b/k",
            "south": "gs://b/k,x-custom://Anything/",
        }
        assert proc._sidecar_client is None
        assert not proc._open_sockets

    def test_a_uri_the_sidecar_refuses_fails_its_dag_only(self, tmp_path):
        proc = _run(
            tmp_path, _serialize_dag("bad", "airflow://reserved"), _serialize_dag("good", "gs://b/k/")
        )

        assert _descriptions(proc) == {"good": "gs://b/k"}
        assert proc.parsing_result.import_errors == {
            "dag.native": "ValueError: Invalid asset at /description/0: ValueError: Asset scheme 'airflow' is reserved"
        }

    def test_a_sidecar_that_crashes_is_one_import_error_for_the_file(self, tmp_path):
        def crash(scheme: str):
            os.kill(os.getpid(), signal.SIGKILL)

        with patch("airflow.sdk.definitions.asset._get_uri_normalizer", autospec=True, side_effect=crash):
            proc = _run(tmp_path, _serialize_dag("north", "gs://b/k/"), _serialize_dag("south", "gs://b/j/"))

        assert proc.parsing_result.serialized_dags == []
        assert proc.parsing_result.import_errors == {
            "dag.native": "The parse-time Python sidecar failed: The Python sidecar exited before it answered"
        }
        assert proc._sidecar_client is None

    @patch("airflow.settings.get_dagbag_import_timeout", autospec=True, return_value=2)
    def test_a_sidecar_past_the_import_timeout_is_stopped(self, mock_timeout, tmp_path):
        def slow(scheme: str):
            time.sleep(60)

        with patch("airflow.sdk.definitions.asset._get_uri_normalizer", autospec=True, side_effect=slow):
            started = time.monotonic()
            proc = _run(tmp_path, _serialize_dag("north", "gs://b/k/"))

        assert time.monotonic() - started < 30
        assert proc.parsing_result.serialized_dags == []
        assert proc.parsing_result.import_errors == {
            "dag.native": "The parse-time Python sidecar did not answer within 2.0s, "
            f"the limit set by {_IMPORT_TIMEOUT_SETTING}"
        }
        assert proc._sidecar_client is None

    @conf_vars({("dag_processor", "dag_file_processor_timeout"): "2"})
    @patch("airflow.settings.get_dagbag_import_timeout", autospec=True, return_value=0)
    def test_the_processor_timeout_stops_a_sidecar_without_an_import_timeout(self, mock_timeout, tmp_path):
        with patch(
            "airflow.sdk.definitions.asset._get_uri_normalizer",
            autospec=True,
            side_effect=lambda scheme: time.sleep(60),
        ):
            started = time.monotonic()
            proc = _run(tmp_path, _serialize_dag("north", "gs://b/k/"))

        assert time.monotonic() - started < 30
        assert proc.parsing_result.import_errors == {
            "dag.native": "The parse-time Python sidecar did not answer within 2.0s, "
            f"the limit set by {_PROCESSOR_TIMEOUT_SETTING}"
        }

    @patch("airflow.settings.get_dagbag_import_timeout", autospec=True, return_value=2)
    def test_a_sidecar_that_blocks_the_alarm_is_killed_without_waiting_for_it(self, mock_timeout, tmp_path):
        def block(scheme: str):
            signal.pthread_sigmask(signal.SIG_BLOCK, [signal.SIGALRM])
            time.sleep(60)

        with patch("airflow.sdk.definitions.asset._get_uri_normalizer", autospec=True, side_effect=block):
            started = time.monotonic()
            _run(tmp_path, _serialize_dag("north", "gs://b/k/"))

        assert time.monotonic() - started < EXIT_TIMEOUT

    @patch("airflow.sdk.coordinators._sidecar.client.EXIT_TIMEOUT", 3.0)
    def test_a_sidecar_that_is_slow_to_exit_does_not_stall_the_caller(self, tmp_path):
        def linger(scheme: str):
            atexit.register(time.sleep, 60)

        real_is_ready = cast("property", LangSDKDagFileProcessorProcess.is_ready).fget
        polls: list[float] = []

        def timed_is_ready(proc: LangSDKDagFileProcessorProcess) -> bool:
            started = time.monotonic()
            try:
                return real_is_ready(proc)
            finally:
                polls.append(time.monotonic() - started)

        with (
            patch("airflow.sdk.definitions.asset._get_uri_normalizer", autospec=True, side_effect=linger),
            patch.object(LangSDKDagFileProcessorProcess, "is_ready", property(timed_is_ready)),
        ):
            proc = _run(tmp_path, _serialize_dag("north", "gs://b/k/"))

        assert max(polls) < 1.5
        assert proc.parsing_result.import_errors is None
        assert _descriptions(proc) == {"north": "gs://b/k"}
        assert proc._sidecar_client is None

    def test_a_file_without_requests_starts_no_sidecar_process(self, tmp_path):
        with patch.object(lang_sdk_processor, "ParseSidecarClient", autospec=True) as mock_client:
            proc = _run(tmp_path, _serialize_dag("plain"))

        mock_client.assert_not_called()
        assert [dag.dag_id for dag in proc.parsing_result.serialized_dags] == ["plain"]
