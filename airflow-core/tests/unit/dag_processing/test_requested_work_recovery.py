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

import fcntl
import selectors
import signal
import time
from contextlib import ExitStack
from pathlib import Path
from unittest import mock

import httpx2
import pytest
from pydantic import ValidationError
from uuid6 import uuid7

from airflow._shared.timezones import timezone
from airflow.api_fastapi.execution_api.datamodels.dag_parsing import (
    DagBundleInventoryResponse,
    DagBundleStateResponse,
    DagParseResultBody,
)
from airflow.api_fastapi.execution_api.datamodels.taskinstance import TaskInstance
from airflow.callbacks.callback_requests import DagCallbackRequest, TaskCallbackRequest
from airflow.dag_processing.api_client import DagProcessorAPIClient
from airflow.dag_processing.api_requested_work import DeferredCallback, PriorityParseClaim
from airflow.dag_processing.bundles import base
from airflow.dag_processing.bundles.base import BaseDagBundle, DagBundleRefreshError
from airflow.dag_processing.bundles.local import LocalDagBundle
from airflow.dag_processing.manager import (
    DagBundleDiscoveryResult,
    DagFileInfo,
    DagFileProcessorManager,
    DagFileStat,
    PendingDagPublication,
)
from airflow.dag_processing.processor import DagFileParsingResult, DagFileProcessorProcess, DagParseSource

from tests_common.test_utils.config import conf_vars
from unit.dag_processing.requested_work_helpers import (
    create_manager,
    get_api_work_source,
    make_work,
)


@pytest.fixture
def api_manager(tmp_path):
    ready_path = tmp_path / "ready"
    ready_path.mkdir()
    bundle = LocalDagBundle(name="ready", path=str(ready_path), refresh_interval=0)
    bundle.is_initialized = True
    client = mock.create_autospec(DagProcessorAPIClient, instance=True)
    client.restart_required = False
    client.claim_work.return_value = []
    client.get_bundles.return_value = [
        DagBundleStateResponse(
            name=bundle.name, version=None, last_refreshed=None, revision=None, team_name=None
        )
    ]
    client.publish_inventory.side_effect = lambda name, body: DagBundleInventoryResponse(
        attempt_id=body.attempt_id, revision=uuid7(), accepted_at=timezone.utcnow()
    )
    manager = create_manager(max_runs=1, api_client=client, parallelism=2, bundle_refresh_check_interval=0)
    manager._dag_bundles = [bundle]
    manager._bundle_parse_sources[bundle.name] = DagParseSource()
    return manager, client, bundle


@pytest.fixture
def bundle_storage(tmp_path, monkeypatch):
    """Point this process and its parse processes at one bundle storage root."""
    storage = tmp_path / "storage"
    # Where the supervisor spawns instead of forking (macOS), the child re-imports the bundle module and
    # reads only configuration, so a patched module attribute alone would not reach it.
    monkeypatch.setenv("AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_STORAGE_PATH", str(storage))
    monkeypatch.setattr(base, "STALE_BUNDLE_TRACKING_FOLDER", storage / "_tracking")
    return storage


@pytest.mark.parametrize(
    ("body", "confirmed_missing", "started", "clean"),
    [
        pytest.param("import sys\nsys.exit(0)", True, False, True, id="clean-import-exit"),
        pytest.param("import os\nos._exit(0)", False, False, True, id="exit-without-reporting"),
        pytest.param("dag = DAG('other')", True, False, True, id="confirmed-missing"),
        pytest.param("raise RuntimeError('broken')", True, False, True, id="failed-import"),
        pytest.param(
            "def execute(context):\n"
            "    Path(__file__).with_suffix('.marker').write_text('ran')\n"
            "    os._exit(73)\n"
            "dag = DAG('target', on_failure_callback=execute)",
            False,
            True,
            False,
            id="crash-after-side-effect",
        ),
    ],
)
def test_callback_delivery_uses_the_real_child_outcome(api_manager, body, confirmed_missing, started, clean):
    manager, client, bundle = api_manager
    path = bundle.path / "callback.py"
    path.write_text("from airflow.sdk import DAG\nfrom pathlib import Path\nimport os\n" + body)
    request = DagCallbackRequest(
        filepath=path.name, dag_id="target", run_id="run", bundle_name=bundle.name, bundle_version=None
    )
    work = make_work(bundle.name, callback=request)
    client.claim_work.return_value = [work]
    manager._add_callbacks_to_queue(manager.fetch_callbacks())
    [file] = manager._callback_to_execute
    with selectors.DefaultSelector() as manager.selector:
        process = manager._create_process(file, source=DagParseSource.for_callback(None), team_name=None)
        try:
            deadline = time.monotonic() + 30
            while not process.is_ready and time.monotonic() < deadline:
                process._service_subprocess(0.1)
            assert process.is_ready
            assert (process._exit_code == 0) is clean
            assert process.missing_callbacks == ({0} if confirmed_missing else set())
            assert process.started_callbacks == ({0} if started else set())
            manager._finish_callback_attempt(process)
            manager.work_source.flush()
        finally:
            if not process.is_ready:
                process.kill(signal.SIGKILL)
            process.close()
    assert path.with_suffix(".marker").exists() is started
    if started or confirmed_missing:
        client.acknowledge_work.assert_called_once_with("callbacks", work)
        assert not manager.work_source.has_outstanding_work()
    else:
        client.acknowledge_work.assert_not_called()
        assert manager.work_source.has_outstanding_work()


def test_shutdown_acknowledges_only_the_started_callback_it_interrupts(api_manager):
    manager, client, bundle = api_manager
    path = bundle.path / "callback.py"
    path.write_text(
        "from airflow.sdk import DAG\nfrom pathlib import Path\nimport time\n"
        "def execute(context):\n"
        "    Path(__file__).with_suffix('.marker').write_text('ran')\n"
        "    time.sleep(60)\n"
        "dag = DAG('target', on_failure_callback=execute)"
    )
    request = DagCallbackRequest(
        filepath=path.name, dag_id="target", run_id="run", bundle_name=bundle.name, bundle_version=None
    )
    work = make_work(bundle.name, callback=request)
    sibling = make_work(bundle.name, callback=request.model_copy(update={"run_id": "later"}))
    client.claim_work.return_value = [work, sibling]
    manager._add_callbacks_to_queue(manager.fetch_callbacks())
    [file] = manager._callback_to_execute
    with selectors.DefaultSelector() as manager.selector:
        process = manager._create_process(file, source=DagParseSource.for_callback(None), team_name=None)
        manager._processors[file] = process
        try:
            deadline = time.monotonic() + 30
            while not path.with_suffix(".marker").exists() and time.monotonic() < deadline:
                process._service_subprocess(0.1)
            assert process.started_callbacks == {0}

            manager.terminate()
            manager.end()

            assert process._exit_code != 0
        finally:
            if not process.is_ready:
                process.kill(signal.SIGKILL)
            process.close()
    client.acknowledge_work.assert_called_once_with("callbacks", work)
    # The sibling shared the batch but never started, so it stays claimed until the Job ends.
    assert get_api_work_source(manager)._callback_attempts == {process.id: {1: sibling}}


@pytest.mark.parametrize(("quota_met", "has_callback"), [(True, False), (False, False), (True, True)])
def test_retired_priority_claim_preserves_only_independent_file_work(api_manager, quota_met, has_callback):
    manager, client, bundle = api_manager
    file = DagFileInfo(rel_path=Path("a.py"), bundle_name=bundle.name, bundle_path=bundle.path)
    manager._present_file_keys.add(file.presence_key)
    manager._file_stats[file] = DagFileStat(run_count=int(quota_met))
    priority = make_work(bundle.name, relative_fileloc="a.py")
    client.claim_work.return_value = [priority]
    manager._queue_requested_files_for_parsing()
    if has_callback:
        request = DagCallbackRequest(
            filepath="a.py", dag_id="target", bundle_name=bundle.name, bundle_version=None, run_id="run"
        )
        client.claim_work.return_value = [make_work(bundle.name, callback=request)]
        manager._add_callbacks_to_queue(manager.fetch_callbacks())
    manager._discard_unusable_bundle_source(bundle.name)
    manager.work_source.flush()
    client.acknowledge_work.assert_called_once_with("priority", priority)
    assert file not in manager._priority_files
    assert (file in manager._file_queue) == (has_callback or not quota_met)
    manager._num_run = 1
    assert manager.max_runs_reached() == (quota_met and not has_callback)


@pytest.mark.parametrize("bundle_version", [None, "v1"])
@pytest.mark.parametrize("completion", ["exit", "timeout"])
@mock.patch("airflow.dag_processing.manager.time.monotonic", autospec=True, return_value=10)
@mock.patch.object(DagFileProcessorProcess, "start", autospec=True)
@mock.patch.object(DagFileProcessorManager, "_get_logger_for_dag_file", autospec=True)
@mock.patch.object(DagFileProcessorManager, "prepare_callback_bundle", autospec=True)
def test_callback_queued_behind_running_callback_dispatches_and_acknowledges(
    prepare, get_logger, start, monotonic, api_manager, bundle_version, completion
):
    manager, client, bundle = api_manager
    manager.processor_timeout = 1
    prepare.return_value = bundle
    get_logger.return_value = (mock.Mock(spec=[]), mock.Mock(spec=[]))
    source = get_api_work_source(manager)
    priority_work = make_work(bundle.name, "priority.py")
    client.claim_work.return_value = [priority_work]
    [priority_file] = manager.claim_priority_files()
    priority_claim = source._priority_claims[priority_work.id, priority_work.claim_id]

    def start_process(**kwargs):
        process = mock.create_autospec(DagFileProcessorProcess, instance=True)
        process.id = kwargs["id"]
        process.had_callbacks = True
        process.api_request_error = None
        process.missing_callbacks = set()
        process.callback_retry_requested = False
        process.started_callbacks = {0}
        process.parse_source = kwargs["parse_source"]
        process.start_time = 0
        process.is_ready = completion == "exit"
        process.parsing_result = None
        return process

    start.side_effect = start_process
    requests = [
        DagCallbackRequest(
            filepath="a.py", bundle_name=bundle.name, bundle_version=bundle_version, dag_id="dag", run_id=run
        )
        for run in ("first", "second")
    ]
    work = [make_work(bundle.name, callback=request) for request in requests]
    for item in work:
        client.claim_work.return_value = [item]
        manager._add_callbacks_to_queue(manager.fetch_callbacks())
        manager._start_new_processes()

    file, first = next(iter(manager._processors.items()))
    assert start.call_count == 1
    assert list(manager._file_queue) == [file]
    assert [request.run_id for request in manager._callback_to_execute[file]] == ["second"]
    assert list(source._callback_claims.values()) == [work[1]]

    complete = manager._collect_results if completion == "exit" else manager._kill_timed_out_processors
    complete()
    source.flush()
    client.acknowledge_work.assert_called_once_with("callbacks", work[0])
    assert source.has_priority_request(priority_file)
    manager._start_new_processes()
    second = manager._processors[file]
    complete()
    complete()
    source.flush()
    source.flush()

    assert [call.kwargs["callbacks"][0].run_id for call in start.call_args_list] == ["first", "second"]
    assert client.acknowledge_work.call_args_list == [mock.call("callbacks", item) for item in work]
    for process in (first, second):
        process.close.assert_called_once_with()
        if completion == "timeout":
            process.kill.assert_called_once_with(signal.SIGKILL)
        else:
            process.kill.assert_not_called()
    assert not source._callback_claims
    assert not source._callback_attempts
    assert source._priority_claims == {(priority_work.id, priority_work.claim_id): priority_claim}
    assert priority_claim.attempt_id is None
    assert source.has_outstanding_work()
    assert not manager._processors
    assert not manager._callback_to_execute
    assert not manager._file_queue


@pytest.mark.parametrize(
    (
        "api_request_error",
        "callback_retry_requested",
        "started",
        "callback_count",
        "completion",
        "retried",
    ),
    [
        pytest.param(
            "GetVariable (HTTP 503)", True, (), 1, "exit", True, id="no-target-loaded-after-api-failure"
        ),
        pytest.param(None, True, (), 1, "exit", True, id="no-target-loaded-after-interrupted-request"),
        pytest.param(
            "GetVariable (HTTP 503)", False, (0,), 1, "exit", False, id="dag-loaded-with-a-fallback"
        ),
        pytest.param("GetVariable (HTTP 503)", False, (0, 1), 2, "exit", False, id="batched"),
        pytest.param(None, False, (0,), 2, "crash", True, id="crashed-after-starting-part-of-a-batch"),
        pytest.param("GetXCom (HTTP 403)", False, (0,), 1, "exit", False, id="persistent-error-in-callback"),
        pytest.param(None, False, (0,), 1, "timeout", False, id="timed-out-after-start"),
        pytest.param(None, False, (), 1, "timeout", True, id="timed-out-before-start"),
        pytest.param(None, False, (), 2, "timeout-drain", True, id="start-message-drained-after-kill"),
        pytest.param(None, False, (0,), 1, "exit", False, id="callbacks-ran"),
        pytest.param(None, False, (), 1, "premature-exit", True, id="clean-exit-during-import"),
        pytest.param(None, False, (), 1, "confirmed-missing", False, id="confirmed-missing-target"),
        pytest.param(None, False, (), 1, "crash", True, id="exited-with-an-error-before-start"),
        pytest.param(None, False, (0,), 1, "crash", False, id="exited-with-an-error-after-start"),
        pytest.param(None, True, (0,), 1, "crash", False, id="retry-status-after-start"),
    ],
)
@mock.patch("airflow.dag_processing.manager.time.monotonic", autospec=True, return_value=10)
@mock.patch.object(DagFileProcessorProcess, "start", autospec=True)
@mock.patch.object(DagFileProcessorManager, "_get_logger_for_dag_file", autospec=True)
@mock.patch.object(DagFileProcessorManager, "prepare_callback_bundle", autospec=True)
def test_callbacks_run_again_after_api_failure_only_when_none_ran(
    prepare,
    get_logger,
    start,
    monotonic,
    api_manager,
    caplog,
    api_request_error,
    callback_retry_requested,
    started,
    callback_count,
    completion,
    retried,
):
    manager, client, bundle = api_manager
    manager.processor_timeout = 1
    prepare.return_value = bundle
    get_logger.return_value = (mock.Mock(spec=[]), mock.Mock(spec=[]))
    outcomes = iter([(api_request_error, callback_retry_requested, set(started))])

    def start_process(**kwargs):
        process = mock.create_autospec(DagFileProcessorProcess, instance=True)
        process.id = kwargs["id"]
        process.had_callbacks = True
        positions = set(range(len(kwargs["callbacks"])))
        # Retries start every callback they are given.
        (
            process.api_request_error,
            process.callback_retry_requested,
            process.started_callbacks,
        ) = next(outcomes, (None, False, positions))
        process.missing_callbacks = positions if completion == "confirmed-missing" else set()
        if completion == "timeout-drain":
            process.kill.side_effect = lambda sig: process.started_callbacks.update(positions)
        process.dag_file_rel_path = "a.py"
        process.bundle_name = bundle.name
        process.parse_source = kwargs["parse_source"]
        process.start_time = 0
        process.is_ready = not completion.startswith("timeout")
        process.parsing_result = None
        return process

    start.side_effect = start_process
    requests = [
        DagCallbackRequest(
            filepath="a.py", bundle_name=bundle.name, bundle_version=None, dag_id="dag", run_id=f"run_{i}"
        )
        for i in range(callback_count)
    ]
    work = [make_work(bundle.name, callback=request) for request in requests]
    client.claim_work.return_value = work
    if not completion.startswith("timeout"):
        complete = manager._collect_results
    else:
        complete = manager._kill_timed_out_processors

    for now in range(10, 10 + callback_count + int(retried)):
        monotonic.return_value = now
        manager._add_callbacks_to_queue(manager.fetch_callbacks())
        client.claim_work.return_value = []
        manager._start_new_processes()
        complete()
        get_api_work_source(manager).flush()
        if now == 10 and retried:
            assert client.acknowledge_work.call_args_list == [
                mock.call("callbacks", item) for position, item in enumerate(work) if position in started
            ]

    unstarted = [request for position, request in enumerate(requests) if position not in started]
    expected_batches = [requests, unstarted] if retried else [requests]
    assert [call.kwargs["callbacks"] for call in start.call_args_list] == expected_batches
    started_work = [item for position, item in enumerate(work) if position in started]
    expected_acks = [*started_work, *(item for item in work if item not in started_work)]
    assert client.acknowledge_work.call_args_list == [mock.call("callbacks", item) for item in expected_acks]
    if completion.startswith("timeout") and not started:
        retry_log = {
            "event": "Retrying callbacks killed before execution",
            "file": "a.py",
            "bundle_name": bundle.name,
            "timeout": 1,
        }
    elif completion in ("crash", "premature-exit"):
        retry_log = {
            "event": "Retrying callbacks whose process exited before running them",
            "file": "a.py",
            "bundle_name": bundle.name,
        }
    else:
        retry_log = {
            "event": "Retrying callbacks after an Execution API request failed",
            "file": "a.py",
            "bundle_name": bundle.name,
            "error": api_request_error or "Request interrupted before its response was received",
        }
    assert (retry_log in caplog) is retried
    assert not get_api_work_source(manager).has_outstanding_work()


@conf_vars(
    {("dag_processor", "job_heartbeat_timeout"): "10", ("dag_processor", "health_check_threshold"): "10"}
)
@mock.patch("airflow.dag_processing.api_requested_work.time", autospec=True)
@mock.patch("airflow.dag_processing.manager.time", autospec=True)
def test_repeated_pre_start_timeouts_keep_the_original_retry_deadline(manager_clock, clock, api_manager):
    manager, client, bundle = api_manager
    manager_clock.monotonic.return_value = 100
    manager.processor_timeout = 1
    source = get_api_work_source(manager)
    request = DagCallbackRequest(
        filepath="a.py", bundle_name=bundle.name, bundle_version=None, dag_id="dag", run_id="run"
    )
    work = make_work(bundle.name, callback=request)
    client.claim_work.return_value = [work]
    [request] = manager.fetch_callbacks()
    client.claim_work.return_value = []
    file = DagFileInfo(bundle_name=bundle.name, bundle_path=bundle.path, rel_path=Path("a.py"))

    for now in (0, 1, 3, 7, 10):
        clock.monotonic.return_value = now
        process = mock.create_autospec(DagFileProcessorProcess, instance=True)
        process.id = uuid7()
        process.start_time = 0
        process.had_callbacks = True
        process.started_callbacks = set()
        process.missing_callbacks = set()
        process.callback_retry_requested = False
        process.dag_file_rel_path = "a.py"
        process.bundle_name = bundle.name
        source.callback_queued(request)
        source.callbacks_started(process.id, [request])
        manager._processors[file] = process

        manager._kill_timed_out_processors()
        source.flush()

        process.kill.assert_called_once_with(signal.SIGKILL)
        if now < 10:
            client.acknowledge_work.assert_not_called()
            [request] = manager.fetch_callbacks()
            assert source._deferred_callback_retries[id(request)].expires_at == 10
        else:
            client.acknowledge_work.assert_not_called()
            assert not source.has_outstanding_work()


@mock.patch("airflow.dag_processing.api_requested_work.time", autospec=True)
@mock.patch.object(DagFileProcessorManager, "_create_bundle_manager", autospec=True)
def test_callback_sweep_prepares_one_failed_version_once_and_recovers(
    create_bundle_manager, clock, api_manager
):
    manager, client, bundle = api_manager
    clock.monotonic.return_value = 0
    prepared = mock.create_autospec(BaseDagBundle, instance=True)
    prepared.path = bundle.path
    prepared.supports_versioning = True
    requests = [
        DagCallbackRequest(
            filepath="a.py", bundle_name=bundle.name, bundle_version="v1", dag_id="dag", run_id=str(i)
        )
        for i in range(20)
    ]
    requests.append(requests[0].model_copy(update={"bundle_version": "v2", "run_id": "healthy"}))
    manager.max_callbacks_per_loop = len(requests)
    work = [make_work(bundle.name, callback=request) for request in requests]
    client.claim_work.return_value = work
    get_bundle = create_bundle_manager.return_value.get_bundle
    recovered = False

    def prepare(**kwargs):
        if kwargs["version"] == "v1" and not recovered:
            clock.monotonic.return_value += 5
            raise httpx2.ReadTimeout("Connection lookup timed out")
        return prepared

    get_bundle.side_effect = prepare
    manager._add_callbacks_to_queue(manager.fetch_callbacks())
    client.claim_work.return_value = []

    assert clock.monotonic.return_value == 5
    assert [call.kwargs["version"] for call in get_bundle.call_args_list] == ["v1", "v2"]
    assert [r.run_id for batch in manager._callback_to_execute.values() for r in batch] == ["healthy"]
    source = get_api_work_source(manager)
    assert len(source._deferred_callback_retries) == 20
    assert len(source._callback_claims) == 21
    client.acknowledge_work.assert_not_called()

    manager._add_callbacks_to_queue(manager.fetch_callbacks())
    assert get_bundle.call_count == 2
    recovered = True
    clock.monotonic.return_value = 6
    manager._add_callbacks_to_queue(manager.fetch_callbacks())

    assert [call.kwargs["version"] for call in get_bundle.call_args_list] == ["v1", "v2", "v1"]
    assert prepared.initialize.call_count == 2
    queued = [r for batch in manager._callback_to_execute.values() for r in batch]
    assert len(queued) == len({id(request) for request in queued}) == 21
    assert not source._deferred_callback_retries
    assert not source._deferred_api_callbacks
    client.acknowledge_work.assert_not_called()


@pytest.mark.parametrize(
    ("other", "preparations"),
    [
        ({"version_data": {"manifest": {"b": 2, "a": 1}}}, 1),
        ({"version_data": {"manifest": {"a": 1, "b": 3}}}, 2),
        ({"version_data": None}, 2),
        ({"version_data": {}}, 2),
        ({"bundle_version": "v2"}, 2),
        ({"bundle_name": "other"}, 2),
    ],
)
@mock.patch.object(DagFileProcessorManager, "prepare_callback_bundle", autospec=True)
def test_callback_sweep_shares_only_the_same_bundle_version_metadata(
    prepare, api_manager, other, preparations
):
    manager, _, bundle = api_manager
    prepare.return_value = bundle
    request = DagCallbackRequest(
        filepath="a.py",
        bundle_name=bundle.name,
        bundle_version="v1",
        dag_id="dag",
        run_id="first",
        version_data={"manifest": {"a": 1, "b": 2}},
    )
    manager._add_callbacks_to_queue([request, request.model_copy(update={**other, "run_id": "second"})])
    assert prepare.call_count == preparations
    assert sum(len(batch) for batch in manager._callback_to_execute.values()) == 2


@mock.patch.object(DagFileProcessorManager, "_create_process", autospec=True)
def test_queued_callback_preserves_priority_request_behind_running_parse(create, api_manager):
    manager, _, bundle = api_manager
    file = DagFileInfo(bundle_name=bundle.name, bundle_path=bundle.path, rel_path=Path("a.py"))
    running = mock.create_autospec(DagFileProcessorProcess, instance=True)
    manager._processors[file] = running
    manager._add_files_to_queue([file], mode="frontprio")
    request = DagCallbackRequest(
        filepath="a.py", bundle_name=bundle.name, bundle_version=None, dag_id="dag", run_id="run"
    )
    manager._add_callbacks_to_queue([request])

    def create_process(_, file, *, source, team_name):
        process = mock.create_autospec(DagFileProcessorProcess, instance=True)
        process.id = uuid7()
        process.had_callbacks = bool(manager._callback_to_execute.pop(file, []))
        process.parse_source = source
        return process

    create.side_effect = create_process
    manager._start_new_processes()
    create.assert_not_called()
    assert file in manager._file_queue
    assert file in manager._priority_files

    del manager._processors[file]
    manager._start_new_processes()
    assert manager._processors[file].had_callbacks
    assert file in manager._priority_files
    assert file in manager._file_queue
    assert file not in manager._files_awaiting_source

    del manager._processors[file]
    manager._start_new_processes()
    assert not manager._processors[file].had_callbacks
    assert create.call_count == 2
    assert file not in manager._priority_files
    assert file not in manager._files_awaiting_source


@pytest.mark.parametrize("failure", ["initialize", "refresh_changed", "refresh_unchanged", "listing"])
@mock.patch.object(DagFileProcessorManager, "_create_process", autospec=True)
@mock.patch.object(
    DagFileProcessorManager,
    "_find_files_in_bundle",
    autospec=True,
    side_effect=DagFileProcessorManager._find_files_in_bundle,
)
def test_failed_bundle_claims_allow_healthy_priority_work_then_resume(
    find_files, create, api_manager, tmp_path, failure
):
    manager, client, ready = api_manager
    broken = mock.create_autospec(BaseDagBundle, instance=True)
    broken.name = "broken"
    broken.path = tmp_path / "broken"
    broken.path.mkdir()
    broken.is_initialized = True
    broken.supports_versioning = False
    broken.refresh_changes_source = True
    broken.refresh_interval = 0
    manager._dag_bundles.append(broken)
    client.get_bundles.return_value.append(
        DagBundleStateResponse(
            name=broken.name, version=None, last_refreshed=None, revision=None, team_name=None
        )
    )
    manager._bundle_parse_sources[broken.name] = DagParseSource()
    for filename in ("a.py", "b.py"):
        (broken.path / filename).write_text("from airflow.sdk import DAG\ndag = DAG('broken')\n")
    (ready.path / "ready.py").write_text("from airflow.sdk import DAG\ndag = DAG('ready')\n")
    work = [make_work(broken.name, filename) for filename in ("a.py", "b.py")]
    client.claim_work.return_value = work
    manager._queue_requested_files_for_parsing()
    discover = find_files.side_effect
    if failure == "initialize":
        broken.is_initialized = False
        broken.initialize.side_effect = OSError("unavailable")
    elif failure == "listing":

        def fail_broken_listing(manager, bundle):
            if bundle.name == broken.name:
                raise OSError("unavailable")
            return discover(manager, bundle)

        find_files.side_effect = fail_broken_listing
    else:
        broken.refresh.side_effect = DagBundleRefreshError(
            "unavailable", source_unchanged=failure == "refresh_unchanged"
        )
    known_files = {}
    manager._refresh_dag_bundles(known_files)

    assert manager._bundles_needing_refresh == {broken.name}
    assert len(get_api_work_source(manager)._priority_claims) == 2
    assert not get_api_work_source(manager)._pending_work_acks
    healthy_work = make_work(ready.name, "ready.py")
    client.claim_work.return_value = [healthy_work]
    manager._queue_requested_files_for_parsing()
    client.claim_work.assert_called_with("priority", [ready.name], 2)
    client.claim_work.return_value = []
    for _ in range(3):
        manager.claim_priority_files()
        client.claim_work.assert_called_with("priority", [ready.name], 1)
    assert len(get_api_work_source(manager)._priority_claims) == 3

    def create_process(_, file, *, source, team_name):
        process = mock.create_autospec(DagFileProcessorProcess, instance=True)
        process.id = uuid7()
        process.had_callbacks = False
        process.parse_source = source
        return process

    create.side_effect = create_process
    manager._start_new_processes()
    create.assert_not_called()
    manager._refresh_dag_bundles(known_files)
    manager._start_new_processes()
    assert {file.bundle_name for file in manager._processors} == {ready.name}
    _, process = manager._processors.popitem()
    manager.work_source.attempt_finished(process.id)
    manager.work_source.flush()
    client.acknowledge_work.assert_called_once_with("priority", healthy_work)
    assert len(get_api_work_source(manager)._priority_claims) == 2

    if failure == "listing":
        # A failed listing waits out its retry delay before the bundle is listed again.
        manager._bundle_inventory_retry_times[broken.name] = 0.0
    broken.initialize.side_effect = lambda: setattr(broken, "is_initialized", True)
    broken.refresh.side_effect = None
    find_files.side_effect = discover
    manager._refresh_dag_bundles(known_files)
    manager._start_new_processes()

    assert not manager._bundles_needing_refresh
    assert len(manager._processors) == 2
    assert {file.bundle_name for file in manager._processors} == {broken.name}
    for file, process in list(manager._processors.items()):
        claim = next(
            claim
            for claim in get_api_work_source(manager)._priority_claims.values()
            if claim.attempt_id == process.id
        )
        assert process.parse_source.inventory_sequence >= claim.inventory_sequence
        manager.work_source.attempt_finished(process.id)
        del manager._processors[file]
    manager.work_source.flush()
    assert not get_api_work_source(manager)._priority_claims
    assert client.acknowledge_work.call_count == 1 + len(work)
    client.acknowledge_work.assert_has_calls([mock.call("priority", item) for item in work], any_order=True)


@mock.patch("airflow.dag_processing.manager.time", autospec=True)
@mock.patch.object(
    DagFileProcessorManager, "_find_files_in_bundle", autospec=True, side_effect=OSError("unavailable")
)
def test_failed_listings_keep_claims_while_the_listing_backs_off(find_files, clock, api_manager):
    manager, client, bundle = api_manager
    manager.bundle_refresh_check_interval = 5
    bundle.refresh_interval = 3600
    clock.monotonic.return_value = 100.0
    for filename in ("a.py", "b.py"):
        (bundle.path / filename).write_text("from airflow.sdk import DAG\ndag = DAG('a')\n")
    client.claim_work.return_value = [make_work(bundle.name, filename) for filename in ("a.py", "b.py")]
    assert len(manager.claim_priority_files()) == 2

    for now, retry_at in ((100.0, 105.0), (105.0, 115.0)):
        clock.monotonic.return_value = now
        manager._refresh_dag_bundles({})
        assert manager._bundle_inventory_retry_times[bundle.name] == retry_at

    assert find_files.call_count == 2
    assert len(get_api_work_source(manager)._priority_claims) == 2
    assert not get_api_work_source(manager)._pending_work_acks


@mock.patch("airflow.dag_processing.manager.time", autospec=True)
@mock.patch.object(
    DagFileProcessorManager, "_find_files_in_bundle", autospec=True, side_effect=OSError("unavailable")
)
def test_draining_run_gives_up_claims_on_a_bundle_that_cannot_be_listed(find_files, clock, api_manager):
    manager, client, bundle = api_manager
    clock.monotonic.return_value = 100.0
    client.claim_work.return_value = [make_work(bundle.name, "a.py")]
    manager._queue_requested_files_for_parsing()
    manager._refresh_dag_bundles({})
    source = get_api_work_source(manager)
    manager._release_claims_of_failing_bundles_when_draining()
    assert source._priority_claims

    # Reach the run limit only after claiming: a finished finite run claims no new requests.
    manager._num_run = manager.max_runs
    assert not manager.max_runs_reached()
    manager._release_claims_of_failing_bundles_when_draining()
    source.flush()

    assert not source._priority_claims
    client.acknowledge_work.assert_not_called()
    assert manager.max_runs_reached()


@pytest.mark.parametrize("source_changed", [True, False], ids=["source-invalidated", "source-intact"])
@mock.patch("airflow.dag_processing.manager.time", autospec=True)
def test_draining_run_gives_up_queued_callbacks_of_a_bundle_without_a_source(
    clock, api_manager, source_changed
):
    manager, client, bundle = api_manager
    clock.monotonic.return_value = 100.0
    request = DagCallbackRequest(
        filepath="a.py", bundle_name=bundle.name, bundle_version=None, dag_id="dag", run_id="run"
    )
    client.claim_work.return_value = [make_work(bundle.name, callback=request)]
    [request] = manager.fetch_callbacks()
    manager._add_callbacks_to_queue([request])
    client.claim_work.return_value = []
    file = DagFileInfo(bundle_name=bundle.name, bundle_path=bundle.path, rel_path=Path("a.py"))
    bundle.refresh_changes_source = source_changed
    with mock.patch.object(bundle, "refresh", autospec=True, side_effect=OSError("remote unavailable")):
        manager._refresh_dag_bundles({})
    assert manager._bundles_needing_refresh == {bundle.name}
    source = get_api_work_source(manager)
    manager._release_claims_of_failing_bundles_when_draining()
    assert file in manager._callback_to_execute

    # Reach the run limit only after claiming: a finished finite run claims no new requests.
    manager._num_run = manager.max_runs
    assert not manager.max_runs_reached()
    manager._release_claims_of_failing_bundles_when_draining()
    source.flush()

    client.acknowledge_work.assert_not_called()
    if source_changed:
        assert file not in manager._callback_to_execute
        assert file not in manager._file_queue
        assert not source._callback_claims
        assert manager.max_runs_reached()
    else:
        # The callback can still run against the unchanged source, so the run waits for it.
        assert manager._callback_to_execute[file] == [request]
        assert source.has_callback_claim(request)
        assert not manager.max_runs_reached()


def test_priority_claims_waiting_for_fresh_inventory_keep_the_budget_bounded(api_manager):
    manager, client, bundle = api_manager
    client.claim_work.return_value = [make_work(bundle.name, filename) for filename in ("a.py", "b.py")]
    manager._queue_requested_files_for_parsing()

    assert manager.claim_priority_files() == []

    client.claim_work.assert_called_once_with("priority", [bundle.name], 2)
    assert len(get_api_work_source(manager)._priority_claims) == 2


@pytest.mark.parametrize(
    ("claimed", "settled_by_inventory"),
    [("archive.zip/good.py", False), (r"archive.zip/bad\member.py", True)],
    ids=["publishable_member", "dropped_member"],
)
@pytest.mark.parametrize("retry_inventory", [False, True])
@mock.patch("airflow.dag_processing.manager.time.monotonic", autospec=True, return_value=100)
@mock.patch.object(DagFileProcessorManager, "_find_files_in_bundle", autospec=True)
@mock.patch.object(DagFileProcessorManager, "_create_process", autospec=True)
def test_priority_claims_on_an_archive_with_a_dropped_member_are_settled(
    create, discover, monotonic, api_manager, claimed, settled_by_inventory, retry_inventory
):
    manager, client, bundle = api_manager
    manager._parallelism = 1
    archive = DagFileInfo(bundle_name=bundle.name, bundle_path=bundle.path, rel_path=Path("archive.zip"))
    archive.absolute_path.touch()
    locations = ["archive.zip/good.py", r"archive.zip/bad\member.py"]
    discover.return_value = DagBundleDiscoveryResult(
        files={
            DagFileInfo(
                bundle_name=bundle.name,
                bundle_path=bundle.path,
                rel_path=archive.rel_path,
                definition_locs=frozenset(locations),
            )
        }
    )
    known_files = {bundle.name: {archive}}
    work = make_work(bundle.name, claimed)
    client.claim_work.return_value = [work]
    manager._queue_requested_files_for_parsing()
    # Reach the run limit only after claiming: a finished finite run claims no new requests.
    manager._num_run = 1
    source = get_api_work_source(manager)

    publish = client.publish_inventory.side_effect
    if retry_inventory:
        client.publish_inventory.side_effect = httpx2.ReadTimeout("Lost inventory acknowledgment")
        manager._refresh_dag_bundles(known_files)
        source.flush()
        assert source.has_priority_request(archive)
        client.acknowledge_work.assert_not_called()
        client.publish_inventory.side_effect = publish
        monotonic.return_value = manager._pending_inventories[bundle.name].next_attempt_time
    manager._refresh_dag_bundles(known_files)
    source.flush()

    inventory = client.publish_inventory.call_args.args[1]
    assert inventory.files == ["archive.zip", "archive.zip/good.py"]
    assert inventory.failed_sources == []
    if settled_by_inventory:
        client.acknowledge_work.assert_called_once_with("priority", work)
    else:
        client.acknowledge_work.assert_not_called()

    def create_process(_, file, *, source, team_name):
        processor = mock.create_autospec(DagFileProcessorProcess, instance=True)
        processor.id = uuid7()
        processor.pid = 123
        processor.dispatch_sequence = 1
        processor.start_time = 99
        processor.is_ready = True
        processor.had_callbacks = False
        processor.api_request_error = None
        processor.parsing_result = DagFileParsingResult(
            fileloc=str(file.absolute_path), serialized_dags=[], parsed_definitions=locations
        )
        processor.parse_source = source
        return processor

    create.side_effect = create_process
    manager._start_new_processes()
    assert set(manager._processors) == {archive}
    manager._collect_results()
    manager._publish_pending_results()
    source.flush()

    assert client.publish_parse_result.call_args.args[0].parsed_definitions == ["archive.zip/good.py"]
    client.acknowledge_work.assert_called_once_with("priority", work)
    assert not source.has_outstanding_work()
    assert manager.max_runs_reached()


@pytest.mark.parametrize("stage", ["running", "publishing", "acknowledging", "stale"])
def test_failed_bundle_only_suspends_priority_claims_without_active_attempts(api_manager, stage):
    manager, client, bundle = api_manager
    manager._parallelism = 1
    manager._bundles_needing_refresh.add(bundle.name)
    file = DagFileInfo(bundle_name=bundle.name, bundle_path=bundle.path, rel_path=Path("a.py"))
    work = make_work(bundle.name)
    attempt_id = uuid7()
    if stage == "acknowledging":
        get_api_work_source(manager)._pending_work_acks.append(("priority", work))
    else:
        get_api_work_source(manager)._priority_claims[work.id, work.claim_id] = PriorityParseClaim(
            work=work, inventory_sequence=1, attempt_id=attempt_id
        )
    if stage == "running":
        process = mock.create_autospec(DagFileProcessorProcess, instance=True)
        process.id = attempt_id
        manager._processors[file] = process
    elif stage == "publishing":
        pending = mock.create_autospec(PendingDagPublication, instance=True)
        pending.body = mock.create_autospec(DagParseResultBody, instance=True)
        pending.body.attempt_id = attempt_id
        manager._pending_publications[file] = pending

    assert manager.claim_priority_files() == []

    if stage == "stale":
        client.claim_work.assert_called_once_with("priority", [], 1)
        assert get_api_work_source(manager)._priority_claims[work.id, work.claim_id].attempt_id == attempt_id
    else:
        client.claim_work.assert_not_called()


def test_uninitialized_bundle_is_not_claimed_until_initialization_recovers(api_manager):
    manager, client, bundle = api_manager
    bundle.is_initialized = False

    manager.claim_priority_files()

    client.claim_work.assert_called_once_with("priority", [], 2)
    manager._refresh_dag_bundles({})
    assert bundle.is_initialized
    manager.claim_priority_files()
    client.claim_work.assert_called_with("priority", [bundle.name], 2)


@pytest.mark.parametrize("kind", ["callbacks", "priority"])
@pytest.mark.parametrize("failure", ["connection", "503"])
def test_claim_failure_preserves_deferred_callbacks_and_claims(api_manager, kind, failure):
    manager, client, bundle = api_manager
    source = get_api_work_source(manager)
    request = DagCallbackRequest(
        filepath="a.py", bundle_name=bundle.name, bundle_version="v1", dag_id="dag", run_id="run"
    )
    deferred = [request, request.model_copy(deep=True)]
    source._deferred_api_callbacks = deferred.copy()
    claims = {id(callback): make_work(bundle.name, callback=callback) for callback in deferred}
    source._callback_claims = claims.copy()
    retries = {id(request): DeferredCallback(expires_at=100, next_attempt_time=10, attempts=2)}
    source._deferred_callback_retries = retries.copy()
    if kind == "priority":
        client.claim_work.return_value = [make_work(bundle.name)]
        manager._queue_requested_files_for_parsing()
    priority_claims = source._priority_claims.copy()
    priority_files = manager._priority_files.copy()
    queued_files = manager._file_queue.copy()
    client.claim_work.reset_mock()
    if failure == "connection":
        client.claim_work.side_effect = httpx2.ConnectError("unavailable")
    else:
        response = httpx2.Response(503, request=httpx2.Request("POST", "http://api/claim"))
        client.claim_work.side_effect = httpx2.HTTPStatusError(
            "unavailable", request=response.request, response=response
        )

    result = manager.fetch_callbacks() if kind == "callbacks" else manager.claim_priority_files()

    client.claim_work.assert_called_once()
    assert result == (deferred if kind == "callbacks" else [])
    if kind == "callbacks":
        assert all(actual is expected for actual, expected in zip(result, deferred))
    assert source._callback_claims == claims
    assert source._deferred_callback_retries == retries
    assert all(actual is expected for actual, expected in zip(source._deferred_api_callbacks, deferred))
    assert source._priority_claims == priority_claims
    assert manager._priority_files == priority_files
    assert manager._file_queue == queued_files
    assert not source._pending_work_acks


@pytest.mark.parametrize("callback_kind", ["dag", "task"])
@conf_vars(
    {("dag_processor", "job_heartbeat_timeout"): "10", ("dag_processor", "health_check_threshold"): "10"}
)
@mock.patch.object(DagFileProcessorManager, "_create_bundle_manager", autospec=True)
def test_callback_preparation_logs_retry_and_identifies_expired_work(
    create_bundle_manager, api_manager, caplog, callback_kind
):
    manager, client, bundle = api_manager
    fields = dict(filepath="a.py", bundle_name=bundle.name, bundle_version="v1")
    if callback_kind == "dag":
        request = DagCallbackRequest(**fields, dag_id="dag", run_id="run")
        target = "dag_id=dag run_id=run"
    else:
        request = TaskCallbackRequest(
            **fields,
            ti=TaskInstance(
                id=uuid7(), dag_id="dag", run_id="run", task_id="task", try_number=1, dag_version_id=uuid7()
            ),
        )
        target = "dag_id=dag run_id=run task_id=task"
    work = make_work(bundle.name, callback=request)
    get_api_work_source(manager)._callback_claims[id(request)] = work
    get_api_work_source(manager)._deferred_api_callbacks.append(request)
    create_bundle_manager.return_value.get_bundle.side_effect = OSError("version unavailable")

    manager._add_callbacks_to_queue([request])

    assert {
        "event": "Unable to prepare callback bundle; retrying",
        "bundle_name": bundle.name,
        "bundle_version": "v1",
        "target": target,
        "error": "version unavailable",
    } in caplog
    assert not get_api_work_source(manager)._pending_work_acks
    retry = get_api_work_source(manager)._deferred_callback_retries[id(request)]
    retry.expires_at = retry.next_attempt_time = 0
    manager._add_callbacks_to_queue([request])

    assert {
        "event": "Withholding callback until this Job ends after local retries timed out",
        "callback_type": type(request).__name__,
        "filepath": "a.py",
        "bundle_name": bundle.name,
        "bundle_version": "v1",
        "target": target,
        "timeout": 10,
        "timeout_setting": "[dag_processor] job_heartbeat_timeout",
    } in caplog
    assert not get_api_work_source(manager)._pending_work_acks
    assert not get_api_work_source(manager)._callback_claims
    assert not get_api_work_source(manager)._deferred_api_callbacks


@mock.patch.object(
    DagFileProcessorManager,
    "_build_rejection_report",
    autospec=True,
    side_effect=ValidationError.from_exception_data("DagParseResultBody", []),
)
def test_unreportable_failed_parse_releases_its_priority_claim(build_report, api_manager):
    manager, client, bundle = api_manager
    work = make_work(bundle.name)
    client.claim_work.return_value = [work]
    [file] = manager.claim_priority_files()
    process = mock.create_autospec(DagFileProcessorProcess, instance=True)
    process.id = uuid7()
    process.parse_source = DagParseSource()
    process.api_request_error = None
    process.dispatch_sequence = 1
    manager.work_source.parse_started(file, process.id)

    manager._queue_failed_parse_result(file, process, 1.0, DagFileStat(), reason="no result")

    build_report.assert_called_once()
    assert file not in manager._pending_publications
    assert get_api_work_source(manager)._pending_work_acks == [("priority", work)]
    assert not get_api_work_source(manager)._priority_claims


def test_shutdown_keeps_pinned_callback_blocked_before_invocation(api_manager, bundle_storage):
    manager, client, bundle = api_manager
    dag_path = bundle.path / "locked.py"
    dag_path.write_text(
        "from airflow.sdk import DAG\nfrom pathlib import Path\n"
        "def execute(context):\n    Path(__file__).with_suffix('.invoked').touch()\n"
        "dag = DAG('locked', on_failure_callback=execute)\n"
    )
    work = make_work(
        bundle.name,
        callback=DagCallbackRequest(
            filepath=dag_path.name,
            dag_id="locked",
            run_id="run",
            bundle_name=bundle.name,
            bundle_version="probe-revision",
        ),
    )
    client.claim_work.return_value = [work]
    with mock.patch.object(
        DagFileProcessorManager, "prepare_callback_bundle", autospec=True, return_value=bundle
    ):
        manager._add_callbacks_to_queue(manager.fetch_callbacks())
    [file] = manager._callback_to_execute
    tracking_path = base.get_bundle_tracking_file(bundle.name, "probe-revision")
    tracking_path.parent.mkdir(parents=True, exist_ok=True)
    with ExitStack() as stack:
        tracking = stack.enter_context(tracking_path.open("w+"))
        fcntl.flock(tracking, fcntl.LOCK_EX)
        manager.selector = stack.enter_context(selectors.DefaultSelector())
        process = manager._create_process(
            file, source=DagParseSource.for_callback("probe-revision"), team_name=None
        )
        manager._processors[file] = process
        try:
            deadline = time.monotonic() + 30
            while tracking_path.stat().st_size == 0 and time.monotonic() < deadline:
                process._service_subprocess(0.1)
            assert not process.started_callbacks
            assert tracking_path.stat().st_size > 0
            assert process._check_subprocess_exit() is None
            assert not dag_path.with_suffix(".invoked").exists()
            manager.terminate()
            manager.end()
            client.acknowledge_work.assert_not_called()
            assert not dag_path.with_suffix(".invoked").exists()
        finally:
            if not process.is_ready:
                process.kill(signal.SIGKILL)
            process.close()


def test_cleanup_of_queued_checkout_retries_original_callback(api_manager, bundle_storage):
    manager, client, bundle = api_manager
    version = "cached-revision"
    checkout_path = base.get_bundle_version_path(bundle.name, version)
    checkout_path.mkdir(parents=True)
    checkout = LocalDagBundle(name=bundle.name, path=str(checkout_path))
    dag_path = checkout_path / "present.py"
    dag_source = (
        "from airflow.sdk import DAG\nfrom pathlib import Path\n"
        "def execute(context):\n    Path(__file__).with_suffix('.invoked').touch()\n"
        "dag = DAG('present', on_failure_callback=execute)\n"
    )
    dag_path.write_text(dag_source)
    tracking = base.get_bundle_tracking_file(bundle.name, version)
    tracking.parent.mkdir(parents=True)
    tracking.write_text("2020-01-01T00:00:00+00:00")
    work = make_work(
        bundle.name,
        callback=DagCallbackRequest(
            filepath=dag_path.name,
            dag_id="present",
            run_id="run",
            bundle_name=bundle.name,
            bundle_version=version,
        ),
    )
    client.claim_work.return_value = [work]
    with mock.patch.object(
        DagFileProcessorManager, "prepare_callback_bundle", autospec=True, return_value=checkout
    ):
        manager._add_callbacks_to_queue(manager.fetch_callbacks())
    [file] = manager._callback_to_execute
    assert file.absolute_path.is_file()
    with conf_vars({("dag_processor", "stale_bundle_cleanup_min_versions"): "0"}):
        base.BundleUsageTrackingManager().remove_stale_bundle_versions_for_bundle(bundle.name)
    assert not checkout_path.exists()

    def dispatch():
        with selectors.DefaultSelector() as manager.selector:
            proc = manager._create_process(file, source=DagParseSource.for_callback(version), team_name=None)
            try:
                deadline = time.monotonic() + 30
                while not proc.is_ready and time.monotonic() < deadline:
                    proc._service_subprocess(0.1)
                assert proc.is_ready
                manager._finish_callback_attempt(proc)
                manager.work_source.flush()
                return proc
            finally:
                if not proc.is_ready:
                    proc.kill(signal.SIGKILL)
                proc.close()

    interrupted = dispatch()
    assert not interrupted.started_callbacks
    assert interrupted.callback_retry_requested
    assert not interrupted.missing_callbacks
    client.acknowledge_work.assert_not_called()

    checkout_path.mkdir()
    dag_path.write_text(dag_source)
    client.claim_work.return_value = []
    with mock.patch.object(
        DagFileProcessorManager, "prepare_callback_bundle", autospec=True, return_value=checkout
    ):
        [request] = manager.fetch_callbacks()
        assert manager.work_source.has_callback_claim(request)
        get_api_work_source(manager)._deferred_callback_retries[id(request)].next_attempt_time = 0
        manager._add_callbacks_to_queue([request])
    completed = dispatch()
    assert completed.started_callbacks == {0}
    assert dag_path.with_suffix(".invoked").is_file()
    client.acknowledge_work.assert_called_once_with("callbacks", work)
