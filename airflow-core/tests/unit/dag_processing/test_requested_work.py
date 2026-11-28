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

import time
from pathlib import Path
from unittest import mock

import pytest
from uuid6 import uuid7

from airflow.api_fastapi.execution_api.datamodels.dag_parsing import DagParseResultBody
from airflow.callbacks.callback_requests import DagCallbackRequest
from airflow.dag_processing.api_client import DagProcessorAPIClient
from airflow.dag_processing.api_requested_work import ExecutionAPIWorkSource
from airflow.dag_processing.bundles.base import BaseDagBundle
from airflow.dag_processing.manager import DagFileInfo, DagFileProcessorManager, PendingDagPublication
from airflow.dag_processing.processor import DagFileProcessorProcess
from airflow.dag_processing.requested_work import DatabaseRequestedWorkSource, RequestedWorkSource

from unit.dag_processing.requested_work_helpers import make_work


def test_default_source_does_not_claim_or_retain_work():
    source = RequestedWorkSource()
    file = DagFileInfo(rel_path=Path("example.py"), bundle_name="test")
    request = DagCallbackRequest(
        filepath="example.py",
        dag_id="example",
        run_id="test",
        is_failure_callback=False,
        bundle_name="test",
        bundle_version=None,
    )
    attempt_id = uuid7()

    assert (
        source.claim_priority_files(
            [], capacity=1, unavailable_bundles=set(), active_attempts=set(), inventory_sequence=1
        )
        == []
    )
    assert source.fetch_callbacks([], limit=1) == []
    source.callbacks_started(attempt_id, [request])
    source.parse_started(file, attempt_id)
    source.callback_deferred(request)
    source.callback_queued(request)
    source.callback_discarded(request)
    source.inventory_published("test", sequence=1, files=["example.py"], failed_sources=[])
    source.bundle_unusable("test", active_attempts={attempt_id})
    source.attempt_finished(attempt_id)
    source.flush()

    assert not source.callbacks_interrupted(attempt_id)
    assert not source.has_outstanding_work()
    assert not source.has_priority_request(file)
    assert not source.has_callback_claim(request)
    assert not source.has_callback_attempt(attempt_id)
    assert source.is_priority_ready(file, 0)
    assert source.is_callback_preparation_ready(request)


def test_manager_uses_injected_source_with_dispatch_context():
    source = mock.create_autospec(RequestedWorkSource, instance=True)
    client = mock.create_autospec(DagProcessorAPIClient, instance=True)
    manager = DagFileProcessorManager(
        max_runs=1, parallelism=3, max_callbacks_per_loop=5, api_client=client, work_source=source
    )
    bundles = []
    for name, initialized in [("ready", True), ("refreshing", True), ("uninitialized", False)]:
        bundle = mock.create_autospec(BaseDagBundle, instance=True)
        bundle.name = name
        bundle.is_initialized = initialized
        bundle.supports_versioning = name == "refreshing"
        bundles.append(bundle)
    manager._dag_bundles = bundles
    manager._bundles_needing_refresh = {"refreshing"}
    manager._bundles_waiting_for_refresh = {"ready"}
    manager._dispatch_sequence = 7
    file = DagFileInfo(rel_path=Path("running.py"), bundle_name="ready")
    processor = mock.create_autospec(DagFileProcessorProcess, instance=True)
    processor.id = uuid7()
    manager._processors[file] = processor
    pending = mock.create_autospec(PendingDagPublication, instance=True)
    pending.body = mock.create_autospec(DagParseResultBody, instance=True)
    pending.body.attempt_id = uuid7()
    manager._pending_publications[file] = pending

    assert manager.claim_priority_files() is source.claim_priority_files.return_value
    assert manager.fetch_callbacks() is source.fetch_callbacks.return_value

    source.claim_priority_files.assert_called_once_with(
        bundles,
        capacity=3,
        unavailable_bundles={"refreshing", "uninitialized"},
        active_attempts={processor.id, pending.body.attempt_id},
        inventory_sequence=8,
    )
    source.fetch_callbacks.assert_called_once_with([], limit=5)


def test_manager_uses_the_api_work_source_by_default():
    client = mock.create_autospec(DagProcessorAPIClient, instance=True)
    manager = DagFileProcessorManager(max_runs=1, api_client=client)

    assert isinstance(manager.work_source, ExecutionAPIWorkSource)
    assert manager.work_source.client is client


@pytest.mark.parametrize("interrupted", [False, True])
@pytest.mark.parametrize("retained", [False, True])
def test_manager_settles_observed_callbacks_and_retries_the_rest(interrupted, retained, caplog):
    source = mock.create_autospec(RequestedWorkSource, instance=True, spec_set=True)
    source.callbacks_interrupted.return_value = retained
    manager = DagFileProcessorManager(
        max_runs=1, work_source=source, api_client=mock.create_autospec(DagProcessorAPIClient, instance=True)
    )
    processor = mock.create_autospec(DagFileProcessorProcess, instance=True)
    processor.id = uuid7()
    processor.callback_retry_requested = interrupted
    processor.started_callbacks = {0}
    processor.missing_callbacks = {2}

    manager._finish_callback_attempt(processor)

    assert source.mock_calls == [
        mock.call.callbacks_settled(processor.id, {0, 2}),
        mock.call.callbacks_interrupted(processor.id),
    ]
    assert ("Retrying callbacks after an Execution API request failed" in caplog) is (
        interrupted and retained
    )


@mock.patch("airflow.dag_processing.manager.kill_child_processes_by_pids", autospec=True)
def test_shutdown_acknowledges_missing_targets_reported_while_stopping(kill_children):
    client = mock.create_autospec(DagProcessorAPIClient, instance=True)
    manager = DagFileProcessorManager(max_runs=1, api_client=client)
    source = manager.work_source
    bundle = mock.create_autospec(BaseDagBundle, instance=True)
    bundle.name = "test"
    bundle.is_initialized = True
    request = DagCallbackRequest(
        filepath="example.py", dag_id="dag", run_id="run", bundle_name="test", bundle_version=None
    )
    work = make_work("test", callback=request)
    client.claim_work.return_value = [work]
    [queued] = source.fetch_callbacks([bundle], limit=1)
    source.callback_queued(queued)
    processor = mock.create_autospec(DagFileProcessorProcess, instance=True)
    processor.id = uuid7()
    processor.started_callbacks = set()
    processor.missing_callbacks = set()
    processor.kill.side_effect = lambda *args, **kwargs: processor.missing_callbacks.add(0)
    source.callbacks_started(processor.id, [queued])
    manager._processors[DagFileInfo(bundle_name="test", rel_path=Path("example.py"))] = processor

    manager.terminate()
    manager.end()

    client.acknowledge_work.assert_called_once_with("callbacks", work)
    assert not source.has_outstanding_work()


@pytest.mark.parametrize("shutdown", [False, True], ids=["timeout", "shutdown"])
def test_manager_fences_callback_starts_before_child_signals(shutdown):
    source = mock.create_autospec(RequestedWorkSource, instance=True)
    manager = DagFileProcessorManager(
        max_runs=-1,
        processor_timeout=10,
        work_source=source,
        api_client=mock.create_autospec(DagProcessorAPIClient, instance=True),
    )
    processors = []
    for name in ("first.py", "second.py"):
        processor = mock.create_autospec(DagFileProcessorProcess, instance=True)
        processor.id = uuid7()
        processor.start_time = time.monotonic() - 11
        processor.had_callbacks = True
        processor.started_callbacks = set()
        processor.missing_callbacks = set()
        processor.accept_callback_starts = True
        processors.append(processor)
        manager._processors[DagFileInfo(bundle_name="test", rel_path=Path(name))] = processor

    def check_before_signal(*args, **kwargs):
        assert not processors[0].accept_callback_starts
        if shutdown:
            # The shared selector can service the second child's socket while the first child stops.
            assert not processors[1].accept_callback_starts

    processors[0].kill.side_effect = check_before_signal
    if shutdown:
        manager.terminate()
    else:
        manager._kill_timed_out_processors()
    for processor in processors:
        processor.kill.assert_called_once()


@mock.patch.object(DagFileProcessorManager, "_claim_priority_files", autospec=True)
@mock.patch.object(DagFileProcessorManager, "_fetch_callbacks_from_db", autospec=True)
def test_manager_defaults_to_database_source(fetch_callbacks, claim_priority):
    manager = DagFileProcessorManager(max_runs=1)

    assert isinstance(manager.work_source, DatabaseRequestedWorkSource)
    assert manager.claim_priority_files() is claim_priority.return_value
    assert manager.fetch_callbacks() is fetch_callbacks.return_value

    claim_priority.assert_called_once_with(manager)
    fetch_callbacks.assert_called_once_with(manager)
