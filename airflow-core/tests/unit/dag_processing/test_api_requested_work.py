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

from dataclasses import replace
from unittest import mock

import httpx2
import pytest
from uuid6 import uuid7

from airflow.api_fastapi.execution_api.datamodels.taskinstance import TaskInstance, TIRunContext
from airflow.callbacks.callback_requests import DagCallbackRequest, EmailRequest, TaskCallbackRequest
from airflow.dag_processing.api_client import DagProcessorAPIClient
from airflow.dag_processing.api_requested_work import DeferredCallback, ExecutionAPIWorkSource
from airflow.dag_processing.bundles.local import LocalDagBundle

from tests_common.test_utils.config import conf_vars
from unit.dag_processing.requested_work_helpers import make_status_error, make_work


@pytest.fixture
def api_source(tmp_path):
    (tmp_path / "a.py").touch()
    bundle = LocalDagBundle(name="testing", path=str(tmp_path), refresh_interval=0)
    bundle.is_initialized = True
    client = mock.create_autospec(DagProcessorAPIClient, instance=True)
    client.claim_work.return_value = []
    return ExecutionAPIWorkSource(client), client, bundle


def _claim_priority(source, bundle, *, capacity=2, inventory_sequence=8, active_attempts=()):
    return source.claim_priority_files(
        [bundle],
        capacity=capacity,
        unavailable_bundles=set(),
        active_attempts=active_attempts,
        inventory_sequence=inventory_sequence,
    )


def _claim_callback(source, client, bundle):
    request = DagCallbackRequest(
        filepath="a.py", bundle_name=bundle.name, bundle_version=None, dag_id="test", run_id="run"
    )
    work = make_work(bundle.name, callback=request)
    client.claim_work.return_value = [work]
    return source.fetch_callbacks([bundle], limit=1)[0], work


@pytest.mark.parametrize("callback_type", [DagCallbackRequest, TaskCallbackRequest, EmailRequest])
def test_callback_lifecycle_preserves_equal_payload_claim_identity(api_source, callback_type):
    source, client, bundle = api_source
    assert not source.has_outstanding_work()
    fields = dict(
        filepath="a.py",
        bundle_name=bundle.name,
        bundle_version=None,
        version_data={"manifest": {"generation": 1}},
    )
    if callback_type is DagCallbackRequest:
        request = callback_type(**fields, dag_id="test", run_id="run")
    else:
        request = callback_type(
            **fields,
            ti=TaskInstance(
                id=uuid7(), dag_id="test", run_id="run", task_id="task", try_number=1, dag_version_id=uuid7()
            ),
            context_from_server=TIRunContext.model_validate(
                {
                    "dag_run": {
                        "dag_id": "test",
                        "run_id": "run",
                        "logical_date": None,
                        "data_interval_start": None,
                        "data_interval_end": None,
                        "run_after": "2026-10-28T00:00:00Z",
                        "start_date": None,
                        "end_date": None,
                        "run_type": "manual",
                        "state": "running",
                        "consumed_asset_events": [],
                        "partition_key": None,
                    },
                    "max_tries": 1,
                }
            ),
        )
    work = [make_work(bundle.name, callback=request) for _ in range(2)]
    client.claim_work.return_value = work
    first, second = source.fetch_callbacks([bundle], limit=2)

    assert first == second
    assert first is not second
    first.version_data["manifest"]["generation"] = 2
    assert second.version_data == request.version_data == {"manifest": {"generation": 1}}
    assert all(item.callback.version_data == request.version_data for item in work)
    assert source.has_callback_claim(first)
    assert source.has_callback_claim(second)
    assert not source.has_callback_claim(request)
    assert source.has_outstanding_work()
    source.callback_queued(first)
    assert source.fetch_callbacks([bundle], limit=2) == [second]
    assert source.has_callback_claim(first)
    source.callback_queued(second)
    assert source.fetch_callbacks([bundle], limit=2) == []
    client.claim_work.assert_called_once_with("callbacks", [bundle.name], 2)

    attempt_id = uuid7()
    source.callbacks_started(attempt_id, [first, second, request])
    assert not source.has_callback_claim(first)
    assert not source.has_callback_claim(second)
    assert source.has_callback_attempt(attempt_id)
    assert source.has_outstanding_work()
    assert source.fetch_callbacks([bundle], limit=2) == []
    client.claim_work.assert_called_once()

    source.callbacks_settled(uuid7(), [0, 1, 2])
    assert source.has_callback_attempt(attempt_id)
    source.callbacks_settled(attempt_id, [0, 1, 2])
    source.callbacks_settled(attempt_id, [0, 1, 2])
    assert not source.has_callback_attempt(attempt_id)
    assert source.has_outstanding_work()
    source.flush()

    assert client.acknowledge_work.call_args_list == [mock.call("callbacks", item) for item in work]
    assert not source.has_outstanding_work()


def test_callback_finish_does_not_acknowledge_priority_claim_for_same_attempt(api_source):
    source, client, bundle = api_source
    request, callback_work = _claim_callback(source, client, bundle)
    source.callback_queued(request)
    priority_work = make_work(bundle.name)
    client.claim_work.return_value = [priority_work]
    file = _claim_priority(source, bundle)[0]
    attempt_id = uuid7()
    source.callbacks_started(attempt_id, [request])
    source.parse_started(file, attempt_id)

    source.callbacks_settled(attempt_id, [0])
    source.callbacks_settled(attempt_id, [0])
    source.flush()

    client.acknowledge_work.assert_called_once_with("callbacks", callback_work)
    assert not source.has_callback_attempt(attempt_id)
    assert source.has_priority_request(file)
    assert source.has_outstanding_work()
    source.attempt_finished(attempt_id)
    source.flush()
    assert client.acknowledge_work.call_args_list == [
        mock.call("callbacks", callback_work),
        mock.call("priority", priority_work),
    ]
    assert not source.has_outstanding_work()


def test_priority_finish_keeps_newer_claim_for_same_file(api_source):
    source, client, bundle = api_source
    first, second = [make_work(bundle.name) for _ in range(2)]
    client.claim_work.return_value = [first]
    file = _claim_priority(source, bundle)[0]
    assert source.has_outstanding_work()
    assert source.has_priority_request(file)
    assert not source.is_priority_ready(file, 7)
    assert source.is_priority_ready(file, 8)
    assert not source.has_priority_request(replace(file, bundle_version="v1"))
    attempt_id = uuid7()
    source.parse_started(file, attempt_id)

    client.claim_work.return_value = [second]
    assert _claim_priority(source, bundle, inventory_sequence=9, active_attempts={attempt_id}) == [file]
    source.attempt_finished(attempt_id)
    source.attempt_finished(attempt_id)
    source.flush()

    client.acknowledge_work.assert_called_once_with("priority", first)
    assert source.has_outstanding_work()
    assert source.has_priority_request(file)
    assert not source.is_priority_ready(file, 8)
    second_attempt = uuid7()
    source.parse_started(file, second_attempt)
    source.attempt_finished(second_attempt)
    assert source.has_outstanding_work()
    source.flush()
    assert client.acknowledge_work.call_args_list == [mock.call("priority", item) for item in (first, second)]
    assert not source.has_outstanding_work()


@pytest.mark.parametrize(
    "failure",
    [httpx2.ConnectError("unavailable"), *(make_status_error(status) for status in (408, 429, 503))],
)
def test_flush_attempts_independent_claims_before_retrying_transient_errors(api_source, caplog, failure):
    source, client, bundle = api_source
    request, callback_work = _claim_callback(source, client, bundle)
    source.callback_discarded(request)
    priority_work = make_work(bundle.name)
    client.claim_work.return_value = [priority_work]
    _claim_priority(source, bundle)
    source.bundle_unusable(bundle.name, active_attempts=set())
    client.acknowledge_work.side_effect = [failure, None, None]

    source.flush()

    assert client.acknowledge_work.call_args_list == [
        mock.call("callbacks", callback_work),
        mock.call("priority", priority_work),
    ]
    assert {
        "event": "Unable to acknowledge requested work; retaining the claim",
        "error_type": type(failure).__name__,
        "status_code": failure.response.status_code if isinstance(failure, httpx2.HTTPStatusError) else None,
    } in caplog
    assert source.has_outstanding_work()
    source.flush()
    assert client.acknowledge_work.call_args_list == [
        mock.call("callbacks", callback_work),
        mock.call("priority", priority_work),
        mock.call("callbacks", callback_work),
    ]
    assert not source.has_outstanding_work()


@pytest.mark.parametrize("status_code", [400, 403, 404, 409])
def test_flush_discards_permanent_refusal_and_continues(api_source, status_code):
    source, client, bundle = api_source
    request, callback_work = _claim_callback(source, client, bundle)
    source.callback_discarded(request)
    priority_work = make_work(bundle.name)
    client.claim_work.return_value = [priority_work]
    _claim_priority(source, bundle)
    source.bundle_unusable(bundle.name, active_attempts=set())
    client.acknowledge_work.side_effect = [make_status_error(status_code), None]

    source.flush()

    assert client.acknowledge_work.call_args_list == [
        mock.call("callbacks", callback_work),
        mock.call("priority", priority_work),
    ]
    assert not source.has_outstanding_work()


@mock.patch("airflow.dag_processing.api_requested_work.time.monotonic", autospec=True, return_value=10)
def test_flush_preserves_pending_work_after_deadline(monotonic, api_source):
    source, client, bundle = api_source
    request, work = _claim_callback(source, client, bundle)
    source.callback_discarded(request)

    source.flush(deadline=10)

    client.acknowledge_work.assert_not_called()
    assert source.has_outstanding_work()
    source.flush(deadline=11)
    client.acknowledge_work.assert_called_once_with("callbacks", work)
    assert not source.has_outstanding_work()


@mock.patch("airflow.dag_processing.api_requested_work.time.monotonic", autospec=True, return_value=0)
@conf_vars(
    {("dag_processor", "job_heartbeat_timeout"): "10", ("dag_processor", "health_check_threshold"): "10"}
)
@pytest.mark.parametrize("draining", [True, False])
def test_draining_run_fails_once_acknowledgments_make_no_progress_for_the_job_heartbeat_timeout(
    monotonic, api_source, draining
):
    source, client, bundle = api_source
    work = [
        make_work(
            bundle.name,
            callback=DagCallbackRequest(
                filepath="a.py", bundle_name=bundle.name, bundle_version=None, dag_id=dag_id, run_id="run"
            ),
        )
        for dag_id in ("first", "second", "third")
    ]
    client.claim_work.return_value = work
    for request in source.fetch_callbacks([bundle], limit=3):
        source.callback_discarded(request)
    client.replay_pending_claim.return_value = []
    unavailable = make_status_error(503)
    client.acknowledge_work.side_effect = [*(unavailable,) * 3, None, *(unavailable,) * 6]
    if draining:
        source.drain_started()

    def drain_at(now):
        monotonic.return_value = now
        source.flush()
        source.fetch_callbacks([bundle], limit=0)

    drain_at(0)
    # Delivering one acknowledgment restarts the wait while the others stay queued.
    drain_at(9)
    drain_at(18)
    if draining:
        with pytest.raises(RuntimeError, match="Unable to acknowledge 2 requested work item"):
            drain_at(19)
    else:
        # A continuous run with max_callbacks_per_loop set to 0 also passes no limit, and keeps retrying.
        drain_at(19)

    assert client.acknowledge_work.call_args_list == [
        mock.call("callbacks", item) for item in [*work, *work, *work[1:], *work[1:]]
    ]
    assert source.has_outstanding_work()


@mock.patch("airflow.dag_processing.api_requested_work.time.monotonic", autospec=True, return_value=10)
@conf_vars(
    {("dag_processor", "job_heartbeat_timeout"): "3", ("dag_processor", "health_check_threshold"): "3"}
)
def test_callback_preparation_expiry_withholds_claim_once(monotonic, api_source):
    source, client, bundle = api_source
    request, work = _claim_callback(source, client, bundle)
    assert source.is_callback_preparation_ready(request)

    source.callback_deferred(request)

    assert not source.is_callback_preparation_ready(request)
    assert source.has_outstanding_work()
    monotonic.return_value = 11
    assert source.is_callback_preparation_ready(request)
    source.callback_deferred(request)
    assert not source.is_callback_preparation_ready(request)
    monotonic.return_value = 13
    assert source.is_callback_preparation_ready(request)
    source.callback_deferred(request)
    source.callback_deferred(request)
    source.callback_discarded(request)
    assert not source.has_callback_claim(request)
    client.claim_work.return_value = []
    assert source.fetch_callbacks([bundle], limit=1) == []
    assert not source.has_outstanding_work()
    source.flush()

    client.acknowledge_work.assert_not_called()


@pytest.mark.parametrize("outcome", ["finished", "expired"])
@mock.patch("airflow.dag_processing.api_requested_work.time.monotonic", autospec=True, return_value=10)
@conf_vars(
    {("dag_processor", "job_heartbeat_timeout"): "3", ("dag_processor", "health_check_threshold"): "3"}
)
def test_interrupted_callback_retries_until_its_first_failure_expires(monotonic, api_source, outcome):
    source, client, bundle = api_source
    request, work = _claim_callback(source, client, bundle)
    client.claim_work.return_value = []
    source.callback_queued(request)
    first_attempt = uuid7()
    source.callbacks_started(first_attempt, [request])

    assert source.callbacks_interrupted(first_attempt)

    [retried] = source.fetch_callbacks([bundle], limit=1)
    assert retried == request
    assert source.has_callback_claim(retried)
    assert not source.has_callback_attempt(first_attempt)
    assert not source.is_callback_preparation_ready(retried)
    monotonic.return_value = 11
    assert source.is_callback_preparation_ready(retried)
    source.callback_queued(retried)
    second_attempt = uuid7()
    source.callbacks_started(second_attempt, [retried])
    source.flush()
    client.acknowledge_work.assert_not_called()

    if outcome == "finished":
        source.callbacks_settled(second_attempt, [0])
    else:
        monotonic.return_value = 13
        assert not source.callbacks_interrupted(second_attempt)
    source.flush()

    if outcome == "finished":
        client.acknowledge_work.assert_called_once_with("callbacks", work)
    else:
        client.acknowledge_work.assert_not_called()
    assert source.fetch_callbacks([bundle], limit=1) == []
    assert not source.has_outstanding_work()
    assert not source._interrupted_callback_retries


@mock.patch("airflow.dag_processing.api_requested_work.time.monotonic", autospec=True, return_value=10)
@conf_vars(
    {("dag_processor", "job_heartbeat_timeout"): "3", ("dag_processor", "health_check_threshold"): "3"}
)
def test_interrupted_callback_keeps_the_expiry_of_its_failed_preparation(monotonic, api_source):
    source, client, bundle = api_source
    request, _ = _claim_callback(source, client, bundle)
    client.claim_work.return_value = []
    source.callback_deferred(request)
    monotonic.return_value = 12
    assert source.is_callback_preparation_ready(request)
    source.callback_queued(request)
    attempt = uuid7()
    source.callbacks_started(attempt, [request])

    monotonic.return_value = 13
    assert not source.callbacks_interrupted(attempt)
    source.flush()

    client.acknowledge_work.assert_not_called()
    assert source.fetch_callbacks([bundle], limit=1) == []
    assert not source.has_outstanding_work()
    assert not source._interrupted_callback_retries


@pytest.mark.parametrize(
    ("sequence", "files", "failed_sources", "acknowledged"),
    [
        (7, [], [], False),
        (8, ["a.py"], [], False),
        (8, [], ["a.py"], False),
        (8, [], [], True),
    ],
)
def test_inventory_reconciles_only_authoritative_missing_files(
    api_source, sequence, files, failed_sources, acknowledged
):
    source, client, bundle = api_source
    work = make_work(bundle.name)
    client.claim_work.return_value = [work]
    file = _claim_priority(source, bundle)[0]

    source.inventory_published(bundle.name, sequence=sequence, files=files, failed_sources=failed_sources)
    source.flush()

    assert source.has_priority_request(file) is not acknowledged
    assert source.has_outstanding_work() is not acknowledged
    if acknowledged:
        client.acknowledge_work.assert_called_once_with("priority", work)
    else:
        client.acknowledge_work.assert_not_called()


def test_bundle_request_is_acknowledged_by_the_inventory_that_follows_its_refresh(api_source):
    source, client, bundle = api_source
    work = make_work(bundle.name, None)
    file_work = make_work(bundle.name)
    client.claim_work.return_value = [work, file_work]

    files = _claim_priority(source, bundle)

    assert [str(file.rel_path) for file in files] == ["a.py"]
    assert source.has_priority_request(files[0])
    assert source.take_bundle_refreshes() == {bundle.name}
    assert source.take_bundle_refreshes() == set()

    source.inventory_published(bundle.name, sequence=7, files=["a.py"], failed_sources=[])
    source.flush()
    client.acknowledge_work.assert_not_called()

    source.inventory_published(bundle.name, sequence=8, files=["a.py"], failed_sources=[])
    source.flush()
    client.acknowledge_work.assert_called_once_with("priority", work)


def test_unusable_bundle_keeps_active_claim_until_attempt_finishes(api_source):
    source, client, bundle = api_source
    work = [make_work(bundle.name, path) for path in ("a.py", "missing.py")]
    client.claim_work.return_value = work
    first, second = _claim_priority(source, bundle)
    attempt_id = uuid7()
    source.parse_started(first, attempt_id)

    source.bundle_unusable(bundle.name, active_attempts={attempt_id})
    source.flush()

    client.acknowledge_work.assert_called_once_with("priority", work[1])
    assert source.has_priority_request(first)
    assert not source.has_priority_request(second)
    source.attempt_finished(attempt_id)
    source.flush()
    assert client.acknowledge_work.call_args_list == [
        mock.call("priority", work[1]),
        mock.call("priority", work[0]),
    ]
    assert not source.has_outstanding_work()


def test_priority_capacity_retains_unavailable_claims_without_blocking_healthy_bundles(api_source):
    source, client, bundle = api_source
    work = [make_work(bundle.name, path) for path in ("a.py", "missing.py")]
    client.claim_work.return_value = work
    first, _ = _claim_priority(source, bundle)
    attempt_id = uuid7()
    source.parse_started(first, attempt_id)
    healthy = LocalDagBundle(name="healthy", path=str(bundle.path), refresh_interval=0)
    healthy.is_initialized = True
    client.claim_work.return_value = []

    source.claim_priority_files(
        [bundle, healthy],
        capacity=2,
        unavailable_bundles={bundle.name},
        active_attempts={attempt_id},
        inventory_sequence=9,
    )

    client.claim_work.assert_called_with("priority", [healthy.name], 1)
    assert source.has_priority_request(first)
    assert source.has_outstanding_work()


@pytest.mark.parametrize("supports_versioning", [False, True])
def test_callbacks_are_claimed_only_for_initialized_bundles(api_source, supports_versioning):
    source, client, bundle = api_source
    bundle.supports_versioning = supports_versioning
    bundle.is_initialized = False
    source.fetch_callbacks([bundle], limit=2)
    client.claim_work.assert_called_with("callbacks", [], 2)

    bundle.is_initialized = True
    source.fetch_callbacks([bundle], limit=2)
    client.claim_work.assert_called_with("callbacks", [bundle.name], 2)


def test_claims_held_for_a_bundle_that_is_not_offered_take_no_capacity(api_source):
    source, client, bundle = api_source
    healthy = LocalDagBundle(name="healthy", path=str(bundle.path), refresh_interval=0)
    healthy.is_initialized = True
    client.claim_work.return_value = [
        make_work(
            bundle.name,
            callback=DagCallbackRequest(
                filepath="a.py", bundle_name=bundle.name, bundle_version=None, dag_id="dag", run_id="run"
            ),
        )
    ]
    [held] = source.fetch_callbacks([bundle, healthy], limit=1)
    source.callback_queued(held)
    client.claim_work.return_value = []

    source.fetch_callbacks([healthy], limit=1)

    client.claim_work.assert_called_with("callbacks", [healthy.name], 1)
    assert source.has_callback_claim(held)


@pytest.mark.parametrize(("deferred", "eligible"), [(1, ["testing", "healthy"]), (2, ["healthy"])])
def test_deferred_callbacks_do_not_take_other_bundles_capacity(api_source, deferred, eligible):
    source, client, bundle = api_source
    healthy = LocalDagBundle(name="healthy", path=str(bundle.path), refresh_interval=0)
    healthy.is_initialized = True
    client.claim_work.return_value = [
        make_work(
            bundle.name,
            callback=DagCallbackRequest(
                filepath="a.py", bundle_name=bundle.name, bundle_version="v1", dag_id="dag", run_id=str(run)
            ),
        )
        for run in range(deferred)
    ]
    requests = source.fetch_callbacks([bundle], limit=2)
    for request in requests:
        source.callback_deferred(request)
    client.claim_work.reset_mock()
    client.claim_work.return_value = []

    assert source.fetch_callbacks([bundle, healthy], limit=2) == requests

    client.claim_work.assert_called_once_with("callbacks", eligible, 2)
    assert all(source.has_callback_claim(request) for request in requests)


@pytest.mark.parametrize("kind", ["callbacks", "priority"])
@pytest.mark.parametrize("failure", [httpx2.ConnectError("unavailable"), make_status_error(503)])
def test_claim_failure_retains_outstanding_work(api_source, caplog, kind, failure):
    source, client, bundle = api_source
    if kind == "callbacks":
        request, _ = _claim_callback(source, client, bundle)
        client.claim_work.return_value = [
            make_work(
                bundle.name,
                callback=DagCallbackRequest(
                    filepath="b.py",
                    bundle_name=bundle.name,
                    bundle_version=None,
                    dag_id="test",
                    run_id="retry",
                ),
            )
        ]
        _, retrying = source.fetch_callbacks([bundle], limit=2)
        source._deferred_callback_retries[id(retrying)] = DeferredCallback(
            expires_at=100, attempts=2, next_attempt_time=10
        )
    else:
        client.claim_work.return_value = [make_work(bundle.name)]
        file = _claim_priority(source, bundle)[0]
    client.claim_work.reset_mock()
    client.claim_work.side_effect = failure

    if kind == "callbacks":
        held = source.fetch_callbacks([bundle], limit=2)
        assert [id(callback) for callback in held] == [id(request), id(retrying)]
        assert source.has_callback_claim(request)
        assert source._deferred_callback_retries == {
            id(retrying): DeferredCallback(expires_at=100, attempts=2, next_attempt_time=10)
        }
    else:
        assert _claim_priority(source, bundle) == []
        assert source.has_priority_request(file)
    client.claim_work.assert_called_once_with(kind, [bundle.name], 1)
    assert {
        "event": f"Unable to claim {'callbacks' if kind == 'callbacks' else 'priority parses'}; "
        "retrying on a later loop",
        "error_type": type(failure).__name__,
        "status_code": failure.response.status_code if isinstance(failure, httpx2.HTTPStatusError) else None,
    } in caplog
    assert source.has_outstanding_work()


@mock.patch("airflow.dag_processing.api_requested_work.find_enclosing_file", autospec=True)
def test_unreadable_priority_path_keeps_its_claim_for_the_next_inventory(find_enclosing_file, api_source):
    source, client, bundle = api_source
    unreadable, readable = [make_work(bundle.name, path) for path in ("locked/dag.py", "a.py")]
    client.claim_work.return_value = [unreadable, readable]
    find_enclosing_file.side_effect = [PermissionError(13, "Permission denied"), bundle.path / "a.py"]

    files = _claim_priority(source, bundle)

    assert [str(file.rel_path) for file in files] == ["locked/dag.py", "a.py"]
    assert all(source.has_priority_request(file) for file in files)
    source.inventory_published(bundle.name, sequence=8, files=["a.py"], failed_sources=[])
    source.flush()
    client.acknowledge_work.assert_called_once_with("priority", unreadable)
    assert not source.has_priority_request(files[0])
    assert source.has_priority_request(files[1])
