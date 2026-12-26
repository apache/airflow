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

import asyncio
import json
import math
import runpy
from contextvars import Context
from unittest import mock

import httpx2
import pytest
from tenacity import wait_none
from uuid6 import uuid7

from airflow.api_fastapi.execution_api.datamodels.dag_parsing import (
    DagBundleInventoryBody,
    DagParseResultBody,
)
from airflow.api_fastapi.execution_api.datamodels.job import DagParseTokenBody, JobState, TerminalJobState
from airflow.api_fastapi.execution_api.versions import bundle as api_versions
from airflow.callbacks.callback_requests import DagCallbackRequest
from airflow.dag_processing import api_client
from airflow.dag_processing.api_client import (
    DagParseContext,
    DagProcessorAPIClient,
    DagProcessorJobAlreadyRunning,
    DagProcessorRegistrationRetired,
    DagProcessorSecretsComms,
)
from airflow.dag_processing.api_requested_work import ExecutionAPIWorkSource
from airflow.dag_processing.bundles.local import LocalDagBundle
from airflow.sdk.api.client import API_RETRIES, Client
from airflow.sdk.api.datamodels import _generated
from airflow.sdk.exceptions import ErrorType
from airflow.sdk.execution_time import task_runner
from airflow.sdk.execution_time.comms import (
    BundleManifestPutResult,
    BundleManifestResult,
    BundleRefResult,
    ErrorResponse,
    GetBundleManifest,
    GetBundleRef,
    GetVariable,
    GetXCom,
    MaskSecret,
    PutBundleManifest,
    PutBundleRef,
    VariableResult,
)
from airflow.sdk.execution_time.secrets.execution_api import ExecutionAPISecretsBackend

from tests_common.test_utils.config import conf_vars
from unit.dag_processing.requested_work_helpers import create_manager, get_api_work_source, make_work


@pytest.fixture
def token_file(tmp_path):
    path = tmp_path / "processor.jwt"
    path.write_text("session-1\n")
    return path


@pytest.fixture(autouse=True)
def no_retry_wait(monkeypatch):
    monkeypatch.setattr(Client._request_with_retry.retry, "wait", wait_none())


@pytest.fixture
def clock():
    with mock.patch("airflow.dag_processing.api_client.monotonic", autospec=True, return_value=0) as clock:
        yield clock


@pytest.fixture
def make_client(token_file, clock):
    clients = []

    def create(*responses, **kwargs):
        pending = iter(responses)
        requests = []

        def handle(request):
            requests.append(request)
            response = next(pending)
            if isinstance(response, Exception):
                raise response
            return response(request) if callable(response) else response

        client = DagProcessorAPIClient(
            base_url="http://api/execution/",
            token_file=token_file,
            hostname="processor-1",
            transport=httpx2.MockTransport(handle),
            **kwargs,
        )
        clients.append(client)
        return client, requests

    yield create
    for client in clients:
        client.close()


def test_registration_and_runtime_use_distinct_credentials(
    make_client, make_job_token, make_registration_response
):
    client, requests = make_client(
        make_registration_response(headers={"Refreshed-API-Token": "wrong-token"}),
        httpx2.Response(200, json={"state": "restarting"}, headers={"Refreshed-API-Token": "wrong-token"}),
        httpx2.Response(200, json={"state": "running"}),
        unixname="airflow",
        bundle_names=["bundle-a"],
    )

    assert client.register_job() == client.job_id == 1
    assert client.heartbeat() == JobState.RESTARTING
    assert client.heartbeat() == JobState.RUNNING
    assert json.loads(requests[0].content) == {
        "registration_id": str(client.registration_id),
        "hostname": "processor-1",
        "unixname": "airflow",
        "bundle_names": ["bundle-a"],
    }
    assert [request.headers["Authorization"] for request in requests] == [
        "Bearer session-1",
        f"Bearer {make_job_token()}",
        f"Bearer {make_job_token()}",
    ]
    assert requests[1].url.path == "/execution/jobs/1/heartbeat"


def test_unread_non_json_error_body_is_a_plain_status_error(make_client):
    client, _ = make_client(
        httpx2.Response(
            409, headers={"content-type": "text/html"}, stream=httpx2.ByteStream(b"<html>proxy error</html>")
        )
    )

    with pytest.raises(httpx2.HTTPStatusError):
        client.register_job(retry=False)


@pytest.mark.parametrize(
    ("status_code", "transient"),
    [
        (400, False),
        (404, False),
        (409, False),
        (413, False),
        (408, True),
        (429, True),
        (500, True),
        (503, True),
    ],
)
def test_only_408_429_and_5xx_responses_are_transient(status_code, transient):
    request = httpx2.Request("POST", "http://api/jobs/1/parse-results")
    error = httpx2.HTTPStatusError(
        "Failed", request=request, response=httpx2.Response(status_code, request=request)
    )
    assert api_client.is_transient_api_error(error) is transient


@pytest.mark.parametrize(
    ("error", "transient"),
    [
        (httpx2.ConnectError("Refused"), True),
        (httpx2.ReadTimeout("Timed out"), True),
        (ValueError("Bad"), False),
    ],
)
def test_request_errors_without_a_response_are_transient(error, transient):
    assert api_client.is_transient_api_error(error) is transient


def test_registration_identity_survives_response_loss_but_not_a_process_restart(
    make_client, make_registration_response
):
    first, requests = make_client(httpx2.ReadError("Lost acknowledgment"), make_registration_response())
    second, _ = make_client()

    first.register_job()

    assert first.registration_id != second.registration_id
    assert len(requests) == 2
    assert requests[0].content == requests[1].content


@pytest.mark.parametrize("succeeds", [False, True])
@pytest.mark.parametrize("status", [401, 403])
def test_registration_reloads_a_rotated_credential_after_authentication_failure(
    make_client, token_file, status, succeeds, make_registration_response
):
    def rotate(request):
        token_file.write_text("session-2")
        return httpx2.Response(status)

    client, requests = make_client(
        rotate, make_registration_response() if succeeds else httpx2.Response(status)
    )

    if succeeds:
        client.register_job()
    else:
        with pytest.raises(httpx2.HTTPStatusError):
            client.register_job()

    assert [request.headers["Authorization"] for request in requests] == [
        "Bearer session-1",
        "Bearer session-2",
    ]
    assert requests[0].content == requests[1].content


@pytest.mark.parametrize("status", [401, 403, 404, 409])
def test_registration_errors_do_not_start_another_job(make_client, status):
    client, requests = make_client(httpx2.Response(status))
    registration_id = client.registration_id

    with pytest.raises(httpx2.HTTPStatusError) as error:
        client.register_job()

    assert error.value.response.status_code == status
    assert client.job_id is None
    assert client.registration_id == registration_id
    assert len(requests) == 1


def test_registration_retry_after_a_crashed_job_keeps_its_identity(make_client, make_registration_response):
    client, requests = make_client(
        httpx2.Response(409, json={"detail": {"reason": "job_running"}}),
        make_registration_response(),
    )
    registration_id = client.registration_id

    with pytest.raises(DagProcessorJobAlreadyRunning):
        client.register_job()
    assert client.job_id is None
    assert client.register_job() == 1

    assert client.registration_id == registration_id
    assert requests[0].content == requests[1].content


def test_rotation_is_detected_within_the_cache_interval(
    make_client, token_file, clock, make_job_token, make_registration_response
):
    client, requests = make_client(
        make_registration_response(),
        httpx2.Response(204),
        make_registration_response(token=make_job_token(iat=30, exp=330)),
        httpx2.Response(204),
    )
    client.register_job()
    token_file.write_text("session-2")
    clock.return_value = 29
    client.get("resource")
    clock.return_value = 30
    client.get("resource")

    assert [request.url.path for request in requests] == [
        "/execution/jobs",
        "/execution/resource",
        "/execution/jobs",
        "/execution/resource",
    ]
    assert requests[2].headers["Authorization"] == "Bearer session-2"
    assert requests[3].headers["Authorization"] == f"Bearer {make_job_token(iat=30, exp=330)}"


def test_job_token_renewal_uses_monotonic_time(make_client, clock, time_machine, make_registration_response):
    client, requests = make_client(
        make_registration_response(), httpx2.Response(204), make_registration_response(), httpx2.Response(204)
    )
    client.register_job()
    time_machine.move_to("2030-01-01", tick=False)
    clock.return_value = 239
    client.get("resource")
    time_machine.move_to("2020-01-01", tick=False)
    clock.return_value = 240
    client.get("resource")

    assert [request.url.path for request in requests].count("/execution/jobs") == 2
    assert requests[0].content == requests[2].content


@pytest.mark.parametrize("status", [401, 403, 404, 409])
def test_runtime_errors_do_not_renew_credentials(make_client, status, make_registration_response):
    client, requests = make_client(make_registration_response(), httpx2.Response(status))
    client.register_job()

    with pytest.raises(httpx2.HTTPStatusError) as error:
        client.get("resource")

    assert error.value.response.status_code == status
    assert len(requests) == 2


@pytest.mark.parametrize("expired", [False, True])
@pytest.mark.parametrize("failure", [httpx2.ReadError("Unavailable"), httpx2.Response(503)])
def test_heartbeat_does_not_retry_transport_failures(
    make_client, clock, expired, failure, make_registration_response
):
    client, requests = make_client(make_registration_response(), failure)
    client.register_job()
    if expired:
        clock.return_value = 300

    with pytest.raises(httpx2.HTTPError):
        client.heartbeat()

    assert len(requests) == 2


@pytest.mark.parametrize("registered", [False, True])
@pytest.mark.parametrize("missing", [False, True])
def test_unreadable_credentials_fail_closed(
    make_client, token_file, clock, registered, missing, make_registration_response
):
    client, requests = make_client(make_registration_response())
    if registered:
        client.register_job()
    if missing:
        token_file.unlink()
    else:
        token_file.write_text(" \n")
    clock.return_value = 300

    with pytest.raises(FileNotFoundError if missing else ValueError):
        client.heartbeat() if registered else client.register_job()

    assert len(requests) == int(registered)


def test_renewal_cannot_replace_the_job(make_client, make_job_token, make_registration_response):
    client, _ = make_client(make_registration_response(), make_registration_response(job_id=2))
    client.register_job()

    with pytest.raises(RuntimeError, match="different Dag processor Job"):
        client.register_job()

    assert client.job_id == 1
    assert client.auth.token == make_job_token()


@pytest.mark.parametrize("expires_in", [0, -1, "soon"])
def test_invalid_job_token_lifetimes_are_not_adopted(make_client, expires_in, make_registration_response):
    client, _ = make_client(make_registration_response(expires_in=expires_in))

    with pytest.raises(ValueError, match="expires_in"):
        client.register_job()

    assert client.job_id is None
    assert client.auth.token == ""


@pytest.mark.parametrize(
    "operation",
    [
        pytest.param(lambda client: client.get("resource"), id="request"),
        pytest.param(lambda client: client.heartbeat(), id="heartbeat"),
        pytest.param(lambda client: client.complete_job(TerminalJobState.SUCCESS), id="complete"),
    ],
)
def test_runtime_operations_require_registration(make_client, operation):
    client, requests = make_client()

    with pytest.raises(RuntimeError, match="Register the Dag processor Job"):
        operation(client)

    assert requests == []


def test_completion_recovers_a_lost_acknowledgment_with_the_same_token_and_outcome(
    make_client, make_registration_response
):
    client, requests = make_client(
        make_registration_response(), httpx2.ReadError("Lost acknowledgment"), httpx2.Response(204)
    )
    client.register_job()

    client.complete_job(TerminalJobState.SUCCESS)
    client.complete_job(TerminalJobState.SUCCESS)

    assert len(requests) == 3
    assert requests[1].url.path == "/execution/jobs/1/complete"
    assert requests[1].content == requests[2].content == b'{"state":"success"}'
    assert requests[1].headers["Authorization"] == requests[2].headers["Authorization"]


def test_completion_retries_remain_possible_after_transport_retries_are_exhausted(
    make_client, token_file, clock, make_job_token, make_registration_response
):
    client, requests = make_client(
        make_registration_response(),
        *[httpx2.ReadError("Lost acknowledgment") for _ in range(API_RETRIES)],
        httpx2.Response(204),
    )
    client.register_job()
    with pytest.raises(httpx2.ReadError):
        client.complete_job(TerminalJobState.FAILED)
    token_file.unlink()
    clock.return_value = 290

    client.complete_job(TerminalJobState.FAILED)

    assert len(requests) == API_RETRIES + 2
    assert {request.content for request in requests[1:]} == {b'{"state":"failed"}'}
    assert {request.headers["Authorization"] for request in requests[1:]} == {f"Bearer {make_job_token()}"}


@pytest.mark.parametrize("status", [204, 401, 403, 404])
def test_completion_stops_normal_work_even_when_acknowledgment_is_uncertain(
    make_client, status, make_registration_response
):
    client, requests = make_client(make_registration_response(), httpx2.Response(status))
    client.register_job()
    if status == 204:
        client.complete_job(TerminalJobState.SUCCESS)
    else:
        with pytest.raises(httpx2.HTTPStatusError):
            client.complete_job(TerminalJobState.SUCCESS)

    with pytest.raises(RuntimeError, match="only completion retries"):
        client.heartbeat()
    with pytest.raises(RuntimeError, match="only completion retries"):
        client.register_job()
    with pytest.raises(ValueError, match="original outcome"):
        client.complete_job(TerminalJobState.FAILED)
    assert len(requests) == 2


@pytest.mark.parametrize("interval", [-1, float("inf"), float("nan")])
def test_invalid_reload_interval_is_rejected(make_client, interval):
    with pytest.raises(ValueError, match="token_reload_interval"):
        make_client(token_reload_interval=interval)


@pytest.mark.parametrize("operation", ["runtime", "heartbeat"])
@pytest.mark.parametrize(
    "failure", [httpx2.ReadTimeout("Unavailable"), httpx2.Response(503), httpx2.Response(403)]
)
def test_failed_early_renewal_keeps_using_the_valid_token(
    make_client, clock, operation, failure, make_job_token, make_registration_response
):
    response_body = {"state": "running"} if operation == "heartbeat" else {"key": "key", "value": "value"}
    client, requests = make_client(
        make_registration_response(),
        failure,
        httpx2.Response(200, json=response_body),
        httpx2.Response(200, json=response_body),
        make_registration_response(),
        httpx2.Response(204),
    )
    client.register_job()
    clock.return_value = 240

    for _ in range(2):
        if operation == "runtime":
            assert client.variables.get("key").value == "value"
        else:
            assert client.heartbeat() == JobState.RUNNING

    assert len(requests) == 4
    assert requests[1].extensions["timeout"] == {"connect": 1, "read": 1, "write": 1, "pool": 1}
    assert [request.headers["Authorization"] for request in requests[2:]] == [
        f"Bearer {make_job_token()}"
    ] * 2
    clock.return_value = 270
    client.get("resource")
    assert requests[4].url.path == "/execution/jobs"


@pytest.mark.parametrize("missing", [False, True])
def test_unreadable_rotated_file_does_not_discard_a_valid_token(
    make_client, token_file, clock, missing, make_registration_response
):
    client, requests = make_client(
        make_registration_response(), httpx2.Response(200, json={"state": "running"})
    )
    client.register_job()
    token_file.unlink() if missing else token_file.write_text("")
    clock.return_value = 30

    assert client.heartbeat() == JobState.RUNNING
    assert len(requests) == 2


def test_renewal_that_outlasts_the_token_requires_synchronous_recovery(
    make_client, clock, make_registration_response
):
    def time_out(request):
        clock.return_value = 300
        raise httpx2.ReadTimeout("Outlasted the token")

    client, requests = make_client(
        make_registration_response(), time_out, make_registration_response(), httpx2.Response(204)
    )
    client.register_job()
    clock.return_value = 299

    client.get("resource")

    assert [request.url.path for request in requests] == ["/execution/jobs"] * 3 + ["/execution/resource"]


@pytest.mark.parametrize("complete", [False, True])
def test_retired_registration_signals_restart_without_blocking_valid_requests(
    make_client, clock, complete, make_job_token, make_registration_response
):
    client, requests = make_client(
        make_registration_response(),
        httpx2.Response(409, json={"detail": {"reason": "registration_retired"}}),
        httpx2.Response(204),
        httpx2.Response(204),
        httpx2.Response(204),
    )
    client.register_job()
    clock.return_value = 240
    client.get("resource")
    assert client.restart_required
    client.get("resource")
    if complete:
        client.complete_job(TerminalJobState.SUCCESS)
        assert requests[-1].url.path == "/execution/jobs/1/complete"
        assert requests[-1].headers["Authorization"] == f"Bearer {make_job_token()}"
    else:
        clock.return_value = 300
        with pytest.raises(DagProcessorRegistrationRetired):
            client.get("resource")
    assert len(requests) == 4 + complete


@pytest.mark.parametrize(
    "first_ack",
    [204, 409, 503, RuntimeError("client closed")],
    ids=["success", "stale_claim", "retryable", "unexpected"],
)
def test_shutdown_acknowledges_work_after_registration_retirement(
    make_client, clock, make_registration_response, first_ack, caplog
):
    client, requests = make_client(
        make_registration_response(),
        httpx2.Response(409, json={"detail": {"reason": "registration_retired"}}),
        httpx2.Response(first_ack) if isinstance(first_ack, int) else first_ack,
        httpx2.Response(204),
    )
    client.register_job()
    clock.return_value = 240
    manager = create_manager(max_runs=1, api_client=client)
    source = get_api_work_source(manager)
    first, second = make_work("bundle-a"), make_work("bundle-a")
    source._pending_work_acks.extend([("callbacks", first), ("callbacks", second)])

    manager.end()

    if isinstance(first_ack, RuntimeError):
        assert {
            "event": "Unable to acknowledge requested work for the retired Dag processor Job",
            "log_level": "warning",
            "error_type": "RuntimeError",
            "error": "client closed",
        } in caplog
    assert client.restart_required
    if first_ack in (204, 409):
        assert not source.has_outstanding_work()
        expected = [first, second]
    elif first_ack == 503:
        assert source._pending_work_acks == [("callbacks", first)]
        expected = [first, second]
    else:
        assert source._pending_work_acks == [("callbacks", first), ("callbacks", second)]
        expected = [first]
    assert [request.url.path for request in requests[2:]] == [
        f"/execution/jobs/1/requested-work/callbacks/{work.id}/ack" for work in expected
    ]


@pytest.mark.parametrize(
    "payload", [{"detail": "conflict"}, ["unexpected"], {"detail": {"reason": "registration_conflict"}}]
)
def test_other_conflicts_are_not_mistaken_for_retirement(make_client, payload):
    client, _ = make_client(httpx2.Response(409, json=payload))
    with pytest.raises(httpx2.HTTPStatusError):
        client.register_job()
    assert not client.restart_required


def test_closed_job_signals_restart(make_client, make_registration_response):
    client, _ = make_client(
        make_registration_response(),
        httpx2.Response(403, json={"detail": {"reason": "job_closed", "message": "replaced"}}),
    )
    client.register_job()

    with pytest.raises(DagProcessorRegistrationRetired):
        client.heartbeat()

    assert client.restart_required


@pytest.mark.parametrize(
    "payload", [{"detail": "Invalid auth token"}, {"detail": {"reason": "bundle_not_granted"}}]
)
def test_other_authorization_failures_are_not_mistaken_for_a_closed_job(
    make_client, payload, make_registration_response
):
    client, _ = make_client(make_registration_response(), httpx2.Response(403, json=payload))
    client.register_job()

    with pytest.raises(httpx2.HTTPStatusError):
        client.get("resource")

    assert not client.restart_required


def test_sdk_helpers_keep_bundle_context_for_reads_and_writes(make_client, make_registration_response):
    client, requests = make_client(
        make_registration_response(),
        httpx2.Response(200, json={"key": "key", "value": "value"}),
        httpx2.Response(204),
        httpx2.Response(
            200,
            json={
                "conn_id": "connection",
                "conn_type": "generic",
                "host": None,
                "schema": None,
                "login": None,
                "password": None,
                "port": None,
                "extra": None,
            },
        ),
    )
    client.register_job()
    with client.use_bundle("bundle-a"):
        assert client.variables.get("key").value == "value"
        assert client.variables.set("key", "new").ok
        assert client.connections.get("connection").conn_id == "connection"

    assert [request.headers["Airflow-Dag-Bundle"] for request in requests[1:]] == ["bundle-a"] * 3
    assert requests[2].headers["Content-Type"] == "application/json"
    assert json.loads(requests[2].content)["val"] == "new"


def test_bundle_context_preserves_headers_and_restores_context_on_error(
    make_client, make_registration_response
):
    client, requests = make_client(
        make_registration_response(),
        httpx2.Response(204),
        httpx2.ReadError("Subprocess failure"),
        *[httpx2.Response(204) for _ in range(3)],
    )
    client.register_job()
    with client.use_bundle("bundle-a"):
        client.put("resource", content=b"data", headers={"content-type": "text/plain", "custom": "value"})
        with pytest.raises(httpx2.ReadError), client.use_bundle("bundle-b"):
            client.request(
                "PUT",
                "resource",
                content=b"{}",
                headers={"custom": "value", "airflow-dag-bundle": "ignored"},
                retry=False,
            )
        client.get("resource")
        Context().run(client.get, "resource")
    client.get("resource")

    assert [request.headers.get("Airflow-Dag-Bundle") for request in requests[1:]] == [
        "bundle-a",
        "bundle-b",
        "bundle-a",
        None,
        None,
    ]
    assert requests[1].headers["Content-Type"] == "text/plain"
    assert requests[2].headers["Content-Type"] == "application/json"
    assert requests[1].headers["custom"] == requests[2].headers["custom"] == "value"


def test_empty_bundle_context_is_rejected(make_client):
    client, requests = make_client()
    with pytest.raises(ValueError, match="nonempty bundle"), client.use_bundle(""):
        pytest.fail("Empty bundle was accepted")
    assert not requests


@pytest.mark.parametrize("lost_acknowledgment", [False, True])
def test_completion_renews_an_expired_token_if_the_job_is_still_open(
    make_client, clock, lost_acknowledgment, make_job_token, make_registration_response
):
    failures = (
        [httpx2.ReadError("Lost acknowledgment") for _ in range(API_RETRIES)] if lost_acknowledgment else []
    )
    renewed_token = make_job_token(iat=300, exp=600)
    client, requests = make_client(
        make_registration_response(),
        *failures,
        make_registration_response(token=renewed_token),
        httpx2.Response(204),
    )
    client.register_job()
    if lost_acknowledgment:
        with pytest.raises(httpx2.ReadError):
            client.complete_job(TerminalJobState.SUCCESS)
    clock.return_value = 300

    client.complete_job(TerminalJobState.SUCCESS)

    assert requests[0].content == requests[-2].content
    assert requests[-1].headers["Authorization"] == f"Bearer {renewed_token}"
    assert {request.content for request in requests if request.url.path.endswith("/complete")} == {
        b'{"state":"success"}'
    }


def test_completion_does_not_claim_success_when_expired_registration_is_retired(
    make_client, clock, make_registration_response
):
    client, requests = make_client(
        make_registration_response(),
        httpx2.Response(409, json={"detail": {"reason": "registration_retired"}}),
    )
    client.register_job()
    clock.return_value = 300

    for _ in range(2):
        with pytest.raises(DagProcessorRegistrationRetired):
            client.complete_job(TerminalJobState.SUCCESS)

    assert client.restart_required
    assert len(requests) == 2


@pytest.mark.parametrize("succeeds", [False, True])
@pytest.mark.parametrize("status", [401, 403])
def test_completion_recovers_if_the_token_expires_during_the_request(
    make_client, clock, status, succeeds, make_registration_response
):
    def expire(request):
        clock.return_value += 300
        return httpx2.Response(status)

    client, requests = make_client(
        make_registration_response(),
        expire,
        make_registration_response(),
        httpx2.Response(204) if succeeds else expire,
    )
    client.register_job()
    if succeeds:
        client.complete_job(TerminalJobState.SUCCESS)
    else:
        with pytest.raises(httpx2.HTTPStatusError):
            client.complete_job(TerminalJobState.SUCCESS)

    assert requests[0].content == requests[2].content
    assert requests[1].content == requests[3].content


def test_control_contracts_do_not_require_new_sdk_models(monkeypatch, token_file):
    for name in (
        "JobRegisterBody",
        "JobRegisterResponse",
        "DagParseTokenBody",
        "DagParseTokenResponse",
        "JobHeartbeatResponse",
        "JobCompleteBody",
        "TerminalJobState",
        "JobState",
    ):
        monkeypatch.delattr(_generated, name)
    namespace = runpy.run_path(api_client.__file__)
    with namespace["DagProcessorAPIClient"](
        base_url="http://api/", token_file=token_file, hostname="processor"
    ) as client:
        assert isinstance(client._registration, api_client.JobRegisterBody)


def test_secrets_comms_answers_lookups_for_the_selected_bundle(make_client, make_registration_response):
    client, requests = make_client(
        make_registration_response(), httpx2.Response(200, json={"key": "my_key", "value": "my_value"})
    )
    client.register_job()
    comms = DagProcessorSecretsComms(client)

    with client.use_bundle("bundle-a"):
        result = comms.send(GetVariable(key="my_key"))

    assert result == VariableResult(key="my_key", value="my_value")
    assert requests[1].url.path == "/execution/variables/my_key"
    assert requests[1].headers["Airflow-Dag-Bundle"] == "bundle-a"


@pytest.mark.parametrize(
    ("message", "response", "method", "path", "expected"),
    [
        pytest.param(
            GetBundleManifest(bundle_name="bundle-a", version="v1"),
            httpx2.Response(200, json={"manifest": {"version": "v1"}}),
            "GET",
            "/execution/jobs/1/bundles/bundle-a/manifests/v1",
            BundleManifestResult(manifest={"version": "v1"}),
            id="get-manifest",
        ),
        pytest.param(
            GetBundleManifest(bundle_name="bundle-a", version="v1"),
            httpx2.Response(404, json={"detail": {"reason": "not_found"}}),
            "GET",
            "/execution/jobs/1/bundles/bundle-a/manifests/v1",
            ErrorResponse(
                error=ErrorType.BUNDLE_MANIFEST_NOT_FOUND, detail={"bundle_name": "bundle-a", "version": "v1"}
            ),
            id="manifest-not-found",
        ),
        pytest.param(
            PutBundleManifest(bundle_name="bundle-a", version="v1", manifest={"version": "v1"}),
            httpx2.Response(200, json={"manifest": {"version": "v1"}, "created": True}),
            "PUT",
            "/execution/jobs/1/bundles/bundle-a/manifests/v1",
            BundleManifestPutResult(manifest={"version": "v1"}, created=True),
            id="put-manifest",
        ),
        pytest.param(
            GetBundleRef(bundle_name="bundle-a"),
            httpx2.Response(200, json={"payload": {"version": "v1"}, "revision": 3}),
            "GET",
            "/execution/jobs/1/bundles/bundle-a/ref",
            BundleRefResult(payload={"version": "v1"}, revision=3),
            id="get-ref",
        ),
        pytest.param(
            PutBundleRef(bundle_name="bundle-a", payload={"version": "v2"}, expected_revision=3),
            httpx2.Response(200, json={"payload": {"version": "v2"}, "revision": 4}),
            "PUT",
            "/execution/jobs/1/bundles/bundle-a/ref",
            BundleRefResult(payload={"version": "v2"}, revision=4),
            id="put-ref",
        ),
        pytest.param(
            PutBundleRef(bundle_name="bundle-a", payload={"version": "v2"}, expected_revision=3),
            httpx2.Response(409, json={"detail": {"reason": "ref_conflict"}}),
            "PUT",
            "/execution/jobs/1/bundles/bundle-a/ref",
            ErrorResponse(error=ErrorType.BUNDLE_REF_CONFLICT, detail={"bundle_name": "bundle-a"}),
            id="ref-conflict",
        ),
        pytest.param(
            PutBundleRef(bundle_name="bundle-a", payload={"version": "v2"}, expected_revision=3),
            httpx2.Response(404, json={"detail": {"reason": "manifest_not_published"}}),
            "PUT",
            "/execution/jobs/1/bundles/bundle-a/ref",
            ErrorResponse(error=ErrorType.BUNDLE_MANIFEST_NOT_FOUND, detail={"bundle_name": "bundle-a"}),
            id="ref-names-a-manifest-that-is-not-published",
        ),
        pytest.param(
            GetBundleRef(bundle_name="bundle-a"),
            httpx2.Response(403, json={"detail": {"reason": "bundle_not_granted"}}),
            "GET",
            "/execution/jobs/1/bundles/bundle-a/ref",
            ErrorResponse(
                error=ErrorType.PERMISSION_DENIED, detail={"bundle_name": "bundle-a", "status_code": 403}
            ),
            id="bundle-not-granted",
        ),
    ],
)
def test_secrets_comms_answers_bundle_manifest_requests(
    make_client, make_registration_response, message, response, method, path, expected
):
    client, requests = make_client(make_registration_response(), response)
    client.register_job()
    comms = DagProcessorSecretsComms(client)

    with client.use_bundle("bundle-a"):
        result = comms.send(message)

    assert result == expected
    assert (requests[1].method, requests[1].url.path) == (method, path)
    assert requests[1].headers["Airflow-Dag-Bundle"] == "bundle-a"
    assert requests[1].headers["Airflow-API-Version"] == api_versions.version_values[0]


def test_secrets_comms_ignores_masking_and_rejects_other_messages(make_client):
    client, requests = make_client()
    comms = DagProcessorSecretsComms(client)

    assert comms.send(MaskSecret(value="secret")) is None
    with pytest.raises(TypeError, match="GetXCom"):
        comms.send(GetXCom(dag_id="dag", run_id="run", task_id="task", key="key"))
    assert requests == []


def test_secrets_comms_answers_async_lookups(make_client, make_registration_response, monkeypatch):
    client, _ = make_client(
        make_registration_response(), httpx2.Response(200, json={"key": "my_key", "value": "my_value"})
    )
    client.register_job()
    monkeypatch.setattr(task_runner, "SUPERVISOR_COMMS", DagProcessorSecretsComms(client), raising=False)

    with client.use_bundle("bundle-a"):
        value = asyncio.run(ExecutionAPISecretsBackend().aget_variable("my_key"))

    assert value == "my_value"


@pytest.mark.parametrize(
    ("failures", "recovers"),
    [
        pytest.param([httpx2.ReadError("Connection reset")], True, id="reset"),
        pytest.param([httpx2.Response(503)], True, id="unavailable"),
        pytest.param([httpx2.Response(503), httpx2.Response(503)], False, id="still-unavailable"),
        pytest.param([httpx2.ReadTimeout("No response")], False, id="timeout"),
        pytest.param([httpx2.Response(429)], False, id="throttled"),
        pytest.param([httpx2.Response(400, json={"detail": "Bad request"})], False, id="rejected"),
    ],
)
def test_immediate_retries_replace_waiting_retries(
    make_client, failures, recovers, make_registration_response
):
    client, requests = make_client(
        make_registration_response(),
        *failures,
        httpx2.Response(200, json={"key": "my_key", "value": "my_value"}),
    )
    client.register_job()

    with client.use_immediate_retries():
        if recovers:
            assert client.get("variables/my_key").json()["value"] == "my_value"
        else:
            with pytest.raises(httpx2.HTTPError):
                client.get("variables/my_key")

    retried = recovers or len(failures) > 1
    assert len(requests) == (3 if retried else 2)


def test_parse_requests_keep_one_attempt_with_immediate_retries(
    make_client, make_registration_response, make_parse_token_response
):
    client, requests = make_client(
        make_registration_response(),
        make_parse_token_response(),
        httpx2.Response(503),
        httpx2.Response(200, json={"key": "key", "value": "value"}),
    )
    client.register_job()

    with (
        client.use_immediate_retries(),
        client.use_parse(make_parse_context()),
        pytest.raises(httpx2.HTTPStatusError),
    ):
        client.get("variables/key")

    assert len(requests) == 3


def make_parse_context(**kwargs):
    return DagParseContext(
        request=DagParseTokenBody(
            **{
                "attempt_id": "00000000-0000-0000-0000-000000000001",
                "bundle_name": "bundle-a",
                "relative_fileloc": "dag.py",
                **kwargs,
            }
        )
    )


def test_parse_requests_exchange_once_and_restore_the_manager_credential(
    make_client, make_job_token, make_registration_response, make_parse_token_response
):
    exchanged = make_parse_token_response()
    client, requests = make_client(
        make_registration_response(),
        exchanged,
        httpx2.Response(200, json={"key": "key", "value": "value"}),
        httpx2.Response(200, json={"key": "key", "value": "value"}),
        httpx2.Response(200, json={"state": "running"}),
    )
    client.register_job()
    context = make_parse_context()

    with client.use_bundle("bundle-b"), client.use_parse(context):
        assert client.variables.get("key").value == "value"
        assert client.variables.get("key").value == "value"
    assert client.heartbeat() == JobState.RUNNING

    assert requests[1].url.path == "/execution/jobs/1/parse-token"
    assert json.loads(requests[1].content) == context.request.model_dump(mode="json")
    assert requests[1].headers["Airflow-API-Version"] == api_client._JOB_API_HEADERS["Airflow-API-Version"]
    assert [request.headers["Authorization"] for request in requests[1:]] == [
        f"Bearer {make_job_token()}",
        f"Bearer {exchanged.json()['token']}",
        f"Bearer {exchanged.json()['token']}",
        f"Bearer {make_job_token()}",
    ]
    assert requests[2].headers["Airflow-Dag-Bundle"] == "bundle-a"


def test_parse_exchange_recovers_a_lost_response_without_changing_attempt(
    make_client, make_registration_response, make_parse_token_response
):
    client, requests = make_client(
        make_registration_response(),
        httpx2.ReadError("exchange acknowledgment lost"),
        make_parse_token_response(),
        httpx2.Response(200),
    )
    client.register_job()
    with client.use_parse(make_parse_context()):
        with pytest.raises(httpx2.ReadError):
            client.get("variables/key")
        client.get("variables/key")

    assert requests[1].content == requests[2].content
    assert len(requests) == 4


@pytest.mark.parametrize(
    ("request_kwargs", "expected_timeout"),
    [
        pytest.param({}, httpx2.Timeout(5), id="client-default"),
        pytest.param({"timeout": 2.5}, httpx2.Timeout(2.5), id="explicit-timeout"),
        pytest.param({"timeout": None}, httpx2.Timeout(None), id="disabled-timeout"),
        pytest.param(
            {"timeout": httpx2.Timeout(4, connect=2)},
            httpx2.Timeout(4, connect=2),
            id="per-phase-timeout",
        ),
    ],
)
def test_parse_requests_make_one_attempt_with_the_request_timeout(
    make_client, request_kwargs, expected_timeout, make_registration_response, make_parse_token_response
):
    client, requests = make_client(
        make_registration_response(), make_parse_token_response(), httpx2.Response(503), timeout=5
    )
    client.register_job()

    with client.use_parse(make_parse_context()), pytest.raises(httpx2.HTTPStatusError):
        client.get("variables/key", **request_kwargs)

    assert len(requests) == 3
    assert requests[1].extensions["timeout"] == expected_timeout.as_dict()
    assert requests[2].extensions["timeout"] == expected_timeout.as_dict()


@pytest.mark.parametrize(("expired", "tick"), [("parse", 60), ("job", 300)])
def test_required_token_renewals_use_the_runtime_request_timeout(
    make_client, clock, expired, tick, make_registration_response, make_parse_token_response
):
    client, requests = make_client(
        make_registration_response(),
        make_parse_token_response(),
        httpx2.Response(200),
        *([make_registration_response()] if expired == "job" else []),
        make_parse_token_response(),
        httpx2.Response(200),
        timeout=5,
    )
    client.register_job()

    with client.use_parse(make_parse_context()):
        client.get("variables/key")
        clock.return_value = tick
        client.get("variables/key", timeout=2.5)

    assert [request.url.path for request in requests[3:]] == [
        *(["/execution/jobs"] if expired == "job" else []),
        "/execution/jobs/1/parse-token",
        "/execution/variables/key",
    ]
    assert all(request.extensions["timeout"] == httpx2.Timeout(2.5).as_dict() for request in requests[3:])


def test_interleaved_parses_keep_distinct_file_credentials(
    make_client, make_registration_response, make_parse_token_response
):
    first_response = make_parse_token_response()
    second_response = make_parse_token_response(
        sub="00000000-0000-0000-0000-000000000003",
        relative_fileloc="other.py",
        dag_bundles=["bundle-b"],
    )
    client, requests = make_client(
        make_registration_response(),
        first_response,
        httpx2.Response(200),
        second_response,
        httpx2.Response(200),
        httpx2.Response(200),
    )
    client.register_job()
    second = make_parse_context(
        attempt_id="00000000-0000-0000-0000-000000000003",
        bundle_name="bundle-b",
        relative_fileloc="other.py",
    )

    with client.use_parse(make_parse_context()):
        client.get("variables/key")
        with client.use_parse(second):
            client.get("variables/key")
        client.get("variables/key")

    assert [requests[index].headers["Authorization"] for index in (2, 4, 5)] == [
        f"Bearer {first_response.json()['token']}",
        f"Bearer {second_response.json()['token']}",
        f"Bearer {first_response.json()['token']}",
    ]


@pytest.mark.parametrize("renew_at", [48, 61])
def test_parse_credential_renews_with_the_same_file_and_attempt(
    make_client, clock, renew_at, make_registration_response, make_parse_token_response
):
    client, requests = make_client(
        make_registration_response(),
        make_parse_token_response(),
        httpx2.Response(200),
        httpx2.Response(200),
        make_parse_token_response(iat=renew_at, exp=renew_at + 60),
        httpx2.Response(200),
    )
    client.register_job()
    with client.use_parse(make_parse_context()):
        client.get("variables/key")
        clock.return_value = 47
        client.get("variables/key")
        clock.return_value = renew_at
        client.get("variables/key")

    assert requests[1].content == requests[4].content
    assert requests[2].headers["Authorization"] == requests[3].headers["Authorization"]
    assert requests[2].headers["Authorization"] != requests[5].headers["Authorization"]


@pytest.mark.parametrize(
    "failure",
    [
        httpx2.ReadError("unavailable"),
        httpx2.Response(408),
        httpx2.Response(429),
        httpx2.Response(503),
        httpx2.Response(200, json={"token": "invalid"}),
    ],
)
@pytest.mark.parametrize("recovers_at_expiry", [False, True])
def test_failed_early_parse_renewal_keeps_the_valid_token_until_expiry(
    make_client, clock, failure, recovers_at_expiry, make_registration_response, make_parse_token_response
):
    token = make_parse_token_response()
    client, requests = make_client(
        make_registration_response(),
        token,
        httpx2.Response(200),
        failure,
        httpx2.Response(200),
        httpx2.Response(200),
        make_parse_token_response(iat=60, exp=120) if recovers_at_expiry else httpx2.Response(503),
        httpx2.Response(200),
    )
    client.register_job()
    with client.use_parse(make_parse_context()):
        for tick in (0, 48, 49):
            clock.return_value = tick
            client.request("GET", "variables/key", retry=False)
        clock.return_value = 60
        if recovers_at_expiry:
            client.request("GET", "variables/key", retry=False)
        else:
            with pytest.raises(httpx2.HTTPStatusError):
                client.request("GET", "variables/key", retry=False)

    assert [request.url.path for request in requests[:7]] == [
        "/execution/jobs",
        "/execution/jobs/1/parse-token",
        "/execution/variables/key",
        "/execution/jobs/1/parse-token",
        "/execution/variables/key",
        "/execution/variables/key",
        "/execution/jobs/1/parse-token",
    ]
    assert all(requests[i].headers["Authorization"] == f"Bearer {token.json()['token']}" for i in (2, 4, 5))
    assert all(value <= 1 for value in requests[3].extensions["timeout"].values())
    if recovers_at_expiry:
        assert requests[7].headers["Authorization"] != requests[2].headers["Authorization"]
    else:
        assert len(requests) == 7


def test_parse_renewal_that_outlasts_the_token_requires_synchronous_recovery(
    make_client, clock, make_registration_response, make_parse_token_response
):
    def expire(request):
        clock.return_value = 60
        return httpx2.Response(503)

    client, requests = make_client(
        make_registration_response(),
        make_parse_token_response(),
        httpx2.Response(200),
        expire,
        make_parse_token_response(iat=60, exp=120),
        httpx2.Response(200),
    )
    client.register_job()
    with client.use_parse(make_parse_context()):
        client.get("variables/key")
        clock.return_value = 48
        client.get("variables/key")

    assert requests[1].content == requests[3].content == requests[4].content
    assert requests[2].headers["Authorization"] != requests[5].headers["Authorization"]


@pytest.mark.parametrize("reason", ["job_closed", "bundle_not_granted"])
def test_early_parse_renewal_does_not_hide_authorization_errors(
    make_client, clock, reason, make_registration_response, make_parse_token_response
):
    client, requests = make_client(
        make_registration_response(),
        make_parse_token_response(),
        httpx2.Response(200),
        httpx2.Response(403, json={"detail": {"reason": reason}}),
    )
    client.register_job()
    with client.use_parse(make_parse_context()):
        client.get("variables/key")
        clock.return_value = 48
        with pytest.raises(
            DagProcessorRegistrationRetired if reason == "job_closed" else httpx2.HTTPStatusError
        ):
            client.get("variables/key")

    assert client.restart_required == (reason == "job_closed")
    assert len(requests) == 4


@pytest.mark.parametrize("expires_in", [0, -1, "soon"])
def test_invalid_exchanged_lifetimes_never_reach_a_runtime_endpoint(
    make_client, expires_in, make_registration_response, make_parse_token_response
):
    client, requests = make_client(
        make_registration_response(), make_parse_token_response(expires_in=expires_in)
    )
    client.register_job()
    context = make_parse_context()

    with client.use_parse(context), pytest.raises(ValueError, match="expires_in"):
        client.get("variables/key")

    assert len(requests) == 2
    assert context.token is None


def test_exchange_failure_restores_context_and_signals_a_closed_job(
    make_client, make_job_token, make_registration_response
):
    client, requests = make_client(
        make_registration_response(),
        httpx2.Response(403, json={"detail": {"reason": "job_closed"}}),
        httpx2.Response(200, json={"state": "restarting"}),
    )
    client.register_job()
    with client.use_parse(make_parse_context()), pytest.raises(DagProcessorRegistrationRetired):
        client.get("variables/key")

    assert client.restart_required
    assert client.heartbeat() == JobState.RESTARTING
    assert requests[-1].headers["Authorization"] == f"Bearer {make_job_token()}"


@pytest.mark.parametrize("expired", [False, True])
@pytest.mark.parametrize("failure", [httpx2.ReadTimeout("Lost response"), httpx2.Response(503)])
def test_publication_attempt_does_not_sleep_through_heartbeats(
    make_client, clock, expired, failure, make_registration_response
):
    body = DagParseResultBody(
        attempt_id=uuid7(),
        dispatch_sequence=1,
        bundle_name="bundle-a",
        relative_fileloc="dag.py",
        parse_duration=0.1,
        serialized_dags=[],
        source_codes=[],
        dag_source_indexes={},
    )
    responses = [make_registration_response()]
    if expired:
        responses.append(make_registration_response())
    responses.extend(
        [
            failure,
            httpx2.Response(200, json={"state": "running"}),
            httpx2.Response(
                200, json={"attempt_id": str(body.attempt_id), "accepted_at": "2026-10-05T12:00:00Z"}
            ),
        ]
    )
    client, requests = make_client(*responses)
    client.register_job()
    if expired:
        clock.return_value = 300
    with pytest.raises(httpx2.HTTPError):
        client.publish_parse_result(body)
    assert len(requests) == (3 if expired else 2)
    publication_timeout = requests[-1].extensions["timeout"]
    assert publication_timeout["connect"] <= 1
    assert publication_timeout["pool"] <= 1
    assert publication_timeout["read"] == client.timeout.read > 1
    if expired:
        assert all(value <= 1 for value in requests[1].extensions["timeout"].values())
    assert client.heartbeat() == JobState.RUNNING
    assert client.publish_parse_result(body).attempt_id == body.attempt_id
    assert requests[-1].content == requests[-3].content


def test_inventory_waits_for_a_slow_write_but_connects_quickly(make_client, make_registration_response):
    client, requests = make_client(
        make_registration_response(),
        httpx2.Response(
            200,
            json={
                "attempt_id": str(uuid7()),
                "accepted_at": "2026-10-05T12:00:00Z",
                "revision": str(uuid7()),
            },
        ),
    )
    client.register_job()

    client.publish_inventory(
        "bundle-a",
        DagBundleInventoryBody(attempt_id=uuid7(), dispatch_sequence=1, expected_revision=None, files=[]),
    )

    timeout = requests[-1].extensions["timeout"]
    assert timeout["connect"] <= 1
    assert timeout["read"] == client.timeout.read > 1


@pytest.mark.parametrize("retry", [False, True])
def test_catalog_read_waits_for_a_slow_response_and_retries_only_when_asked(
    make_client, retry, make_registration_response
):
    catalog = [
        {"name": "bundle-a", "version": None, "last_refreshed": None, "revision": None, "team_name": None}
    ]
    client, requests = make_client(
        make_registration_response(), httpx2.Response(503), httpx2.Response(200, json=catalog)
    )
    client.register_job()

    if retry:
        assert [bundle.name for bundle in client.get_bundles(retry=True)] == ["bundle-a"]
    else:
        with pytest.raises(httpx2.HTTPStatusError):
            client.get_bundles()

    assert len(requests) == (3 if retry else 2)
    timeout = requests[-1].extensions["timeout"]
    assert timeout["connect"] <= 1
    assert timeout["pool"] <= 1
    assert timeout["read"] == client.timeout.read > 1


@pytest.mark.parametrize(
    ("kind", "invalid_identity"),
    [
        ("callbacks", {"id": "not-a-uuid"}),
        ("callbacks", {"claim_id": str(uuid7())}),
        ("priority", {"claim_id": str(uuid7())}),
    ],
)
def test_unacknowledgeable_work_replays_original_claim(
    make_client, make_registration_response, kind, invalid_identity
):
    item = make_work("bundle-a").model_dump(mode="json")
    if kind == "priority":
        item["id"] = "priority-key"

    def batch(request, **overrides):
        work = {**item, "claim_id": json.loads(request.content)["claim_id"], **overrides}
        return httpx2.Response(200, json=[work])

    client, requests = make_client(
        make_registration_response(), lambda request: batch(request, **invalid_identity), batch
    )
    client.register_job()

    with pytest.raises(httpx2.DecodingError):
        client.claim_work(kind, ["bundle-a"], 1)
    [retried] = client.claim_work(kind, ["bundle-b"], 2)
    assert requests[1].content == requests[2].content
    assert retried.id == item["id"]
    assert str(retried.claim_id) == json.loads(requests[1].content)["claim_id"]


@pytest.mark.parametrize("draining", [False, True])
def test_repeatedly_unreadable_claim_ends_job_without_abandoning_ownership(
    make_client, make_registration_response, caplog, draining
):
    undecodable = [httpx2.Response(200, json=[{"id": "not-a-uuid"}]) for _ in range(3)]
    client, requests = make_client(make_registration_response(), *undecodable, httpx2.Response(200, json=[]))
    client.register_job()

    for _ in range(2):
        with pytest.raises(httpx2.DecodingError):
            client.claim_work("callbacks", ["bundle-a"], 1)
    if draining:
        with pytest.raises(RuntimeError, match="ending the Dag processor Job"):
            client.replay_pending_claim("callbacks")
    else:
        with pytest.raises(RuntimeError, match="ending the Dag processor Job"):
            client.claim_work("callbacks", ["bundle-a"], 1)

    first, second, last = (json.loads(request.content) for request in requests[1:])
    assert first == second
    assert last == ({**first, "replay_only": True} if draining else first)
    assert set(client.pending_claim_kinds) == {"callbacks"}
    assert {
        "event": "Repeated requested-work claim responses cannot be decoded",
        "log_level": "error",
        "attempts": 3,
        "error_type": "ValidationError",
    } in caplog


@pytest.mark.parametrize("lost_response", [False, True])
def test_validation_rejection_closes_only_a_definitively_unclaimed_request(
    make_client, make_registration_response, lost_response
):
    responses = [httpx2.ReadError("lost response")] if lost_response else []
    client, requests = make_client(
        make_registration_response(), *responses, httpx2.Response(422), httpx2.Response(200, json=[])
    )
    client.register_job()
    if lost_response:
        with pytest.raises(httpx2.ReadError):
            client.claim_work("callbacks", ["old"], 1)
        with pytest.raises(RuntimeError, match="previously sent"):
            client.claim_work("callbacks", ["new"], 1)
        assert requests[1].content == requests[2].content
        assert set(client.pending_claim_kinds) == {"callbacks"}
    else:
        with pytest.raises(httpx2.HTTPStatusError):
            client.claim_work("callbacks", ["old"], 1)
        assert client.claim_work("callbacks", ["new"], 1) == []
        assert json.loads(requests[-1].content)["bundle_names"] == ["new"]


@pytest.mark.parametrize(("status_code", "budget", "attempts"), [(503, 60, 3), (200, 60, 2), (503, 0, 1)])
@conf_vars({("workers", "execution_api_retries"): "1"})
@mock.patch("airflow.dag_processing.api_client.get_job_heartbeat_timeout", autospec=True)
def test_pending_claim_replay_fails_closed_after_its_time_budget(
    get_job_heartbeat_timeout, make_client, clock, make_registration_response, status_code, budget, attempts
):
    get_job_heartbeat_timeout.return_value = budget
    client, requests = make_client(
        make_registration_response(),
        httpx2.ReadError("Lost response"),
        *(httpx2.Response(status_code, json=[{}]) for _ in range(attempts)),
    )
    client.register_job()
    with pytest.raises(httpx2.ReadError):
        client.claim_work("callbacks", ["bundle-a"], 1)
    for _ in range(attempts - 1):
        with pytest.raises(httpx2.HTTPError):
            client.replay_pending_claim("callbacks")
    clock.return_value = budget
    with pytest.raises(RuntimeError, match=f"Unable to resolve callbacks claim .* after {attempts} replay"):
        client.replay_pending_claim("callbacks")
    original, *replays = [json.loads(request.content) for request in requests[1:]]
    assert replays == [{**original, "replay_only": True}] * attempts


@conf_vars({("workers", "execution_api_retries"): "1"})
def test_pending_claim_replay_fails_on_a_refused_replay_within_its_time_budget(
    make_client, make_registration_response
):
    client, requests = make_client(
        make_registration_response(),
        httpx2.ReadError("Lost response"),
        httpx2.Response(422, json=[{}]),
    )
    client.register_job()
    with pytest.raises(httpx2.ReadError):
        client.claim_work("callbacks", ["bundle-a"], 1)
    with pytest.raises(RuntimeError, match="Unable to resolve callbacks claim .* after 1 replay"):
        client.replay_pending_claim("callbacks")
    assert len(requests) == 3


@pytest.mark.parametrize("kind", ["callbacks", "priority"])
def test_claims_rotate_through_more_bundles_than_one_claim_can_name(
    make_client, make_registration_response, kind
):
    names = [f"bundle-{index}" for index in range(1001)]
    client, requests = make_client(
        make_registration_response(),
        httpx2.Response(503),
        httpx2.Response(200, json=[]),
        httpx2.Response(200, json=[]),
    )
    client.register_job()

    with pytest.raises(httpx2.HTTPError):
        client.claim_work(kind, names, 1)
    assert client.claim_work(kind, names, 1) == []
    assert client.claim_work(kind, names, 1) == []

    first, replay, second = (json.loads(request.content) for request in requests[1:])
    assert first == replay
    assert first["bundle_names"] == names[:1000]
    assert second["bundle_names"] == [names[1000], *names[:999]]


@pytest.mark.parametrize("problem", ["missing_run_id", "null_callback"])
def test_malformed_callback_is_withheld_without_losing_its_peer(
    make_client, make_registration_response, tmp_path, caplog, problem
):
    bundle = LocalDagBundle(name="bundle-a", path=str(tmp_path))
    bundle.is_initialized = True
    callback = DagCallbackRequest(
        filepath="a.py", bundle_name=bundle.name, bundle_version=None, dag_id="dag", run_id="run"
    )
    bad = make_work(bundle.name)
    good = make_work(bundle.name, callback=callback)
    bad_callback = callback.model_dump(mode="json")
    if problem == "missing_run_id":
        del bad_callback["run_id"]
    else:
        bad_callback = None

    def mixed_batch(request):
        claim_id = json.loads(request.content)["claim_id"]
        return httpx2.Response(
            200,
            json=[
                {**bad.model_dump(mode="json"), "claim_id": claim_id, "callback": bad_callback},
                {**good.model_dump(mode="json"), "claim_id": claim_id},
            ],
        )

    client, requests = make_client(
        make_registration_response(),
        httpx2.Response(200, json=[{"id": bad.id, "callback": bad_callback}]),
        mixed_batch,
        httpx2.Response(204),
        httpx2.Response(200, json=[]),
    )
    client.register_job()
    source = ExecutionAPIWorkSource(client)
    assert source.fetch_callbacks([bundle], limit=2) == []
    [request] = source.fetch_callbacks([bundle], limit=3)
    assert requests[1].content == requests[2].content
    claim = json.loads(requests[1].content)
    assert request == callback
    assert {
        "event": "Withholding a callback this processor cannot decode until its Job ends",
        "work_id": bad.id,
    } in caplog

    source.flush(deadline=math.inf)
    assert len(requests) == 3
    assert source.has_callback_claim(request)
    attempt = uuid7()
    source.callback_queued(request)
    source.callbacks_started(attempt, [request])
    source.callbacks_settled(attempt, [0])
    source.flush(deadline=math.inf)
    [ack] = requests[3:]
    assert ack.url.path == f"/execution/jobs/1/requested-work/callbacks/{good.id}/ack"
    assert json.loads(ack.content) == {"claim_id": claim["claim_id"]}
    assert not source.has_outstanding_work()
    assert source.fetch_callbacks([bundle], limit=2) == []
    assert json.loads(requests[-1].content)["claim_sequence"] == claim["claim_sequence"] + 1


def test_work_claims_and_acknowledgments_wait_for_a_slow_response(make_client, make_registration_response):
    client, requests = make_client(
        make_registration_response(), httpx2.Response(200, json=[]), httpx2.Response(204)
    )
    client.register_job()
    work = make_work(bundle_name="bundle-a", relative_fileloc="dag.py")

    client.claim_work("callbacks", ["bundle-a"], 1)
    client.acknowledge_work("callbacks", work)

    for request in requests[1:]:
        timeout = request.extensions["timeout"]
        assert timeout["connect"] <= 1
        assert timeout["pool"] <= 1
        assert timeout["read"] == client.timeout.read > 1


@pytest.mark.parametrize("kind", ["callbacks", "priority"])
@pytest.mark.parametrize(
    "failure",
    [
        httpx2.ReadError("Lost claim response"),
        httpx2.Response(503),
        httpx2.Response(200, json=[{"id": "incomplete"}]),
    ],
    ids=["lost_response", "server_error", "invalid_response"],
)
def test_claim_sequence_survives_retries_and_renewal_then_advances_per_kind(
    make_client, make_registration_response, kind, failure
):
    client, requests = make_client(
        make_registration_response(),
        failure,
        make_registration_response(),
        httpx2.Response(200, json=[]),
        httpx2.Response(200, json=[]),
        httpx2.Response(200, json=[]),
    )
    client.register_job()
    with pytest.raises((httpx2.HTTPError, ValueError)):
        client.claim_work(kind, ["bundle-a"], 2)

    client.register_job()
    assert client.claim_work(kind, ["bundle-b"], 5) == []
    other_kind = "callbacks" if kind == "priority" else "priority"
    assert client.claim_work(other_kind, ["bundle-a"], 2) == []
    assert client.claim_work(kind, ["bundle-b"], 5) == []

    assert requests[1].content == requests[3].content
    original = json.loads(requests[1].content)
    assert original["claim_sequence"] == 1
    assert original["bundle_names"] == ["bundle-a"]
    assert original["limit"] == 2
    assert json.loads(requests[4].content)["claim_sequence"] == 1
    subsequent = json.loads(requests[5].content)
    assert subsequent["claim_sequence"] == 2
    assert subsequent["claim_id"] != original["claim_id"]
    assert subsequent["bundle_names"] == ["bundle-b"]
    assert subsequent["limit"] == 5


@pytest.mark.parametrize(
    ("bundle_names", "limit", "sent_limits"),
    [
        pytest.param([], 5, [], id="no_bundles_sends_no_request"),
        pytest.param(["bundle-a"], 500, [100], id="limit_capped_at_api_maximum"),
    ],
)
def test_claim_work_stays_within_the_claim_body_bounds(
    make_client, make_registration_response, bundle_names, limit, sent_limits
):
    client, requests = make_client(make_registration_response(), httpx2.Response(200, json=[]))
    client.register_job()

    assert client.claim_work("callbacks", bundle_names, limit) == []

    assert [json.loads(request.content)["limit"] for request in requests[1:]] == sent_limits
