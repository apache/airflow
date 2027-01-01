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

import contextlib
import json
import os
import pickle
import time
import uuid
from datetime import UTC, datetime
from threading import Event
from typing import TYPE_CHECKING
from unittest import mock

import httpx2
import pytest
import time_machine
import truststore
import uuid6
from task_sdk import make_client, make_client_w_dry_run, make_client_w_responses
from tenacity import RetryCallState, Retrying
from uuid6 import uuid7

from airflow.sdk import timezone
from airflow.sdk.api.client import (
    API_CALLBACK_RUN_READ_TIMEOUT,
    API_RETRIES,
    API_RETRY_WAIT_MAX,
    API_RETRY_WAIT_MIN,
    API_TIMEOUT,
    Client,
    RemoteValidationError,
    ServerResponseError,
    _callback_run_stop,
    callback_request_budget,
)
from airflow.sdk.api.datamodels._generated import (
    AssetEventsResponse,
    AssetResponse,
    AssetStateStoreResponse,
    CallbackTerminalState,
    ConnectionResponse,
    DagCallbackContext,
    DagResponse,
    DagRunState,
    DagRunStateResponse,
    ExternalClearTargetPayload,
    HITLDetailRequest,
    HITLDetailResponse,
    HITLUser,
    LoopDecisionPayload,
    PrevSuccessfulDagRunResponse,
    TaskStateStoreResponse,
    TerminalTIState,
    VariableResponse,
    XComResponse,
    XComSequenceSliceResponse,
)
from airflow.sdk.exceptions import CallbackAlreadyStartedError, ErrorType, TaskAlreadyRunningError
from airflow.sdk.execution_time.comms import (
    AssetsByAliasResult,
    DeferTask,
    ErrorResponse,
    OKResponse,
    PreviousDagRunResult,
    PreviousTIResult,
    RescheduleTask,
    TaskRescheduleStartDate,
)

if TYPE_CHECKING:
    from time_machine import TimeMachineFixture

MAP_INDEX_UNRESOLVED_SERVER_HEADERS = {"Airflow-API-Version": "2026-10-30"}


@pytest.fixture
def ca_file(tmp_path):
    from datetime import timedelta

    from cryptography import x509
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import ec
    from cryptography.x509.oid import NameOID

    key = ec.generate_private_key(ec.SECP256R1())
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "test-ca")])
    now = datetime.now(UTC)
    cert = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now)
        .not_valid_after(now + timedelta(days=1))
        .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
        .sign(key, hashes.SHA256())
    )
    path = tmp_path / "ca.pem"
    path.write_bytes(cert.public_bytes(serialization.Encoding.PEM))
    return str(path)


class TestClient:
    @pytest.mark.parametrize("cancelled", [False, True], ids=["expired", "cancelled"])
    def test_abandoned_callback_requests_cannot_retry(self, cancelled):
        event = Event()
        if cancelled:
            event.set()
        deadline = time.monotonic() + (60 if cancelled else -1)
        transport = mock.Mock(spec=httpx2.MockTransport)
        client = make_client(transport)
        budget = callback_request_budget.set((deadline, event))
        try:
            with pytest.raises(TimeoutError, match="stopped waiting"):
                client.variables.get("key")
        finally:
            callback_request_budget.reset(budget)
        transport.handle_request.assert_not_called()

    @mock.patch("airflow.sdk.api.client.time", autospec=True)
    def test_callback_request_uses_the_remaining_transport_budget(self, clock):
        clock.monotonic.return_value = 100.0

        def respond(request: httpx2.Request):
            assert request.extensions["timeout"] == {"connect": 2.0, "read": 3.0, "write": 0.0, "pool": 3.0}
            return httpx2.Response(200, json={"key": "key", "value": "value"})

        client = make_client(httpx2.MockTransport(respond))
        client.timeout = httpx2.Timeout(connect=2.0, read=10.0, write=0.0, pool=None)
        budget = callback_request_budget.set((103.0, Event()))
        try:
            assert client.variables.get("key").value == "value"
        finally:
            callback_request_budget.reset(budget)

    def test_late_response_cannot_replace_a_concurrently_refreshed_token(self):
        client = Client(base_url="test://server", token="original")
        request = httpx2.Request(
            "GET", "test://server/variables/key", headers={"Authorization": "Bearer original"}
        )
        for token in ("heartbeat-token", "late-token"):
            client._update_auth(httpx2.Response(200, request=request, headers={"Refreshed-API-Token": token}))
        assert client.auth.token == "heartbeat-token"

    @pytest.mark.parametrize(
        ("path", "json_response"),
        [
            (
                "/task-instances/1/run",
                {
                    "dag_run": {
                        "dag_id": "test_dag",
                        "run_id": "test_run",
                        "logical_date": "2021-01-01T00:00:00Z",
                        "start_date": "2021-01-01T00:00:00Z",
                        "run_type": "manual",
                        "run_after": "2021-01-01T00:00:00Z",
                        "consumed_asset_events": [],
                    },
                    "max_tries": 0,
                    "should_retry": False,
                },
            ),
        ],
    )
    def test_dry_run(self, path, json_response):
        client = make_client_w_dry_run()
        assert client.base_url == "dry-run://server"

        resp = client.get(path)

        assert resp.status_code == 200
        assert resp.json() == json_response

    @mock.patch("airflow.sdk.api.client.API_SSL_CERT_PATH", "/capath/does/not/exist/")
    def test_add_capath(self):
        def handle_request(request: httpx2.Request) -> httpx2.Response:
            return httpx2.Response(status_code=200)

        with pytest.raises(FileNotFoundError) as err:
            make_client(httpx2.MockTransport(handle_request))

        assert isinstance(err.value, FileNotFoundError)

    @mock.patch("airflow.sdk.api.client.API_SSL_CA_FILE_PATH", "/capath/does/not/exist/")
    def test_ssl_with_cafile(self):
        def handle_request(request: httpx2.Request) -> httpx2.Response:
            return httpx2.Response(status_code=200)

        with pytest.raises(FileNotFoundError) as err:
            make_client(httpx2.MockTransport(handle_request))

        assert isinstance(err.value, FileNotFoundError)

    @mock.patch("airflow.sdk.api.client.API_CLIENT_USE_PUBLIC_CERTS", True)
    def test_use_public_certs(self, ca_file):
        ctx = Client._get_ssl_context_cached(ca_file, None)

        assert isinstance(ctx, truststore.SSLContext)

    @mock.patch("airflow.sdk.api.client.API_TIMEOUT", 60.0)
    def test_timeout_configuration(self):
        def handle_request(request: httpx2.Request) -> httpx2.Response:
            return httpx2.Response(status_code=200)

        client = make_client(httpx2.MockTransport(handle_request))
        assert client.timeout == httpx2.Timeout(60.0)

    def test_timeout_can_be_overridden(self):
        def handle_request(request: httpx2.Request) -> httpx2.Response:
            return httpx2.Response(status_code=200)

        client = Client(
            base_url="test://server", token="", transport=httpx2.MockTransport(handle_request), timeout=120.0
        )
        assert client.timeout == httpx2.Timeout(120.0)

    def test_error_parsing(self):
        responses = [
            httpx2.Response(422, json={"detail": [{"loc": ["#0"], "msg": "err", "type": "required"}]})
        ]
        client = make_client_w_responses(responses)

        with pytest.raises(ServerResponseError) as err:
            client.get("http://error")

        assert isinstance(err.value, ServerResponseError)
        assert isinstance(err.value.detail, list)
        assert err.value.detail == [
            RemoteValidationError(loc=["#0"], msg="err", type="required"),
        ]

    def test_error_parsing_plain_text(self):
        responses = [httpx2.Response(422, content=b"Internal Server Error")]
        client = make_client_w_responses(responses)

        with pytest.raises(httpx2.HTTPStatusError) as err:
            client.get("http://error")
        assert not isinstance(err.value, ServerResponseError)

    def test_error_parsing_other_json(self):
        responses = [httpx2.Response(404, json={"detail": "Not found"})]
        client = make_client_w_responses(responses)

        with pytest.raises(ServerResponseError) as err:
            client.get("http://error")
        assert err.value.args == ("Not found",)
        assert err.value.detail is None

    @pytest.mark.parametrize(
        "content_type",
        [
            pytest.param("application/json; charset=utf-8", id="charset"),
            pytest.param("application/json;charset=UTF-8", id="charset-no-space"),
            pytest.param("Application/JSON", id="mixed-case"),
            pytest.param("application/problem+json", id="problem-json"),
        ],
    )
    def test_error_parsing_json_media_type_variants(self, content_type):
        responses = [
            httpx2.Response(404, json={"detail": "Not found"}, headers={"content-type": content_type})
        ]
        client = make_client_w_responses(responses)

        with pytest.raises(ServerResponseError) as err:
            client.get("http://error")
        assert err.value.args == ("Not found",)

    def test_error_parsing_media_type_merely_prefixed_with_json(self):
        responses = [
            httpx2.Response(404, json={"detail": "Not found"}, headers={"content-type": "application/jsonp"})
        ]
        client = make_client_w_responses(responses)

        with pytest.raises(httpx2.HTTPStatusError) as err:
            client.get("http://error")
        assert not isinstance(err.value, ServerResponseError)

    def test_server_response_error_pickling(self):
        responses = [httpx2.Response(404, json={"detail": {"message": "Invalid input"}})]
        client = make_client_w_responses(responses)

        with pytest.raises(ServerResponseError) as exc_info:
            client.get("http://error")

        err = exc_info.value
        assert err.args == ("Server returned error",)
        assert err.detail == {"message": "Invalid input"}

        # Check that the error is picklable
        pickled = pickle.dumps(err)
        unpickled = pickle.loads(pickled)

        assert isinstance(unpickled, ServerResponseError)

        # Test that unpickled error has the same attributes as the original
        assert unpickled.response.json() == {"detail": {"message": "Invalid input"}}
        assert unpickled.detail == {"message": "Invalid input"}
        assert unpickled.response.status_code == 404
        assert unpickled.request.url == "http://error"

    def test_server_error_detail_added_as_note(self):
        """Notes survive uncaught propagation, handled sites still log detail directly."""
        responses = [httpx2.Response(404, json={"detail": {"message": "Invalid input"}})]
        client = make_client_w_responses(responses)

        with pytest.raises(ServerResponseError) as exc_info:
            client.get("http://error")

        err = exc_info.value
        assert err.args == ("Server returned error",)
        assert any(
            note.startswith("Server error detail:") and "Invalid input" in note
            for note in getattr(err, "__notes__", [])
        ), err.__notes__

    def test_retry_handling_unrecoverable_error(self):
        with time_machine.travel("2023-01-01T00:00:00Z", tick=False):
            responses: list[httpx2.Response] = [
                *[httpx2.Response(500, text="Internal Server Error")] * 6,
                httpx2.Response(200, json={"detail": "Recovered from error - but will fail before"}),
                httpx2.Response(400, json={"detail": "Should not get here"}),
            ]
            client = make_client_w_responses(responses)

            with pytest.raises(httpx2.HTTPStatusError) as err:
                client.get("http://error")
            assert not isinstance(err.value, ServerResponseError)
            assert len(responses) == 3

    def test_retry_handling_recovered(self):
        with time_machine.travel("2023-01-01T00:00:00Z", tick=False):
            responses: list[httpx2.Response] = [
                *[httpx2.Response(500, text="Internal Server Error")] * 2,
                httpx2.Response(200, json={"detail": "Recovered from error"}),
                httpx2.Response(400, json={"detail": "Should not get here"}),
            ]
            client = make_client_w_responses(responses)

            response = client.get("http://error")
            assert response.status_code == 200
            assert len(responses) == 1

    def test_retry_handling_non_retry_error(self):
        with time_machine.travel("2023-01-01T00:00:00Z", tick=False):
            responses: list[httpx2.Response] = [
                httpx2.Response(422, json={"detail": "Somehow this is a bad request"}),
                httpx2.Response(400, json={"detail": "Should not get here"}),
            ]
            client = make_client_w_responses(responses)

            with pytest.raises(ServerResponseError) as err:
                client.get("http://error")
            assert len(responses) == 1
            assert err.value.args == ("Somehow this is a bad request",)

    def test_retry_handling_ok(self):
        with time_machine.travel("2023-01-01T00:00:00Z", tick=False):
            responses: list[httpx2.Response] = [
                httpx2.Response(200, json={"detail": "Recovered from error"}),
                httpx2.Response(400, json={"detail": "Should not get here"}),
            ]
            client = make_client_w_responses(responses)

            response = client.get("http://error")
            assert response.status_code == 200
            assert len(responses) == 1

    def test_token_renewal(self):
        responses: list[httpx2.Response] = [
            httpx2.Response(200, json={"ok": "1"}),
            httpx2.Response(404, json={"var": "not_found"}, headers={"Refreshed-API-Token": "abc"}),
            httpx2.Response(200, json={"ok": "3"}),
        ]
        client = make_client_w_responses(responses)
        response = client.get("/")
        assert response.status_code == 200
        assert client.auth is not None
        assert not client.auth.token
        with pytest.raises(ServerResponseError):
            response = client.get("/")

        # Even thought it was Not Found, we should still respect the header
        assert client.auth is not None
        assert client.auth.token == "abc"

        # Test that the next request is made with that new auth token
        response = client.get("/")
        assert response.status_code == 200
        assert response.request.headers["Authorization"] == "Bearer abc"

    @pytest.mark.parametrize(
        ("status_code", "description"),
        [
            (399, "status code < 400"),
            (301, "3xx redirect status code"),
            (600, "status code >= 600"),
        ],
    )
    def test_server_response_error_invalid_status_codes(self, status_code, description):
        """Test that ServerResponseError.from_response returns None for invalid status codes."""
        response = httpx2.Response(status_code, json={"detail": f"Test {description}"})
        assert ServerResponseError.from_response(response) is None

    @mock.patch("airflow.sdk.api.client.API_CLIENT_SSL_CERT", "/etc/airflow/certs/client.crt")
    @mock.patch("airflow.sdk.api.client.API_CLIENT_SSL_KEY", "/etc/airflow/certs/client.key")
    def test_sets_cert_tuple(self):
        def handle_request(request: httpx2.Request) -> httpx2.Response:
            return httpx2.Response(status_code=200)

        captured: dict[str, object] = {}
        real_init = httpx2.Client.__init__

        def spy_init(self, *args, **kwargs):
            captured["cert"] = kwargs.get("cert")
            return real_init(self, *args, **kwargs)

        with mock.patch.object(httpx2.Client, "__init__", spy_init):
            make_client(httpx2.MockTransport(handle_request))

        assert captured["cert"] == ("/etc/airflow/certs/client.crt", "/etc/airflow/certs/client.key")

    @mock.patch("airflow.sdk.api.client.API_CLIENT_SSL_CERT", "/etc/airflow/certs/client.crt")
    @mock.patch("airflow.sdk.api.client.API_CLIENT_SSL_KEY", None)
    def test_requires_both_cert_and_key(self):
        def handle_request(request: httpx2.Request) -> httpx2.Response:
            return httpx2.Response(status_code=200)

        with pytest.raises(ValueError, match="Both client_ssl_cert and client_ssl_key must be set"):
            make_client(httpx2.MockTransport(handle_request))

    @pytest.mark.parametrize(
        ("call", "expected_path"),
        [
            pytest.param(
                lambda c: c.variables.get("../connections/aws_default"),
                b"/variables/..%2Fconnections%2Faws_default",
                id="variables-get",
            ),
            pytest.param(
                lambda c: c.variables.set("../connections/aws_default", "v"),
                b"/variables/..%2Fconnections%2Faws_default",
                id="variables-set",
            ),
            pytest.param(
                lambda c: c.variables.delete("../connections/aws_default"),
                b"/variables/..%2Fconnections%2Faws_default",
                id="variables-delete",
            ),
            pytest.param(
                lambda c: c.xcoms.head("d", "r", "t", "x/../../variables/k"),
                b"/xcoms/d/r/t/x%2F..%2F..%2Fvariables%2Fk",
                id="xcoms-head",
            ),
            pytest.param(
                lambda c: c.xcoms.get("d", "r", "t", "x/../../variables/k"),
                b"/xcoms/d/r/t/x%2F..%2F..%2Fvariables%2Fk",
                id="xcoms-get",
            ),
            pytest.param(
                lambda c: c.xcoms.set("d", "r", "t", "x/../../variables/k", "v"),
                b"/xcoms/d/r/t/x%2F..%2F..%2Fvariables%2Fk",
                id="xcoms-set",
            ),
            pytest.param(
                lambda c: c.xcoms.delete("d", "r", "t", "x/../../variables/k"),
                b"/xcoms/d/r/t/x%2F..%2F..%2Fvariables%2Fk",
                id="xcoms-delete",
            ),
            pytest.param(
                lambda c: c.xcoms.get_sequence_item("d", "r", "t", "x/../../variables/k", 0),
                b"/xcoms/d/r/t/x%2F..%2F..%2Fvariables%2Fk/item/0",
                id="xcoms-item",
            ),
            pytest.param(
                lambda c: c.xcoms.get_sequence_slice("d", "r", "t", "x/../../variables/k", None, None, None),
                b"/xcoms/d/r/t/x%2F..%2F..%2Fvariables%2Fk/slice",
                id="xcoms-slice",
            ),
            pytest.param(
                lambda c: c.dag_runs.trigger("..", "r"), b"/dag-runs/%2E%2E/r", id="dag-runs-trigger"
            ),
            pytest.param(
                lambda c: c.dag_runs.clear("d", ".."), b"/dag-runs/d/%2E%2E/clear", id="dag-runs-clear"
            ),
            pytest.param(
                lambda c: c.dag_runs.get_detail("..", "r"), b"/dag-runs/%2E%2E/r", id="dag-runs-detail"
            ),
            pytest.param(
                lambda c: c.dag_runs.get_state("d", ".."), b"/dag-runs/d/%2E%2E/state", id="dag-runs-state"
            ),
            pytest.param(
                lambda c: c.task_instances.get_previous("..", "t"),
                b"/task-instances/previous/%2E%2E/t",
                id="get-previous",
            ),
            pytest.param(lambda c: c.connections.get(".."), b"/connections/%2E%2E", id="connection-dotdot"),
            pytest.param(lambda c: c.connections.get("."), b"/connections/%2E", id="connection-dot"),
            pytest.param(
                lambda c: c.xcoms.get("..", "..", "variables", "secret"),
                b"/xcoms/%2E%2E/%2E%2E/variables/secret",
                id="xcoms-dots",
            ),
        ],
    )
    def test_path_identifiers_stay_in_their_segment(self, call, expected_path):
        """Caller-supplied identifiers cannot reach another endpoint, whatever they contain."""
        requests_seen = []

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            requests_seen.append(request)
            return httpx2.Response(
                status_code=200, content=b"null", headers={"Content-Range": "map_indexes 1"}
            )

        with contextlib.suppress(Exception):  # the stub body need not parse; only the URL matters
            call(make_client(transport=httpx2.MockTransport(handle_request)))

        assert requests_seen[0].url.raw_path.split(b"?")[0] == expected_path

    @pytest.mark.parametrize(
        "call",
        [
            pytest.param(lambda c: c.dag_runs.trigger("d", "x/clear"), id="trigger-run-id"),
            pytest.param(lambda c: c.dag_runs.trigger("a/b", "r"), id="trigger-dag-id"),
            pytest.param(lambda c: c.xcoms.get("a/b", "r", "t", "k"), id="xcoms-dag-id"),
            pytest.param(lambda c: c.xcoms.get("d", "a/b", "t", "k"), id="xcoms-run-id"),
            pytest.param(lambda c: c.xcoms.get("d", "r", "a/b", "k"), id="xcoms-task-id"),
            pytest.param(lambda c: c.task_instances.get_previous("a/b", "t"), id="previous-dag-id"),
            pytest.param(lambda c: c.task_instances.get_previous("d", "a/b"), id="previous-task-id"),
        ],
    )
    def test_path_rejects_slash_in_positional_identifier(self, call):
        requests_seen = []

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            requests_seen.append(request)
            return httpx2.Response(status_code=200, content=b"null")

        with pytest.raises(ValueError, match="must not contain '/'"):
            call(make_client(transport=httpx2.MockTransport(handle_request)))

        assert requests_seen == []


class TestTaskInstanceOperations:
    """
    Test that the TestTaskInstanceOperations class works as expected. While the operations are simple, it
    still catches the basic functionality of the client for task instances including endpoint and
    response parsing.
    """

    def test_task_instance_start(self, make_ti_context):
        with time_machine.travel("2023-01-01T00:00:00Z", tick=False):
            # Simulate a successful response from the server that starts a task
            ti_id = uuid6.uuid7()
            start_date = "2024-10-31T12:00:00Z"
            ti_context = make_ti_context(
                start_date=start_date,
                logical_date="2024-10-31T12:00:00Z",
                run_type="manual",
            )

            # ...including a validation that retry really works
            call_count = 0

            def handle_request(request: httpx2.Request) -> httpx2.Response:
                nonlocal call_count
                call_count += 1
                if call_count < 3:
                    return httpx2.Response(status_code=500, json={"detail": "Internal Server Error"})
                if request.url.path == f"/task-instances/{ti_id}/run":
                    actual_body = json.loads(request.read())
                    assert actual_body["pid"] == 100
                    assert actual_body["start_date"] == start_date
                    assert actual_body["state"] == "running"
                    return httpx2.Response(
                        status_code=200,
                        json=ti_context.model_dump(mode="json"),
                    )
                return httpx2.Response(status_code=400, json={"detail": "Bad Request"})

            client = make_client(transport=httpx2.MockTransport(handle_request))
            resp = client.task_instances.start(ti_id, 100, start_date)
            assert resp == ti_context
            assert call_count == 3

    def test_task_instance_start_parses_every_arg_binding_kind(self, make_ti_context):
        ti_id = uuid6.uuid7()
        entries = [
            {"name": "a", "kind": "xcom", "task_id": "extract"},
            {"name": "b", "kind": "literal", "value": 1},
            {"name": "c", "kind": "sequence", "task_id": "transform"},
            {"name": "d", "kind": "param"},
            {"name": "e", "kind": "param", "default": None},
            {"name": "f", "kind": "param", "group_arg": {"group_id": "g", "key": "k"}},
            {"kind": "kwargs"},
        ]
        body = make_ti_context().model_dump(mode="json") | {
            "arg_bindings": entries,
            "needs_mapped_length": True,
        }

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            return httpx2.Response(status_code=200, json=body)

        client = make_client(transport=httpx2.MockTransport(handle_request))
        context = client.task_instances.start(ti_id, 100, "2024-10-31T12:00:00Z")

        assert [b.root.kind for b in context.arg_bindings] == [e["kind"] for e in entries]
        assert context.needs_mapped_length is True
        # A param's default is present exactly when the server sent one, ``null`` included.
        assert [b.root.model_dump(exclude_unset=True) for b in context.arg_bindings[3:5]] == [
            {"name": "d", "kind": "param"},
            {"name": "e", "kind": "param", "default": None},
        ]

    @pytest.mark.parametrize(
        ("reason", "previous_state"),
        [("invalid_state", "running"), ("running_elsewhere", "restarting")],
    )
    def test_task_instance_start_already_running(self, reason, previous_state):
        """Test that start() raises TaskAlreadyRunningError when TI is already running."""
        ti_id = uuid6.uuid7()

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            if request.url.path == f"/task-instances/{ti_id}/run":
                return httpx2.Response(
                    409,
                    json={
                        "detail": {
                            "reason": reason,
                            "message": "TI was not in a state where it could be marked as running",
                            "previous_state": previous_state,
                        }
                    },
                )
            return httpx2.Response(status_code=204)

        client = make_client(transport=httpx2.MockTransport(handle_request))

        with pytest.raises(TaskAlreadyRunningError, match="already running"):
            client.task_instances.start(ti_id, 100, datetime(2024, 10, 31, tzinfo=timezone.utc))

    @pytest.mark.parametrize("previous_state", ["failed", "success", "skipped"])
    def test_task_instance_start_other_invalid_states(self, previous_state):
        """Test that start() raises ServerResponseError for non-running invalid states."""
        ti_id = uuid6.uuid7()

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            if request.url.path == f"/task-instances/{ti_id}/run":
                return httpx2.Response(
                    409,
                    json={
                        "detail": {
                            "reason": "invalid_state",
                            "message": "TI was not in a state where it could be marked as running",
                            "previous_state": previous_state,
                        }
                    },
                )
            return httpx2.Response(status_code=204)

        client = make_client(transport=httpx2.MockTransport(handle_request))

        with pytest.raises(ServerResponseError):
            client.task_instances.start(ti_id, 100, datetime(2024, 10, 31, tzinfo=timezone.utc))

    @pytest.mark.parametrize(
        "state", [state for state in TerminalTIState if state != TerminalTIState.SUCCESS]
    )
    @pytest.mark.parametrize("retry_reason", [None, "auth error, do not retry"])
    def test_task_instance_finish(self, state, retry_reason):
        # Simulate a successful response from the server that finishes (moved to terminal state) a task
        ti_id = uuid6.uuid7()

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            if request.url.path == f"/task-instances/{ti_id}/state":
                actual_body = json.loads(request.read())
                assert actual_body["end_date"] == "2024-10-31T12:00:00Z"
                assert actual_body["state"] == state
                assert actual_body["rendered_map_index"] == "test"
                assert actual_body["retry_reason"] == retry_reason
                return httpx2.Response(
                    status_code=204,
                )
            return httpx2.Response(status_code=400, json={"detail": "Bad Request"})

        client = make_client(transport=httpx2.MockTransport(handle_request))
        client.task_instances.finish(
            ti_id,
            state=state,
            when="2024-10-31T12:00:00Z",
            rendered_map_index="test",
            retry_reason=retry_reason,
        )

    @pytest.mark.parametrize(
        ("method", "kwargs"),
        [
            ("finish", {"state": TerminalTIState.FAILED}),
            ("succeed", {"task_outlets": [], "outlet_events": []}),
        ],
    )
    def test_task_instance_terminal_state_sends_loop_decision(self, method, kwargs):
        ti_id = uuid6.uuid7()
        bodies = []

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            bodies.append(json.loads(request.read()))
            return httpx2.Response(status_code=204)

        client = make_client(transport=httpx2.MockTransport(handle_request))
        getattr(client.task_instances, method)(
            ti_id,
            when="2024-10-31T12:00:00Z",
            rendered_map_index=None,
            loop_decision=LoopDecisionPayload(stop=False, reason="error 0.2"),
            **kwargs,
        )

        assert bodies[0]["loop_decision"] == {"stop": False, "reason": "error 0.2"}

    def test_task_instance_succeed_sends_external_clear_target(self):
        bodies = []

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            bodies.append(json.loads(request.read()))
            return httpx2.Response(status_code=204)

        client = make_client(transport=httpx2.MockTransport(handle_request))
        client.task_instances.succeed(
            uuid6.uuid7(),
            when="2024-10-31T12:00:00Z",
            task_outlets=[],
            outlet_events=[],
            rendered_map_index=None,
            external_clear_target=ExternalClearTargetPayload(
                dag_id="child", task_id="wait", logical_date="2024-10-31T00:00:00Z", recursion_depth=2
            ),
        )

        assert bodies[0]["external_clear_target"] == {
            "dag_id": "child",
            "task_id": "wait",
            "logical_date": "2024-10-31T00:00:00Z",
            "recursion_depth": 2,
        }

    def test_task_instance_heartbeat(self):
        # Simulate a successful response from the server that sends a heartbeat for a ti
        ti_id = uuid6.uuid7()

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            if request.url.path == f"/task-instances/{ti_id}/heartbeat":
                actual_body = json.loads(request.read())
                assert actual_body["pid"] == 100
                return httpx2.Response(
                    status_code=204,
                )
            return httpx2.Response(status_code=400, json={"detail": "Bad Request"})

        client = make_client(transport=httpx2.MockTransport(handle_request))
        client.task_instances.heartbeat(ti_id, 100)

    def test_task_instance_heartbeat_is_not_retried(self):
        """A failing heartbeat surfaces at once so the supervisor's own retry budget governs it."""
        ti_id = uuid6.uuid7()
        responses: list[httpx2.Response] = [
            httpx2.Response(500, text="Internal Server Error"),
            httpx2.Response(204),
        ]
        client = make_client_w_responses(responses)

        with pytest.raises(httpx2.HTTPStatusError):
            client.task_instances.heartbeat(ti_id, 100)

        assert len(responses) == 1

    def test_task_instance_update_dagrun_note(self):
        ti_id = uuid6.uuid7()

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            if request.url.path == f"/task-instances/{ti_id}/dag-run-note":
                assert json.loads(request.read()) == {"note": "Updated from task runtime"}
                return httpx2.Response(status_code=204)
            return httpx2.Response(status_code=400, json={"detail": "Bad Request"})

        client = make_client(transport=httpx2.MockTransport(handle_request))

        response = client.task_instances.update_dagrun_note(ti_id, "Updated from task runtime")

        assert response == OKResponse(ok=True)

    @pytest.mark.parametrize("queues_enabled", [False, True])
    def test_task_instance_defer(self, queues_enabled: bool):
        # Simulate a successful response from the server that defers a task
        ti_id = uuid6.uuid7()
        task_queue = "test"

        msg = DeferTask(
            classpath="airflow.providers.standard.triggers.temporal.DateTimeTrigger",
            next_method="execute_complete",
            trigger_kwargs={
                "__type": "dict",
                "__var": {
                    "moment": {"__type": "datetime", "__var": 1730982899.0},
                    "end_from_trigger": False,
                },
            },
            next_kwargs={"__type": "dict", "__var": {}},
            queue=task_queue if queues_enabled else None,
        )

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            if request.url.path == f"/task-instances/{ti_id}/state":
                actual_body = json.loads(request.read())
                assert actual_body["state"] == "deferred"
                assert actual_body["trigger_kwargs"] == msg.trigger_kwargs
                assert (
                    actual_body["classpath"] == "airflow.providers.standard.triggers.temporal.DateTimeTrigger"
                )
                assert actual_body["next_method"] == "execute_complete"
                if queues_enabled:
                    assert actual_body["queue"] == task_queue
                else:
                    assert actual_body.get("queue") is None
                return httpx2.Response(
                    status_code=204,
                )
            return httpx2.Response(status_code=400, json={"detail": "Bad Request"})

        client = make_client(transport=httpx2.MockTransport(handle_request))
        client.task_instances.defer(ti_id, msg)

    def test_task_instance_reschedule(self):
        # Simulate a successful response from the server that reschedules a task
        ti_id = uuid6.uuid7()

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            if request.url.path == f"/task-instances/{ti_id}/state":
                actual_body = json.loads(request.read())
                assert actual_body["state"] == "up_for_reschedule"
                assert actual_body["reschedule_date"] == "2024-10-31T12:00:00Z"
                assert actual_body["end_date"] == "2024-10-31T12:00:00Z"
                return httpx2.Response(
                    status_code=204,
                )
            return httpx2.Response(status_code=400, json={"detail": "Bad Request"})

        client = make_client(transport=httpx2.MockTransport(handle_request))
        msg = RescheduleTask(
            reschedule_date=timezone.parse("2024-10-31T12:00:00Z"),
            end_date=timezone.parse("2024-10-31T12:00:00Z"),
        )
        client.task_instances.reschedule(ti_id, msg)

    def test_task_instance_up_for_retry(self):
        ti_id = uuid6.uuid7()

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            if request.url.path == f"/task-instances/{ti_id}/state":
                actual_body = json.loads(request.read())
                assert actual_body["state"] == "up_for_retry"
                assert actual_body["end_date"] == "2024-10-31T12:00:00Z"
                assert actual_body["rendered_map_index"] == "test"
                return httpx2.Response(
                    status_code=204,
                )
            return httpx2.Response(status_code=400, json={"detail": "Bad Request"})

        client = make_client(transport=httpx2.MockTransport(handle_request))
        client.task_instances.retry(
            ti_id, end_date=timezone.parse("2024-10-31T12:00:00Z"), rendered_map_index="test"
        )

    @pytest.mark.parametrize(
        "rendered_fields",
        [
            pytest.param({"field1": "rendered_value1", "field2": "rendered_value2"}, id="simple-rendering"),
            pytest.param(
                {
                    "field1": "ClassWithCustomAttributes({'nested1': ClassWithCustomAttributes("
                    "{'att1': 'test', 'att2': 'test2'), "
                    "'nested2': ClassWithCustomAttributes("
                    "{'att3': 'test3', 'att4': 'test4')"
                },
                id="complex-rendering",
            ),
        ],
    )
    def test_taskinstance_set_rtif_success(self, rendered_fields):
        TI_ID = uuid6.uuid7()

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            if request.url.path == f"/task-instances/{TI_ID}/rtif":
                return httpx2.Response(
                    status_code=201,
                    json={"message": "Rendered task instance fields successfully set"},
                )
            return httpx2.Response(status_code=400, json={"detail": "Bad Request"})

        client = make_client(transport=httpx2.MockTransport(handle_request))
        result = client.task_instances.set_rtif(id=TI_ID, body=rendered_fields)

        assert result == OKResponse(ok=True)

    def test_taskinstance_set_rendered_map_index_success(self):
        TI_ID = uuid6.uuid7()
        rendered_map_index = "Label: task_1"

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            if request.url.path == f"/task-instances/{TI_ID}/rendered-map-index":
                actual_body = json.loads(request.read())
                assert request.method == "PATCH"
                # Body should be the string directly, not wrapped in JSON
                assert actual_body == rendered_map_index
                return httpx2.Response(status_code=204)
            return httpx2.Response(status_code=400, json={"detail": "Bad Request"})

        client = make_client(transport=httpx2.MockTransport(handle_request))
        result = client.task_instances.set_rendered_map_index(id=TI_ID, rendered_map_index=rendered_map_index)

        assert result == OKResponse(ok=True)

    def test_get_count_basic(self):
        """Test basic get_count functionality with just dag_id."""

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            assert request.url.path == "/task-instances/count"
            assert request.url.params.get("dag_id") == "test_dag"
            return httpx2.Response(200, json=5)

        client = make_client(transport=httpx2.MockTransport(handle_request))
        result = client.task_instances.get_count(dag_id="test_dag")
        assert result.count == 5

    def test_get_count_with_all_params(self):
        """Test get_count with all optional parameters."""

        logical_dates_str = ["2024-01-01T00:00:00+00:00", "2024-01-02T00:00:00+00:00"]
        logical_dates = [timezone.parse(d) for d in logical_dates_str]
        task_ids = ["task1", "task2"]
        states = ["success", "failed"]

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            assert request.url.path == "/task-instances/count"
            assert request.method == "GET"
            params = request.url.params
            assert params["dag_id"] == "test_dag"
            assert params.get_list("task_ids") == task_ids
            assert params["task_group_id"] == "group1"
            assert params.get_list("logical_dates") == logical_dates_str
            assert params.get_list("run_ids") == []
            assert params.get_list("states") == states
            assert params["map_index"] == "0"
            return httpx2.Response(200, json=10)

        client = make_client(transport=httpx2.MockTransport(handle_request))
        result = client.task_instances.get_count(
            dag_id="test_dag",
            map_index=0,
            task_ids=task_ids,
            task_group_id="group1",
            logical_dates=logical_dates,
            states=states,
        )
        assert result.count == 10

    def test_get_task_states_basic(self):
        """Test basic get_task_states functionality with just dag_id."""

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            assert request.url.path == "/task-instances/states"
            assert request.url.params.get("dag_id") == "test_dag"
            assert request.url.params.get("task_group_id") == "group1"
            return httpx2.Response(
                200, json={"task_states": {"run_id": {"group1.task1": "success", "group1.task2": "failed"}}}
            )

        client = make_client(transport=httpx2.MockTransport(handle_request))
        result = client.task_instances.get_task_states(dag_id="test_dag", task_group_id="group1")
        assert result.task_states == {"run_id": {"group1.task1": "success", "group1.task2": "failed"}}

    def test_get_task_states_with_all_params(self):
        """Test get_task_states with all optional parameters."""

        logical_dates_str = ["2024-01-01T00:00:00+00:00", "2024-01-02T00:00:00+00:00"]
        logical_dates = [timezone.parse(d) for d in logical_dates_str]

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            assert request.url.path == "/task-instances/states"
            assert request.method == "GET"
            params = request.url.params
            assert params["dag_id"] == "test_dag"
            assert params["task_group_id"] == "group1"
            assert params.get_list("logical_dates") == logical_dates_str
            assert params.get_list("task_ids") == []
            assert params.get_list("run_ids") == []
            assert params.get("map_index") == "0"
            return httpx2.Response(
                200, json={"task_states": {"run_id": {"group1.task1": "success", "group1.task2": "failed"}}}
            )

        client = make_client(transport=httpx2.MockTransport(handle_request))
        result = client.task_instances.get_task_states(
            dag_id="test_dag",
            map_index=0,
            task_group_id="group1",
            logical_dates=logical_dates,
        )
        assert result.task_states == {"run_id": {"group1.task1": "success", "group1.task2": "failed"}}

    def test_get_previous_basic(self):
        """Test basic get_previous functionality."""
        logical_date = datetime(2024, 1, 15, 12, 0, 0, tzinfo=timezone.utc)

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            if request.url.path == "/task-instances/previous/test_dag/test_task":
                assert request.url.params == httpx2.QueryParams(
                    logical_date=logical_date.isoformat(),
                    map_index="-1",
                )
                # Return complete TI data
                return httpx2.Response(
                    status_code=200,
                    json={
                        "task_id": "test_task",
                        "dag_id": "test_dag",
                        "run_id": "prev_run",
                        "logical_date": "2024-01-14T12:00:00+00:00",
                        "start_date": "2024-01-14T12:05:00+00:00",
                        "end_date": "2024-01-14T12:10:00+00:00",
                        "state": "success",
                        "try_number": 1,
                        "map_index": -1,
                        "duration": 300.0,
                    },
                )
            return httpx2.Response(status_code=422)

        client = make_client(transport=httpx2.MockTransport(handle_request))
        result = client.task_instances.get_previous(
            dag_id="test_dag", task_id="test_task", logical_date=logical_date
        )

        assert isinstance(result, PreviousTIResult)
        assert result.task_instance.task_id == "test_task"
        assert result.task_instance.dag_id == "test_dag"
        assert result.task_instance.run_id == "prev_run"
        assert result.task_instance.state == "success"

    def test_get_previous_with_state_filter(self):
        """Test get_previous functionality with state filtering."""
        logical_date = datetime(2024, 1, 15, 12, 0, 0, tzinfo=timezone.utc)

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            if request.url.path == "/task-instances/previous/test_dag/test_task":
                assert request.url.params == httpx2.QueryParams(
                    logical_date=logical_date.isoformat(),
                    map_index="-1",
                    state="success",
                )
                return httpx2.Response(
                    status_code=200,
                    json={
                        "task_id": "test_task",
                        "dag_id": "test_dag",
                        "run_id": "prev_run",
                        "logical_date": "2024-01-14T12:00:00+00:00",
                        "start_date": "2024-01-14T12:05:00+00:00",
                        "end_date": "2024-01-14T12:10:00+00:00",
                        "state": "success",
                        "try_number": 1,
                        "map_index": -1,
                        "duration": 300.0,
                    },
                )
            return httpx2.Response(status_code=422)

        client = make_client(transport=httpx2.MockTransport(handle_request))
        result = client.task_instances.get_previous(
            dag_id="test_dag", task_id="test_task", logical_date=logical_date, state="success"
        )

        assert result.task_instance.state == "success"

    def test_get_previous_with_map_index_filter(self):
        """Test get_previous functionality with map_index filtering."""

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            if request.url.path == "/task-instances/previous/test_dag/test_task":
                assert request.url.params == httpx2.QueryParams(
                    map_index="0",
                )
                return httpx2.Response(
                    status_code=200,
                    json={
                        "task_id": "test_task",
                        "dag_id": "test_dag",
                        "run_id": "prev_run",
                        "logical_date": "2024-01-14T12:00:00+00:00",
                        "start_date": "2024-01-14T12:05:00+00:00",
                        "end_date": "2024-01-14T12:10:00+00:00",
                        "state": "success",
                        "try_number": 1,
                        "map_index": 0,
                        "duration": 300.0,
                    },
                )
            return httpx2.Response(status_code=422)

        client = make_client(transport=httpx2.MockTransport(handle_request))
        result = client.task_instances.get_previous(dag_id="test_dag", task_id="test_task", map_index=0)

        assert result.task_instance.map_index == 0

    def test_get_previous_not_found(self):
        """Test get_previous when no previous TI exists returns None."""

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            if request.url.path == "/task-instances/previous/test_dag/test_task":
                # Return None (null) when no previous TI found
                return httpx2.Response(status_code=200, content="null")
            return httpx2.Response(status_code=422)

        client = make_client(transport=httpx2.MockTransport(handle_request))
        result = client.task_instances.get_previous(dag_id="test_dag", task_id="test_task")

        assert isinstance(result, PreviousTIResult)
        assert result.task_instance is None


class TestVariableOperations:
    """
    Test that the VariableOperations class works as expected. While the operations are simple, it
    still catches the basic functionality of the client for variables including endpoint and
    response parsing.
    """

    def test_variable_get_success(self):
        with time_machine.travel("2023-01-01T00:00:00Z", tick=False):
            # Simulate a successful response from the server with a variable
            # ...including a validation that retry really works
            call_count = 0

            def handle_request(request: httpx2.Request) -> httpx2.Response:
                nonlocal call_count
                call_count += 1
                if call_count < 2:
                    return httpx2.Response(status_code=500, json={"detail": "Internal Server Error"})
                if request.url.path == "/variables/test_key":
                    return httpx2.Response(
                        status_code=200,
                        json={"key": "test_key", "value": "test_value"},
                    )
                return httpx2.Response(status_code=400, json={"detail": "Bad Request"})

            client = make_client(transport=httpx2.MockTransport(handle_request))
            result = client.variables.get(key="test_key")

            assert isinstance(result, VariableResponse)
            assert result.key == "test_key"
            assert result.value == "test_value"
            assert call_count == 2

    def test_variable_not_found(self, cap_structlog):
        # Simulate a 404 response from the server
        def handle_request(request: httpx2.Request) -> httpx2.Response:
            if request.url.path == "/variables/non_existent_var":
                return httpx2.Response(
                    status_code=404,
                    json={
                        "detail": {
                            "message": "Variable with key 'non_existent_var' not found",
                            "reason": "not_found",
                        }
                    },
                )
            return httpx2.Response(status_code=400, json={"detail": "Bad Request"})

        client = make_client(transport=httpx2.MockTransport(handle_request))

        with cap_structlog.at_level("debug"):
            resp = client.variables.get(key="non_existent_var")

        assert isinstance(resp, ErrorResponse)
        assert resp.error == ErrorType.VARIABLE_NOT_FOUND
        assert resp.detail == {"key": "non_existent_var"}
        # Verify the log is at debug level, not error (#52771)
        assert {"log_level": "debug", "event": "Variable not found"} in cap_structlog

    def test_variable_get_500_error(self):
        with time_machine.travel("2023-01-01T00:00:00Z", tick=False):
            # Simulate a response from the server returning a 500 error
            def handle_request(request: httpx2.Request) -> httpx2.Response:
                if request.url.path == "/variables/test_key":
                    return httpx2.Response(
                        status_code=500,
                        headers=[("content-Type", "application/json")],
                        json={
                            "reason": "internal_server_error",
                            "message": "Internal Server Error",
                        },
                    )
                return httpx2.Response(status_code=400, json={"detail": "Bad Request"})

            client = make_client(transport=httpx2.MockTransport(handle_request))
            with pytest.raises(ServerResponseError):
                client.variables.get(
                    key="test_key",
                )

    @pytest.mark.parametrize("status_code", [401, 403])
    def test_variable_get_authz_returns_permission_denied(self, status_code):
        """401/403 from the API server is reported as PERMISSION_DENIED, not raised.

        The ExecutionAPISecretsBackend uses this distinction to refuse fallback
        to a less-restrictive backend on an explicit deny.
        """

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            return httpx2.Response(status_code=status_code, json={"detail": "Forbidden"})

        client = make_client(transport=httpx2.MockTransport(handle_request))
        resp = client.variables.get(key="denied_var")
        assert isinstance(resp, ErrorResponse)
        assert resp.error == ErrorType.PERMISSION_DENIED
        assert resp.detail == {"key": "denied_var", "status_code": status_code}

    def test_variable_set_success(self):
        # Simulate a successful response from the server when putting a variable
        def handle_request(request: httpx2.Request) -> httpx2.Response:
            if request.url.path == "/variables/test_key":
                return httpx2.Response(
                    status_code=201,
                    json={"message": "Variable successfully set"},
                )
            return httpx2.Response(status_code=400, json={"detail": "Bad Request"})

        client = make_client(transport=httpx2.MockTransport(handle_request))

        result = client.variables.set(key="test_key", value="test_value", description="test_description")
        assert result == OKResponse(ok=True)

    def test_variable_delete_success(self):
        # Simulate a successful response from the server when deleting a variable
        def handle_request(request: httpx2.Request) -> httpx2.Response:
            if request.method == "DELETE" and request.url.path == "/variables/test_key":
                return httpx2.Response(
                    status_code=200,
                    json={"count": 1},
                )
            return httpx2.Response(status_code=400, json={"detail": "Bad Request"})

        client = make_client(transport=httpx2.MockTransport(handle_request))

        result = client.variables.delete(key="test_key")
        assert result == OKResponse(ok=True)


class TestXCOMOperations:
    """
    Test that the XComOperations class works as expected. While the operations are simple, it
    still catches the basic functionality of the client for xcoms including endpoint and
    response parsing.
    """

    @pytest.mark.parametrize(
        "value",
        [
            pytest.param("value1", id="string-value"),
            pytest.param({"key1": "value1"}, id="dict-value"),
            pytest.param('{"key1": "value1"}', id="dict-str-value"),
            pytest.param(["value1", "value2"], id="list-value"),
            pytest.param({"key": "test_key", "value": {"key2": "value2"}}, id="nested-dict-value"),
        ],
    )
    def test_xcom_get_success(self, value):
        with time_machine.travel("2023-01-01T00:00:00Z", tick=False):
            # Simulate a successful response from the server when getting an xcom
            # ...including a validation that retry really works
            call_count = 0

            def handle_request(request: httpx2.Request) -> httpx2.Response:
                nonlocal call_count
                call_count += 1
                if call_count < 3:
                    return httpx2.Response(status_code=500, json={"detail": "Internal Server Error"})
                if request.url.path == "/xcoms/dag_id/run_id/task_id/key":
                    return httpx2.Response(
                        status_code=201,
                        json={"key": "test_key", "value": value},
                    )
                return httpx2.Response(status_code=400, json={"detail": "Bad Request"})

            client = make_client(transport=httpx2.MockTransport(handle_request))
            result = client.xcoms.get(
                dag_id="dag_id",
                run_id="run_id",
                task_id="task_id",
                key="key",
            )
            assert isinstance(result, XComResponse)
            assert result.key == "test_key"
            assert result.value == value
            assert call_count == 3

    def test_xcom_get_success_with_map_index(self):
        # Simulate a successful response from the server when getting an xcom with map_index passed
        def handle_request(request: httpx2.Request) -> httpx2.Response:
            if (
                request.url.path == "/xcoms/dag_id/run_id/task_id/key"
                and request.url.params.get("map_index") == "2"
            ):
                return httpx2.Response(
                    status_code=201,
                    json={"key": "test_key", "value": "test_value"},
                )
            return httpx2.Response(status_code=400, json={"detail": "Bad Request"})

        client = make_client(transport=httpx2.MockTransport(handle_request))
        result = client.xcoms.get(
            dag_id="dag_id",
            run_id="run_id",
            task_id="task_id",
            key="key",
            map_index=2,
        )
        assert isinstance(result, XComResponse)
        assert result.key == "test_key"
        assert result.value == "test_value"

    def test_xcom_get_success_with_include_prior_dates(self):
        # Simulate a successful response from the server when getting an xcom with include_prior_dates passed
        def handle_request(request: httpx2.Request) -> httpx2.Response:
            if request.url.path == "/xcoms/dag_id/run_id/task_id/key" and request.url.params.get(
                "include_prior_dates"
            ):
                return httpx2.Response(
                    status_code=201,
                    json={"key": "test_key", "value": "test_value"},
                )
            return httpx2.Response(status_code=400, json={"detail": "Bad Request"})

        client = make_client(transport=httpx2.MockTransport(handle_request))
        result = client.xcoms.get(
            dag_id="dag_id",
            run_id="run_id",
            task_id="task_id",
            key="key",
            include_prior_dates=True,
        )
        assert isinstance(result, XComResponse)
        assert result.key == "test_key"
        assert result.value == "test_value"

    @pytest.mark.parametrize(
        ("kwargs", "expected_params"),
        [
            pytest.param({}, {}, id="omitted"),
            pytest.param({"map_index": None}, {}, id="none"),
            pytest.param({"map_index": -1}, {"map_index": "-1"}, id="minus-one"),
            pytest.param({"map_index": 2}, {"map_index": "2"}, id="index"),
        ],
    )
    def test_xcom_get_sends_map_index_as_given(self, kwargs, expected_params):
        requests = []

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            requests.append(request)
            return httpx2.Response(status_code=200, json={"key": "key", "value": ["a", "b"]})

        client = make_client(transport=httpx2.MockTransport(handle_request))
        result = client.xcoms.get(dag_id="dag_id", run_id="run_id", task_id="task_id", key="key", **kwargs)

        assert dict(requests[0].url.params) == expected_params
        assert result == XComResponse(key="key", value=["a", "b"])

    @pytest.mark.parametrize(
        ("slice_values", "expected"),
        [
            pytest.param(["a", "b"], XComSequenceSliceResponse(["a", "b"]), id="mapped"),
            pytest.param([], XComResponse(key="key", value=None), id="nothing"),
        ],
    )
    def test_xcom_get_follows_a_redirect_to_the_slice(self, slice_values, expected):
        requests = []

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            requests.append(request)
            if request.url.path.endswith("/slice"):
                return httpx2.Response(status_code=200, json=slice_values)
            location = request.url.copy_with(path=f"{request.url.path}/slice")
            return httpx2.Response(status_code=307, headers={"Location": str(location)})

        client = make_client(transport=httpx2.MockTransport(handle_request))
        result = client.xcoms.get(
            dag_id="dag_id", run_id="run_id", task_id="task_id", key="key", previous_iteration=True
        )

        assert result == expected
        assert [request.url.path for request in requests] == [
            "/xcoms/dag_id/run_id/task_id/key",
            "/xcoms/dag_id/run_id/task_id/key/slice",
        ]
        assert requests[1].url.params["previous_iteration"] == "true"

    def test_xcom_get_does_not_read_another_redirect_as_a_slice(self):
        def handle_request(request: httpx2.Request) -> httpx2.Response:
            if request.url.path.endswith("/slice"):
                return httpx2.Response(status_code=200, json=["a", "b"])
            location = request.url.copy_with(path="/xcoms/dag_id/run_id/other/key/slice")
            return httpx2.Response(status_code=307, headers={"Location": str(location)})

        client = make_client(transport=httpx2.MockTransport(handle_request))
        with pytest.raises(httpx2.HTTPStatusError):
            client.xcoms.get(dag_id="dag_id", run_id="run_id", task_id="task_id", key="key")

    def test_redirect_on_another_endpoint_raises(self):
        def handle_request(request: httpx2.Request) -> httpx2.Response:
            return httpx2.Response(status_code=307, headers={"Location": str(request.url)})

        client = make_client(transport=httpx2.MockTransport(handle_request))
        with pytest.raises(httpx2.HTTPStatusError):
            client.variables.get("key")

    @pytest.mark.parametrize(
        ("slice_values", "expected"),
        [
            pytest.param(["a", "b"], XComSequenceSliceResponse(["a", "b"]), id="mapped"),
            pytest.param([], XComResponse(key="key", value=None), id="nothing"),
        ],
    )
    def test_xcom_get_omitted_map_index_reads_the_slice_when_not_found(self, slice_values, expected):
        requests = []

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            requests.append(request)
            if request.url.path.endswith("/slice"):
                return httpx2.Response(status_code=200, json=slice_values)
            return httpx2.Response(
                status_code=404,
                headers=MAP_INDEX_UNRESOLVED_SERVER_HEADERS,
                json={"detail": {"reason": "not_found", "message": "XCom not found"}},
            )

        client = make_client(transport=httpx2.MockTransport(handle_request))
        result = client.xcoms.get(dag_id="dag_id", run_id="run_id", task_id="task_id", key="key")

        assert result == expected
        assert [request.url.path for request in requests] == [
            "/xcoms/dag_id/run_id/task_id/key",
            "/xcoms/dag_id/run_id/task_id/key/slice",
        ]

    def test_xcom_get_omitted_map_index_raises_when_the_slice_fails(self):
        def handle_request(request: httpx2.Request) -> httpx2.Response:
            if request.url.path.endswith("/slice"):
                return httpx2.Response(status_code=403, json={"detail": "Forbidden"})
            return httpx2.Response(
                status_code=404,
                headers=MAP_INDEX_UNRESOLVED_SERVER_HEADERS,
                json={"detail": {"reason": "not_found", "message": "XCom not found"}},
            )

        client = make_client(transport=httpx2.MockTransport(handle_request))
        with pytest.raises(ServerResponseError) as ctx:
            client.xcoms.get(dag_id="dag_id", run_id="run_id", task_id="task_id", key="key")

        assert ctx.value.response.status_code == 403

    @pytest.mark.parametrize(
        ("kwargs", "headers"),
        [
            pytest.param({"map_index": -1}, {}, id="explicit-map-index"),
            pytest.param({"include_prior_dates": True}, {}, id="prior-dates"),
            pytest.param({}, {"Airflow-API-Version": "2027-02-28"}, id="server-resolves-map-index"),
            pytest.param({"region_id": uuid7()}, {}, id="region-id"),
            pytest.param({"region_index": 0}, {}, id="region-index"),
        ],
    )
    def test_xcom_get_does_not_read_the_slice(self, kwargs, headers):
        requests = []

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            requests.append(request)
            return httpx2.Response(
                status_code=404,
                headers=headers,
                json={"detail": {"reason": "not_found", "message": "XCom not found"}},
            )

        client = make_client(transport=httpx2.MockTransport(handle_request))
        result = client.xcoms.get(dag_id="dag_id", run_id="run_id", task_id="task_id", key="key", **kwargs)

        assert result == XComResponse(key="key", value=None)
        assert len(requests) == 1

    @pytest.mark.parametrize("status_code", [200, 400, 404])
    @pytest.mark.parametrize(
        "region", [{"region_index": 1}, {"region_id": uuid6.uuid7()}], ids=["region-index", "region-id"]
    )
    def test_xcom_get_refuses_the_answer_of_a_server_older_than_the_region_params(self, region, status_code):
        """Such a server ignores the region and answers from the reader's own pass, found or not."""

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            return httpx2.Response(
                status_code=status_code,
                headers={"Airflow-API-Version": "2026-12-01"},
                json={
                    "key": "key",
                    "value": "the reader's own pass",
                    "detail": "A loop producer requires an explicit scope",
                },
            )

        client = make_client(transport=httpx2.MockTransport(handle_request))

        with pytest.raises(RuntimeError, match="2026-12-01, which ignores the loop region"):
            client.xcoms.get(dag_id="dag_id", run_id="run_id", task_id="task_id", key="key", **region)

    @pytest.mark.parametrize("status_code", [401, 403, 409, 500])
    def test_xcom_get_raises_other_errors_of_an_older_server_as_they_are(self, status_code):
        """Not allowed, a conflict, a server error: none says the region was ignored, and none goes away with an upgrade."""

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            return httpx2.Response(
                status_code=status_code,
                headers={"Airflow-API-Version": "2026-12-01"},
                json={"detail": "refused for another reason"},
            )

        client = make_client(transport=httpx2.MockTransport(handle_request))

        with pytest.raises(ServerResponseError) as raised:
            client.xcoms.get(dag_id="dag_id", run_id="run_id", task_id="task_id", key="key", region_index=1)

        assert raised.value.response.status_code == status_code

    @pytest.mark.parametrize(
        ("kwargs", "headers"),
        [
            pytest.param({"region_index": 1}, {"Airflow-API-Version": "2027-02-28"}, id="region-new-server"),
            pytest.param({"region_index": 1}, {}, id="region-no-version-header"),
            pytest.param({}, {"Airflow-API-Version": "2026-12-01"}, id="no-region-old-server"),
        ],
    )
    def test_xcom_get_takes_the_answer_when_no_region_was_ignored(self, kwargs, headers):
        def handle_request(request: httpx2.Request) -> httpx2.Response:
            return httpx2.Response(status_code=200, headers=headers, json={"key": "key", "value": "v"})

        client = make_client(transport=httpx2.MockTransport(handle_request))
        result = client.xcoms.get(dag_id="dag_id", run_id="run_id", task_id="task_id", key="key", **kwargs)

        assert result == XComResponse(key="key", value="v")

    def test_xcom_get_500_error(self):
        with time_machine.travel("2023-01-01T00:00:00Z", tick=False):
            # Simulate a successful response from the server returning a 500 error
            def handle_request(request: httpx2.Request) -> httpx2.Response:
                if request.url.path == "/xcoms/dag_id/run_id/task_id/key":
                    return httpx2.Response(
                        status_code=500,
                        headers=[("content-Type", "application/json")],
                        json={
                            "reason": "invalid_format",
                            "message": "XCom value is not a valid JSON",
                        },
                    )
                return httpx2.Response(status_code=400, json={"detail": "Bad Request"})

            client = make_client(transport=httpx2.MockTransport(handle_request))
            with pytest.raises(ServerResponseError):
                client.xcoms.get(
                    dag_id="dag_id",
                    run_id="run_id",
                    task_id="task_id",
                    key="key",
                )

    def test_xcom_get_404_returns_none_value(self):
        def handle_request(request: httpx2.Request) -> httpx2.Response:
            if request.url.path == "/xcoms/dag_id/run_id/task_id/key":
                return httpx2.Response(
                    status_code=404,
                    json={"detail": {"reason": "not_found", "message": "XCom not found"}},
                )
            if request.url.path == "/xcoms/dag_id/run_id/task_id/key/slice":
                return httpx2.Response(status_code=200, json=[])
            return httpx2.Response(status_code=400, json={"detail": "Bad Request"})

        client = make_client(transport=httpx2.MockTransport(handle_request))

        result = client.xcoms.get(
            dag_id="dag_id",
            run_id="run_id",
            task_id="task_id",
            key="key",
        )

        assert result == XComResponse(key="key", value=None)

    def test_xcom_get_sequence_item_404_returns_not_found_error(self):
        def handle_request(request: httpx2.Request) -> httpx2.Response:
            if request.url.path == "/xcoms/dag_id/run_id/task_id/key/item/2":
                return httpx2.Response(
                    status_code=404,
                    json={"detail": {"reason": "not_found", "message": "XCom not found"}},
                )
            return httpx2.Response(status_code=400, json={"detail": "Bad Request"})

        client = make_client(transport=httpx2.MockTransport(handle_request))

        result = client.xcoms.get_sequence_item(
            dag_id="dag_id",
            run_id="run_id",
            task_id="task_id",
            key="key",
            offset=2,
        )

        assert result == ErrorResponse(
            error=ErrorType.XCOM_NOT_FOUND,
            detail={
                "dag_id": "dag_id",
                "run_id": "run_id",
                "task_id": "task_id",
                "key": "key",
                "offset": 2,
            },
        )

    @pytest.mark.parametrize(
        "values",
        [
            pytest.param("value1", id="string-value"),
            pytest.param({"key1": "value1"}, id="dict-value"),
            pytest.param(["value1", "value2"], id="list-value"),
            pytest.param({"key": "test_key", "value": {"key2": "value2"}}, id="nested-dict-value"),
        ],
    )
    def test_xcom_set_success(self, values):
        # Simulate a successful response from the server when setting an xcom
        def handle_request(request: httpx2.Request) -> httpx2.Response:
            if request.url.path == "/xcoms/dag_id/run_id/task_id/key":
                assert json.loads(request.read()) == values
                return httpx2.Response(
                    status_code=201,
                    json={"message": "XCom successfully set"},
                )
            return httpx2.Response(status_code=400, json={"detail": "Bad Request"})

        client = make_client(transport=httpx2.MockTransport(handle_request))
        result = client.xcoms.set(
            dag_id="dag_id",
            run_id="run_id",
            task_id="task_id",
            key="key",
            value=values,
        )
        assert result == OKResponse(ok=True)

    def test_xcom_set_with_map_index(self):
        # Simulate a successful response from the server when setting an xcom with map_index passed
        def handle_request(request: httpx2.Request) -> httpx2.Response:
            if (
                request.url.path == "/xcoms/dag_id/run_id/task_id/key"
                and request.url.params.get("map_index") == "2"
            ):
                assert json.loads(request.read()) == "value1"
                return httpx2.Response(
                    status_code=201,
                    json={"message": "XCom successfully set"},
                )
            return httpx2.Response(status_code=400, json={"detail": "Bad Request"})

        client = make_client(transport=httpx2.MockTransport(handle_request))
        result = client.xcoms.set(
            dag_id="dag_id",
            run_id="run_id",
            task_id="task_id",
            key="key",
            value="value1",
            map_index=2,
        )
        assert result == OKResponse(ok=True)

    def test_xcom_set_with_mapped_length(self):
        # Simulate a successful response from the server when setting an xcom with mapped_length
        def handle_request(request: httpx2.Request) -> httpx2.Response:
            if (
                request.url.path == "/xcoms/dag_id/run_id/task_id/key"
                and request.url.params.get("map_index") == "2"
                and request.url.params.get("mapped_length") == "3"
            ):
                assert json.loads(request.read()) == "value1"
                return httpx2.Response(
                    status_code=201,
                    json={"message": "XCom successfully set"},
                )
            return httpx2.Response(status_code=400, json={"detail": "Bad Request"})

        client = make_client(transport=httpx2.MockTransport(handle_request))
        result = client.xcoms.set(
            dag_id="dag_id",
            run_id="run_id",
            task_id="task_id",
            key="key",
            value="value1",
            map_index=2,
            mapped_length=3,
        )
        assert result == OKResponse(ok=True)


class TestConnectionOperations:
    """
    Test that the TestConnectionOperations class works as expected. While the operations are simple, it
    still catches the basic functionality of the client for connections including endpoint and
    response parsing.
    """

    def test_connection_get_success(self):
        # Simulate a successful response from the server with a connection
        def handle_request(request: httpx2.Request) -> httpx2.Response:
            if request.url.path == "/connections/test_conn":
                return httpx2.Response(
                    status_code=200,
                    json={
                        "conn_id": "test_conn",
                        "conn_type": "mysql",
                        "host": None,
                        "schema": None,
                        "login": None,
                        "password": None,
                        "port": None,
                        "extra": None,
                    },
                )
            return httpx2.Response(status_code=400, json={"detail": "Bad Request"})

        client = make_client(transport=httpx2.MockTransport(handle_request))
        result = client.connections.get(conn_id="test_conn")

        assert isinstance(result, ConnectionResponse)
        assert result.conn_id == "test_conn"
        assert result.conn_type == "mysql"

    def test_connection_get_404_not_found(self):
        # Simulate a successful response from the server with a connection
        def handle_request(request: httpx2.Request) -> httpx2.Response:
            if request.url.path == "/connections/test_conn":
                return httpx2.Response(
                    status_code=404,
                    json={
                        "reason": "not_found",
                        "message": "Connection with ID test_conn not found",
                    },
                )
            return httpx2.Response(status_code=400, json={"detail": "Bad Request"})

        client = make_client(transport=httpx2.MockTransport(handle_request))
        result = client.connections.get(conn_id="test_conn")

        assert isinstance(result, ErrorResponse)
        assert result.error == ErrorType.CONNECTION_NOT_FOUND

    def test_connection_get_url_encodes_conn_id(self):
        requests_seen = []

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            requests_seen.append(request)
            return httpx2.Response(
                status_code=200,
                json={
                    "conn_id": "dev/my_conn",
                    "conn_type": "http",
                    "host": None,
                    "schema": None,
                    "login": None,
                    "password": None,
                    "port": None,
                    "extra": None,
                },
            )

        client = make_client(transport=httpx2.MockTransport(handle_request))
        result = client.connections.get(conn_id="dev/my_conn")

        assert isinstance(result, ConnectionResponse)
        assert requests_seen[0].url.raw_path == b"/connections/dev%2Fmy_conn"

    @pytest.mark.parametrize("status_code", [401, 403])
    def test_connection_get_authz_returns_permission_denied(self, status_code):
        """401/403 from the API server is reported as PERMISSION_DENIED, not raised."""

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            return httpx2.Response(status_code=status_code, json={"detail": "Forbidden"})

        client = make_client(transport=httpx2.MockTransport(handle_request))
        result = client.connections.get(conn_id="denied_conn")
        assert isinstance(result, ErrorResponse)
        assert result.error == ErrorType.PERMISSION_DENIED
        assert result.detail == {"conn_id": "denied_conn", "status_code": status_code}


class TestAssetEventOperations:
    @pytest.mark.parametrize(
        "request_params",
        [
            ({"name": "this_asset", "uri": "s3://bucket/key"}),
            ({"alias_name": "this_asset_alias"}),
        ],
    )
    @pytest.mark.parametrize(
        ("created_dagruns", "expected_created_dagruns"),
        [
            pytest.param([], 0, id="without-created-dagrun"),
            pytest.param(
                [
                    {
                        "dag_id": "created_dag",
                        "run_id": "queued_run",
                        "logical_date": "2023-01-01T00:00:00Z",
                        "start_date": None,
                        "end_date": None,
                        "state": "queued",
                        "data_interval_start": None,
                        "data_interval_end": None,
                        "partition_key": None,
                    }
                ],
                1,
                id="queued-created-dagrun-without-start-date",
            ),
        ],
    )
    def test_by_name_get_success(self, request_params, created_dagruns, expected_created_dagruns):
        def handle_request(request: httpx2.Request) -> httpx2.Response:
            params = request.url.params
            if request.url.path == "/asset-events/by-asset":
                assert params.get("name") == request_params.get("name")
                assert params.get("uri") == request_params.get("uri")
            elif request.url.path == "/asset-events/by-asset-alias":
                assert params.get("name") == request_params.get("alias_name")
            else:
                return httpx2.Response(status_code=400, json={"detail": "Bad Request"})

            return httpx2.Response(
                status_code=200,
                json={
                    "asset_events": [
                        {
                            "id": 1,
                            "asset": {
                                "name": "this_asset",
                                "uri": "s3://bucket/key",
                                "group": "asset",
                            },
                            "created_dagruns": created_dagruns,
                            "timestamp": "2023-01-01T00:00:00Z",
                        }
                    ]
                },
            )

        client = make_client(transport=httpx2.MockTransport(handle_request))
        result = client.asset_events.get(**request_params)

        assert isinstance(result, AssetEventsResponse)
        assert len(result.asset_events) == 1
        assert result.asset_events[0].asset.name == "this_asset"
        assert result.asset_events[0].asset.uri == "s3://bucket/key"
        assert len(result.asset_events[0].created_dagruns) == expected_created_dagruns
        if expected_created_dagruns:
            assert result.asset_events[0].created_dagruns[0].start_date is None

    def test_partition_key_exact_match_param_passed(self):
        def handle_request(request: httpx2.Request) -> httpx2.Response:
            params = request.url.params
            assert params.get("partition_key") == "2024-01-01"
            assert "partition_key_regexp_pattern" not in params
            return httpx2.Response(
                status_code=200,
                json={
                    "asset_events": [
                        {
                            "id": 1,
                            "asset": {
                                "name": "this_asset",
                                "uri": "s3://bucket/key",
                                "group": "asset",
                            },
                            "created_dagruns": [],
                            "timestamp": "2023-01-01T00:00:00Z",
                            "partition_key": "2024-01-01",
                        }
                    ]
                },
            )

        client = make_client(httpx2.MockTransport(handle_request))
        result = client.asset_events.get(name="this_asset", partition_key="2024-01-01")

        assert isinstance(result, AssetEventsResponse)
        assert len(result.asset_events) == 1

    def test_partition_key_regexp_pattern_param_passed(self):
        def handle_request(request: httpx2.Request) -> httpx2.Response:
            params = request.url.params
            assert params.get("partition_key_regexp_pattern") == "^2024-01-"
            assert "partition_key" not in params
            return httpx2.Response(
                status_code=200,
                json={"asset_events": []},
            )

        client = make_client(httpx2.MockTransport(handle_request))
        result = client.asset_events.get(name="this_asset", partition_key_regexp_pattern="^2024-01-")

        assert isinstance(result, AssetEventsResponse)
        assert len(result.asset_events) == 0

    def test_partition_key_regexp_pattern_with_other_params(self):
        def handle_request(request: httpx2.Request) -> httpx2.Response:
            params = request.url.params
            assert params.get("partition_key_regexp_pattern") == r"^us\|2024-.*"
            assert "partition_key" not in params
            assert params.get("after") == "2023-06-01T00:00:00+00:00"
            assert params.get("limit") == "5"
            assert params.get("ascending") == "false"
            return httpx2.Response(
                status_code=200,
                json={"asset_events": []},
            )

        client = make_client(httpx2.MockTransport(handle_request))
        result = client.asset_events.get(
            name="this_asset",
            partition_key_regexp_pattern=r"^us\|2024-.*",
            after=datetime(2023, 6, 1, tzinfo=UTC),
            limit=5,
            ascending=False,
        )

        assert isinstance(result, AssetEventsResponse)
        assert len(result.asset_events) == 0

    def test_partition_key_with_alias(self):
        def handle_request(request: httpx2.Request) -> httpx2.Response:
            assert request.url.path == "/asset-events/by-asset-alias"
            params = request.url.params
            assert params.get("name") == "my_alias"
            assert params.get("partition_key") == "us-east|2024-01-01"
            assert "partition_key_regexp_pattern" not in params
            return httpx2.Response(
                status_code=200,
                json={"asset_events": []},
            )

        client = make_client(httpx2.MockTransport(handle_request))
        result = client.asset_events.get(alias_name="my_alias", partition_key="us-east|2024-01-01")

        assert isinstance(result, AssetEventsResponse)
        assert len(result.asset_events) == 0

    def test_extra_dict_param_passed(self):
        def handle_request(request: httpx2.Request) -> httpx2.Response:
            params = request.url.params
            extra_pairs = [v for k, v in params.multi_items() if k == "extra"]
            assert sorted(extra_pairs) == sorted(["region=us", "env=prod"])
            return httpx2.Response(
                status_code=200,
                json={
                    "asset_events": [
                        {
                            "id": 1,
                            "asset": {"name": "a", "uri": "s3://b", "group": "asset"},
                            "created_dagruns": [],
                            "timestamp": "2023-01-01T00:00:00Z",
                        }
                    ]
                },
            )

        client = make_client(transport=httpx2.MockTransport(handle_request))
        result = client.asset_events.get(name="a", uri="s3://b", extra={"region": "us", "env": "prod"})
        assert isinstance(result, AssetEventsResponse)
        assert len(result.asset_events) == 1

    def test_extra_dict_with_alias(self):
        def handle_request(request: httpx2.Request) -> httpx2.Response:
            params = request.url.params
            assert request.url.path == "/asset-events/by-asset-alias"
            extra_pairs = [v for k, v in params.multi_items() if k == "extra"]
            assert extra_pairs == ["env=prod"]
            return httpx2.Response(
                status_code=200,
                json={
                    "asset_events": [
                        {
                            "id": 1,
                            "asset": {"name": "a", "uri": "s3://b", "group": "asset"},
                            "created_dagruns": [],
                            "timestamp": "2023-01-01T00:00:00Z",
                        }
                    ]
                },
            )

        client = make_client(transport=httpx2.MockTransport(handle_request))
        result = client.asset_events.get(alias_name="my_alias", extra={"env": "prod"})
        assert isinstance(result, AssetEventsResponse)
        assert len(result.asset_events) == 1

    def test_extra_none_not_sent(self):
        def handle_request(request: httpx2.Request) -> httpx2.Response:
            params = request.url.params
            assert "extra" not in params
            return httpx2.Response(
                status_code=200,
                json={"asset_events": []},
            )

        client = make_client(transport=httpx2.MockTransport(handle_request))
        result = client.asset_events.get(name="a", uri="s3://b")
        assert isinstance(result, AssetEventsResponse)


class TestAssetOperations:
    @pytest.mark.parametrize(
        "request_params",
        [
            ({"name": "this_asset"}),
            ({"uri": "s3://bucket/key"}),
        ],
    )
    def test_by_name_get_success(self, request_params):
        def handle_request(request: httpx2.Request) -> httpx2.Response:
            if request.url.path in ("/assets/by-name", "/assets/by-uri"):
                return httpx2.Response(
                    status_code=200,
                    json={
                        "name": "this_asset",
                        "uri": "s3://bucket/key",
                        "group": "asset",
                        "extra": {"foo": "bar"},
                    },
                )
            return httpx2.Response(status_code=400, json={"detail": "Bad Request"})

        client = make_client(transport=httpx2.MockTransport(handle_request))
        result = client.assets.get(**request_params)

        assert isinstance(result, AssetResponse)
        assert result.name == "this_asset"
        assert result.uri == "s3://bucket/key"

    @pytest.mark.parametrize(
        "request_params",
        [
            ({"name": "this_asset"}),
            ({"uri": "s3://bucket/key"}),
        ],
    )
    def test_by_name_get_404_not_found(self, request_params):
        def handle_request(request: httpx2.Request) -> httpx2.Response:
            if request.url.path in ("/assets/by-name", "/assets/by-uri"):
                return httpx2.Response(
                    status_code=404,
                    json={
                        "detail": {
                            "message": "Asset with name non_existent not found",
                            "reason": "not_found",
                        }
                    },
                )
            return httpx2.Response(status_code=400, json={"detail": "Bad Request"})

        client = make_client(transport=httpx2.MockTransport(handle_request))
        result = client.assets.get(**request_params)

        assert isinstance(result, ErrorResponse)
        assert result.error == ErrorType.ASSET_NOT_FOUND

    def test_get_by_alias_returns_list(self):
        def handle_request(request: httpx2.Request) -> httpx2.Response:
            assert request.url.path == "/assets/by-alias"
            assert request.url.params["alias_name"] == "my_alias"
            return httpx2.Response(
                status_code=200,
                json=[
                    {"name": "asset_a", "uri": "s3://bucket/a", "group": "asset", "extra": {}},
                    {"name": "asset_b", "uri": "s3://bucket/b", "group": "asset", "extra": {}},
                ],
            )

        client = make_client(transport=httpx2.MockTransport(handle_request))
        result = client.assets.get_by_alias("my_alias")

        assert isinstance(result, AssetsByAliasResult)
        assert len(result.assets) == 2
        assert isinstance(result.assets[0], AssetResponse)
        assert isinstance(result.assets[1], AssetResponse)
        assert result.assets[0].name == "asset_a"
        assert result.assets[1].name == "asset_b"

    def test_get_by_alias_returns_empty_for_unknown_alias(self):
        def handle_request(request: httpx2.Request) -> httpx2.Response:
            return httpx2.Response(status_code=200, json=[])

        client = make_client(transport=httpx2.MockTransport(handle_request))
        result = client.assets.get_by_alias("unknown_alias")

        assert result.assets == []


class TestDagRunOperations:
    def test_trigger(self):
        # Simulate a successful response from the server when triggering a dag run
        def handle_request(request: httpx2.Request) -> httpx2.Response:
            if request.url.path == "/dag-runs/test_trigger/test_run_id":
                actual_body = json.loads(request.read())
                assert actual_body["logical_date"] == "2025-01-01T00:00:00Z"
                assert actual_body["conf"] == {}

                # Since the value for `reset_dag_run` is default, it should not be present in the request body
                assert "reset_dag_run" not in actual_body
                return httpx2.Response(status_code=204)
            return httpx2.Response(status_code=400, json={"detail": "Bad Request"})

        client = make_client(transport=httpx2.MockTransport(handle_request))
        result = client.dag_runs.trigger(
            dag_id="test_trigger",
            run_id="test_run_id",
            logical_date=timezone.datetime(2025, 1, 1),
            run_after=timezone.datetime(2025, 1, 2),
        )

        assert result == OKResponse(ok=True)

    def test_trigger_conflict(self):
        """Test that if the dag run already exists, the client returns an error when default reset_dag_run=False"""

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            if request.url.path == "/dag-runs/test_trigger_conflict/test_run_id":
                return httpx2.Response(
                    status_code=409,
                    json={
                        "detail": {
                            "reason": "already_exists",
                            "message": "A Dag Run already exists for Dag test_trigger_conflict with run id test_run_id",
                        }
                    },
                )
            return httpx2.Response(status_code=422)

        client = make_client(transport=httpx2.MockTransport(handle_request))
        result = client.dag_runs.trigger(dag_id="test_trigger_conflict", run_id="test_run_id")

        assert result == ErrorResponse(error=ErrorType.DAGRUN_ALREADY_EXISTS)

    def test_trigger_conflict_reset_dag_run(self):
        """Test that if dag run already exists and reset_dag_run=True, the client clears the dag run"""

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            if request.url.path == "/dag-runs/test_trigger_conflict_reset/test_run_id":
                return httpx2.Response(
                    status_code=409,
                    json={
                        "detail": {
                            "reason": "already_exists",
                            "message": "A Dag Run already exists for Dag test_trigger_conflict with run id test_run_id",
                        }
                    },
                )
            if request.url.path == "/dag-runs/test_trigger_conflict_reset/test_run_id/clear":
                return httpx2.Response(status_code=204)
            return httpx2.Response(status_code=422)

        client = make_client(transport=httpx2.MockTransport(handle_request))
        result = client.dag_runs.trigger(
            dag_id="test_trigger_conflict_reset",
            run_id="test_run_id",
            reset_dag_run=True,
        )

        assert result == OKResponse(ok=True)

    def test_clear(self):
        """Test that the client can clear a dag run"""

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            if request.url.path == "/dag-runs/test_clear/test_run_id/clear":
                return httpx2.Response(status_code=204)
            return httpx2.Response(status_code=422)

        client = make_client(transport=httpx2.MockTransport(handle_request))
        result = client.dag_runs.clear(dag_id="test_clear", run_id="test_run_id")

        assert result == OKResponse(ok=True)

    def test_get_state(self):
        """Test that the client can get the state of a dag run"""

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            if request.url.path == "/dag-runs/test_state/test_run_id/state":
                return httpx2.Response(
                    status_code=200,
                    json={"state": "running"},
                )
            return httpx2.Response(status_code=422)

        client = make_client(transport=httpx2.MockTransport(handle_request))
        result = client.dag_runs.get_state(dag_id="test_state", run_id="test_run_id")

        assert result == DagRunStateResponse(state=DagRunState.RUNNING)

    def test_get_count_basic(self):
        def handle_request(request: httpx2.Request) -> httpx2.Response:
            if request.url.path == "/dag-runs/count":
                assert request.url.params["dag_id"] == "test_dag"
                return httpx2.Response(status_code=200, json=1)
            return httpx2.Response(status_code=422)

        client = make_client(transport=httpx2.MockTransport(handle_request))
        result = client.dag_runs.get_count(dag_id="test_dag")
        assert result.count == 1

    def test_get_count_with_states(self):
        def handle_request(request: httpx2.Request) -> httpx2.Response:
            if request.url.path == "/dag-runs/count":
                assert request.url.params["dag_id"] == "test_dag"
                assert request.url.params.get_list("states") == ["success", "failed"]
                return httpx2.Response(status_code=200, json=2)
            return httpx2.Response(status_code=422)

        client = make_client(transport=httpx2.MockTransport(handle_request))
        result = client.dag_runs.get_count(dag_id="test_dag", states=["success", "failed"])
        assert result.count == 2

    def test_get_count_with_logical_dates(self):
        logical_dates = [timezone.datetime(2025, 1, 1), timezone.datetime(2025, 1, 2)]
        logical_dates_str = [d.isoformat() for d in logical_dates]

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            if request.url.path == "/dag-runs/count":
                assert request.url.params["dag_id"] == "test_dag"
                assert request.url.params.get_list("logical_dates") == logical_dates_str
                return httpx2.Response(status_code=200, json=2)
            return httpx2.Response(status_code=422)

        client = make_client(transport=httpx2.MockTransport(handle_request))
        result = client.dag_runs.get_count(
            dag_id="test_dag", logical_dates=[timezone.datetime(2025, 1, 1), timezone.datetime(2025, 1, 2)]
        )
        assert result.count == 2

    def test_get_count_with_run_ids(self):
        def handle_request(request: httpx2.Request) -> httpx2.Response:
            if request.url.path == "/dag-runs/count":
                assert request.url.params["dag_id"] == "test_dag"
                assert request.url.params.get_list("run_ids") == ["run1", "run2"]
                return httpx2.Response(status_code=200, json=2)
            return httpx2.Response(status_code=422)

        client = make_client(transport=httpx2.MockTransport(handle_request))
        result = client.dag_runs.get_count(dag_id="test_dag", run_ids=["run1", "run2"])
        assert result.count == 2

    def test_get_previous_basic(self):
        """Test basic get_previous functionality with dag_id and logical_date."""
        logical_date = datetime(2024, 1, 15, 12, 0, 0, tzinfo=timezone.utc)

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            if request.url.path == "/dag-runs/previous":
                assert request.url.params == httpx2.QueryParams(
                    dag_id="test_dag",
                    logical_date=logical_date.isoformat(),
                )
                # Return complete DagRun data
                return httpx2.Response(
                    status_code=200,
                    json={
                        "dag_id": "test_dag",
                        "run_id": "prev_run",
                        "logical_date": "2024-01-14T12:00:00+00:00",
                        "start_date": "2024-01-14T12:05:00+00:00",
                        "run_after": "2024-01-14T12:00:00+00:00",
                        "run_type": "scheduled",
                        "state": "success",
                        "consumed_asset_events": [],
                        "data_interval_start": None,
                        "data_interval_end": None,
                        "end_date": None,
                        "partition_key": None,
                    },
                )
            return httpx2.Response(status_code=422)

        client = make_client(transport=httpx2.MockTransport(handle_request))
        result = client.dag_runs.get_previous(dag_id="test_dag", logical_date=logical_date)

        assert isinstance(result, PreviousDagRunResult)
        assert result.dag_run.dag_id == "test_dag"
        assert result.dag_run.run_id == "prev_run"
        assert result.dag_run.state == "success"

    def test_get_previous_with_state_filter(self):
        """Test get_previous functionality with state filtering."""
        logical_date = datetime(2024, 1, 15, 12, 0, 0, tzinfo=timezone.utc)

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            if request.url.path == "/dag-runs/previous":
                assert request.url.params == httpx2.QueryParams(
                    dag_id="test_dag",
                    logical_date=logical_date.isoformat(),
                    state="success",
                )
                # Return complete DagRun data
                return httpx2.Response(
                    status_code=200,
                    json={
                        "dag_id": "test_dag",
                        "run_id": "prev_success_run",
                        "logical_date": "2024-01-14T12:00:00+00:00",
                        "start_date": "2024-01-14T12:05:00+00:00",
                        "run_after": "2024-01-14T12:00:00+00:00",
                        "run_type": "scheduled",
                        "state": "success",
                        "consumed_asset_events": [],
                        "data_interval_start": None,
                        "data_interval_end": None,
                        "end_date": None,
                        "partition_key": None,
                    },
                )
            return httpx2.Response(status_code=422)

        client = make_client(transport=httpx2.MockTransport(handle_request))
        result = client.dag_runs.get_previous(dag_id="test_dag", logical_date=logical_date, state="success")

        assert isinstance(result, PreviousDagRunResult)
        assert result.dag_run.dag_id == "test_dag"
        assert result.dag_run.run_id == "prev_success_run"
        assert result.dag_run.state == "success"

    def test_get_previous_not_found(self):
        """Test get_previous when no previous Dag run exists returns None."""
        logical_date = datetime(2024, 1, 15, 12, 0, 0, tzinfo=timezone.utc)

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            if request.url.path == "/dag-runs/previous":
                assert request.url.params == httpx2.QueryParams(
                    dag_id="test_dag",
                    logical_date=logical_date.isoformat(),
                )
                # Return None (null) when no previous Dag run found
                return httpx2.Response(status_code=200, content="null")
            return httpx2.Response(status_code=422)

        client = make_client(transport=httpx2.MockTransport(handle_request))
        result = client.dag_runs.get_previous(dag_id="test_dag", logical_date=logical_date)

        assert isinstance(result, PreviousDagRunResult)
        assert result.dag_run is None


class TestTaskRescheduleOperations:
    def test_get_start_date(self):
        """Test that the client can get the start date of a task reschedule"""
        ti_id = uuid6.uuid7()

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            if request.url.path == f"/task-reschedules/{ti_id}/start_date":
                assert request.url.params.get("try_number") == "1"

                return httpx2.Response(
                    status_code=200,
                    json="2024-01-01T00:00:00Z",
                )
            return httpx2.Response(status_code=422)

        client = make_client(transport=httpx2.MockTransport(handle_request))
        result = client.task_instances.get_reschedule_start_date(id=ti_id, try_number=1)

        assert isinstance(result, TaskRescheduleStartDate)
        assert result.start_date == datetime(2024, 1, 1, 0, 0, 0, tzinfo=timezone.utc)


class TestHITLOperations:
    def test_add_response(self) -> None:
        ti_id = uuid7()

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            if request.url.path in (f"/hitlDetails/{ti_id}"):
                return httpx2.Response(
                    status_code=201,
                    json={
                        "ti_id": str(ti_id),
                        "options": ["Approval", "Reject"],
                        "subject": "This is subject",
                        "body": "This is body",
                        "defaults": ["Approval"],
                        "params": None,
                        "multiple": False,
                    },
                )
            return httpx2.Response(status_code=400, json={"detail": "Bad Request"})

        client = make_client(transport=httpx2.MockTransport(handle_request))
        result = client.hitl.add_response(
            ti_id=ti_id,
            options=["Approval", "Reject"],
            subject="This is subject",
            body="This is body",
            defaults=["Approval"],
            params=None,
            multiple=False,
        )
        assert isinstance(result, HITLDetailRequest)
        assert result.ti_id == ti_id
        assert result.options == ["Approval", "Reject"]
        assert result.subject == "This is subject"
        assert result.body == "This is body"
        assert result.defaults == ["Approval"]
        assert result.params is None
        assert result.multiple is False
        assert result.assigned_users is None

    def test_add_response_retries_with_the_same_idempotency_key(self) -> None:
        ti_id = uuid7()
        keys: list[str] = []

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            keys.append(request.headers["Idempotency-Key"])
            if len(keys) == 1:
                return httpx2.Response(status_code=500, json={"detail": "Internal Server Error"})
            return httpx2.Response(
                status_code=201, json={"ti_id": str(ti_id), "options": ["Approve"], "subject": "Ship it?"}
            )

        client = make_client(transport=httpx2.MockTransport(handle_request))
        with time_machine.travel("2023-01-01T00:00:00Z", tick=False):
            client.hitl.add_response(ti_id=ti_id, options=["Approve"], subject="Ship it?")
            client.hitl.add_response(ti_id=ti_id, options=["Approve"], subject="Ship it?")

        first_attempt, retry, next_request = keys
        assert retry == first_attempt
        assert next_request != first_attempt

    def test_update_response(self, time_machine: TimeMachineFixture) -> None:
        time_machine.move_to(datetime(2025, 7, 3, 0, 0, 0))
        ti_id = uuid7()

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            if request.url.path in (f"/hitlDetails/{ti_id}"):
                return httpx2.Response(
                    status_code=200,
                    json={
                        "chosen_options": ["Approval"],
                        "params_input": {},
                        "responded_by_user": {"id": "admin", "name": "admin"},
                        "response_received": True,
                        "responded_at": "2025-07-03T00:00:00Z",
                    },
                )
            return httpx2.Response(status_code=400, json={"detail": "Bad Request"})

        client = make_client(transport=httpx2.MockTransport(handle_request))
        result = client.hitl.update_response(
            ti_id=ti_id,
            chosen_options=["Approve"],
            params_input={},
        )
        assert isinstance(result, HITLDetailResponse)
        assert result.response_received is True
        assert result.chosen_options == ["Approval"]
        assert result.params_input == {}
        assert result.responded_by_user == HITLUser(id="admin", name="admin")
        assert result.responded_at == timezone.datetime(2025, 7, 3, 0, 0, 0)

    def test_get_detail_response(self, time_machine: TimeMachineFixture) -> None:
        time_machine.move_to(datetime(2025, 7, 3, 0, 0, 0))
        ti_id = uuid7()

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            if request.url.path in (f"/hitlDetails/{ti_id}"):
                return httpx2.Response(
                    status_code=200,
                    json={
                        "chosen_options": ["Approval"],
                        "params_input": {},
                        "responded_by_user": {"id": "admin", "name": "admin"},
                        "response_received": True,
                        "responded_at": "2025-07-03T00:00:00Z",
                    },
                )
            return httpx2.Response(status_code=400, json={"detail": "Bad Request"})

        client = make_client(transport=httpx2.MockTransport(handle_request))
        result = client.hitl.get_detail_response(ti_id=ti_id)
        assert isinstance(result, HITLDetailResponse)
        assert result.response_received is True
        assert result.chosen_options == ["Approval"]
        assert result.params_input == {}
        assert result.responded_by_user == HITLUser(id="admin", name="admin")
        assert result.responded_at == timezone.datetime(2025, 7, 3, 0, 0, 0)


class TestSSLContextCaching:
    @pytest.fixture(autouse=True)
    def clear_ssl_context_cache(self):
        Client._get_ssl_context_cached.cache_clear()
        yield
        Client._get_ssl_context_cached.cache_clear()

    def test_cache_hit_on_same_parameters(self, ca_file):
        ctx1 = Client._get_ssl_context_cached(ca_file, None)
        ctx2 = Client._get_ssl_context_cached(ca_file, None)
        assert ctx1 is ctx2

    def test_cache_miss_if_cache_cleared(self, ca_file):
        ctx1 = Client._get_ssl_context_cached(ca_file, None)
        Client._get_ssl_context_cached.cache_clear()
        ctx2 = Client._get_ssl_context_cached(ca_file, None)
        assert ctx1 is not ctx2

    def test_cache_miss_on_different_parameters(self, ca_file):
        ctx1 = Client._get_ssl_context_cached(ca_file, None)
        ctx2 = Client._get_ssl_context_cached(ca_file, ca_file)

        info = Client._get_ssl_context_cached.cache_info()

        assert ctx1 is not ctx2
        assert info.misses == 2
        assert info.currsize == 2


class TestDagsOperations:
    def test_get(self):
        """Test that the client can get a dag."""

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            if request.url.path == "/dags/test_dag":
                return httpx2.Response(
                    status_code=200,
                    json={
                        "dag_id": "test_dag",
                        "is_paused": False,
                        "bundle_name": "dags-folder",
                        "bundle_version": "bundle-version",
                        "relative_fileloc": "dags/example.py",
                        "owners": "owner_1",
                        "tags": ["a_tag", "z_tag"],
                        "next_dagrun": "2026-04-13T00:00:00Z",
                    },
                )
            return httpx2.Response(status_code=200)

        client = make_client(transport=httpx2.MockTransport(handle_request))
        result = client.dags.get(dag_id="test_dag")

        assert result == DagResponse(
            dag_id="test_dag",
            is_paused=False,
            bundle_name="dags-folder",
            bundle_version="bundle-version",
            relative_fileloc="dags/example.py",
            owners="owner_1",
            tags=["a_tag", "z_tag"],
            next_dagrun=datetime(2026, 4, 13, tzinfo=UTC),
        )

    def test_get_url_quotes_dag_id_as_single_path_segment(self):
        """Test that Dag IDs cannot escape the dags API path."""
        requests_seen = []
        crafted_dag_id = "x/../../variables/secret_key"

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            requests_seen.append(request)
            if request.url.path == "/variables/secret_key":
                return httpx2.Response(
                    status_code=200,
                    json={"key": "secret_key", "value": "super-secret-value"},
                )
            return httpx2.Response(
                status_code=404,
                json={
                    "detail": {
                        "message": "The Dag was not found",
                        "reason": "not_found",
                    }
                },
            )

        client = make_client(transport=httpx2.MockTransport(handle_request))

        with pytest.raises(ServerResponseError) as exc_info:
            client.dags.get(dag_id=crafted_dag_id)

        assert requests_seen[0].url.raw_path == b"/dags/x%2F..%2F..%2Fvariables%2Fsecret_key"
        assert requests_seen[0].url.path != "/variables/secret_key"
        assert "super-secret-value" not in str(exc_info.value)

    def test_get_not_found(self):
        """Test that getting a missing dag raises a server response error."""

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            if request.url.path == "/dags/missing_dag":
                return httpx2.Response(
                    status_code=404,
                    json={
                        "detail": {
                            "message": "The Dag with dag_id: `missing_dag` was not found",
                            "reason": "not_found",
                        }
                    },
                )
            return httpx2.Response(status_code=200)

        client = make_client(transport=httpx2.MockTransport(handle_request))

        with pytest.raises(ServerResponseError) as exc_info:
            client.dags.get(dag_id="missing_dag")

        assert exc_info.value.response.status_code == 404
        assert exc_info.value.detail == {
            "message": "The Dag with dag_id: `missing_dag` was not found",
            "reason": "not_found",
        }

    def test_get_server_error(self):
        """Test that a server error while getting a dag."""

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            if request.url.path == "/dags/test_dag":
                return httpx2.Response(
                    status_code=500,
                    headers=[("content-Type", "application/json")],
                    json={
                        "reason": "internal_server_error",
                        "message": "Internal Server Error",
                    },
                )
            return httpx2.Response(status_code=200)

        client = make_client(transport=httpx2.MockTransport(handle_request))

        with pytest.raises(ServerResponseError):
            client.dags.get(dag_id="test_dag")


class TestTaskStateOperations:
    TI_ID = uuid7()

    def test_get_success(self):
        def handle_request(request: httpx2.Request) -> httpx2.Response:
            if request.url.path == f"/store/ti/{self.TI_ID}/job_id":
                return httpx2.Response(status_code=200, json={"value": "spark_app_001"})
            return httpx2.Response(status_code=400)

        client = make_client(transport=httpx2.MockTransport(handle_request))
        result = client.task_state_store.get(ti_id=self.TI_ID, key="job_id")

        assert isinstance(result, TaskStateStoreResponse)
        assert result.value == "spark_app_001"

    def test_get_url_encodes_key_with_slash(self):
        requests_seen = []

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            requests_seen.append(request)
            return httpx2.Response(status_code=200, json={"value": "spark_app_001"})

        client = make_client(transport=httpx2.MockTransport(handle_request))
        client.task_state_store.get(ti_id=self.TI_ID, key="spark/job_id")

        assert b"%2F" in requests_seen[0].url.raw_path
        assert requests_seen[0].url.raw_path == f"/store/ti/{self.TI_ID}/spark%2Fjob_id".encode()

    def test_get_returns_error_response_on_404(self):
        def handle_request(request: httpx2.Request) -> httpx2.Response:
            return httpx2.Response(
                status_code=404,
                json={"detail": {"reason": "not_found", "message": "Task state key 'job_id' not found"}},
            )

        client = make_client(transport=httpx2.MockTransport(handle_request))
        result = client.task_state_store.get(ti_id=self.TI_ID, key="job_id")
        assert isinstance(result, ErrorResponse)
        assert result.error == ErrorType.TASK_STORE_NOT_FOUND

    def test_set_success(self):
        expires = datetime(2026, 6, 13, 12, 0, 0, tzinfo=UTC)

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            assert request.method == "PUT"
            assert request.url.path == f"/store/ti/{self.TI_ID}/job_id"
            assert b'"value":"spark_app_001"' in request.content
            return httpx2.Response(status_code=204)

        client = make_client(transport=httpx2.MockTransport(handle_request))
        result = client.task_state_store.set(
            ti_id=self.TI_ID, key="job_id", value="spark_app_001", expires_at=expires
        )
        assert result == OKResponse(ok=True)

    def test_set_url_encodes_key_with_slash(self):
        requests_seen = []

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            requests_seen.append(request)
            return httpx2.Response(status_code=204)

        client = make_client(transport=httpx2.MockTransport(handle_request))
        client.task_state_store.set(
            ti_id=self.TI_ID, key="spark/job_id", value="spark_app_001", expires_at=None
        )

        assert b"%2F" in requests_seen[0].url.raw_path
        assert requests_seen[0].url.raw_path == f"/store/ti/{self.TI_ID}/spark%2Fjob_id".encode()

    def test_set_with_expires_at_sends_field(self):
        """expires_at is forwarded as an ISO datetime string in the request body."""
        expires = datetime(2026, 5, 21, 12, 0, 0, tzinfo=UTC)

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            body = json.loads(request.content)
            assert body["value"] == "spark_app_001"
            assert body["expires_at"] == "2026-05-21T12:00:00Z"
            return httpx2.Response(status_code=204)

        client = make_client(transport=httpx2.MockTransport(handle_request))
        result = client.task_state_store.set(
            ti_id=self.TI_ID, key="job_id", value="spark_app_001", expires_at=expires
        )
        assert result == OKResponse(ok=True)

    def test_set_with_never_expire_sends_null_expires_at(self):
        """NEVER_EXPIRE sends expires_at=null — stored as NULL in DB, GC skips it."""

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            body = json.loads(request.content)
            assert body.get("expires_at") is None
            return httpx2.Response(status_code=204)

        client = make_client(transport=httpx2.MockTransport(handle_request))
        result = client.task_state_store.set(
            ti_id=self.TI_ID,
            key="job_id",
            value="v",
            expires_at=None,
        )
        assert result == OKResponse(ok=True)

    def test_delete_success(self):
        def handle_request(request: httpx2.Request) -> httpx2.Response:
            assert request.method == "DELETE"
            assert request.url.path == f"/store/ti/{self.TI_ID}/job_id"
            return httpx2.Response(status_code=204)

        client = make_client(transport=httpx2.MockTransport(handle_request))
        result = client.task_state_store.delete(ti_id=self.TI_ID, key="job_id")
        assert result == OKResponse(ok=True)

    def test_delete_url_encodes_key_with_slash(self):
        requests_seen = []

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            requests_seen.append(request)
            return httpx2.Response(status_code=204)

        client = make_client(transport=httpx2.MockTransport(handle_request))
        client.task_state_store.delete(ti_id=self.TI_ID, key="spark/job_id")

        assert b"%2F" in requests_seen[0].url.raw_path
        assert requests_seen[0].url.raw_path == f"/store/ti/{self.TI_ID}/spark%2Fjob_id".encode()

    def test_clear_sends_delete_request(self):
        def handle_request(request: httpx2.Request) -> httpx2.Response:
            assert request.method == "DELETE"
            assert request.url.path == f"/store/ti/{self.TI_ID}"
            return httpx2.Response(status_code=204)

        client = make_client(transport=httpx2.MockTransport(handle_request))
        result = client.task_state_store.clear(ti_id=self.TI_ID)
        assert result == OKResponse(ok=True)


class TestAssetStateOperations:
    def test_get_by_name_success(self):
        def handle_request(request: httpx2.Request) -> httpx2.Response:
            if (
                request.url.path == "/store/asset/by-name/value"
                and request.url.params["name"] == "test_asset"
                and request.url.params["key"] == "watermark"
            ):
                return httpx2.Response(status_code=200, json={"value": "2026-04-30T00:00:00Z"})
            return httpx2.Response(status_code=400)

        client = make_client(transport=httpx2.MockTransport(handle_request))
        result = client.asset_state_store.get(key="watermark", name="test_asset")

        assert isinstance(result, AssetStateStoreResponse)
        assert result.value == "2026-04-30T00:00:00Z"

    def test_get_by_uri_success(self):
        def handle_request(request: httpx2.Request) -> httpx2.Response:
            if (
                request.url.path == "/store/asset/by-uri/value"
                and request.url.params["uri"] == "s3://bucket/key"
                and request.url.params["key"] == "watermark"
            ):
                return httpx2.Response(status_code=200, json={"value": "2026-04-30T00:00:00Z"})
            return httpx2.Response(status_code=400)

        client = make_client(transport=httpx2.MockTransport(handle_request))
        result = client.asset_state_store.get(key="watermark", uri="s3://bucket/key")

        assert isinstance(result, AssetStateStoreResponse)
        assert result.value == "2026-04-30T00:00:00Z"

    def test_get_returns_error_response_on_404(self):
        def handle_request(request: httpx2.Request) -> httpx2.Response:
            return httpx2.Response(
                status_code=404,
                json={"detail": {"reason": "not_found", "message": "Asset state key 'watermark' not found"}},
            )

        client = make_client(transport=httpx2.MockTransport(handle_request))
        result = client.asset_state_store.get(key="watermark", name="test_asset")
        assert isinstance(result, ErrorResponse)
        assert result.error == ErrorType.ASSET_STORE_NOT_FOUND

    def test_set_by_name_success(self):
        def handle_request(request: httpx2.Request) -> httpx2.Response:
            assert request.method == "PUT"
            assert request.url.path == "/store/asset/by-name/value"
            assert request.url.params["name"] == "test_asset"
            assert request.url.params["key"] == "watermark"
            assert b'"value":"2026-04-30T00:00:00Z"' in request.content
            return httpx2.Response(status_code=204)

        client = make_client(transport=httpx2.MockTransport(handle_request))
        result = client.asset_state_store.set(
            key="watermark", value="2026-04-30T00:00:00Z", name="test_asset"
        )
        assert result == OKResponse(ok=True)

    def test_set_by_uri_success(self):
        def handle_request(request: httpx2.Request) -> httpx2.Response:
            assert request.method == "PUT"
            assert request.url.path == "/store/asset/by-uri/value"
            assert request.url.params["uri"] == "s3://bucket/key"
            assert request.url.params["key"] == "watermark"
            return httpx2.Response(status_code=204)

        client = make_client(transport=httpx2.MockTransport(handle_request))
        result = client.asset_state_store.set(
            key="watermark", value="2026-04-30T00:00:00Z", uri="s3://bucket/key"
        )
        assert result == OKResponse(ok=True)

    def test_delete_by_name_success(self):
        def handle_request(request: httpx2.Request) -> httpx2.Response:
            assert request.method == "DELETE"
            assert request.url.path == "/store/asset/by-name/value"
            assert request.url.params["name"] == "test_asset"
            assert request.url.params["key"] == "watermark"
            return httpx2.Response(status_code=204)

        client = make_client(transport=httpx2.MockTransport(handle_request))
        result = client.asset_state_store.delete(key="watermark", name="test_asset")
        assert result == OKResponse(ok=True)

    def test_delete_by_uri_success(self):
        def handle_request(request: httpx2.Request) -> httpx2.Response:
            assert request.method == "DELETE"
            assert request.url.path == "/store/asset/by-uri/value"
            assert request.url.params["uri"] == "s3://bucket/key"
            assert request.url.params["key"] == "watermark"
            return httpx2.Response(status_code=204)

        client = make_client(transport=httpx2.MockTransport(handle_request))
        result = client.asset_state_store.delete(key="watermark", uri="s3://bucket/key")
        assert result == OKResponse(ok=True)

    def test_clear_by_name_success(self):
        def handle_request(request: httpx2.Request) -> httpx2.Response:
            assert request.method == "DELETE"
            assert request.url.path == "/store/asset/by-name/clear"
            assert request.url.params["name"] == "test_asset"
            return httpx2.Response(status_code=204)

        client = make_client(transport=httpx2.MockTransport(handle_request))
        result = client.asset_state_store.clear(name="test_asset")
        assert result == OKResponse(ok=True)

    def test_clear_by_uri_success(self):
        def handle_request(request: httpx2.Request) -> httpx2.Response:
            assert request.method == "DELETE"
            assert request.url.path == "/store/asset/by-uri/clear"
            assert request.url.params["uri"] == "s3://bucket/key"
            return httpx2.Response(status_code=204)

        client = make_client(transport=httpx2.MockTransport(handle_request))
        result = client.asset_state_store.clear(uri="s3://bucket/key")
        assert result == OKResponse(ok=True)


class TestCallbackOperations:
    @pytest.mark.parametrize("remaining", [API_CALLBACK_RUN_READ_TIMEOUT + 1, API_TIMEOUT + 1, 1.0])
    @mock.patch("airflow.sdk.api.client.time", autospec=True)
    def test_run_preserves_transport_timeouts_within_the_callback_budget(self, clock, remaining):
        clock.monotonic.return_value = 100.0

        def respond(request: httpx2.Request):
            assert request.extensions["timeout"] == {
                "connect": min(API_TIMEOUT, remaining),
                "read": min(API_CALLBACK_RUN_READ_TIMEOUT, remaining),
                "write": min(API_TIMEOUT, remaining),
                "pool": min(API_TIMEOUT, remaining),
            }
            return httpx2.Response(204)

        client = make_client(httpx2.MockTransport(respond))
        budget = callback_request_budget.set((100.0 + remaining, Event()))
        try:
            client.callbacks.run(uuid7())
        finally:
            callback_request_budget.reset(budget)

    def test_get_previous_successful_dagrun_asks_the_callback_endpoint(self):
        callback_id = uuid7()

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            assert request.method == "GET"
            assert request.url.path == f"/callbacks/{callback_id}/previous-successful-dagrun"
            return httpx2.Response(status_code=200, json={"start_date": "2025-01-18T00:30:00Z"})

        client = make_client(transport=httpx2.MockTransport(handle_request))
        previous = client.callbacks.get_previous_successful_dagrun(callback_id)

        assert previous == PrevSuccessfulDagRunResponse(start_date=datetime(2025, 1, 18, 0, 30, tzinfo=UTC))

    def test_get_context_returns_the_callback_context(self):
        callback_id = uuid7()

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            assert request.method == "GET"
            assert request.url.path == f"/callbacks/{callback_id}/context"
            return httpx2.Response(
                status_code=200,
                json={
                    "context": {
                        "type": "DagCallback",
                        "dag_id": "test_dag",
                        "run_id": "test_run",
                        "is_failure_callback": False,
                    }
                },
            )

        client = make_client(transport=httpx2.MockTransport(handle_request))
        context = client.callbacks.get_context(callback_id).context

        assert context == DagCallbackContext(
            type="DagCallback", dag_id="test_dag", run_id="test_run", is_failure_callback=False
        )

    TOKEN_ALREADY_USED = "Callback token already used, possibly by an earlier attempt of this exchange"

    @mock.patch("tenacity.nap.time.sleep", autospec=True)
    @mock.patch("airflow.sdk.api.client.get_hostname", autospec=True, return_value="worker-1")
    def test_run_exchanges_token(self, _hostname, _sleep):
        """Retries of one exchange identify the same attempt; another exchange is a new attempt."""
        callback_id = uuid7()
        bodies = []

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            assert request.method == "PATCH"
            assert request.url.path == f"/callbacks/{callback_id}/run"
            assert request.headers["Prefer"] == "callback-heartbeat"
            bodies.append(json.loads(request.read()))
            if len(bodies) == 1:
                return httpx2.Response(status_code=500)
            return httpx2.Response(status_code=204, headers={"Refreshed-API-Token": "execution-token"})

        client = make_client(transport=httpx2.MockTransport(handle_request))
        assert client.callbacks.run(callback_id) is None
        assert client.callbacks.run(callback_id) is None

        assert client.auth is not None
        assert client.auth.token == "execution-token"
        first_attempt, retried, second_attempt = bodies
        assert first_attempt == {"hostname": "worker-1", "pid": os.getpid(), "attempt_id": mock.ANY}
        assert uuid.UUID(first_attempt["attempt_id"])
        assert retried == first_attempt
        assert second_attempt["attempt_id"] != first_attempt["attempt_id"]

    def test_run_returns_the_heartbeat_timeout_the_server_enabled(self):
        def handle_request(request: httpx2.Request) -> httpx2.Response:
            return httpx2.Response(
                status_code=204,
                headers={
                    "Refreshed-API-Token": "execution-token",
                    "Airflow-Callback-Heartbeat-Timeout": "300",
                },
            )

        client = make_client(transport=httpx2.MockTransport(handle_request))

        assert client.callbacks.run(uuid7()) == 300

    @pytest.mark.parametrize(("budget", "expected_timeout"), [(1, 1), (10, 5)])
    @mock.patch("airflow.sdk.api.client.API_TIMEOUT", 5)
    def test_heartbeat_observes_its_remaining_budget_and_never_retries(self, budget, expected_timeout):
        callback_id = uuid7()
        requests = []

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            requests.append(request)
            return httpx2.Response(503)

        client = make_client(transport=httpx2.MockTransport(handle_request))
        with pytest.raises(httpx2.HTTPStatusError) as err:
            client.callbacks.heartbeat(callback_id, timeout=budget)

        assert err.value.response.status_code == 503
        [request] = requests
        assert request.method == "PUT"
        assert request.url.path == f"/callbacks/{callback_id}/heartbeat"
        assert set(request.extensions["timeout"].values()) == {expected_timeout}

    @pytest.mark.parametrize(
        "connect_error",
        [httpx2.ConnectError("Connection refused"), httpx2.ConnectTimeout("timed out")],
        ids=["connect-error", "connect-timeout"],
    )
    @mock.patch("tenacity.nap.time.sleep")
    def test_run_retries_connect_errors_past_api_retries(self, _sleep, connect_error):
        attempts = 0

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            nonlocal attempts
            attempts += 1
            if attempts <= API_RETRIES:
                raise connect_error
            return httpx2.Response(status_code=204, headers={"Refreshed-API-Token": "execution-token"})

        # Other calls give up after API_RETRIES attempts.
        other = make_client(transport=httpx2.MockTransport(handle_request))
        with pytest.raises(type(connect_error)):
            other.get("variables/key")
        assert attempts == API_RETRIES

        attempts = 0
        client = make_client(transport=httpx2.MockTransport(handle_request))
        client.callbacks.run(uuid7())

        assert attempts > API_RETRIES
        assert client.auth.token == "execution-token"

    @pytest.mark.parametrize(
        ("attempt_number", "seconds_since_start", "stops"),
        [
            pytest.param(API_RETRIES - 1, API_RETRY_WAIT_MAX, False, id="fewer-than-the-usual-attempts"),
            pytest.param(API_RETRIES, API_RETRY_WAIT_MIN, False, id="before-retry-wait-max"),
            pytest.param(API_RETRIES, API_RETRY_WAIT_MAX, True, id="usual-attempts-and-retry-wait-max"),
        ],
    )
    def test_callback_run_stop(self, attempt_number, seconds_since_start, stops):
        retry_state = RetryCallState(retry_object=Retrying(), fn=None, args=(), kwargs={})
        retry_state.attempt_number = attempt_number
        # A monotonic start_time can round (start + delay) - start to just below delay.
        retry_state.start_time = 0.0
        retry_state.outcome_timestamp = seconds_since_start

        assert _callback_run_stop()(retry_state) is stops

    @staticmethod
    def _make_exchange_server(failure, *, used_on_failure: bool):
        """Fail the first exchange, using up the token if ``used_on_failure``, then act as the server."""
        state = {"attempts": 0, "used": False}

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            state["attempts"] += 1
            if state["used"]:
                return httpx2.Response(status_code=409, json={"detail": {"reason": "invalid_state"}})
            if state["attempts"] == 1:
                state["used"] = used_on_failure
                if isinstance(failure, Exception):
                    raise failure
                return failure
            state["used"] = True
            return httpx2.Response(status_code=204, headers={"Refreshed-API-Token": "execution-token"})

        return handle_request, state

    @pytest.mark.parametrize(
        "failure",
        [
            pytest.param(httpx2.ReadTimeout("timed out"), id="read-timeout"),
            pytest.param(httpx2.RemoteProtocolError("Server disconnected"), id="remote-protocol-error"),
            pytest.param(httpx2.Response(status_code=503), id="503"),
            pytest.param(httpx2.Response(status_code=500), id="500"),
        ],
    )
    @mock.patch("tenacity.nap.time.sleep")
    def test_run_retries_when_the_token_was_not_used(self, _sleep, cap_structlog, failure):
        handle_request, state = self._make_exchange_server(failure, used_on_failure=False)

        client = make_client(transport=httpx2.MockTransport(handle_request))
        client.callbacks.run(uuid7())

        assert state["attempts"] == 2
        assert client.auth.token == "execution-token"
        assert self.TOKEN_ALREADY_USED not in cap_structlog

    @pytest.mark.parametrize(
        "failure",
        [
            pytest.param(httpx2.ReadTimeout("timed out"), id="read-timeout"),
            pytest.param(httpx2.RemoteProtocolError("Server disconnected"), id="remote-protocol-error"),
            pytest.param(httpx2.Response(status_code=504), id="504"),
        ],
    )
    @mock.patch("tenacity.nap.time.sleep")
    def test_run_logs_a_conflict_after_an_earlier_failed_attempt(self, _sleep, cap_structlog, failure):
        callback_id = uuid7()
        handle_request, state = self._make_exchange_server(failure, used_on_failure=True)

        client = make_client(transport=httpx2.MockTransport(handle_request))
        with pytest.raises(ServerResponseError) as err:
            client.callbacks.run(callback_id)

        assert err.value.response.status_code == 409
        assert state["attempts"] == 2
        assert {
            "event": self.TOKEN_ALREADY_USED,
            "log_level": "error",
            "callback_id": callback_id,
            "attempts": 2,
        } in cap_structlog

    @pytest.mark.parametrize(
        "failure",
        [httpx2.ConnectError("Connection refused"), httpx2.ConnectTimeout("timed out")],
        ids=["connect-error", "connect-timeout"],
    )
    @mock.patch("tenacity.nap.time.sleep")
    def test_run_does_not_blame_an_earlier_attempt_after_connect_errors(self, _sleep, cap_structlog, failure):
        """A connect error never reached the server, so something else used the token."""
        handle_request, state = self._make_exchange_server(failure, used_on_failure=True)

        client = make_client(transport=httpx2.MockTransport(handle_request))
        with pytest.raises(ServerResponseError) as err:
            client.callbacks.run(uuid7())

        assert err.value.response.status_code == 409
        assert state["attempts"] == 2
        assert self.TOKEN_ALREADY_USED not in cap_structlog

    @pytest.mark.parametrize(
        ("monitored", "expected"),
        [(True, CallbackAlreadyStartedError), (False, ServerResponseError), (None, ServerResponseError)],
    )
    def test_only_a_monitored_running_callback_can_ignore_redelivery(
        self, monitored, expected, cap_structlog
    ):
        callback_id = uuid7()

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            detail = {"reason": "invalid_state", "previous_state": "running"}
            if monitored is not None:
                detail["worker_is_monitored"] = monitored
            return httpx2.Response(status_code=409, json={"detail": detail})

        client = make_client(transport=httpx2.MockTransport(handle_request))
        with pytest.raises(expected) as err:
            client.callbacks.run(callback_id)
        # What the Celery executor ignores when a callback's message is delivered twice.
        assert isinstance(err.value, TaskAlreadyRunningError) is (monitored is True)
        assert self.TOKEN_ALREADY_USED not in cap_structlog

    def test_run_lets_a_rejected_token_fail_the_workload(self):
        """Only a 409 means the callback started elsewhere; any other refusal fails this delivery."""

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            return httpx2.Response(status_code=403, json={"detail": "Invalid auth token"})

        client = make_client(transport=httpx2.MockTransport(handle_request))
        with pytest.raises(ServerResponseError) as err:
            client.callbacks.run(uuid7())
        assert err.value.response.status_code == 403
        assert not isinstance(err.value, CallbackAlreadyStartedError)

    @pytest.mark.parametrize(
        ("state", "output"),
        [
            pytest.param(CallbackTerminalState.SUCCESS, None, id="success-without-output"),
            pytest.param(CallbackTerminalState.FAILED, "exited with code 3", id="failed-with-output"),
        ],
    )
    def test_finish_reports_the_terminal_state(self, state, output):
        callback_id = uuid7()

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            assert request.method == "PATCH"
            assert request.url.path == f"/callbacks/{callback_id}/state"
            assert json.loads(request.content) == {"state": state.value, "output": output}
            return httpx2.Response(status_code=204)

        client = make_client(transport=httpx2.MockTransport(handle_request))
        client.callbacks.finish(callback_id, state=state, output=output)

    def test_finish_raises_when_the_callback_is_not_running(self):
        callback_id = uuid7()

        def handle_request(request: httpx2.Request) -> httpx2.Response:
            return httpx2.Response(
                status_code=409,
                json={"detail": {"reason": "invalid_state", "previous_state": "queued"}},
            )

        client = make_client(transport=httpx2.MockTransport(handle_request))
        with pytest.raises(ServerResponseError) as err:
            client.callbacks.finish(callback_id, state=CallbackTerminalState.FAILED)
        assert err.value.response.status_code == 409
