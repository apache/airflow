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
"""How the parse job answers the requests that the Dag file of a language SDK makes of Python."""

from __future__ import annotations

import signal
import time
from typing import Any
from unittest.mock import patch
from urllib.parse import SplitResult

import pytest

from airflow.sdk import Asset, AssetAccessControl
from airflow.sdk.coordinators._sidecar.app import SidecarApp
from airflow.sdk.coordinators._sidecar.comms import SidecarCallDone, SidecarCallFailed
from airflow.sdk.coordinators._sidecar.context import SidecarContext
from airflow.sdk.coordinators._sidecar.jobs.parse import (
    NormalizeAsset,
    NormalizedAsset,
    RequestError,
    ResolvedPythonValues,
    ResolvePythonValues,
    resolve,
    router,
)
from airflow.sdk.coordinators._sidecar.process import answer_call, build_decoder, read_reply
from airflow.sdk.exceptions import AirflowTaskTimeout
from airflow.serialization.encoders import encode_asset_like

from tests_common.test_utils.version_compat import AIRFLOW_V_3_3_PLUS

if not AIRFLOW_V_3_3_PLUS:
    pytest.skip("Coordinator is only compatible with Airflow >= 3.3.0", allow_module_level=True)

_CTX = SidecarContext()
_NORMALIZER = "airflow.sdk.definitions.asset._get_uri_normalizer"


def _uri(uri: str) -> NormalizeAsset:
    return NormalizeAsset(name="named", uri=uri, location="/timetable")


def _normalized(uri: str, name: str = "named", **fields: Any) -> NormalizedAsset:
    stored = {"__type": "asset", "name": name, "uri": uri, "group": "asset", "extra": {}, **fields}
    return NormalizedAsset(asset=stored)


def _resolve(*requests: Any) -> list[Any]:
    return resolve(ResolvePythonValues(requests=list(requests)), _CTX).results


def _lowercase_bucket(parsed: SplitResult) -> SplitResult:
    return parsed._replace(netloc=parsed.netloc.lower())


@pytest.fixture
def restore_sigalrm():
    """Restore the SIGALRM handler, which a call with a timeout replaces."""
    previous = signal.getsignal(signal.SIGALRM)
    yield
    signal.signal(signal.SIGALRM, previous)


def test_the_job_takes_the_resolve_call():
    assert dict(router.handlers) == {ResolvePythonValues: resolve}
    assert SidecarApp.build(router).call_types == (ResolvePythonValues,)


@pytest.mark.parametrize(
    "uri",
    [
        "HTTP://example.com/a/b/?z=1&a=2#fragment",
        "file:///tmp/data/",
        "x-custom://anything/Goes/",
        "airflow-docs-without-a-scheme",
    ],
)
def test_a_uri_is_normalized_as_an_asset_normalizes_it(uri):
    [reply] = _resolve(_uri(uri))

    assert reply == _normalized(Asset(uri=uri, name="named").uri)


@pytest.mark.parametrize(
    ("sent", "expected"),
    [
        pytest.param({"name": "orders"}, Asset("orders"), id="name only"),
        pytest.param({"uri": "GS://bucket/key/"}, Asset(uri="GS://bucket/key/"), id="uri only"),
        pytest.param({"name": "orders", "group": ""}, Asset("orders", group=""), id="empty group"),
        pytest.param(
            {
                "name": "orders",
                "uri": "gs://bucket/key/",
                "group": "sales",
                "extra": {"rows": None, "tags": ["a"]},
                "description": "All orders",
                "access_control": {"producer_teams": ["a"], "consumer_teams": [], "allow_global": False},
            },
            Asset(
                "orders",
                "gs://bucket/key/",
                group="sales",
                extra={"rows": None, "tags": ["a"]},
                description="All orders",
                access_control=AssetAccessControl(
                    producer_teams=["a"], consumer_teams=[], allow_global=False
                ),
            ),
            id="all",
        ),
        pytest.param(
            {"name": "orders", "access_control": {"producer_teams": None, "allow_global": None}},
            Asset("orders"),
            id="empty access control",
        ),
    ],
)
def test_the_answer_is_what_a_python_dag_stores_for_the_asset(sent, expected):
    [reply] = _resolve(NormalizeAsset(**sent, location="/a"))

    assert reply == NormalizedAsset(asset=encode_asset_like(expected))


@pytest.mark.parametrize(
    ("sent", "error"),
    [
        pytest.param({}, "TypeError: Asset() requires either 'name' or 'uri'", id="neither"),
        pytest.param({"name": ""}, "ValueError: Asset name cannot be empty", id="empty name"),
        pytest.param({"name": "context"}, "ValueError: prohibited name for asset: context", id="reserved"),
        pytest.param(
            {"name": "a", "group": "g" * 1501},
            "ValueError: Asset group cannot exceed 1500 characters",
            id="long group",
        ),
        pytest.param(
            {"name": "a", "access_control": {"producer_teams": [""]}},
            "ValueError: Each entry in producer_teams must be a non-empty string",
            id="empty team",
        ),
    ],
)
def test_an_asset_that_python_refuses_is_an_error(sent, error):
    assert _resolve(NormalizeAsset(**sent, location="/a")) == [RequestError(error=error)]


@pytest.mark.parametrize(
    ("stored", "error"),
    [
        pytest.param({"tags": {"a"}}, "Object of type set is not JSON serializable", id="set"),
        pytest.param({"key": b"\xff"}, "Object of type bytes is not JSON serializable", id="bytes"),
        pytest.param({"key": object()}, "Object of type object is not JSON serializable", id="object"),
    ],
)
def test_an_answer_that_is_not_json_is_the_error_of_its_request_only(stored, error):
    with patch("airflow.serialization.encoders.encode_asset_like", autospec=True) as encode:
        encode.side_effect = [stored, {"name": "good"}]
        replies = _resolve(_uri("gs://b/one"), _uri("gs://b/two"))

    assert replies == [RequestError(error=f"TypeError: {error}"), NormalizedAsset(asset={"name": "good"})]


def test_a_uri_goes_through_the_handler_of_its_scheme():
    def normalizer(scheme: str):
        return _lowercase_bucket if scheme == "s3" else None

    with patch(_NORMALIZER, autospec=True, side_effect=normalizer):
        replies = _resolve(_uri("s3://BUCKET/Key/"), _uri("gs://BUCKET/Key/"))

    assert replies == [_normalized("s3://bucket/Key"), _normalized("gs://BUCKET/Key")]


def test_the_user_info_of_a_uri_with_a_password_is_dropped_with_a_warning():
    with pytest.warns(UserWarning, match="should not contain a password"):
        [reply] = _resolve(_uri("s3://user:secret@bucket/key"))

    assert reply == _normalized("s3://bucket/key")


def test_a_failing_request_does_not_fail_the_others():
    replies = _resolve(_uri("gs://b/one/"), _uri("airflow://reserved"), _uri("gs://b/two/"))

    assert replies == [
        _normalized("gs://b/one"),
        RequestError(error="ValueError: Asset scheme 'airflow' is reserved"),
        _normalized("gs://b/two"),
    ]


def test_a_call_without_requests_is_answered_with_no_replies():
    assert _resolve() == []


def test_the_replies_keep_the_order_of_the_requests():
    uris = [f"gs://bucket/key-{n}/" for n in range(20)]

    replies = _resolve(*(_uri(uri) for uri in uris))

    assert replies == [_normalized(uri.rstrip("/")) for uri in uris]


def test_an_error_of_the_whole_call_is_not_taken_as_the_error_of_one_request():
    with (
        patch(_NORMALIZER, autospec=True, side_effect=AirflowTaskTimeout("call timed out")),
        pytest.raises(AirflowTaskTimeout),
    ):
        _resolve(_uri("gs://bucket/"), _uri("gs://other/"))


@pytest.mark.usefixtures("restore_sigalrm")
def test_a_call_past_its_timeout_fails_as_a_whole():
    def slow(scheme: str):
        time.sleep(30)

    call = ResolvePythonValues(requests=[_uri("gs://bucket/"), _uri("gs://other/")], timeout=0.2)

    with patch(_NORMALIZER, autospec=True, side_effect=slow):
        outcome = answer_call(resolve, call, _CTX)

    assert outcome == SidecarCallFailed(error="ResolvePythonValues did not finish within its timeout of 0.2s")


def test_the_timeout_of_the_call_is_the_one_it_carries():
    assert ResolvePythonValues(requests=[]).get_timeout() is None
    assert ResolvePythonValues(requests=[], timeout=7.5).get_timeout() == 7.5


def test_a_call_and_its_reply_cross_the_wire_as_their_types():
    requests = [_uri("gs://bucket/"), _uri("airflow://reserved")]
    call = ResolvePythonValues(requests=requests, timeout=3.0)

    decoded = build_decoder(SidecarApp.build(router)).validate_python(call.model_dump(mode="json"))
    replies = ResolvedPythonValues(results=_resolve(*requests))
    read = read_reply(call, SidecarCallDone(reply=replies.model_dump(mode="json")))

    assert decoded == call
    assert [type(request) for request in decoded.requests] == [type(request) for request in requests]
    assert read == replies
    assert [type(reply) for reply in read.results] == [NormalizedAsset, RequestError]


def test_a_reply_that_names_no_known_type_fails_the_call():
    call = ResolvePythonValues(requests=[_uri("gs://bucket/")])

    outcome = read_reply(call, SidecarCallDone(reply={"results": [{"type": "Mystery", "uri": "x"}]}))

    assert isinstance(outcome, SidecarCallFailed)
    assert outcome.error.startswith("The Python sidecar answered ResolvePythonValues with an invalid reply")


def test_logging_a_call_or_a_reply_leaves_out_what_it_carries():
    call = ResolvePythonValues(
        requests=[
            _uri("s3://user:hunter2@bucket/key"),
            NormalizeAsset(name="a", extra={"token": "hunter2"}, location="/a"),
        ]
    )
    replies = ResolvedPythonValues(results=[_normalized("s3://user:hunter2@bucket/key")])

    for logged in (repr(call), repr(call.requests[0]), repr(call.requests[1]), repr(replies)):
        assert "hunter2" not in logged
