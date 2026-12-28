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
"""How the sidecar normalizes the asset URIs that a language SDK runtime builds at run time."""

from __future__ import annotations

from unittest.mock import patch
from urllib.parse import SplitResult

import pytest

from airflow.sdk import Asset
from airflow.sdk.coordinators._sidecar.app import SidecarApp
from airflow.sdk.coordinators._sidecar.comms import SidecarCallDone, SidecarCallFailed
from airflow.sdk.coordinators._sidecar.context import SidecarContext
from airflow.sdk.coordinators._sidecar.jobs import xcom
from airflow.sdk.coordinators._sidecar.jobs.assets import (
    AssetUriError,
    NormalizeAssetUriCall,
    NormalizedUris,
    normalize,
    router,
)
from airflow.sdk.coordinators._sidecar.process import answer_call, read_reply

from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.version_compat import AIRFLOW_V_3_3_PLUS

if not AIRFLOW_V_3_3_PLUS:
    pytest.skip("Coordinator is only compatible with Airflow >= 3.3.0", allow_module_level=True)

_CTX = SidecarContext()
_NORMALIZER = "airflow.sdk.definitions.asset._get_uri_normalizer"


def _normalize(*uris: str) -> dict[str, str]:
    return normalize(NormalizeAssetUriCall(uris=list(uris)), _CTX).uris


def _lowercase_bucket(parsed: SplitResult) -> SplitResult:
    return parsed._replace(netloc=parsed.netloc.lower())


def test_the_job_takes_the_normalize_call_next_to_the_xcom_job():
    assert dict(router.handlers) == {NormalizeAssetUriCall: normalize}
    assert SidecarApp.build(xcom.router, router).call_types == (
        *xcom.router.handlers,
        NormalizeAssetUriCall,
    )


@pytest.mark.parametrize(
    "uri",
    [
        "HTTP://example.com/a/b/?z=1&a=2#fragment",
        "file:///tmp/data/",
        "x-custom://anything/Goes/",
        "gs://bucket/key/",
        "no-scheme-at-all",
    ],
)
def test_a_uri_is_normalized_as_an_asset_normalizes_it(uri):
    assert _normalize(uri) == {uri: Asset(name="named", uri=uri).uri}


def test_a_uri_goes_through_the_handler_of_its_scheme():
    def normalizer(scheme: str):
        return _lowercase_bucket if scheme == "s3" else None

    with patch(_NORMALIZER, autospec=True, side_effect=normalizer):
        normalized = _normalize("s3://BUCKET/Key/", "gs://BUCKET/Key/")

    assert normalized == {"s3://BUCKET/Key/": "s3://bucket/Key", "gs://BUCKET/Key/": "gs://BUCKET/Key"}


def test_the_user_info_of_a_uri_with_a_password_is_dropped_with_a_warning():
    with pytest.warns(UserWarning, match="should not contain a password"):
        normalized = _normalize("s3://user:secret@bucket/key")

    assert normalized == {"s3://user:secret@bucket/key": "s3://bucket/key"}


def test_every_uri_is_answered_under_the_form_it_was_sent_in():
    assert _normalize("gs://b/one/", "gs://b/two//", "plain") == {
        "gs://b/one/": "gs://b/one",
        "gs://b/two//": "gs://b/two",
        "plain": "plain",
    }


def test_a_uri_that_is_sent_twice_is_normalized_once():
    with patch(_NORMALIZER, autospec=True, return_value=None) as get_normalizer:
        normalized = _normalize("gs://b/one/", "gs://b/two/", "gs://b/one/")

    assert normalized == {"gs://b/one/": "gs://b/one", "gs://b/two/": "gs://b/two"}
    assert get_normalizer.call_count == 2


def test_a_call_without_uris_is_answered_with_none():
    assert _normalize() == {}


@pytest.mark.parametrize(
    ("uri", "reason"),
    [
        pytest.param("airflow://reserved", "Asset scheme 'airflow' is reserved", id="reserved-scheme"),
        pytest.param("", "Asset uri cannot be empty", id="empty"),
        pytest.param("   ", "Asset uri cannot be just whitespace", id="whitespace"),
        pytest.param("a" * 1501, "Asset uri cannot exceed 1500 characters", id="too-long"),
    ],
)
def test_a_uri_that_an_asset_refuses_fails_the_call_with_its_position(uri, reason):
    with pytest.raises(AssetUriError) as raised:
        _normalize("gs://b/ok/", uri)

    assert str(raised.value) == f"Invalid asset URI at position 1: ValueError: {reason}"


def test_a_handler_that_raises_fails_the_call():
    def refuse(parsed: SplitResult) -> SplitResult:
        raise ValueError("bucket names have no capitals")

    with (
        patch(_NORMALIZER, autospec=True, return_value=refuse),
        pytest.raises(AssetUriError, match=r"position 0: ValueError: bucket names have no capitals"),
    ):
        _normalize("s3://BUCKET/key")


def test_a_failure_does_not_repeat_the_uri():
    with pytest.raises(AssetUriError) as raised:
        _normalize("airflow://secret-host/path")

    assert "secret-host" not in str(raised.value)


def test_the_reply_round_trips_through_a_sidecar_answer():
    call = NormalizeAssetUriCall(uris=["GS://bucket/key/", "plain"])

    done = answer_call(router.handlers[NormalizeAssetUriCall], call, _CTX)

    assert isinstance(done, SidecarCallDone)
    assert read_reply(call, done) == NormalizedUris(
        uris={"GS://bucket/key/": "gs://bucket/key", "plain": "plain"}
    )


def test_a_failed_normalization_is_a_failed_call():
    call = NormalizeAssetUriCall(uris=["gs://bucket/key/", "airflow://reserved"])

    failed = answer_call(router.handlers[NormalizeAssetUriCall], call, _CTX)

    assert failed == SidecarCallFailed(
        error="AssetUriError: Invalid asset URI at position 1: ValueError: Asset scheme 'airflow' is reserved"
    )


@pytest.mark.parametrize(
    ("configured", "timeout"),
    [
        pytest.param(None, 30.0, id="default"),
        pytest.param("12.5", 12.5, id="set"),
        pytest.param("0", None, id="no limit"),
        pytest.param("-1", None, id="negative is no limit"),
    ],
)
def test_the_timeout_is_the_one_of_a_dag_file_import(configured, timeout):
    with conf_vars({("core", "dagbag_import_timeout"): configured}):
        assert NormalizeAssetUriCall(uris=[]).get_timeout() == timeout


def test_the_call_hides_its_uris():
    call = NormalizeAssetUriCall(uris=["s3://user:secret@bucket/key"])

    assert NormalizeAssetUriCall.error_type is AssetUriError
    assert "secret" not in repr(call)
