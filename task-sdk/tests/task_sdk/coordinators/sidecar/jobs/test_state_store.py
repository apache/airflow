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
"""How the sidecar runs the worker state store backend for the asset state of a language SDK task."""

from __future__ import annotations

from typing import TYPE_CHECKING
from unittest.mock import MagicMock, patch

import pytest

from airflow.sdk.coordinators._sidecar.app import SidecarApp
from airflow.sdk.coordinators._sidecar.comms import SidecarCallDone, SidecarCallFailed
from airflow.sdk.coordinators._sidecar.context import SidecarContext
from airflow.sdk.coordinators._sidecar.jobs import assets, xcom
from airflow.sdk.coordinators._sidecar.jobs.state_store import (
    AssetStateStoreRef,
    AssetStateStoreValue,
    ClearAssetStateStore,
    DeleteAssetStateStore,
    DeserializeAssetStateStoreFromRef,
    SerializeAssetStateStoreToRef,
    clear,
    delete,
    deserialize_from_ref,
    router,
    serialize_to_ref,
    uses_state_store_backend,
)
from airflow.sdk.coordinators._sidecar.process import answer_call, read_reply
from airflow.sdk.execution_time.comms import OKResponse
from airflow.sdk.execution_time.context import _get_worker_state_store_backend
from airflow.sdk.state import AssetScope, BaseStoreBackend

from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.version_compat import AIRFLOW_V_3_3_PLUS

if TYPE_CHECKING:
    from pydantic import JsonValue

if not AIRFLOW_V_3_3_PLUS:
    pytest.skip("Coordinator is only compatible with Airflow >= 3.3.0", allow_module_level=True)

_CTX = SidecarContext()
_BACKEND = "airflow.sdk.coordinators._sidecar.jobs.state_store._get_worker_state_store_backend"
_BY_NAME = AssetScope(name="orders")
_BY_URI = AssetScope(uri="s3://bucket/orders")


@pytest.fixture
def backend():
    """A backend that offloads every value but "inline", under a reference built from the asset and key."""
    objects: dict[str, object] = {}
    backend = MagicMock(spec=BaseStoreBackend)

    def serialize(*, value, key, scope):
        if value == "inline":
            return None
        ref = f"{scope.name or scope.uri}/{key}"
        objects[ref] = value
        return ref

    backend.serialize_asset_state_store_to_ref.side_effect = serialize
    backend.deserialize_asset_state_store_from_ref.side_effect = objects.__getitem__
    backend.objects = objects
    with patch(_BACKEND, autospec=True, return_value=backend):
        yield backend


def test_the_job_takes_the_four_backend_calls_next_to_the_other_jobs():
    assert dict(router.handlers) == {
        SerializeAssetStateStoreToRef: serialize_to_ref,
        DeserializeAssetStateStoreFromRef: deserialize_from_ref,
        DeleteAssetStateStore: delete,
        ClearAssetStateStore: clear,
    }
    assert SidecarApp.build(xcom.router, assets.router, router).call_types == (
        *xcom.router.handlers,
        *assets.router.handlers,
        *router.handlers,
    )


def _serialize(value: JsonValue, scope: AssetScope = _BY_NAME) -> SerializeAssetStateStoreToRef:
    return SerializeAssetStateStoreToRef(value=value, key="watermark", scope=scope)


BY_NAME_AND_BY_URI = pytest.mark.parametrize("scope", [_BY_NAME, _BY_URI], ids=["by-name", "by-uri"])


class TestSerializeToRef:
    def test_a_value_the_backend_offloads_is_answered_with_its_reference(self, backend):
        assert serialize_to_ref(_serialize({"rows": 3}), _CTX) == AssetStateStoreRef(ref="orders/watermark")
        assert backend.objects == {"orders/watermark": {"rows": 3}}

    def test_a_value_the_backend_keeps_inline_has_no_reference(self, backend):
        assert serialize_to_ref(_serialize("inline"), _CTX) == AssetStateStoreRef(ref=None)
        assert backend.objects == {}

    @BY_NAME_AND_BY_URI
    def test_the_backend_gets_the_value_the_key_and_the_scope(self, backend, scope):
        serialize_to_ref(_serialize([1, 2], scope), _CTX)

        backend.serialize_asset_state_store_to_ref.assert_called_once_with(
            value=[1, 2], key="watermark", scope=scope
        )

    def test_a_backend_that_raises_fails_the_call(self, backend):
        backend.serialize_asset_state_store_to_ref.side_effect = OSError("bucket is gone")

        failed = answer_call(router.handlers[SerializeAssetStateStoreToRef], _serialize({"rows": 3}), _CTX)

        assert failed == SidecarCallFailed(error="OSError: bucket is gone")


class TestDeserializeFromRef:
    @pytest.mark.parametrize("value", [{"rows": 3}, [1, {"a": None}], "text", 7, 1.5, False])
    def test_the_value_is_the_one_the_backend_keeps_for_the_reference(self, backend, value):
        ref = serialize_to_ref(_serialize(value), _CTX).ref

        loaded = deserialize_from_ref(DeserializeAssetStateStoreFromRef(stored=ref), _CTX)

        assert loaded == AssetStateStoreValue(value=value)
        backend.deserialize_asset_state_store_from_ref.assert_called_once_with("orders/watermark")

    def test_a_reference_the_backend_cannot_read_fails_the_call(self, backend):
        call = DeserializeAssetStateStoreFromRef(stored="orders/missing")

        failed = answer_call(router.handlers[DeserializeAssetStateStoreFromRef], call, _CTX)

        assert failed == SidecarCallFailed(error="KeyError: 'orders/missing'")

    def test_a_value_that_is_not_json_fails_the_call(self, backend):
        backend.deserialize_asset_state_store_from_ref.side_effect = None
        backend.deserialize_asset_state_store_from_ref.return_value = object()
        call = DeserializeAssetStateStoreFromRef(stored="orders/watermark")

        failed = answer_call(router.handlers[DeserializeAssetStateStoreFromRef], call, _CTX)

        assert isinstance(failed, SidecarCallFailed)
        assert failed.error.startswith("ValidationError")


class TestDeleteAndClear:
    @BY_NAME_AND_BY_URI
    def test_delete_removes_one_key_of_the_asset_from_the_backend(self, backend, scope):
        assert delete(DeleteAssetStateStore(scope=scope, key="watermark"), _CTX) == OKResponse(ok=True)

        backend.delete.assert_called_once_with(scope, "watermark")
        backend.clear.assert_not_called()

    @BY_NAME_AND_BY_URI
    def test_clear_removes_every_key_of_the_asset_from_the_backend(self, backend, scope):
        assert clear(ClearAssetStateStore(scope=scope), _CTX) == OKResponse(ok=True)

        backend.clear.assert_called_once_with(scope)
        backend.delete.assert_not_called()

    def test_a_backend_that_raises_fails_the_call(self, backend):
        backend.delete.side_effect = PermissionError("read-only bucket")
        call = DeleteAssetStateStore(scope=_BY_NAME, key="watermark")

        failed = answer_call(router.handlers[DeleteAssetStateStore], call, _CTX)

        assert failed == SidecarCallFailed(error="PermissionError: read-only bucket")


class TestWithoutABackend:
    @pytest.mark.parametrize(
        "call",
        [
            pytest.param(_serialize(1), id="serialize"),
            pytest.param(DeserializeAssetStateStoreFromRef(stored="r"), id="deserialize"),
            pytest.param(DeleteAssetStateStore(scope=_BY_NAME, key="k"), id="delete"),
            pytest.param(ClearAssetStateStore(scope=_BY_NAME), id="clear"),
        ],
    )
    def test_a_call_fails_when_no_backend_is_set(self, call):
        with patch(_BACKEND, autospec=True, return_value=None):
            failed = answer_call(router.handlers[type(call)], call, _CTX)

        assert failed == SidecarCallFailed(
            error="AssetStateStoreBackendError: [workers] state_store_backend is not set"
        )

    def test_a_backend_that_cannot_be_loaded_fails_the_call_with_the_reason(self):
        _get_worker_state_store_backend.cache_clear()
        try:
            with conf_vars({("workers", "state_store_backend"): "no_such_module.MissingBackend"}):
                failed = answer_call(router.handlers[SerializeAssetStateStoreToRef], _serialize(1), _CTX)
        finally:
            _get_worker_state_store_backend.cache_clear()

        assert isinstance(failed, SidecarCallFailed)
        assert "Could not load worker state backend 'no_such_module.MissingBackend'" in failed.error


@pytest.mark.parametrize(
    ("setting", "expected"),
    [
        pytest.param(None, False, id="unset"),
        pytest.param("", False, id="empty"),
        pytest.param("my.module.Backend", True, id="set"),
    ],
)
def test_the_backend_is_used_when_the_worker_setting_names_one(setting, expected):
    with conf_vars({("workers", "state_store_backend"): setting}):
        assert uses_state_store_backend() is expected


@BY_NAME_AND_BY_URI
def test_a_call_and_its_reply_cross_the_wire_as_their_types(backend, scope):
    call = _serialize({"rows": 3}, scope)
    received = SerializeAssetStateStoreToRef.model_validate_json(call.model_dump_json())

    done = answer_call(router.handlers[SerializeAssetStateStoreToRef], received, _CTX)

    assert received == call
    assert isinstance(done, SidecarCallDone)
    assert read_reply(call, done) == AssetStateStoreRef(ref=f"{scope.name or scope.uri}/watermark")


def test_the_calls_and_replies_hide_the_values_and_references():
    for message in (
        _serialize({"password": "hunter2"}),
        AssetStateStoreValue(value={"password": "hunter2"}),
        DeserializeAssetStateStoreFromRef(stored="s3://hunter2/key"),
        AssetStateStoreRef(ref="s3://hunter2/key"),
    ):
        assert "hunter2" not in repr(message)
