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

from unittest import mock

import pytest
from uuid6 import uuid7

from airflow.sdk.bases.xcom import BaseXCom, XComCoordinate
from airflow.sdk.coordinators._sidecar.comms import SidecarCallFailed
from airflow.sdk.coordinators._sidecar.context import SidecarContext
from airflow.sdk.coordinators._sidecar.jobs.xcom import (
    LoadManyXCom,
    LoadXCom,
    PurgeXCom,
    StoreXCom,
    XComBackendError,
    XComValue,
    XComValues,
    load,
    load_many,
    purge,
    router,
    runs_in_sidecar,
    store,
)
from airflow.sdk.coordinators._sidecar.process import answer_call
from airflow.sdk.exceptions import ErrorType
from airflow.sdk.execution_time.comms import XComResult

from tests_common.test_utils.version_compat import AIRFLOW_V_3_3_PLUS

if not AIRFLOW_V_3_3_PLUS:
    pytest.skip("Coordinator is only compatible with Airflow >= 3.3.0", allow_module_level=True)


class _StoreXCom(BaseXCom):
    @classmethod
    def store_value(cls, coordinate, key, value):
        return {"ti_id": str(coordinate.ti_id), "value": value}


class _LoadXCom(BaseXCom):
    loaded: object = None

    @classmethod
    def load_value(cls, stored):
        return cls.loaded


class _RowLoadXCom(BaseXCom):
    @classmethod
    def load_value(cls, stored):
        return f"loaded {stored}"


class _FailingLoadXCom(BaseXCom):
    @classmethod
    def load_value(cls, stored):
        raise ImportError("cannot import the class of the value")


class _PurgeOnlyXCom(BaseXCom):
    @classmethod
    def purge(cls, xcom, *args):
        pass


class _SerializeOnlyXCom(BaseXCom):
    @staticmethod
    def serialize_value(value, *, key=None, task_id=None, dag_id=None, run_id=None, map_index=None):
        return value


class _DeserializeOnlyXCom(BaseXCom):
    @staticmethod
    def deserialize_value(result):
        return result.value


@pytest.mark.parametrize(
    ("xcom", "expected"),
    [
        pytest.param(BaseXCom, False, id="default-backend"),
        pytest.param(_StoreXCom, True, id="store_value"),
        pytest.param(_SerializeOnlyXCom, True, id="serialize_value"),
        pytest.param(_DeserializeOnlyXCom, True, id="deserialize_value"),
        pytest.param(_PurgeOnlyXCom, True, id="purge"),
    ],
)
def test_runs_in_sidecar(xcom, expected):
    assert runs_in_sidecar(xcom) is expected


def test_store_call_passes_the_coordinate_to_the_backend():
    ti_id = uuid7()
    call = StoreXCom.build(XComCoordinate("dag", "run", "task", ti_id), -1, "return_value", {"orders": 12})

    assert store(call, SidecarContext(xcom=_StoreXCom)) == XComValue(
        value={"ti_id": str(ti_id), "value": {"orders": 12}}
    )


@pytest.mark.parametrize(
    ("xcom", "loaded", "row", "expected"),
    [
        pytest.param(
            _FailingLoadXCom,
            None,
            "s3://bucket/xcom.json",
            "ImportError: cannot import the class of the value",
            id="cannot-load",
        ),
        pytest.param(
            BaseXCom,
            None,
            {"__classname__": "builtins.tuple", "__version__": 99, "__data__": [1]},
            "TypeError: ",
            id="cannot-decode",
        ),
        pytest.param(_LoadXCom, object(), "s3://bucket/xcom.json", "TypeError: ", id="cannot-encode"),
    ],
)
def test_load_call_fails_when_the_value_cannot_be_sent(xcom, loaded, row, expected):
    """A row the backend cannot turn into a value fails the read, rather than reaching the runtime raw."""
    _LoadXCom.loaded = loaded

    outcome = answer_call(load, LoadXCom(key="return_value", row=row), SidecarContext(xcom=xcom))

    assert isinstance(outcome, SidecarCallFailed)
    assert outcome.error.startswith(expected)


_CALL_TYPES = (StoreXCom, LoadXCom, LoadManyXCom, PurgeXCom)


def test_the_job_has_a_handler_for_each_of_its_calls():
    assert dict(router.handlers) == {
        StoreXCom: store,
        LoadXCom: load,
        LoadManyXCom: load_many,
        PurgeXCom: purge,
    }


@pytest.mark.parametrize("call_type", _CALL_TYPES)
def test_an_xcom_call_fails_with_an_xcom_backend_error(call_type):
    assert call_type.error_type is XComBackendError
    assert call_type.error_code is ErrorType.XCOM_BACKEND_ERROR


_XCOM_CALLS = [
    StoreXCom.build(XComCoordinate("dag", "run", "task", uuid7()), -1, "summary", "secret"),
    LoadXCom(key="summary", row="secret"),
    LoadManyXCom(key="summary", rows=["secret"]),
    PurgeXCom(key="summary", row="secret"),
]


@pytest.mark.parametrize("call", _XCOM_CALLS, ids=lambda call: type(call).__name__)
def test_an_xcom_call_has_no_timeout_and_no_fallback(call):
    """An XCom upload can take as long as the task may, so it has no limit of its own."""
    assert call.get_timeout() is None
    assert call.get_fallback(SidecarCallFailed(error="boom")) is None


@pytest.mark.parametrize("call", _XCOM_CALLS, ids=lambda call: type(call).__name__)
def test_an_xcom_call_leaves_its_payload_out_of_its_repr(call):
    """The sidecar logs a failed call by its repr, which must not hold XCom values."""
    assert "secret" not in repr(call)
    assert "summary" in repr(call)


def test_store_call_fails_when_the_value_cannot_be_decoded():
    """Keeping such a value in the XCom row would put the payload in the database."""
    call = StoreXCom.build(
        XComCoordinate("dag", "run", "task", uuid7()),
        -1,
        "return_value",
        {"__classname__": "builtins.tuple", "__version__": 99, "__data__": [1]},
    )

    outcome = answer_call(store, call, SidecarContext(xcom=_StoreXCom))

    assert isinstance(outcome, SidecarCallFailed)


def test_load_many_call_loads_each_row():
    result = load_many(LoadManyXCom(key="return_value", rows=["a", "b"]), SidecarContext(xcom=_RowLoadXCom))

    assert result == XComValues(values=["loaded a", "loaded b"])


@mock.patch.object(_PurgeOnlyXCom, "purge", autospec=True)
def test_purge_call_purges_the_row(mock_purge):
    call = PurgeXCom(key="return_value", row="s3://bucket/xcom.json")

    assert purge(call, SidecarContext(xcom=_PurgeOnlyXCom)) == XComValue()
    mock_purge.assert_called_once_with(XComResult(key="return_value", value="s3://bucket/xcom.json"))
