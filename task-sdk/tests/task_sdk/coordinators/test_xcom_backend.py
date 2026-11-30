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
from airflow.sdk.coordinators._sidecar import SidecarExit, answer_call
from airflow.sdk.coordinators._xcom_backend import (
    LoadManyXCom,
    LoadXCom,
    PurgeXCom,
    StoreXCom,
    XComBackendHandler,
    XComBackendResult,
    runs_in_sidecar,
)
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

    assert answer_call(XComBackendHandler(_StoreXCom), call) == XComBackendResult(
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

    result = answer_call(XComBackendHandler(xcom), LoadXCom(key="return_value", row=row))

    assert result.value is None
    assert result.error is not None
    assert result.error.startswith(expected)


def test_store_call_fails_when_the_value_cannot_be_decoded():
    """Keeping such a value in the XCom row would put the payload in the database."""
    call = StoreXCom.build(
        XComCoordinate("dag", "run", "task", uuid7()),
        -1,
        "return_value",
        {"__classname__": "builtins.tuple", "__version__": 99, "__data__": [1]},
    )

    result = answer_call(XComBackendHandler(_StoreXCom), call)

    assert result.value is None
    assert result.error is not None


def test_each_call_type_has_one_handler():
    registry = XComBackendHandler.__dict__["handle"].dispatcher.registry

    assert set(registry) - {object} == set(XComBackendHandler.calls)


def test_unknown_call_is_refused():
    with pytest.raises(ValueError, match="Unknown XCom backend call SidecarExit"):
        XComBackendHandler(BaseXCom).handle(SidecarExit())


@mock.patch.object(_LoadXCom, "loaded", {"orders": 12})
def test_load_many_call_loads_each_row():
    result = answer_call(XComBackendHandler(_LoadXCom), LoadManyXCom(key="return_value", rows=["a", "b"]))

    assert result == XComBackendResult(value=[{"orders": 12}, {"orders": 12}])


@mock.patch.object(_PurgeOnlyXCom, "purge", autospec=True)
def test_purge_call_purges_the_row(mock_purge):
    call = PurgeXCom(key="return_value", row="s3://bucket/xcom.json")

    assert answer_call(XComBackendHandler(_PurgeOnlyXCom), call) == XComBackendResult()
    mock_purge.assert_called_once_with(XComResult(key="return_value", value="s3://bucket/xcom.json"))
