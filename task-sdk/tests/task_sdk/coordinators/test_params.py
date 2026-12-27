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

import copy
from unittest import mock

import pytest

from airflow.sdk.api.datamodels._generated import TaskParam, TaskParamSource
from airflow.sdk.coordinators._params import (
    InvalidTaskParamError,
    _NamedParam,
    resolve_task_params,
    runtime_receives_params,
)

from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.version_compat import AIRFLOW_V_3_3_PLUS

if not AIRFLOW_V_3_3_PLUS:
    pytest.skip("Coordinator is only compatible with Airflow >= 3.3.0", allow_module_level=True)

_OVERRIDES = ("core", "dag_run_conf_overrides_params")


def _params() -> dict[str, TaskParam]:
    return {
        "region": TaskParam(
            value="us", json_schema={"enum": ["us", "eu"]}, description="Where", source=TaskParamSource.DAG
        ),
        "owner": TaskParam(required=True, json_schema={"type": "string"}, source=TaskParamSource.DAG),
        "limit": TaskParam(value=5, json_schema={"type": "integer"}, source=TaskParamSource.TASK),
    }


def _values(params: dict[str, TaskParam]) -> dict[str, object]:
    return {name: param.value for name, param in params.items()}


class TestResolveTaskParams:
    def test_defaults_resolve_to_their_values(self):
        resolved = resolve_task_params({"region": _params()["region"], "limit": _params()["limit"]}, None)

        assert _values(resolved) == {"region": "us", "limit": 5}
        assert all(param.required is False for param in resolved.values())

    def test_keeps_the_order_and_metadata_of_each_param(self):
        resolved = resolve_task_params(_params(), {"owner": "jason"})

        assert list(resolved) == ["region", "owner", "limit"]
        assert resolved["region"].description == "Where"
        assert resolved["region"].json_schema == {"enum": ["us", "eu"]}
        assert resolved["region"].source == TaskParamSource.DAG
        assert resolved["limit"].source == TaskParamSource.TASK

    @conf_vars({_OVERRIDES: "True"})
    def test_conf_overrides_the_defaults_when_the_worker_allows_it(self):
        resolved = resolve_task_params(_params(), {"owner": "jason", "region": "eu", "limit": 9})

        assert _values(resolved) == {"region": "eu", "owner": "jason", "limit": 9}

    @conf_vars({_OVERRIDES: "False"})
    def test_conf_is_ignored_when_the_worker_does_not_allow_it(self):
        params = {"region": _params()["region"], "limit": _params()["limit"]}

        resolved = resolve_task_params(params, {"region": "eu", "extra": 1})

        assert _values(resolved) == {"region": "us", "limit": 5}

    @conf_vars({_OVERRIDES: "False"})
    def test_required_param_stays_missing_when_conf_is_ignored(self):
        with pytest.raises(InvalidTaskParamError, match="^param 'owner' has no value$"):
            resolve_task_params(_params(), {"owner": "jason"})

    @conf_vars({_OVERRIDES: "True"})
    def test_required_param_without_a_value_raises(self):
        with pytest.raises(InvalidTaskParamError, match="^param 'owner' has no value$"):
            resolve_task_params(_params(), {})

    @conf_vars({_OVERRIDES: "True"})
    def test_conf_value_that_fails_the_schema_raises(self):
        with pytest.raises(InvalidTaskParamError, match="^param 'limit' failed 'type'$"):
            resolve_task_params(_params(), {"owner": "jason", "limit": "many"})

    @conf_vars({_OVERRIDES: "True"})
    def test_default_that_fails_the_schema_raises(self):
        params = {"days": TaskParam(value=0, json_schema={"type": "integer", "minimum": 1})}

        with pytest.raises(InvalidTaskParamError, match="^param 'days' failed 'minimum'$"):
            resolve_task_params(params, None)

    @pytest.mark.parametrize(
        "conf",
        [pytest.param(None, id="no-conf"), pytest.param({"region": "eu"}, id="conf-overrides")],
    )
    @conf_vars({_OVERRIDES: "True"})
    @mock.patch("urllib.request.urlopen", autospec=True)
    def test_a_remote_ref_is_refused_without_being_fetched(self, mock_urlopen, conf):
        params = {"region": TaskParam(value="us", json_schema={"$ref": "https://example.com/region.json"})}

        with pytest.raises(
            InvalidTaskParamError, match=r"^param 'region' has a \$ref that cannot be resolved$"
        ):
            resolve_task_params(params, conf)
        mock_urlopen.assert_not_called()

    @mock.patch("urllib.request.urlopen", autospec=True)
    def test_a_copied_param_still_refuses_a_remote_ref(self, mock_urlopen):
        param = _NamedParam("region", "us", schema={"$ref": "https://example.com/region.json"})

        copied = copy.copy(param)

        assert type(copied) is _NamedParam
        with pytest.raises(
            InvalidTaskParamError, match=r"^param 'region' has a \$ref that cannot be resolved$"
        ):
            copied.resolve()
        mock_urlopen.assert_not_called()

    @pytest.mark.parametrize(
        "schema",
        [pytest.param({"type": 12}, id="invalid-schema"), pytest.param({"$ref": "#/missing"}, id="bad-ref")],
    )
    def test_suppress_exception_still_raises_where_param_does(self, schema):
        with pytest.raises(InvalidTaskParamError, match="^param 'region' "):
            _NamedParam("region", "us", schema=schema).resolve(suppress_exception=True)

    def test_suppress_exception_returns_none_for_a_value_that_fails_the_schema(self):
        param = _NamedParam("region", "ap", schema={"enum": ["us", "eu"]})

        assert param.resolve(suppress_exception=True) is None

    def test_a_ref_within_the_schema_resolves(self):
        schema = {"$defs": {"region": {"enum": ["us", "eu"]}}, "$ref": "#/$defs/region"}
        params = {"region": TaskParam(value="us", json_schema=schema)}

        assert resolve_task_params(params, None)["region"].value == "us"
        with pytest.raises(InvalidTaskParamError, match="^param 'region' failed 'enum'$"):
            resolve_task_params({"region": TaskParam(value="ap", json_schema=schema)}, None)

    @conf_vars({_OVERRIDES: "True"})
    def test_conf_key_without_a_declared_param_is_kept_without_a_schema(self):
        resolved = resolve_task_params({"region": _params()["region"]}, {"extra": {"a": [1]}})

        assert list(resolved) == ["region", "extra"]
        assert resolved["extra"].value == {"a": [1]}
        assert resolved["extra"].json_schema == {}
        assert resolved["extra"].source is None

    @conf_vars({_OVERRIDES: "True"})
    def test_null_default_is_a_default(self):
        params = {"note": TaskParam(value=None, json_schema={"type": ["string", "null"]})}

        resolved = resolve_task_params(params, None)

        assert resolved["note"].value is None
        assert resolved["note"].required is False

    @conf_vars({_OVERRIDES: "True"})
    def test_null_conf_value_replaces_a_default(self):
        params = {"note": TaskParam(value="x", json_schema={"type": ["string", "null"]})}

        assert resolve_task_params(params, {"note": None})["note"].value is None

    @conf_vars({_OVERRIDES: "True"})
    def test_does_not_change_the_params_it_is_given(self):
        params = _params()

        resolve_task_params(params, {"owner": "jason", "region": "eu"})

        assert params["owner"].required is True
        assert params["owner"].value is None
        assert params["region"].value == "us"

    @conf_vars({_OVERRIDES: "True"})
    @mock.patch("airflow.sdk.definitions.param.mask_secret", autospec=True)
    def test_masks_password_values(self, mock_mask_secret):
        params = {
            "token": TaskParam(value="default-token", json_schema={"type": "string", "format": "password"}),
            "region": TaskParam(value="us", json_schema={"type": "string"}),
        }

        resolve_task_params(params, {"token": "conf-token"})

        assert mock.call("conf-token") in mock_mask_secret.call_args_list
        assert mock.call("default-token") in mock_mask_secret.call_args_list
        assert mock.call("us") not in mock_mask_secret.call_args_list


class TestRuntimeReceivesParams:
    @pytest.mark.parametrize(
        ("schema_version", "expected"),
        [
            pytest.param(None, True, id="head"),
            pytest.param("2027-02-28", True, id="the-version-that-adds-params"),
            pytest.param("2026-12-01", False, id="older"),
            pytest.param("2026-10-30", False, id="released-1.0.0"),
        ],
    )
    def test_only_a_runtime_on_a_schema_with_params_receives_them(self, schema_version, expected):
        assert runtime_receives_params(schema_version) is expected
