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
"""How the values of a Python reference that a language SDK sent become the objects Python would pass."""

from __future__ import annotations

import datetime
import re
from typing import Any

import pytest

from airflow.providers.standard.triggers.file import FileDeleteTrigger
from airflow.sdk import Asset, AssetAlias, AssetAll, AssetAny
from airflow.sdk.coordinators._sidecar.jobs.python_kwargs import decode_python_kwargs
from airflow.sdk.definitions.asset import AssetAccessControl

from tests_common.test_utils.version_compat import AIRFLOW_V_3_3_PLUS

if not AIRFLOW_V_3_3_PLUS:
    pytest.skip("Coordinator is only compatible with Airflow >= 3.3.0", allow_module_level=True)


def decode_python_value(value: Any) -> Any:
    return decode_python_kwargs({"root": value})["root"]


def _dict(**items: Any) -> dict[str, Any]:
    return {"__type": "dict", "__var": items}


@pytest.mark.parametrize("value", ["text", "", 7, -2.5, 0, True, False, None, ["a", 1, None, [True]]])
def test_a_json_value_passes_through(value):
    assert decode_python_value(value) == value


def test_arguments_are_decoded_by_name():
    kwargs = {"path": "/tmp/in.csv", "depth": 2, "options": _dict(tags=["a", "b"])}

    assert decode_python_kwargs(kwargs) == {
        "path": "/tmp/in.csv",
        "depth": 2,
        "options": {"tags": ["a", "b"]},
    }


def test_a_map_is_decoded_at_any_depth():
    value = _dict(inner=_dict(items=[_dict(leaf=1), 2]))

    assert decode_python_value(value) == {"inner": {"items": [{"leaf": 1}, 2]}}


def test_a_datetime_is_the_aware_datetime_python_deserializes():
    decoded = decode_python_value({"__type": "datetime", "__var": 1_700_000_000.25})

    assert decoded == datetime.datetime(2023, 11, 14, 22, 13, 20, 250000, tzinfo=datetime.UTC)
    assert decoded.utcoffset() == datetime.timedelta(0)


@pytest.mark.parametrize("seconds", [90, 90.5, 0, -3600])
def test_a_duration_is_a_timedelta(seconds):
    assert decode_python_value({"__type": "timedelta", "__var": seconds}) == datetime.timedelta(
        seconds=seconds
    )


@pytest.mark.parametrize(
    "fields",
    [
        pytest.param(
            {"name": "orders", "uri": "gs://b/orders/", "group": "sales", "extra": {"k": 1}}, id="all"
        ),
        pytest.param({"name": "orders"}, id="name only"),
        pytest.param({"uri": "gs://b/orders/"}, id="uri only"),
    ],
)
@pytest.mark.parametrize("wrapped", [False, True], ids=["flat", "wrapped"])
def test_an_asset_is_an_asset_in_either_stored_form(fields, wrapped):
    value = {"__type": "asset", "__var": fields} if wrapped else {"__type": "asset", **fields}

    assert decode_python_value(value) == Asset(**fields)


def test_the_uri_of_an_asset_is_normalized_as_python_normalizes_it():
    decoded = decode_python_value({"__type": "asset", "name": "o", "uri": "HTTP://example.com/o/?b=2&a=1"})

    assert decoded.uri == "http://example.com/o?a=1&b=2"


def test_the_access_control_of_an_asset_is_kept():
    access = {"producer_teams": ["a"], "consumer_teams": ["b"], "allow_global": False}

    decoded = decode_python_value({"__type": "asset", "name": "o", "access_control": access})

    assert decoded.access_control == AssetAccessControl(**access)


def test_the_description_of_an_asset_is_kept():
    decoded = decode_python_value({"__type": "asset", "name": "o", "description": "All orders"})

    assert decoded.description == "All orders"


@pytest.mark.parametrize("queue", [None, "fast"])
def test_an_asset_has_the_watchers_the_author_gave_it(queue):
    trigger = {
        "classpath": "airflow.providers.standard.triggers.file.FileDeleteTrigger",
        "kwargs": {"filepath": "/tmp/in.csv", "poke_interval": 2},
        "queue": queue,
    }

    decoded = decode_python_value(
        {"__type": "asset", "name": "o", "watchers": [{"name": "incoming", "trigger": trigger}]}
    )

    [watcher] = decoded.watchers
    assert watcher.name == "incoming"
    assert isinstance(watcher.trigger, FileDeleteTrigger)
    assert (watcher.trigger.filepath, watcher.trigger.poke_interval) == ("/tmp/in.csv", 2)
    assert watcher.trigger.queue == queue


def test_an_alias_and_a_reference_are_what_python_builds():
    assert decode_python_value({"__type": "asset_alias", "name": "daily", "group": "g"}) == AssetAlias(
        "daily", group="g"
    )
    assert decode_python_value({"__type": "asset_alias", "name": "daily"}) == AssetAlias("daily")
    assert decode_python_value({"__type": "asset_ref", "name": "orders"}) == Asset.ref(name="orders")
    assert decode_python_value({"__type": "asset_ref", "uri": "gs://b/o"}) == Asset.ref(uri="gs://b/o")


def test_a_condition_holds_the_objects_python_would():
    a, b, c = Asset("a"), Asset("b"), Asset.ref(name="c")
    value = {
        "__type": "asset_any",
        "objects": [
            {
                "__type": "asset_all",
                "objects": [{"__type": "asset", "name": "a"}, {"__type": "asset", "name": "b"}],
            },
            {"__type": "asset_ref", "name": "c"},
        ],
    }

    assert decode_python_value(value) == AssetAny(AssetAll(a, b), c)


def test_an_asset_may_sit_among_the_arguments():
    kwargs = {
        "assets": [{"__type": "asset", "name": "a"}],
        "extra": _dict(asset={"__type": "asset", "name": "b"}),
    }

    assert decode_python_kwargs(kwargs) == {"assets": [Asset("a")], "extra": {"asset": Asset("b")}}


_BARE_MAP = "root: A map must be wrapped as {'__type': 'dict', '__var': {...}}"


@pytest.mark.parametrize(
    ("value", "message"),
    [
        pytest.param(float("nan"), "root: Input should be a finite number", id="nan"),
        pytest.param({"depth": 2}, _BARE_MAP, id="a bare map"),
        pytest.param({"__type": 5, "__var": {}}, _BARE_MAP, id="a tag that is not a string"),
        pytest.param(b"raw", "root: A value of type bytes is not supported", id="bytes"),
        pytest.param(
            {"__type": "dict"}, "root: Input should be a valid dictionary", id="a tag without a value"
        ),
        pytest.param(
            {"__type": "datetime", "__var": "2024-01-01"},
            "root: Input should be a valid number",
            id="a datetime string",
        ),
        pytest.param(
            {"__type": "timedelta", "__var": True},
            "root: Input should be a valid number",
            id="a duration bool",
        ),
        pytest.param(
            {"__type": "timedelta", "__var": float("inf")},
            "root: Input should be a finite number",
            id="an infinite duration",
        ),
        pytest.param(
            {"__type": "set", "__var": [1]}, "root: The value type 'set' is not supported", id="a set"
        ),
        pytest.param(
            {"__type": "asset", "__var": []},
            "root: Input should be a valid dictionary or instance of _AssetFields",
            id="an asset that is not a map",
        ),
        pytest.param(
            {"__type": "asset", "name": "a", "uri": "airflow://x"},
            "root: Asset scheme 'airflow' is reserved",
            id="a reserved scheme",
        ),
        pytest.param(
            {"__type": "asset"},
            "root: TypeError: Asset() requires either 'name' or 'uri'",
            id="an asset without a key",
        ),
        pytest.param(
            {"__type": "asset", "name": "a", "watchers": [{"name": "w"}]},
            "root/watchers/0/trigger: Field required",
            id="a watcher without a trigger",
        ),
        pytest.param(
            {
                "__type": "asset",
                "name": "a",
                "watchers": [{"name": "w", "trigger": {"classpath": "airflow.sdk.Asset"}}],
            },
            "root/watchers/0/trigger: TypeError: airflow.sdk.Asset is not a BaseEventTrigger, "
            "which an asset watcher needs",
            id="a watcher whose trigger is not an event trigger",
        ),
        pytest.param(
            {"__type": "asset", "name": "a", "access_control": {"unknown": 1}},
            "root/access_control: TypeError: AssetAccessControl.__init__() got an unexpected keyword "
            "argument 'unknown'",
            id="a bad access control",
        ),
        pytest.param(
            {"__type": "asset_ref"},
            "root: TypeError: Asset reference expects keyword argument 'name' or 'uri'",
            id="a reference without a key",
        ),
        pytest.param(
            {"__type": "asset_alias", "name": ""},
            "root: AssetAlias name cannot be empty",
            id="an unnamed alias",
        ),
        pytest.param(
            {"__type": "asset_all", "objects": [1]},
            "root: TypeError: expect asset expressions in condition",
            id="a condition of a number",
        ),
    ],
)
def test_a_value_python_has_no_counterpart_for_is_refused(value, message):
    with pytest.raises(ValueError, match=f"^{re.escape(message)}$"):
        decode_python_value(value)


@pytest.mark.parametrize("tag", ["datetime", "timedelta"])
def test_a_number_python_cannot_hold_as_a_time_is_refused(tag):
    with pytest.raises(ValueError, match="^root: "):
        decode_python_value({"__type": tag, "__var": 1e300})


@pytest.mark.parametrize(
    ("kwargs", "where"),
    [
        pytest.param({"a": float("nan")}, "a", id="an argument"),
        pytest.param({"a": [1, [2, {"__type": "set", "__var": []}]]}, "a/1/1", id="in a list"),
        pytest.param({"a": _dict(b=_dict(c=float("inf")))}, "a/b/c", id="in a map"),
        pytest.param(
            {
                "a": {
                    "__type": "asset_all",
                    "objects": [{"__type": "asset", "name": "x", "uri": "airflow://x"}],
                }
            },
            "a/objects/0",
            id="in a condition",
        ),
    ],
)
def test_a_refusal_names_where_the_value_sits(kwargs, where):
    with pytest.raises(ValueError, match=f"^{re.escape(where)}: "):
        decode_python_kwargs(kwargs)


def test_every_refused_value_is_named():
    kwargs = {"a": {"depth": 2}, "b": 1, "c": [float("nan"), _dict(d={"__type": "set", "__var": []})]}

    with pytest.raises(ValueError, match="^a: ") as ctx:
        decode_python_kwargs(kwargs)

    assert [line.partition(": ")[0] for line in str(ctx.value).splitlines()] == ["a", "c/0", "c/1/d"]
