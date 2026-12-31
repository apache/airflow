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

import datetime
from contextlib import nullcontext
from typing import Literal
from unittest import mock

import pytest
from jsonschema import FormatChecker

from airflow.sdk import DAG, BaseOperator
from airflow.sdk.definitions.param import Param, ParamsDict, process_params
from airflow.sdk.exceptions import ParamValidationError, RemovedInAirflow4Warning
from airflow.serialization.definitions.param import SerializedParam
from airflow.serialization.serialized_objects import BaseSerialization

from tests_common.test_utils.config import conf_vars


class TestParam:
    def test_param_without_schema(self):
        p = Param("test")
        assert p.resolve() == "test"

        p.value = 10
        assert p.resolve() == 10

    def test_null_param(self):
        p = Param()
        with pytest.raises(ParamValidationError, match="No value passed and Param has no default value"):
            p.resolve()
        assert p.resolve(None) is None
        assert p.dump()["value"] is None
        assert not p.has_value

        p = Param(None)
        assert p.resolve() is None
        assert p.resolve(None) is None
        assert p.dump()["value"] is None
        assert not p.has_value

        p = Param(None, type="null")
        assert p.resolve() is None
        assert p.resolve(None) is None
        assert p.dump()["value"] is None
        assert not p.has_value
        with pytest.raises(ParamValidationError):
            p.resolve("test")

    def test_string_param(self):
        p = Param("test", type="string")
        assert p.resolve() == "test"

        p = Param("test")
        assert p.resolve() == "test"

        p = Param("10.0.0.0", type="string", format="ipv4")
        assert p.resolve() == "10.0.0.0"

        p = Param(type="string")
        with pytest.raises(ParamValidationError):
            p.resolve(None)
        with pytest.raises(ParamValidationError, match="No value passed and Param has no default value"):
            p.resolve()

    @pytest.mark.parametrize(
        "dt",
        [
            pytest.param("2022-01-02T03:04:05.678901Z", id="microseconds-zed-timezone"),
            pytest.param("2022-01-02T03:04:05.678Z", id="milliseconds-zed-timezone"),
            pytest.param("2022-01-02T03:04:05+00:00", id="seconds-00-00-timezone"),
            pytest.param("2022-01-02T03:04:05+04:00", id="seconds-custom-timezone"),
        ],
    )
    def test_string_rfc3339_datetime_format(self, dt):
        """Test valid rfc3339 datetime."""
        assert Param(dt, type="string", format="date-time").resolve() == dt

    @pytest.mark.parametrize(
        "dt",
        [
            pytest.param("2022-01-02", id="date"),
            pytest.param("03:04:05", id="time"),
            pytest.param("Thu, 04 Mar 2021 05:06:07 GMT", id="rfc2822-datetime"),
        ],
    )
    def test_string_datetime_invalid_format(self, dt):
        """Test invalid iso8601 and rfc3339 datetime format."""
        with pytest.raises(ParamValidationError, match="is not a 'date-time'"):
            Param(dt, type="string", format="date-time").resolve()

    @mock.patch.dict(FormatChecker.checkers)
    def test_string_datetime_validated_without_rfc3339_validator(self):
        """A default install has no rfc3339-validator, so jsonschema registers no date-time checker."""
        FormatChecker.checkers.pop("date-time", None)
        with pytest.raises(ParamValidationError, match="is not a 'date-time'"):
            Param("garbage", type="string", format="date-time").resolve()
        assert Param("2024-01-01t00:00:00z", type="string", format="date-time").resolve()

    @pytest.mark.parametrize("value", ["2024-01-01T00:00:00", "2024-01-01 00:00:00+00:00"])
    def test_string_iso8601_datetime_warns_and_is_accepted_unchanged(self, value):
        with pytest.warns(RemovedInAirflow4Warning, match="is deprecated"):
            assert Param(value, type="string", format="date-time").resolve() == value

    def test_string_time_format(self):
        """Test string time format."""
        assert Param("03:04:05", type="string", format="time").resolve() == "03:04:05"

        error_pattern = "is not a 'time'"
        with pytest.raises(ParamValidationError, match=error_pattern):
            Param("03:04:05.06", type="string", format="time").resolve()

        with pytest.raises(ParamValidationError, match=error_pattern):
            Param("03:04", type="string", format="time").resolve()

        with pytest.raises(ParamValidationError, match=error_pattern):
            Param("24:00:00", type="string", format="time").resolve()

    @pytest.mark.parametrize(
        "date_string",
        [
            "2021-01-01",
        ],
    )
    def test_string_date_format(self, date_string):
        """Test string date format."""
        assert Param(date_string, type="string", format="date").resolve() == date_string

    # Note that 20120503 behaved differently in 3.11.3 Official python image. It was validated as a date
    # there but it started to fail again in 3.11.4 released on 2023-07-05.
    @pytest.mark.parametrize(
        "date_string",
        [
            "01/01/2021",
            "21 May 1975",
            "20120503",
        ],
    )
    def test_string_date_format_error(self, date_string):
        """Test string date format failures."""
        with pytest.raises(ParamValidationError, match="is not a 'date'"):
            Param(date_string, type="string", format="date").resolve()

    @pytest.mark.parametrize(
        "duration",
        [
            pytest.param("PT15M", id="minutes-only"),
            pytest.param("P1Y", id="years-only"),
            pytest.param("P1W", id="weeks-only"),
            pytest.param("P1D", id="days-only"),
            pytest.param("PT1H", id="hours-only"),
            pytest.param("PT30S", id="seconds-only"),
            pytest.param("P1DT2H", id="days-and-hours"),
            pytest.param("P1Y2M3DT4H5M6S", id="full-duration"),
            pytest.param("PT1.5H", id="fractional-hours-dot"),
        ],
    )
    def test_string_duration_format(self, duration):
        """Test valid ISO 8601 duration strings."""
        assert Param(duration, type="string", format="duration").resolve() == duration

    @pytest.mark.parametrize(
        "duration",
        [
            pytest.param("P", id="bare-P"),
            pytest.param("PT", id="bare-PT"),
            pytest.param("invalid", id="plain-text"),
            pytest.param("15M", id="missing-P-prefix"),
            pytest.param("1Y2M", id="no-P-prefix"),
        ],
    )
    def test_string_duration_format_error(self, duration):
        """Test invalid ISO 8601 duration strings."""
        with pytest.raises(ParamValidationError, match="is not a 'duration'"):
            Param(duration, type="string", format="duration").resolve()

    def test_int_param(self):
        p = Param(5)
        assert p.resolve() == 5

        p = Param(type="integer", minimum=0, maximum=10)
        assert p.resolve(value=5) == 5

        with pytest.raises(ParamValidationError):
            p.resolve(value=20)

    def test_number_param(self):
        p = Param(42, type="number")
        assert p.resolve() == 42

        p = Param(1.2, type="number")
        assert p.resolve() == 1.2

        p = Param("42", type="number")
        with pytest.raises(ParamValidationError):
            p.resolve()

    def test_list_param(self):
        p = Param([1, 2], type="array")
        assert p.resolve() == [1, 2]

    def test_dict_param(self):
        p = Param({"a": 1, "b": 2}, type="object")
        assert p.resolve() == {"a": 1, "b": 2}

    def test_composite_param(self):
        p = Param(type=["string", "number"])
        assert p.resolve(value="abc") == "abc"
        assert p.resolve(value=5.0) == 5.0

    def test_param_with_description(self):
        p = Param(10, description="Sample description")
        assert p.description == "Sample description"

    def test_suppress_exception(self):
        p = Param("abc", type="string", minLength=2, maxLength=4)
        assert p.resolve() == "abc"

        p.value = "long_string"
        assert p.resolve(suppress_exception=True) is None

    def test_explicit_schema(self):
        p = Param("abc", schema={type: "string"})
        assert p.resolve() == "abc"

    def test_custom_param(self):
        class S3Param(Param):
            def __init__(self, path: str):
                schema = {"type": "string", "pattern": r"s3:\/\/(.+?)\/(.+)"}
                super().__init__(default=path, schema=schema)

        p = S3Param("s3://my_bucket/my_path")
        assert p.resolve() == "s3://my_bucket/my_path"

        p = S3Param("file://not_valid/s3_path")
        with pytest.raises(ParamValidationError):
            p.resolve()

    def test_value_saved(self):
        p = Param("hello", type="string")
        assert p.resolve("world") == "world"
        assert p.resolve() == "world"

    def test_dump(self):
        p = Param("hello", description="world", type="string", minLength=2)
        dump = p.dump()
        assert dump == {
            "__class": "airflow.sdk.definitions.param.Param",
            "value": "hello",
            "description": "world",
            "schema": {"type": "string", "minLength": 2},
            "source": None,
        }

    @pytest.mark.parametrize(
        "param",
        [
            Param("my value", description="hello", schema={"type": "string"}),
            Param("my value", description="hello"),
            Param(None, description=None),
            Param([True], type="array", items={"type": "boolean"}),
            Param(),
        ],
    )
    def test_param_serialization(self, param: Param):
        """
        Test to make sure that native Param objects can be correctly serialized
        """

        serializer = BaseSerialization()
        serialized_param = serializer.serialize(param)
        restored_param: Param = serializer.deserialize(serialized_param)

        assert restored_param.value == param.value
        assert isinstance(restored_param, SerializedParam)
        assert restored_param.description == param.description
        assert restored_param.schema == param.schema

    @pytest.mark.parametrize(
        ("default", "should_raise"),
        [
            pytest.param({0, 1, 2}, True, id="default-non-JSON-serializable"),
            pytest.param(None, False, id="default-None"),  # Param init should not warn
            pytest.param({"b": 1}, False, id="default-JSON-serializable"),  # Param init should not warn
        ],
    )
    def test_param_json_validation(self, default, should_raise):
        exception_msg = "All provided parameters must be json-serializable"
        cm = pytest.raises(ParamValidationError, match=exception_msg) if should_raise else nullcontext()
        with cm:
            p = Param(default=default)
        if not should_raise:
            p.resolve()  # when resolved with NOTSET, should not warn.
            p.resolve(value={"a": 1})  # when resolved with JSON-serializable, should not warn.
            with pytest.raises(ParamValidationError, match=exception_msg):
                p.resolve(value={1, 2, 3})  # when resolved with not JSON-serializable, should warn.


class TestParamsDict:
    def test_params_dict(self):
        # Init with a simple dictionary
        pd = ParamsDict(dict_obj={"key": "value"})
        assert isinstance(pd.get_param("key"), Param)
        assert pd["key"] == "value"
        assert pd.suppress_exception is False

        # Init with a dict which contains Param objects
        pd2 = ParamsDict({"key": Param("value", type="string")}, suppress_exception=True)
        assert isinstance(pd2.get_param("key"), Param)
        assert pd2["key"] == "value"
        assert pd2.suppress_exception is True

        # Init with another object of another ParamsDict
        pd3 = ParamsDict(pd2)
        assert isinstance(pd3.get_param("key"), Param)
        assert pd3["key"] == "value"
        assert pd3.suppress_exception is False  # as it's not a deepcopy of pd2

        # Dump the ParamsDict
        assert pd.dump() == {"key": "value"}
        assert pd2.dump() == {"key": "value"}
        assert pd3.dump() == {"key": "value"}

        # Validate the ParamsDict
        plain_dict = pd.validate()
        assert isinstance(plain_dict, dict)
        pd2.validate()
        pd3.validate()

        # Update the ParamsDict
        with pytest.raises(ParamValidationError, match=r"Invalid input for param key: 1 is not"):
            pd3["key"] = 1

        # Should not raise an error as suppress_exception is True
        pd2["key"] = 1
        pd2.validate()

    def test_update(self):
        pd = ParamsDict({"key": Param("value", type="string")})

        pd.update({"key": "a"})
        internal_value = pd.get_param("key")
        assert isinstance(internal_value, Param)
        with pytest.raises(ParamValidationError, match=r"Invalid input for param key: 1 is not"):
            pd.update({"key": 1})

    def test_repr(self):
        pd = ParamsDict({"key": Param("value", type="string")})
        assert repr(pd) == "{'key': 'value'}"

    @pytest.mark.parametrize("source", ("dag", "task"))
    def test_fill_missing_param_source(self, source: Literal["dag", "task"]):
        pd = ParamsDict(
            {
                "key": Param("value", type="string"),
                "key2": "value2",
            }
        )
        pd._fill_missing_param_source(source)
        for param in pd.values():
            assert param.source == source

    def test_fill_missing_param_source_not_overwrite_existing(self):
        pd = ParamsDict(
            {
                "key": Param("value", type="string", source="dag"),
                "key2": "value2",
                "key3": "value3",
            }
        )
        pd._fill_missing_param_source("task")
        for key, expected_source in (
            ("key", "dag"),
            ("key2", "task"),
            ("key3", "task"),
        ):
            assert pd.get_param(key).source == expected_source

    def test_filter_params_by_source(self):
        pd = ParamsDict(
            {
                "key": Param("value", type="string", source="dag"),
                "key2": Param("value", source="task"),
            }
        )
        assert ParamsDict.filter_params_by_source(pd, "dag") == ParamsDict(
            {"key": Param("value", type="string", source="dag")},
        )
        assert ParamsDict.filter_params_by_source(pd, "task") == ParamsDict(
            {
                "key2": Param("value", source="task"),
            }
        )


class TestDagParam:
    @pytest.mark.parametrize(
        ("context", "expected"),
        [
            pytest.param({"params": {"x": "from-params"}}, "from-params", id="params-win-over-default"),
            pytest.param({}, "from-default", id="default-without-params"),
        ],
    )
    def test_resolve(self, context, expected):
        dag = DAG("dag_with_param", schedule=None)

        assert dag.param("x", "from-default").resolve(context) == expected

    def test_resolve_same_name_with_different_defaults(self):
        dag = DAG("dag_with_param", schedule=None)
        first = dag.param("x", "first")
        second = dag.param("x", "second")
        context = {"params": dag.params}

        assert first.resolve(context) == second.resolve(context) == "second"


class TestProcessParams:
    def _make_dag(self, params: dict) -> mock.MagicMock:
        dag = mock.MagicMock(spec=DAG)
        dag.params = ParamsDict(params)
        return dag

    def _make_task(self) -> mock.MagicMock:
        task = mock.MagicMock(spec=BaseOperator)
        task.params = None
        return task

    @mock.patch("airflow.sdk.definitions.param.mask_secret", autospec=True)
    def test_masks_string_param_declared_as_password(self, mock_mask_secret):
        dag = self._make_dag({"one_time_code": Param("default", type="string", format="password")})
        task = self._make_task()

        resolved = process_params(
            dag, task, {"one_time_code": "super-secret-value"}, suppress_exception=False
        )

        assert resolved["one_time_code"] == "super-secret-value"
        # The raw conf value, the stale default (registered before the debug log line) and the
        # final resolved value all get registered; masker patterns are a set, so overlap is fine.
        mock_mask_secret.assert_any_call("default")
        mock_mask_secret.assert_any_call("super-secret-value")

    @mock.patch("airflow.sdk.definitions.param.mask_secret", autospec=True)
    def test_does_not_mask_plain_string_param(self, mock_mask_secret):
        dag = self._make_dag({"greeting": Param("default", type="string")})
        task = self._make_task()

        resolved = process_params(dag, task, {"greeting": "hello"}, suppress_exception=False)

        assert resolved["greeting"] == "hello"
        mock_mask_secret.assert_not_called()

    @mock.patch("airflow.sdk.definitions.param.mask_secret", autospec=True)
    def test_ignores_non_string_password_format_param(self, mock_mask_secret):
        # format="password" on a non-string type is not a supported combination;
        # it must not crash and must not attempt to mask a non-string value.
        dag = self._make_dag({"retry_count": Param(3, type="integer", format="password")})
        task = self._make_task()

        resolved = process_params(dag, task, {"retry_count": 5}, suppress_exception=False)

        assert resolved["retry_count"] == 5
        mock_mask_secret.assert_not_called()

    @mock.patch("airflow.sdk.definitions.param.mask_secret", autospec=True)
    def test_does_not_mask_when_key_has_no_declared_param(self, mock_mask_secret):
        dag = self._make_dag({})
        task = self._make_task()

        resolved = process_params(dag, task, {"undeclared_key": "value"}, suppress_exception=False)

        assert resolved["undeclared_key"] == "value"
        mock_mask_secret.assert_not_called()

    @mock.patch("airflow.sdk.definitions.param.logger", autospec=True)
    @mock.patch("airflow.sdk.definitions.param.mask_secret", autospec=True)
    def test_masks_dagrun_conf_value_before_debug_log(self, mock_mask_secret, mock_logger):
        # Regression test: dag_run_conf_overrides_params=True (the default) logs dagrun_conf via
        # logger.debug(). mask_secret() must be called before that log line, not after, or the
        # SecretsMasker filter won't yet know to redact the value from the emitted log record.
        events = []
        mock_mask_secret.side_effect = lambda *args, **kwargs: events.append("mask_secret")
        mock_logger.debug.side_effect = lambda *args, **kwargs: events.append("debug")

        dag = self._make_dag({"one_time_code": Param("default", type="string", format="password")})
        task = self._make_task()

        process_params(dag, task, {"one_time_code": "super-secret-value"}, suppress_exception=False)

        assert "mask_secret" in events
        assert "debug" in events
        assert events.index("mask_secret") < events.index("debug"), (
            "mask_secret must be registered before the debug log referencing dagrun_conf"
        )

    @mock.patch("airflow.sdk.definitions.param.logger", autospec=True)
    @mock.patch("airflow.sdk.definitions.param.mask_secret", autospec=True)
    def test_masks_password_default_before_debug_log(self, mock_mask_secret, mock_logger):
        # Regression test: a password-format param's *default* value (never overridden by
        # dagrun_conf) must also be registered before the debug log line, since that log line
        # renders `params` itself, not just `dagrun_conf`. Masking only dagrun_conf's values
        # would miss this default entirely.
        events = []
        mock_mask_secret.side_effect = lambda *args, **kwargs: events.append(("mask_secret", args[0]))
        mock_logger.debug.side_effect = lambda *args, **kwargs: events.append(("debug", None))

        dag = self._make_dag(
            {"one_time_code": Param("default-secret-value", type="string", format="password")}
        )
        task = self._make_task()

        # dagrun_conf touches an unrelated key only; one_time_code keeps its default.
        process_params(dag, task, {"unrelated_key": "not-a-secret"}, suppress_exception=False)

        debug_index = events.index(("debug", None))
        assert ("mask_secret", "default-secret-value") in events[:debug_index], (
            "the default value must be masked before the debug log, not after"
        )

    @conf_vars({("core", "dag_run_conf_overrides_params"): "False"})
    @mock.patch("airflow.sdk.definitions.param.mask_secret", autospec=True)
    def test_masks_dagrun_conf_even_when_overrides_params_disabled(self, mock_mask_secret):
        # Regression test: dag_run.conf remains readable from task code/templates via
        # context["dag_run"].conf regardless of dag_run_conf_overrides_params, so a password-format
        # value in dagrun_conf must be masked even when this setting is False and dagrun_conf never
        # gets merged into task params at all.
        dag = self._make_dag({"one_time_code": Param("default", type="string", format="password")})
        task = self._make_task()

        resolved = process_params(
            dag, task, {"one_time_code": "super-secret-value"}, suppress_exception=False
        )

        # With the override disabled, the task's resolved params keep the default, not the conf
        # value, but the conf value itself must still have been registered with the masker.
        assert resolved["one_time_code"] == "default"
        mock_mask_secret.assert_any_call("super-secret-value")

    @mock.patch("airflow.sdk.definitions.param.mask_secret", autospec=True)
    def test_masks_optional_string_param_declared_as_password(self, mock_mask_secret):
        dag = self._make_dag({"one_time_code": Param(None, type=["string", "null"], format="password")})
        task = self._make_task()

        resolved = process_params(
            dag, task, {"one_time_code": "super-secret-value"}, suppress_exception=False
        )

        assert resolved["one_time_code"] == "super-secret-value"
        mock_mask_secret.assert_any_call("super-secret-value")


AFTER_START = {"formatExclusiveMinimum": {"$data": "1/start"}}
ON_OR_AFTER_START = {"formatMinimum": {"$data": "1/start"}}


def _date_range(start, end, bound, fmt="date", suppress_exception=False):
    nullable = {"type": ["null", "string"], "format": fmt}
    return ParamsDict(
        {"start": Param(start, **nullable), "end": Param(end, **nullable, **bound)},
        suppress_exception=suppress_exception,
    )


class TestParamsDictDateBounds:
    @pytest.mark.parametrize(
        ("start", "end", "bound", "fmt"),
        [
            pytest.param("2026-10-01", "2026-10-01", ON_OR_AFTER_START, "date", id="on-or-after-equal"),
            pytest.param(
                "2026-10-01T10:00:00+02:00",
                "2026-10-01T09:00:00+00:00",
                AFTER_START,
                "date-time",
                id="later-in-utc",
            ),
            pytest.param("2026-10-02", None, AFTER_START, "date", id="end-empty"),
            pytest.param(None, "2026-10-01", AFTER_START, "date", id="start-empty"),
            pytest.param(
                "2026-10-01",
                "2026-09-01",
                {"formatMinimum": "2026-10-01"},
                "date",
                id="literal-bound-ignored",
            ),
            pytest.param(
                "2026-10-01",
                "2026-09-01",
                {"formatExclusiveMinimum": "2026-10-01"},
                "date",
                id="literal-exclusive-bound-ignored",
            ),
        ],
    )
    def test_validate_passes(self, start, end, bound, fmt):
        assert _date_range(start, end, bound, fmt).validate() == {"start": start, "end": end}

    @pytest.mark.parametrize(
        ("start", "end", "bound", "fmt", "match"),
        [
            pytest.param(
                "2026-10-01T00:00:00+00:00",
                "2026-10-01T00:00:00+00:00",
                AFTER_START,
                "date-time",
                "must be after start",
                id="after-equal",
            ),
            pytest.param(
                "2026-10-02",
                "2026-10-01",
                ON_OR_AFTER_START,
                "date",
                "must be on or after start",
                id="before",
            ),
            pytest.param(
                "2026-10-01",
                "2026-10-02",
                {"formatMinimum": {"$data": "1/missing"}},
                "date",
                "formatMinimum must be",
                id="unknown-param",
            ),
        ],
    )
    def test_validate_fails(self, start, end, bound, fmt, match):
        with pytest.raises(ParamValidationError, match=f"Invalid input for param end: .*{match}"):
            _date_range(start, end, bound, fmt).validate()

    def test_validate_skips_bounds_when_suppressing_exceptions(self):
        params = _date_range("2026-10-02", "2026-10-01", ON_OR_AFTER_START, suppress_exception=True)
        assert params.validate() == {"start": "2026-10-02", "end": "2026-10-01"}

    def test_scheduled_dag_rejects_defaults_that_break_a_bound(self):
        with pytest.raises(ValueError, match="is not allowed to define a Schedule") as ctx:
            DAG(
                "my-dag",
                schedule="@daily",
                start_date=datetime.datetime(2026, 1, 1, tzinfo=datetime.UTC),
                params={
                    "start": Param("2026-10-02", type="string", format="date"),
                    "end": Param("2026-10-01", type="string", format="date", **ON_OR_AFTER_START),
                },
            )
        assert "must be on or after start" in str(ctx.value.__cause__)

    def test_scheduled_dag_ignores_literal_bound(self):
        DAG(
            "my-dag",
            schedule="@daily",
            start_date=datetime.datetime(2026, 1, 1, tzinfo=datetime.UTC),
            params={"end": Param("2026-09-01", type="string", format="date", formatMinimum="2026-10-01")},
        )

    def test_unscheduled_dag_accepts_defaults_that_break_a_bound(self):
        DAG(
            "my-dag",
            schedule=None,
            params={
                "start": Param("2026-10-02", type="string", format="date"),
                "end": Param("2026-10-01", type="string", format="date", **ON_OR_AFTER_START),
            },
        )
