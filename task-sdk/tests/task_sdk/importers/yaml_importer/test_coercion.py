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

import dataclasses
import datetime
from typing import Annotated, Any, Literal, Optional, Union

import attrs
import pytest

from airflow.sdk.importers.yaml_importer.coercion import FieldCoercer
from airflow.sdk.importers.yaml_importer.envsub import EnvsubConversionError, EnvsubValue

HOUR = datetime.timedelta(hours=1)


def _delay(first: datetime.timedelta, second: int = 0, *, third: datetime.timedelta | None = None): ...


def _variadic(*delays: datetime.timedelta, **named: datetime.timedelta): ...


@pytest.mark.parametrize(
    ("args", "kwargs", "expected"),
    [
        pytest.param(("1h",), {}, ((HOUR,), {}), id="positional"),
        pytest.param((), {"first": "1h"}, ((HOUR,), {}), id="positional-or-keyword-by-name"),
        pytest.param(("1h", "5"), {"third": "1h"}, ((HOUR, "5"), {"third": HOUR}), id="keyword-only"),
    ],
)
def test_coerce_call_binds_arguments_to_parameters(args, kwargs, expected):
    assert FieldCoercer.build_for(_delay).coerce_call(args, kwargs) == expected


def test_coerce_call_coerces_each_variadic_item():
    coercer = FieldCoercer.build_for(_variadic)
    assert coercer.coerce_call(("1h", "1h"), {"a": "1h"}) == ((HOUR, HOUR), {"a": HOUR})


def test_coerce_call_falls_back_to_names_when_the_call_does_not_bind():
    # Too many positional arguments: the call itself will report it.
    coercer = FieldCoercer.build_for(_delay)
    assert coercer.coerce_call(("1h", "5", "6"), {"third": "1h"}) == (("1h", "5", "6"), {"third": HOUR})


class _NoSignature:
    """A callable whose signature cannot be inspected."""

    __signature__ = "not a signature"  # inspect.signature() raises TypeError on this.

    def __call__(self, *args, **kwargs): ...


def test_coerce_call_leaves_a_target_without_a_signature_alone():
    coercer = FieldCoercer.build_for(_NoSignature())
    assert coercer.coerce_call(("1h",), {"first": "1h"}) == (("1h",), {"first": "1h"})
    assert coercer.coerce_call((EnvsubValue("3"),), {"first": EnvsubValue("3")}) == (("3",), {"first": "3"})


def _coerce_as(annotation: Any, value: Any) -> Any:
    """Coerce *value* for an argument annotated with *annotation*, a type or its source text."""

    def target(arg): ...

    target.__annotations__["arg"] = annotation
    return FieldCoercer.build_for(target).coerce("arg", value)


@pytest.mark.parametrize(
    ("annotation", "value", "expected"),
    [
        pytest.param("int", "3", 3, id="int"),
        pytest.param("int | None", "-3", -3, id="optional-int"),
        pytest.param(int, "3", 3, id="int-type"),
        pytest.param(Optional[int], "3", 3, id="optional-type"),  # noqa: UP045
        pytest.param(Union["int", None], "3", 3, id="forward-reference"),
        pytest.param("Optional['int']", "3", 3, id="quoted"),
        pytest.param(Annotated[int, "x"], "3", 3, id="annotated"),
        pytest.param("float", "300", 300.0, id="float"),
        pytest.param("float", "1.5e-3", 0.0015, id="float-exponent"),
        pytest.param("int | float", "3", 3, id="int-before-float"),
        pytest.param("int | float", "3.5", 3.5, id="float-after-int"),
        pytest.param("bool", "true", True, id="true"),
        pytest.param("bool", "FALSE", False, id="false-any-case"),
        pytest.param("bool | int", "1", 1, id="number-is-not-bool"),
        pytest.param("datetime.timedelta | float", "5m", datetime.timedelta(minutes=5), id="duration"),
        pytest.param("datetime.timedelta | float", "300", 300.0, id="float-after-duration"),
        pytest.param("datetime.date", "2024-01-01", datetime.date(2024, 1, 1), id="date"),
        pytest.param("str | datetime.datetime", "2024-01-01", datetime.datetime(2024, 1, 1), id="datetime"),
        pytest.param("datetime.timedelta | datetime.datetime", "1h", HOUR, id="each-temporal-is-tried"),
        pytest.param("str | int", "3", 3, id="str-is-last"),
        pytest.param("str | int", "x", "x", id="str-kept"),
        pytest.param("str | float", "nan", "nan", id="float-word-is-not-a-number"),
        pytest.param("str | int", "1_000", "1_000", id="int-separator-is-not-a-number"),
        pytest.param("str | int", "007", "007", id="leading-zero-is-not-a-number"),
        pytest.param("str | int", "true", "true", id="bool-is-not-int"),
        pytest.param("object | int", "x", "x", id="object-accepts-str"),
        pytest.param(Union[int, Literal["auto"]], "auto", "auto", id="literal-kept"),  # noqa: UP007
        pytest.param("str", "3", "3", id="str"),
        pytest.param("Any", "3", "3", id="any"),
        pytest.param("list[int]", "3", "3", id="only-the-top-level-type"),
        pytest.param("not an expression", "3", "3", id="not-an-expression"),
    ],
)
def test_coerce_envsub(annotation, value, expected):
    result = _coerce_as(annotation, EnvsubValue(value))
    assert result == expected
    assert type(result) is type(expected)


@pytest.mark.parametrize(
    ("annotation", "value"),
    [
        pytest.param("int", "3.5", id="int"),
        pytest.param("float | None", "x", id="float"),
        pytest.param("bool", "yes", id="bool"),
        pytest.param("datetime.timedelta", "300", id="timedelta"),
        pytest.param("int | Literal['auto']", "other", id="literal"),
    ],
)
def test_coerce_envsub_rejects_value_of_another_type(annotation, value):
    with pytest.raises(EnvsubConversionError, match="argument 'arg' takes .* but \\$envsub gave"):
        _coerce_as(annotation, EnvsubValue(value))


def test_coerce_envsub_keeps_the_same_string():
    value = "".join(["a", "b"])
    assert _coerce_as("str | int", EnvsubValue(value)) is value


@pytest.mark.parametrize("annotation", ["int", "float", "bool"])
def test_coerce_does_not_convert_a_plain_string_to_a_number_or_bool(annotation):
    assert _coerce_as(annotation, "1") == "1"


class _Base:
    def __init__(self, *, wait: datetime.timedelta | float = 0, soft: bool = False, narrowed: float = 0): ...


class _Forwarding(_Base):
    def __init__(self, *, own: int = 0, soft=False, narrowed: Any | None = None, **kwargs):
        super().__init__(**kwargs)


class _Narrowing(_Forwarding):
    def __init__(self, *, wait: float = 0, own: str = "", **kwargs):
        super().__init__(**kwargs)


class _Closed(_Forwarding):
    def __init__(self, *, soft=False):
        super().__init__(soft=soft)


@pytest.mark.parametrize(
    ("target", "name", "value", "expected"),
    [
        pytest.param(_Forwarding, "wait", "1h", HOUR, id="through-kwargs"),
        pytest.param(_Forwarding, "soft", "true", True, id="past-unannotated"),
        pytest.param(_Forwarding, "narrowed", "1", 1.0, id="past-any"),
        pytest.param(_Narrowing, "wait", "60", 60.0, id="closest-narrower"),
        pytest.param(_Narrowing, "own", "60", "60", id="closest-other-type"),
        pytest.param(_Narrowing, "soft", "true", True, id="two-levels"),
        pytest.param(_Closed, "soft", "true", True, id="unannotated-without-kwargs"),
        pytest.param(_Closed, "own", "1", "1", id="not-taken-without-kwargs"),
        pytest.param(_Forwarding, "unknown", "1", "1", id="named-by-no-class"),
    ],
)
def test_coerce_finds_annotation_in_base_classes(target, name, value, expected):
    result = FieldCoercer.build_for(target).coerce(name, EnvsubValue(value))
    assert result == expected
    assert type(result) is type(expected)


def test_coerce_uses_closest_annotation_even_if_base_class_accepts_more():
    with pytest.raises(EnvsubConversionError, match="'wait' takes float"):
        FieldCoercer.build_for(_Narrowing).coerce("wait", EnvsubValue("1h"))


def test_coerce_plain_duration_through_kwargs():
    coercer = FieldCoercer.build_for(_Forwarding)
    assert coercer.coerce("wait", "1h") == HOUR
    assert coercer.coerce_call((), {"wait": "1h"}) == ((), {"wait": HOUR})


@attrs.define
class _Attrs:
    count: int = attrs.field(converter=lambda v: v)
    _hidden: bool = attrs.field(converter=lambda v: v, default=False)


@dataclasses.dataclass
class _Dataclass:
    count: int
    seed: dataclasses.InitVar[int]


@pytest.mark.parametrize(
    ("target", "name", "value", "expected"),
    [
        pytest.param(_Attrs, "count", "3", 3, id="attrs-field-with-converter"),
        pytest.param(_Attrs, "hidden", "true", True, id="attrs-alias"),
        pytest.param(_Dataclass, "count", "3", 3, id="dataclass"),
        pytest.param(_Dataclass, "seed", "3", 3, id="dataclass-initvar"),
    ],
)
def test_coerce_envsub_for_generated_init(target, name, value, expected):
    assert FieldCoercer.build_for(target).coerce(name, EnvsubValue(value)) == expected


class _UninspectableInit(_Base):
    def __init__(self, **kwargs):
        super().__init__(**kwargs)

    __init__.__signature__ = "not a signature"  # type: ignore[attr-defined]


class _FromUninspectable(_UninspectableInit):
    def __init__(self, first: int = 0, **kwargs):
        super().__init__(**kwargs)


def test_coerce_stops_at_a_base_class_without_a_signature():
    coercer = FieldCoercer.build_for(_FromUninspectable)
    assert coercer.coerce("first", EnvsubValue("1")) == 1
    assert coercer.coerce("soft", EnvsubValue("true")) == "true"
