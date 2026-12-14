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

import pytest

from airflow.sdk.importers.yaml_importer.coercion import FieldCoercer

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
    assert FieldCoercer.for_target(_delay).coerce_call(args, kwargs) == expected


def test_coerce_call_coerces_each_variadic_item():
    coercer = FieldCoercer.for_target(_variadic)
    assert coercer.coerce_call(("1h", "1h"), {"a": "1h"}) == ((HOUR, HOUR), {"a": HOUR})


def test_coerce_call_falls_back_to_names_when_the_call_does_not_bind():
    # Too many positional arguments: the call itself will report it.
    coercer = FieldCoercer.for_target(_delay)
    assert coercer.coerce_call(("1h", "5", "6"), {"third": "1h"}) == (("1h", "5", "6"), {"third": HOUR})


class _NoSignature:
    """A callable whose signature cannot be inspected."""

    __signature__ = "not a signature"  # inspect.signature() raises TypeError on this.

    def __call__(self, *args, **kwargs): ...


def test_coerce_call_leaves_a_target_without_a_signature_alone():
    coercer = FieldCoercer.for_target(_NoSignature())
    assert coercer.coerce_call(("1h",), {"first": "1h"}) == (("1h",), {"first": "1h"})
