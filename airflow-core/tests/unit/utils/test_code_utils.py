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

import functools
import inspect

import pytest

from airflow.utils.code_utils import get_python_source


def _sample_func(a: int, b: int) -> int:
    return a + b


@pytest.mark.parametrize(
    ("obj", "expected"),
    [
        pytest.param(
            _sample_func,
            inspect.getsource(_sample_func),
            id="regular-function",
        ),
        pytest.param(
            functools.partial(_sample_func, 1),
            inspect.getsource(_sample_func),
            id="partial-regular-function",
        ),
        pytest.param(
            functools.partial(len),
            "No source code available for <class 'functools.partial'>",
            id="partial-builtin",
        ),
        pytest.param(
            len,
            "No source code available for <class 'builtin_function_or_method'>",
            id="builtin",
        ),
    ],
)
def test_get_python_source(obj, expected):
    assert get_python_source(obj) == expected
