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

import inspect
from enum import Enum, StrEnum

import airflow.api_fastapi.execution_api.routes  # noqa: F401
import airflow.sdk.api.datamodels._generated as generated


def _server_enums() -> dict[str, list[type[Enum]]]:
    found: dict[str, list[type[Enum]]] = {}
    pending = [Enum]
    while pending:
        cls = pending.pop()
        pending.extend(cls.__subclasses__())
        if cls.__module__.startswith("airflow.") and not cls.__module__.startswith("airflow.sdk"):
            found.setdefault(cls.__name__, []).append(cls)
    return found


def test_generated_enums_are_str_enum_when_the_server_enum_is():
    server = _server_enums()
    mismatched = {
        name: issubclass(sdk_enum, StrEnum)
        for name, sdk_enum in inspect.getmembers(generated, inspect.isclass)
        if issubclass(sdk_enum, Enum)
        and name in server
        and issubclass(sdk_enum, StrEnum) != any(issubclass(s, StrEnum) for s in server[name])
    }
    assert not mismatched, "Update STR_ENUMS in task-sdk/dev/datamodel_code_formatter.py"
