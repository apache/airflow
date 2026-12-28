#!/usr/bin/env python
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
"""
Regenerate the snapshot of the parameters that a language SDK can send for a built-in timetable or partition mapper.

A language SDK writes a built-in timetable, partition mapper, window or wait policy as
``{"__type": <import path>, "__kwargs": {...}}``, and the Dag processor constructs the Python class
from it. The snapshot at ``airflow-core/src/airflow/serialization/lang_sdk/timetable_params.json`` lists,
for each built-in class, the keys its ``__kwargs`` may hold, for the builders of an SDK to be checked
against.

The keys are the constructor parameters of the SDK class, with two exceptions that follow the form an SDK
writes:

* positional varargs are sent as a list under the name of the ``*args`` parameter: ``mappers`` for
  ``ChainMapper`` and ``ProductMapper``, which fold their two leading positional-only parameters into it, and
  ``crons`` for ``MultipleCronTriggerTimetable``;
* ``PartitionedAssetTimetable`` takes ``default_mapper`` and ``mappers`` for ``default_partition_mapper``
  and ``partition_mapper_config``.

A parameter that an SDK must not send, such as ``presorted`` of ``EventsTimetable``, is marked
``"sent": false``.

Run it with the airflow-core environment, from the repo root:

    uv run -p 3.12 --frozen --no-progress --project airflow-core -s scripts/ci/prek/generate_lang_sdk_timetable_snapshot.py

If the committed snapshot differs from the generated one, the script rewrites it and exits non-zero.
"""

from __future__ import annotations

import inspect
import json
import os
import sys
from pathlib import Path
from typing import Any

os.environ["_AIRFLOW__AS_LIBRARY"] = "1"

from airflow.serialization.encoders import _Serializer
from airflow.serialization.lang_sdk.encoders import PARAMETERS_NOT_SENT, PARAMETERS_RENAMED

SNAPSHOT_PATH = (
    Path(__file__)
    .parents[3]
    .joinpath("airflow-core", "src", "airflow", "serialization", "lang_sdk", "timetable_params.json")
)


def describe(cls: type) -> dict[str, Any]:
    """Return the parameters of *cls* as an SDK writes them."""
    not_sent = PARAMETERS_NOT_SENT.get(cls, frozenset())
    renamed = PARAMETERS_RENAMED.get(cls, {})
    parameters = list(inspect.signature(cls).parameters.values())
    has_varargs = any(p.kind is inspect.Parameter.VAR_POSITIONAL for p in parameters)
    params: list[dict[str, Any]] = []
    description: dict[str, Any] = {"params": params}
    for param in parameters:
        if param.kind is inspect.Parameter.VAR_KEYWORD:
            raise ValueError(f"{cls.__qualname__} takes **{param.name}, which an SDK cannot send")
        if param.kind is inspect.Parameter.POSITIONAL_ONLY and has_varargs:
            continue
        if param.kind is inspect.Parameter.VAR_POSITIONAL:
            description["varargsKey"] = param.name
            params.append({"name": param.name, "kind": "varargs", "required": True})
            continue
        entry: dict[str, Any] = {
            "name": renamed.get(param.name, param.name),
            "kind": "keyword" if param.kind is inspect.Parameter.KEYWORD_ONLY else "positional",
            "required": param.default is inspect.Parameter.empty,
        }
        if param.name in not_sent:
            entry["sent"] = False
        params.append(entry)
    return description


def build_snapshot() -> dict[str, Any]:
    """Return the parameters of every built-in timetable, partition mapper, window and wait policy."""
    classes = {
        path: cls
        for table in (
            _Serializer.BUILTIN_TIMETABLES,
            _Serializer.BUILTIN_PARTITION_MAPPERS,
            _Serializer.BUILTIN_WINDOWS,
            _Serializer.BUILTIN_WAIT_POLICIES,
        )
        for cls, path in table.items()
    }
    return {path: describe(cls) for path, cls in sorted(classes.items())}


def render() -> str:
    return json.dumps(build_snapshot(), indent=2) + "\n"


def main() -> int:
    new_content = render()
    if SNAPSHOT_PATH.exists() and SNAPSHOT_PATH.read_text() == new_content:
        return 0
    SNAPSHOT_PATH.write_text(new_content)
    print(f"Regenerated {SNAPSHOT_PATH.name}. Please review the diff and re-stage the file.")
    return 1


if __name__ == "__main__":
    sys.exit(main())
