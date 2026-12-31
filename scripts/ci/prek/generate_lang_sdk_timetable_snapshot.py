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
Regenerate the snapshot of the arguments that a language SDK can send for a built-in timetable.

A language SDK writes a built-in timetable as ``{"__type": <import path>, "__kwargs": {...}}``, and the Dag
processor constructs the Python class from it. The snapshot at
``airflow-core/src/airflow/serialization/lang_sdk/timetable_params.json`` maps each import path to the JSON Schema
of its ``__kwargs``, for the timetable builders of an SDK to be checked against. A timetable whose arguments have
no JSON form, such as one that takes assets, is left out.

Run it with the airflow-core environment, from the repo root:

    uv run -p 3.12 --frozen --no-progress --project airflow-core -s scripts/ci/prek/generate_lang_sdk_timetable_snapshot.py

If the committed snapshot differs from the generated one, the script rewrites it and exits non-zero.
"""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path

os.environ["_AIRFLOW__AS_LIBRARY"] = "1"

from airflow.serialization.lang_sdk.encoders import get_timetable_arguments_schemas

SNAPSHOT_PATH = (
    Path(__file__)
    .parents[3]
    .joinpath("airflow-core", "src", "airflow", "serialization", "lang_sdk", "timetable_params.json")
)


def render() -> str:
    return json.dumps(get_timetable_arguments_schemas(), indent=2) + "\n"


def main() -> int:
    new_content = render()
    if SNAPSHOT_PATH.exists() and SNAPSHOT_PATH.read_text() == new_content:
        return 0
    SNAPSHOT_PATH.write_text(new_content)
    print(f"Regenerated {SNAPSHOT_PATH.name}. Please review the diff and re-stage the file.")
    return 1


if __name__ == "__main__":
    sys.exit(main())
