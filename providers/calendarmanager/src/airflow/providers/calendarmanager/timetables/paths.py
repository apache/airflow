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
Where the timetables' data files are.

Where the data files are. Every location is derived from this file's own location (`__file__`), never from the
working directory, `AIRFLOW_HOME` or a hardcoded `/usr/local/airflow/...`: with Airflow 3's Dag versioning the
Dags folder can be anywhere, and the scheduler, Dag processor and API server are separate processes that need not
share a working directory.

A timetable stores only *portable* names in the serialized Dag ("holidays.json", not a path of the machine that
parsed the Dag) and each process resolves them when it loads the timetable.
"""

from __future__ import annotations

import os
from pathlib import Path

from airflow.providers.calendarmanager.timetables import settings

BUNDLED_DIR = (
    Path(__file__).resolve().parents[1] / "data"
)  # shipped with the provider: an empty holidays.json


def scheduling_dir() -> Path:
    """
    Return the directory the timetables read their data files from.

    The directory the timetables read their data files from. ``[calendarmanager] data_dir`` overrides it, for a volume
    that the scheduler, Dag processor and workers all mount (the dates Dag writes there); otherwise it is the
    bundled data next to the plugin.
    """
    override = settings.data_dir()
    return Path(override) if override else BUNDLED_DIR


def resolve(path: str | os.PathLike) -> str:
    """
    Return the full path of a data file.

    An absolute path is used as given (a location chosen explicitly). A relative path is looked up in the
    scheduling directory, then in the bundled data - never from the working directory.
    """
    p = Path(path)
    if p.is_absolute():
        return str(p)
    for base in (scheduling_dir(), BUNDLED_DIR):
        if (base / p).exists():
            return str(base / p)
    return str(scheduling_dir() / p)  # not found: the error message names where it was expected


def portable(path: str | os.PathLike) -> str:
    """
    Return the path to store in a serialized Dag.

    What to store in a serialized Dag: the path relative to the scheduling directory (or the bundled data) when it
    lies inside one, so a scheduler that mounts the files elsewhere still finds them. A location outside both was
    chosen explicitly and is kept as given.
    """
    p = Path(path)
    if not p.is_absolute():
        return str(p)
    for base in (scheduling_dir(), BUNDLED_DIR):
        try:
            return str(p.resolve().relative_to(base.resolve()))
        except ValueError:
            continue
    return str(p)
