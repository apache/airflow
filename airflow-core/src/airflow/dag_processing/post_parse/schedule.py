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
"""Find the parts of the schedule that a language SDK wrote."""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any

from airflow.sdk import PartitionedAssetTimetable
from airflow.serialization.encoders import get_builtin_partition_mapper_classes, get_builtin_timetable_classes
from airflow.serialization.enums import Encoding
from airflow.serialization.lang_sdk.helpers import is_stored_form

_TYPE = Encoding.TYPE.value
_KWARGS = Encoding.KWARGS.value
BUILTIN_TIMETABLES = frozenset(get_builtin_timetable_classes())
_BUILTIN_MAPPERS = frozenset(get_builtin_partition_mapper_classes())
_PARTITIONED_ASSET_TIMETABLE = next(
    path for path, cls in get_builtin_timetable_classes().items() if cls is PartitionedAssetTimetable
)
_NESTED_MAPPERS = ("upstream_mapper", "downstream_mapper")

Envelope = dict[str, Any]
"""``{"__type": <import path>, "__kwargs": {...}}``, which a step replaces in place with the stored form."""


def find_plugin_timetable(dag: dict[str, Any]) -> tuple[str, Envelope] | None:
    """
    Return the location and the envelope of the timetable of *dag* that is not a built-in, if it has one.

    It is the schedule itself, or the timetable that a built-in one combines with assets.
    """
    location, envelope = "/timetable", dag.get("timetable")
    while isinstance(envelope, dict) and not is_stored_form(envelope):
        if envelope.get(_TYPE) not in BUILTIN_TIMETABLES:
            return location, envelope
        kwargs = envelope.get(_KWARGS)
        location = f"{location}/{_KWARGS}/timetable"
        envelope = kwargs.get("timetable") if isinstance(kwargs, dict) else None
    return None


def iter_plugin_mappers(dag: dict[str, Any]) -> Iterator[tuple[str, Envelope]]:
    """
    Yield the location and the envelope of each partition mapper of *dag* that is not a built-in, at any depth.

    A value that is not the shape an SDK writes is left for the step that builds the timetable to refuse.
    """
    timetable = dag.get("timetable")
    if (
        not isinstance(timetable, dict)
        or timetable.get(_TYPE) != _PARTITIONED_ASSET_TIMETABLE
        or not isinstance(kwargs := timetable.get(_KWARGS), dict)
    ):
        return
    base = f"/timetable/{_KWARGS}"
    yield from _find_plugin_mappers(kwargs.get("default_mapper"), f"{base}/default_mapper")
    pairs = kwargs.get("mappers")
    for index, pair in enumerate(pairs if isinstance(pairs, list) else ()):
        if isinstance(pair, list) and len(pair) == 2:
            yield from _find_plugin_mappers(pair[1], f"{base}/mappers/{index}/1")


def _find_plugin_mappers(envelope: Any, location: str) -> Iterator[tuple[str, Envelope]]:
    if not isinstance(envelope, dict) or is_stored_form(envelope):
        return
    if envelope.get(_TYPE) not in _BUILTIN_MAPPERS:
        yield location, envelope
        return
    if not isinstance(kwargs := envelope.get(_KWARGS), dict):
        return
    for name in _NESTED_MAPPERS:
        yield from _find_plugin_mappers(kwargs.get(name), f"{location}/{_KWARGS}/{name}")
    mappers = kwargs.get("mappers")
    for index, mapper in enumerate(mappers if isinstance(mappers, list) else ()):
        yield from _find_plugin_mappers(mapper, f"{location}/{_KWARGS}/mappers/{index}")
