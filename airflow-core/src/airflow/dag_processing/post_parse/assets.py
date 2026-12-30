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
"""Find the assets a language SDK declares in the raw data of a Dag."""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any

import attrs

from airflow.dag_processing.post_parse.schedule import BUILTIN_TIMETABLES
from airflow.serialization.enums import DagAttributeTypes, Encoding

_TYPE = Encoding.TYPE.value
_VAR = Encoding.VAR.value
_KWARGS = Encoding.KWARGS.value


@attrs.frozen
class DeclaredAsset:
    """An asset, an alias or a reference in the raw data of a Dag."""

    type: str
    location: str
    """JSON pointer to the fields, from the ``dag`` object."""
    fields: dict[str, Any]
    """The fields in the Dag data, beside the type when the SDK does not wrap them."""

    @property
    def arguments(self) -> dict[str, Any]:
        """The fields that construct it. The watchers are not among them, since another step builds those."""
        return {name: value for name, value in self.fields.items() if name not in (_TYPE, "watchers")}

    def replace_arguments(self, stored: dict[str, Any]) -> None:
        """Replace what ``arguments`` returns with the fields of *stored*, the form a Python Dag stores."""
        kept = {name: self.fields[name] for name in (_TYPE, "watchers") if self.fields.get(name)}
        self.fields.clear()
        self.fields.update({name: value for name, value in stored.items() if name != _TYPE}, **kept)


def iter_declared_assets(dag: dict[str, Any]) -> Iterator[DeclaredAsset]:
    """
    Yield each concrete asset the Dag schedules on or declares as a task inlet or outlet.

    *dag* is the ``dag`` object of the Dag data. It reads a timetable in the stored form and in the form that an
    SDK writes, but not the arguments of a plugin's, which the Python sidecar decodes.
    """
    return (found for found in _iter_asset_likes(dag) if found.type == DagAttributeTypes.ASSET)


def iter_declared_references(dag: dict[str, Any]) -> Iterator[DeclaredAsset]:
    """Yield each alias and each reference where ``iter_declared_assets`` yields a concrete asset."""
    return (found for found in _iter_asset_likes(dag) if found.type != DagAttributeTypes.ASSET)


def drop_null_ports(dag: dict[str, Any]) -> None:
    """Remove the null inlets and outlets of the tasks, which a Python Dag leaves out when there are none."""
    for _, ports in _iter_task_ports(dag):
        for port in ("inlets", "outlets"):
            if port in ports and ports[port] is None:
                del ports[port]


def _iter_asset_likes(dag: dict[str, Any]) -> Iterator[DeclaredAsset]:
    if isinstance(timetable := dag.get("timetable"), dict):
        yield from _timetable_assets(timetable.get(_VAR), "asset_condition", "partition_mapper_config", _VAR)
        if timetable.get(_TYPE) in BUILTIN_TIMETABLES:
            yield from _timetable_assets(timetable.get(_KWARGS), "assets", "mappers", _KWARGS)
    for base, ports in _iter_task_ports(dag):
        for port in ("inlets", "outlets"):
            for index, item in enumerate(ports.get(port) or ()):
                yield from _find_asset_likes(item, f"{base}/{port}/{index}")


def _iter_task_ports(dag: dict[str, Any]) -> Iterator[tuple[str, dict[str, Any]]]:
    """
    Yield the location and the fields that hold the inlets and outlets of each task.

    A task that is not one, such as one without fields, is left for the validation of the Dag to refuse.
    """
    for position, encoded in enumerate(dag.get("tasks") or ()):
        task = encoded.get(_VAR) if isinstance(encoded, dict) else None
        base = f"/tasks/{position}/{_VAR}"
        # A mapped task keeps its inlets and outlets in its partial arguments.
        if isinstance(task, dict) and task.get("_is_mapped"):
            task, base = task.get("partial_kwargs"), f"{base}/partial_kwargs"
        if isinstance(task, dict):
            yield base, task


def _timetable_assets(fields: Any, assets: str, mappers: str, key: str) -> Iterator[DeclaredAsset]:
    """Yield the assets in the *fields* of a timetable: its condition, and the asset of each partition mapper."""
    if not isinstance(fields, dict):
        return
    yield from _find_asset_likes(fields.get(assets), f"/timetable/{key}/{assets}")
    pairs = fields.get(mappers)
    for index, pair in enumerate(pairs if isinstance(pairs, list) else ()):
        if isinstance(pair, (list, tuple)) and pair:
            yield from _find_asset_likes(pair[0], f"/timetable/{key}/{mappers}/{index}/0")


def iter_asset_watchers(dag: dict[str, Any]) -> Iterator[tuple[str, Any]]:
    """Yield the location and the data of each watcher of the assets that the Dag declares."""
    for asset in iter_declared_assets(dag):
        for index, watcher in enumerate(asset.fields.get("watchers") or ()):
            yield f"{asset.location}/watchers/{index}", watcher


def _find_asset_likes(node: Any, location: str) -> Iterator[DeclaredAsset]:
    """Yield the assets in *node*, whose fields are in its ``__var`` or beside its type."""
    if not isinstance(node, dict):
        return
    fields = node
    if _VAR in node:
        fields, location = node[_VAR], f"{location}/{_VAR}"
        if not isinstance(fields, dict):
            return
    match node.get(_TYPE):
        case (
            DagAttributeTypes.ASSET | DagAttributeTypes.ASSET_ALIAS | DagAttributeTypes.ASSET_REF
        ) as asset_type:
            yield DeclaredAsset(asset_type, location, fields)
        case DagAttributeTypes.ASSET_ALL | DagAttributeTypes.ASSET_ANY:
            for index, child in enumerate(fields.get("objects") or ()):
                yield from _find_asset_likes(child, f"{location}/objects/{index}")
