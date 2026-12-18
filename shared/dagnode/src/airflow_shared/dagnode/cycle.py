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

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Iterator

_NEW = 0
_IN_PROGRESS = 1
_DONE = 2

__all__ = ["detect_cycle"]


def detect_cycle(node_ids: Iterable[str], downstream_of: Callable[[str], Iterable[str]]) -> str | None:
    """
    Search the graph for a cycle, following downstream edges only.

    The graph is described by callbacks rather than by node objects so that callers
    holding a serialized Dag can answer from raw data without hydrating it.

    :param node_ids: Every node in the graph, so that disconnected components are covered too.
    :param downstream_of: Returns the ids directly downstream of the given node id.
    :return: The id of the node whose downstream edge closes a cycle, or None when acyclic.
    """
    visited: dict[str, int] = {}

    for node_id in node_ids:
        if visited.get(node_id, _NEW) == _DONE:
            continue
        visited[node_id] = _IN_PROGRESS
        # Iterative rather than recursive: Python's stack depth limit is easily
        # reached by a graph with long chains. Each frame keeps its downstream
        # iterator so a node with many downstream edges is scanned only once.
        path_stack: list[tuple[str, Iterator[str]]] = [(node_id, iter(downstream_of(node_id)))]

        while path_stack:
            current_id, downstream_ids = path_stack[-1]
            for downstream_id in downstream_ids:
                state = visited.get(downstream_id, _NEW)
                if state == _IN_PROGRESS:
                    return current_id
                if state == _NEW:
                    visited[downstream_id] = _IN_PROGRESS
                    path_stack.append((downstream_id, iter(downstream_of(downstream_id))))
                    break
            else:
                visited[current_id] = _DONE
                path_stack.pop()

    return None
