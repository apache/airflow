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
The tasks and groups of a validated document, as the Dag will hold them.

Each task and group is given the id Python gives it, every reference is
resolved to such an id, and each ``{$arg: name}`` is replaced by the value
bound to *name*, or by a :class:`MappedArgRef` if a mapped group binds it. The
edges between tasks are then known, groups' included, so cycles are reported
here, before anything is built.
"""

from __future__ import annotations

import collections
import graphlib
import heapq
import itertools
from typing import TYPE_CHECKING, Any

import attrs

from airflow.sdk.importers.yaml_importer.models._document import Group, Task
from airflow.sdk.importers.yaml_importer.models._mapping import ExpandPlaceholder, ExpandRef, KwargsListSource
from airflow.sdk.importers.yaml_importer.models._values import ArgRef, Literal, MappedArgRef, XComRef

if TYPE_CHECKING:
    from collections.abc import Iterator, Mapping, MutableMapping

    from airflow.sdk.importers.yaml_importer.models._document import DagDocument


@attrs.define
class Node:
    """A task or group in the Dag, or the Dag's root group."""

    item: Task | Group | None
    """The task or group; None for the root group."""
    dag_id: str | None
    """The id Python gives it; None for the root group."""
    parent: Node | None = attrs.field(eq=False, repr=False)
    index: int
    """Position in the document, counted depth first."""
    children: dict[str, Node] = attrs.field(factory=dict)
    """Children by the short id written in the document."""

    @property
    def is_group(self) -> bool:
        return not isinstance(self.item, Task)

    @property
    def task(self) -> Task:
        if not isinstance(self.item, Task):
            raise TypeError(f"{self.describe()} is not a task")
        return self.item

    @property
    def group(self) -> Group:
        if not isinstance(self.item, Group):
            raise TypeError(f"{self.describe()} is not a group")
        return self.item

    @property
    def needs(self) -> list[str]:
        """What this node's ``needs:`` names; nothing for the root group."""
        return [] if self.item is None else self.item.needs

    @property
    def depth(self) -> int:
        return 0 if self.parent is None else self.parent.depth + 1

    @property
    def parent_group_id(self) -> str | None:
        """The id of the group holding this node; None for one at the Dag's top level."""
        return None if self.parent is None else self.parent.dag_id

    def describe(self) -> str:
        if self.item is None:
            return "the Dag"
        return f"{'group' if self.is_group else 'task'} {self.dag_id!r}"

    def get_child_id(self, short_id: str) -> str:
        """Return the id Python gives a child of this group, as ``TaskGroup.child_id`` does."""
        if isinstance(self.item, Group) and self.item.prefix_group_id and self.dag_id:
            return f"{self.dag_id}.{short_id}"
        return short_id

    def contains(self, other: Node) -> bool:
        """Whether *other* is inside this group, at any depth."""
        node = other.parent
        while node is not None:
            if node is self:
                return True
            node = node.parent
        return False

    def find(self, path: str) -> Node | None:
        """
        Find the node at *path*, short ids joined by dots, below this group.

        A task's short id may itself contain dots, so each split of *path* is
        tried, longest first.
        """
        parts = path.split(".")
        for i in range(len(parts), 0, -1):
            if (child := self.children.get(".".join(parts[:i]))) is None:
                continue
            if i == len(parts):
                return child
            if child.is_group and (found := child.find(".".join(parts[i:]))) is not None:
                return found
        return None

    def iter_descendants(self) -> Iterator[Node]:
        for child in self.children.values():
            yield child
            yield from child.iter_descendants()


@attrs.define
class DocumentStructure:
    """The tasks and groups of a document, with their ids, edges, and build order."""

    root: Node
    nodes: dict[str, Node]
    """Every task and group by its id in the Dag."""
    edges: list[tuple[str, str]]
    """
    The ``needs:`` edges, in the order the builder applies them.

    A mapped group also needs each task it expands over, as Python makes it.

    Each is ``(upstream, downstream)``, a task or group id each. An edge between
    two tasks comes first. An edge to or from a group connects its roots or
    leaves at the time it is applied, as ``>>`` does in Python, so those come
    from the innermost group out, which is when the edges inside each group
    are already in place.
    """
    build_order: list[Node]
    """The tasks, each after every task it depends on, otherwise in document order."""

    def iter_groups(self) -> Iterator[Node]:
        """Yield each group, every group before the groups and tasks it holds."""
        return (node for node in self.root.iter_descendants() if node.is_group)

    def iter_tasks(self) -> Iterator[Node]:
        """Yield each task, in document order."""
        return (node for node in self.root.iter_descendants() if not node.is_group)


def build_structure(doc: DagDocument) -> DocumentStructure:
    """Resolve *doc*'s ids, references, and group arguments, and check its edges."""
    root = Node(item=None, dag_id=None, parent=None, index=0)
    nodes = _build_tree(root, doc.tasks)
    templates = set(doc.templates)
    for node in root.iter_descendants():
        _resolve_references(node, nodes, templates=templates)
    _check_mapped_groups(root)
    _bind_arguments(root, scopes=[])
    edges, build_order = _order_edges(root, nodes)
    return DocumentStructure(root=root, nodes=nodes, edges=edges, build_order=build_order)


def _build_tree(root: Node, items: list[Task | Group]) -> dict[str, Node]:
    """Add *items* under *root*, giving each the id Python gives it; reject a duplicate id."""
    nodes: dict[str, Node] = {}
    duplicates: set[str] = set()
    counter = 0

    def add(parent: Node, children: list[Task | Group]) -> None:
        nonlocal counter
        for item in children:
            short_id = item.group_id if isinstance(item, Group) else item.id_
            counter += 1
            node = Node(item=item, dag_id=parent.get_child_id(short_id), parent=parent, index=counter)
            if node.dag_id in nodes:
                duplicates.add(str(node.dag_id))
            parent.children[short_id] = node
            nodes[str(node.dag_id)] = node
            item.set_dag_id(str(node.dag_id))
            if isinstance(item, Group):
                add(node, item.tasks)

    add(root, items)
    if duplicates:
        raise ValueError(f"duplicate task or group id(s) in the Dag: {sorted(duplicates)}")
    return nodes


def _resolve(ref: str, *, node: Node, nodes: dict[str, Node], templates: set[str]) -> Node:
    """
    Find what *ref*, written on *node*, refers to.

    A relative reference starts from the group holding *node*; one without a
    leading dot is an id in the Dag.
    """
    where = node.describe()
    if ref.startswith("."):
        dots = len(ref) - len(ref.lstrip("."))
        base = node.parent
        for _ in range(dots - 1):
            if base is None or base.parent is None:
                raise ValueError(f"{where}: reference {ref!r} goes above the Dag's top level")
            base = base.parent
        if base is None:  # Never: an item always has a parent, the root group at least.
            raise ValueError(f"{where}: reference {ref!r} has nowhere to start from")
        if (found := base.find(ref[dots:])) is not None:
            return found
        raise ValueError(f"{where} references unknown task or group {ref!r}, relative to {base.describe()}")
    if (found := nodes.get(ref)) is not None:
        return found
    message = f"{where} references unknown task or group {ref!r}"
    if candidates := sorted(
        str(n.dag_id) for n in nodes.values() if n.parent is not None and n.parent.children.get(ref) is n
    ):
        message += f"; did you mean {' or '.join(repr(c) for c in candidates)}?"
    elif ref in templates:
        message += "; it is a template, not a task or group"
    raise ValueError(message)


def _resolve_references(node: Node, nodes: dict[str, Node], *, templates: set[str]) -> None:
    """Resolve each reference *node* makes to an id in the Dag, and check it may make it."""
    item = node.item
    if item is None:
        return
    where = node.describe()
    resolved_needs = []
    for ref in item.needs:
        target = _resolve(ref, node=node, nodes=nodes, templates=templates)
        if target is node:
            raise ValueError(f"{where} depends on itself")
        if target.contains(node):
            raise ValueError(f"{where} cannot need {target.describe()}, which encloses it")
        if node.contains(target):
            raise ValueError(f"{where} cannot need {target.describe()}, which it contains")
        resolved_needs.append(str(target.dag_id))
    item.needs[:] = resolved_needs
    for xcom_ref in item.iter_xcom_refs():
        target = _resolve(xcom_ref.target, node=node, nodes=nodes, templates=templates)
        if target.is_group:
            raise ValueError(f"{where}: $x names a task, but {xcom_ref.target!r} is a group")
        if target is node:
            raise ValueError(f"{where} depends on itself")
        xcom_ref.target = str(target.dag_id)


def _check_mapped_groups(root: Node) -> None:
    """Reject a mapped task or group inside a mapped group (not supported)."""
    for node in root.iter_descendants():
        if not node.is_group or not _is_mapped(node):
            continue
        for inner in node.iter_descendants():
            if _is_mapped(inner):
                raise ValueError(
                    f"{inner.describe()} is mapped inside mapped {node.describe()}; "
                    f"$expand inside a mapped group is not supported yet"
                )


def _is_mapped(node: Node) -> bool:
    """Whether ``$expand`` maps the task or group *node*, as its key or on an argument."""
    if isinstance(item := node.item, Task):
        args: Mapping[str, Any] = item.arguments
    elif isinstance(item, Group):
        args = item.with_
    else:
        return False
    return item.expand_kwargs is not None or any(isinstance(v, ExpandRef) for v in args.values())


def _get_group_bindings(node: Node) -> dict[str, Any]:
    """
    Return the names group *node* binds for the items inside it.

    A mapped argument, ``$expand`` or ``{$: expand}``, has no value until a
    task reads it, so it binds a :class:`MappedArgRef`.
    """
    group = node.group
    source_refs = list(group.iter_expand_xcom_refs())
    rows = group.expand_kwargs.root if isinstance(group.expand_kwargs, KwargsListSource) else []
    return {
        name: (
            MappedArgRef(
                group_id=str(node.dag_id),
                name=name,
                source_refs=source_refs,
                missing_from=_find_elements_missing(rows, name),
            )
            if isinstance(value, (ExpandRef, ExpandPlaceholder))
            else value
        )
        for name, value in group.with_.items()
    }


def _find_elements_missing(rows: list[Any], name: str) -> list[int]:
    """Return the indexes of literal ``$expand`` mappings that lack *name*."""
    return [
        i
        for i, row in enumerate(rows)
        if isinstance(row, Literal) and isinstance(row.root, dict) and name not in row.root
    ]


def _bind_arguments(node: Node, *, scopes: list[dict[str, Any]]) -> None:
    """
    Replace each ``{$arg: name}`` below *node* with the value bound to *name*.

    The innermost group whose ``with:`` binds the name wins. A group's own
    ``with:`` is resolved in the scopes around it, then binds the names inside it.
    """
    for child in node.children.values():
        item = child.item
        if isinstance(item, Group):
            _substitute(item.with_, scopes, where=child.describe())
            _bind_arguments(child, scopes=[*scopes, _get_group_bindings(child)])
        elif isinstance(item, Task):
            _substitute(item.with_, scopes, where=child.describe())
            if item.run is not None:
                _substitute(item.run, scopes, where=child.describe())
            item.check_run_bindings()


def _substitute(arguments: MutableMapping[str, Any], scopes: list[dict[str, Any]], *, where: str) -> None:
    for name, value in arguments.items():
        if not isinstance(value, ArgRef):
            continue
        bound = next((scope[value.name] for scope in reversed(scopes) if value.name in scope), None)
        if bound is None:
            raise ValueError(f"{where}: no enclosing group binds {value.name!r}, read by $arg")
        if isinstance(bound, MappedArgRef):
            if value.at:
                raise ValueError(
                    f"{where}: cannot read {value.at[0]!r} of $arg {value.name!r}, which is mapped in "
                    f"group {bound.group_id!r}; its value is known only at run time"
                )
            arguments[name] = bound
        else:
            arguments[name] = _read_at(bound, value, where=where).model_copy(deep=True)


def _read_at(bound: Any, ref: ArgRef, *, where: str) -> Any:
    """Follow *ref*'s ``at`` into *bound*, the value its group binds, and return the value found."""
    current = bound
    for i, step in enumerate(ref.at):
        read = f"$arg {ref.name!r}" + (f" at {ref.at[:i]}" if i else "")
        if isinstance(current, XComRef):
            raise ValueError(
                f"{where}: cannot read {step!r} of {read}, which is $x {current.target!r}; "
                f"its value is known only at run time"
            )
        if not isinstance(current, Literal):
            raise ValueError(
                f"{where}: cannot read {step!r} of {read}, which is {current._marker_keys[0]}, "
                f"not a list or mapping"
            )
        container = current.root
        if isinstance(container, dict):
            if not isinstance(step, str):
                raise ValueError(f"{where}: {read} is a mapping, read with a key, not {step!r}")
            if step not in container:
                raise ValueError(f"{where}: {read} has no key {step!r}")
            current = container[step]
        elif isinstance(container, list):
            if not isinstance(step, int):
                raise ValueError(f"{where}: {read} is a list, read with an index, not {step!r}")
            if not -len(container) <= step < len(container):
                raise ValueError(f"{where}: {read} has no index {step}; it has {len(container)} items")
            current = container[step]
        else:
            raise ValueError(f"{where}: cannot read {step!r} of {read}, which is not a list or mapping")
    return current


@attrs.define
class _TaskGraph:
    """The edges between tasks, built up as Python adds them, to find groups' roots and leaves."""

    upstream: dict[str, set[str]]
    downstream: dict[str, set[str]]
    groups_on_edge: dict[tuple[str, str], set[str]] = attrs.field(
        factory=lambda: collections.defaultdict(set)
    )

    def add(self, up: str, down: str, *, via: set[str]) -> None:
        self.upstream[down].add(up)
        self.downstream[up].add(down)
        self.groups_on_edge[up, down].update(via)

    def get_roots(self, group: Node) -> list[str]:
        members = {str(n.dag_id) for n in group.iter_descendants() if not n.is_group}
        return sorted(t for t in members if self.upstream[t].isdisjoint(members))

    def get_leaves(self, group: Node) -> list[str]:
        members = {str(n.dag_id) for n in group.iter_descendants() if not n.is_group}
        return sorted(t for t in members if self.downstream[t].isdisjoint(members))


def _iter_expand_needs(root: Node, nodes: dict[str, Node]) -> Iterator[tuple[Node, Node]]:
    """Yield an edge from each task a mapped group expands over to the group."""
    for node in root.iter_descendants():
        if not node.is_group:
            continue
        for ref in node.group.iter_expand_xcom_refs():
            if node.contains(upstream := nodes[ref.target]):
                raise ValueError(
                    f"{node.describe()} cannot expand over {upstream.describe()}, which it contains"
                )
            yield upstream, node


def _get_common_group_depth(a: Node, b: Node) -> int:
    ancestors = set()
    node: Node | None = a
    while node is not None:
        ancestors.add(id(node))
        node = node.parent
    node = b
    while node is not None and id(node) not in ancestors:
        node = node.parent
    return 0 if node is None else node.depth


def _order_edges(root: Node, nodes: dict[str, Node]) -> tuple[list[tuple[str, str]], list[Node]]:
    """Order the ``needs:`` edges as the builder applies them, check for a cycle, and order the tasks."""
    tasks = [node for node in root.iter_descendants() if not node.is_group]
    graph = _TaskGraph(
        upstream={str(t.dag_id): set() for t in tasks},
        downstream={str(t.dag_id): set() for t in tasks},
    )
    for task in tasks:
        for xcom_ref in task.task.iter_xcom_refs():
            graph.add(xcom_ref.target, str(task.dag_id), via=set())

    declared = [(nodes[up], node) for node in root.iter_descendants() for up in node.needs]
    declared_ids = {(up.dag_id, down.dag_id) for up, down in declared}
    for up, down in _iter_expand_needs(root, nodes):
        if (up.dag_id, down.dag_id) not in declared_ids:
            declared_ids.add((up.dag_id, down.dag_id))
            declared.append((up, down))
    between_tasks = [(u, d) for u, d in declared if not u.is_group and not d.is_group]
    with_groups = sorted(
        ((u, d) for u, d in declared if u.is_group or d.is_group),
        key=lambda pair: -_get_common_group_depth(*pair),
    )
    edges: list[tuple[str, str]] = []
    for up, down in [*between_tasks, *with_groups]:
        via = {str(n.dag_id) for n in (up, down) if n.is_group}
        for u in graph.get_leaves(up) if up.is_group else [str(up.dag_id)]:
            for d in graph.get_roots(down) if down.is_group else [str(down.dag_id)]:
                graph.add(u, d, via=via)
        edges.append((str(up.dag_id), str(down.dag_id)))

    try:
        tuple(graphlib.TopologicalSorter(graph.upstream).static_order())
    except graphlib.CycleError as exc:
        cycle: list[str] = exc.args[1]
        message = f"dependency cycle among tasks: {cycle}"
        pairs = itertools.pairwise(cycle)
        via = set().union(
            *(graph.groups_on_edge.get(p, set()) | graph.groups_on_edge.get(p[::-1], set()) for p in pairs)
        )
        if via:
            message += f", through the needs: of group(s) {sorted(via)}"
        raise ValueError(message) from None

    return edges, _compute_build_order(tasks, graph)


def _compute_build_order(tasks: list[Node], graph: _TaskGraph) -> list[Node]:
    """Order *tasks* so each follows its upstream tasks, and otherwise keeps document order."""
    by_id = {str(t.dag_id): t for t in tasks}
    waiting = {task_id: len(ups) for task_id, ups in graph.upstream.items()}
    ready = [(by_id[t].index, t) for t, n in waiting.items() if n == 0]
    heapq.heapify(ready)
    order: list[Node] = []
    while ready:
        _, task_id = heapq.heappop(ready)
        order.append(by_id[task_id])
        for down in graph.downstream[task_id]:
            waiting[down] -= 1
            if waiting[down] == 0:
                heapq.heappush(ready, (by_id[down].index, down))
    return order
