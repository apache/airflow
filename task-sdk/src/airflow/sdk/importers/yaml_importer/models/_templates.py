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
Merge templates into the items of ``tasks:``, before the document is validated.

This works on the raw document, since a template is a fragment that is only
valid once merged into the task or group that extends it. A group's ``tasks:``
is resolved the same way as the Dag's, so templates apply at every level.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, NamedTuple

import attrs

from airflow.sdk.importers.yaml_importer.models._values import (
    CONST_KEY,
    EXPAND_KEY,
    KEYWORD_KEY,
    XCOM_KEYS,
    _get_marker_key,
    _resolve_document_string,
)

if TYPE_CHECKING:
    from collections.abc import Iterable, Iterator


def merge_item(base: dict, over: dict) -> dict:
    """
    Shallow merge *over* onto *base*.

    Note that ``with`` and ``run`` need to merge one level deep. All other
    fields simply replace.
    """
    out = base.copy()
    for k, v in over.items():
        if k in ("with", "run") and isinstance(v, dict) and isinstance(out.get(k), dict):
            merged = dict(out[k])
            merged.update(v)
            out[k] = merged
        else:
            out[k] = v
    return out


def validate_extends(value: Any, *, where: str) -> list[str]:
    """
    Return *value* as the list of template names it must be, or raise a clear ``ValueError``.

    A bare string is accepted as shorthand for a single-element list. A name
    may be given with ``$envsub`` or ``$const``.
    """
    value = _resolve_document_string(value)
    if value is None:
        return []
    if isinstance(value, str):
        return [value]
    if isinstance(value, list):
        value = [_resolve_document_string(name) for name in value]
    if not isinstance(value, list) or not all(isinstance(name, str) for name in value):
        raise ValueError(f"{where}: 'extends' must be a list of template names, got {value!r}")
    return value


def get_placeholder_names(args: dict[str, Any]) -> set[str]:
    """
    Get the arguments of a raw ``run:`` or group ``with:`` that are $expand placeholders.

    This does not check for ``{$: expand}`` exactly, but looks up the key-value
    pair ("$", "expand"), since the placeholder may contain additional options.
    """
    return {
        name for name, value in args.items() if isinstance(value, dict) and value.get(KEYWORD_KEY) == "expand"
    }


def _read_raw_string(value: Any) -> str | None:
    """Return the string raw *value* gives, or None for one that validation will report."""
    try:
        value = _resolve_document_string(value)
    except ValueError:
        return None
    return value if isinstance(value, str) else None


def _iter_raw_xcom_targets(value: Any) -> Iterator[str]:
    """Yield the target of each ``$x`` in a raw value; a ``$const`` operand is literal."""
    if isinstance(value, list):
        for item in value:
            yield from _iter_raw_xcom_targets(item)
    elif isinstance(value, dict) and CONST_KEY not in value:
        for key, item in value.items():
            if key in XCOM_KEYS and (target := _read_raw_string(item)) is not None:
                yield target
            else:
                yield from _iter_raw_xcom_targets(item)


def _iter_raw_references(item: dict[str, Any]) -> Iterator[str]:
    """Yield what a raw task or group refers to, in ``needs:`` and as ``$x``."""
    if isinstance(needs := item.get("needs"), list):
        yield from (ref for need in needs if (ref := _read_raw_string(need)) is not None)
    for key in ("with", "run"):
        yield from _iter_raw_xcom_targets(item.get(key))


def _iter_raw_ids(items: Any) -> Iterator[str]:
    """Yield every ``id:`` and ``group:`` written in raw *items*, at any depth."""
    if not isinstance(items, list):
        return
    for item in items:
        if not isinstance(item, dict):
            continue
        for key in ("id", "group"):
            if (value := _read_raw_string(item.get(key))) is not None:
                yield value
        yield from _iter_raw_ids(item.get("tasks"))


class _TemplateScope(NamedTuple):
    """A group template whose ``tasks:`` an item came from, and how deep in it the item is."""

    name: str
    depth: int

    def check_reference(self, ref: str, *, where: str) -> None:
        """
        Check *ref*, written on an item at this depth, resolves inside the template.

        An item at depth one is in the template's own ``tasks:``, so one dot
        reaches its siblings; each level deeper allows one more dot.
        """
        if not ref.startswith("."):
            raise ValueError(
                f"{where}: template {self.name!r} refers to {ref!r} by its id in the Dag; "
                f"a group template refers to its own tasks and groups with relative references"
            )
        if len(ref) - len(ref.lstrip(".")) > self.depth:
            raise ValueError(f"{where}: reference {ref!r} leaves group template {self.name!r}")


def _describe(item: dict[str, Any]) -> str:
    if "group" in item:
        return f"group {item.get('group')!r}"
    return f"task {item.get('id')!r}"


@attrs.define
class TemplateResolver:
    """Merge the templates of one document into its ``tasks:``."""

    templates: dict[str, Any]
    group_keys: frozenset[str]
    """The keys a group takes; a template that gives a group any other is an error."""
    ids: frozenset[str] = attrs.field(factory=frozenset)
    """The ids written in the document, to tell an id in ``extends`` from an unknown template."""

    @classmethod
    def for_document(cls, data: dict[str, Any], *, group_keys: Iterable[str]) -> TemplateResolver:
        templates = data.get("templates")
        if templates is None:
            templates = {}
        ids = {*_iter_raw_ids(data.get("tasks"))}
        for spec in templates.values():
            if isinstance(spec, dict):
                ids.update(_iter_raw_ids(spec.get("tasks")))
        return cls(templates=templates, group_keys=frozenset(group_keys), ids=frozenset(ids))

    def check_templates(self) -> None:
        """Reject what no template may hold, whichever item extends it."""
        for name, spec in self.templates.items():
            if not isinstance(spec, dict):
                continue  # Reported when an item extends it.
            for key in ("with", "run"):
                if not isinstance(args := spec.get(key), dict):
                    continue
                if EXPAND_KEY in args or any(_get_marker_key(v) == EXPAND_KEY for v in args.values()):
                    raise ValueError(f"only a task or group can use $expand, not template {name!r}")

    def expand(self, name: str, seen: tuple[str, ...] = ()) -> dict:
        """Return template *name* with the templates it extends merged in."""
        if name in seen:
            raise ValueError(f"template cycle via {name!r}")
        try:
            spec = self.templates[name]
        except KeyError:
            if name in self.ids:
                raise ValueError(f"{name!r} in 'extends' is a task or group id, not a template") from None
            raise ValueError(f"unknown template {name!r}") from None
        if not isinstance(spec, dict):
            raise ValueError(f"template {name!r} must be a mapping")
        acc: dict = {}
        for parent in validate_extends(spec.get("extends"), where=f"template {name!r}"):
            acc = merge_item(acc, self.expand(parent, (*seen, name)))
        own = {k: v for k, v in spec.items() if k != "extends"}
        return merge_item(acc, own)

    def resolve_items(
        self,
        items: list[Any],
        *,
        scopes: tuple[_TemplateScope, ...] = (),
        seen: tuple[str, ...] = (),
    ) -> list[Any]:
        """
        Merge templates into each of *items*, and into the items of each group among them.

        *scopes* are the group templates the items came from, and *seen* the
        templates being merged into an enclosing group, to report a template
        that comes to contain itself.
        """
        return [self._resolve_item(item, scopes=scopes, seen=seen) for item in items]

    def _resolve_item(self, item: Any, *, scopes: tuple[_TemplateScope, ...], seen: tuple[str, ...]) -> Any:
        if not isinstance(item, dict):
            return item  # Reported by validation.
        where = _describe(item)
        is_group = "group" in item
        extends = validate_extends(item.get("extends"), where=where)

        merged: dict = {}
        expansions = {name: self.expand(name, seen) for name in extends}
        suppliers: dict[str, str] = {}  # Each key, and the last template that gives it.
        for name, spec in expansions.items():
            suppliers.update(dict.fromkeys(spec, name))
            merged = merge_item(merged, spec)
        own = {k: v for k, v in item.items() if k != "extends"}
        if is_group:
            self._check_group_template_keys(own, expansions, suppliers, where=where)
        elif "tasks" in suppliers:
            raise ValueError(
                f"{where}: template {suppliers['tasks']!r} gives it 'tasks:', which only a group takes"
            )
        merged = merge_item(merged, own)

        for scope in scopes:
            for ref in _iter_raw_references(merged):
                scope.check_reference(ref, where=where)
        self._check_inherited_placeholders(merged, extends, key="with" if is_group else "run", where=where)
        if not is_group:
            return merged

        if isinstance(tasks := merged.get("tasks"), list):
            inner = tuple(_TemplateScope(s.name, s.depth + 1) for s in scopes)
            if (supplier := suppliers.get("tasks")) is not None:
                inner = (*inner, _TemplateScope(supplier, 1))
            merged["tasks"] = self.resolve_items(tasks, scopes=inner, seen=(*seen, *extends))
        return merged

    def _check_group_template_keys(
        self,
        own: dict[str, Any],
        expansions: dict[str, dict],
        suppliers: dict[str, str],
        *,
        where: str,
    ) -> None:
        """Check what templates give a group fits it, and stays inside them."""
        for key, name in suppliers.items():
            if key not in self.group_keys:
                raise ValueError(f"{where}: template {name!r} gives it {key!r}, which a group does not take")
        if "tasks" in own and "tasks" in suppliers:
            raise ValueError(
                f"{where}: cannot write 'tasks:', since template {suppliers['tasks']!r} gives it tasks"
            )
        # A group's own needs: and with: resolve outside the group, so any reference
        # a template gives there leaves the template.
        for name, spec in expansions.items():
            for ref in _iter_raw_references({"needs": spec.get("needs"), "with": spec.get("with")}):
                raise ValueError(
                    f"{where}: template {name!r} refers to {ref!r} from the group itself, which leaves "
                    f"the template; write it on the group that extends the template"
                )

    def _check_inherited_placeholders(
        self, merged: dict[str, Any], extends: list[str], *, key: str, where: str
    ) -> None:
        """
        Reject a ``{$: expand}`` an item inherits without the ``$expand`` key it needs.

        *key* holds the arguments: a task's ``run:``, or a group's ``with:``.
        """
        if not extends or not isinstance(args := merged.get(key), dict) or EXPAND_KEY in args:
            return
        if not (placeholders := get_placeholder_names(args)):
            return
        sources = [
            name
            for name in extends
            if isinstance(value := self.expand(name).get(key), dict)
            and placeholders & get_placeholder_names(value)
        ]
        if sources:
            raise ValueError(
                f"{where} inherits {{$: expand}} from template(s) {sources}, "
                f"but its '{key}:' has no $expand key"
            )
