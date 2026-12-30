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

import datetime
import functools
import logging
import os
from collections.abc import Callable, Collection, Iterable, Iterator, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Protocol, runtime_checkable

import jinja2
import jinja2.nativetypes
import jinja2.sandbox

from airflow.sdk import ObjectStoragePath
from airflow.sdk.definitions._internal.mixins import ResolveMixin
from airflow.sdk.definitions.context import render_template_as_native, render_template_to_string

if TYPE_CHECKING:
    from airflow.sdk.definitions.context import Context
    from airflow.sdk.definitions.dag import DAG
    from airflow.sdk.types import Operator


@dataclass(frozen=True)
class LiteralValue(ResolveMixin):
    """
    A wrapper for a value that should be rendered as-is, without applying jinja templating to its contents.

    :param value: The value to be rendered without templating
    """

    value: Any

    def iter_references(self) -> Iterable[tuple[Operator, str]]:
        return ()

    def resolve(self, context: Context) -> Any:
        return self.value


log = logging.getLogger(__name__)


@runtime_checkable
class HasTemplateFields(Protocol):
    """
    An object that lists attributes to render in ``template_fields``.

    Rendering walks into any such object, a :class:`Templater` or not. The
    check only sees the attribute, not what the object does with it.
    """

    template_fields: Collection[str]


def iter_template_leaves(value: Any) -> Iterator[Any]:
    """Yield the leaves of *value*, walking each collection once."""
    seen: set[int] = set()

    def walk(value: Any) -> Iterator[Any]:
        match value:
            case list() | tuple() | set() | dict():
                if id(value) in seen:
                    return
                seen.add(id(value))
                for item in value.values() if isinstance(value, dict) else value:
                    yield from walk(item)
            case _:
                yield value

    return walk(value)


def map_template_leaves(value: Any, func: Callable[[Any], Any]) -> Any:
    """
    Rebuild *value* with each leaf replaced by ``func(leaf)``.

    This walks the collections :meth:`Templater.render_template` renders into: a
    list, tuple (a named tuple keeps its type), dict (values only) and set. Any
    other value, a string included, is a leaf. *value* itself is not changed.
    """
    match value:
        case list():
            return [map_template_leaves(item, func) for item in value]
        case tuple() if hasattr(value, "_fields"):
            return type(value)(*(map_template_leaves(item, func) for item in value))
        case tuple():
            return tuple(map_template_leaves(item, func) for item in value)
        case dict():
            return {key: map_template_leaves(item, func) for key, item in value.items()}
        case set():
            return {map_template_leaves(item, func) for item in value}
    return func(value)


def _has_nested_literal(value: Any, seen: set[int]) -> bool:
    for leaf in iter_template_leaves(value):
        if isinstance(leaf, LiteralValue):
            return True
        if isinstance(leaf, HasTemplateFields) and not isinstance(leaf, type) and id(leaf) not in seen:
            seen.add(id(leaf))
            if any(
                _has_nested_literal(getattr(leaf, f), seen) for f in leaf.template_fields if hasattr(leaf, f)
            ):
                return True
    return False


# Special methods the view forwards when the wrapped object's type defines them.
# Python looks these up on the type, so ``__getattr__`` cannot forward them.
_FORWARDED_SPECIAL_METHODS = (
    "__iter__",
    "__next__",
    "__reversed__",
    "__len__",
    "__getitem__",
    "__contains__",
    "__bool__",
    "__eq__",
    "__ne__",
    "__hash__",
)


class _UnwrappedView:
    """
    A read-only view of an object, with the literals on its template fields unwrapped.

    Attributes are read from the original at access time, so a field that renders
    in place later shows its rendered value, as it does on the original. A subclass
    made by :func:`_get_view_class` also forwards the special methods the original's
    type defines, so a template can still iterate over or index into the object.
    """

    __slots__ = ("_original",)

    def __init__(self, original: HasTemplateFields) -> None:
        object.__setattr__(self, "_original", original)

    def __getattr__(self, name: str) -> Any:
        # Special names are looked up while copying and pickling, before ``_original`` is set.
        if name.startswith("__"):
            raise AttributeError(name)
        original = self._original
        value = getattr(original, name)
        if name in original.template_fields:
            return unwrap_literals(value)
        return value

    def __setattr__(self, name: str, value: Any) -> None:
        raise AttributeError(f"{type(self).__name__!r} object is read-only")

    def __reduce__(self):
        return _make_view, (self._original,)

    def __repr__(self) -> str:
        return repr(self._original)

    def __str__(self) -> str:
        return str(self._original)


def _make_forwarder(name: str) -> Callable[..., Any]:
    def forward(self: _UnwrappedView, *args: Any, **kwargs: Any) -> Any:
        return getattr(self._original, name)(*args, **kwargs)

    forward.__name__ = name
    return forward


@functools.cache
def _get_view_class(original_type: type) -> type[_UnwrappedView]:
    namespace: dict[str, Any] = {"__slots__": ()}
    for name in _FORWARDED_SPECIAL_METHODS:
        method = getattr(original_type, name, None)
        if method is None:
            if name == "__hash__":
                namespace[name] = None  # Defining ``__eq__`` without ``__hash__`` makes a type unhashable.
        elif method is not getattr(object, name, None):
            namespace[name] = _make_forwarder(name)
    return type(f"_UnwrappedView[{original_type.__name__}]", (_UnwrappedView,), namespace)


def _make_view(original: HasTemplateFields) -> _UnwrappedView:
    return _get_view_class(type(original))(original)


def unwrap_literals(value: Any) -> Any:
    """
    Replace each :class:`LiteralValue` in *value* with what it wraps.

    This goes into the collections :func:`map_template_leaves` walks, and into the
    template fields of nested :class:`HasTemplateFields` objects. Those objects render in
    place and keep their wrappers, so an object that holds a literal is replaced by a
    read-only view of it that unwraps on access, and *value* is not changed. The view reads
    the original live, so what rendering has already done to the object shows through. An
    object that holds no literal is returned as it is.

    Use this on a template field's value before it goes into a render context, so a
    template that reads from it sees the value and not the wrapper.
    """

    def unwrap_leaf(leaf: Any) -> Any:
        if isinstance(leaf, LiteralValue):
            return leaf.value
        if isinstance(leaf, HasTemplateFields) and not isinstance(leaf, type):
            if _has_nested_literal(leaf, set()):
                return _make_view(leaf)
        return leaf

    return map_template_leaves(value, unwrap_leaf)


class Templater:
    """
    This renders the template fields of object.

    :meta private:
    """

    # For derived classes to define which fields will get jinjaified.
    template_fields: Collection[str]
    # Defines which files extensions to look for in the templated fields.
    template_ext: Sequence[str]

    def get_template_env(self, dag: DAG | None = None) -> jinja2.Environment:
        """Fetch a Jinja template environment from the Dag or instantiate empty environment if no Dag."""
        # This is imported locally since Jinja2 is heavy and we don't need it
        # for most of the functionalities. It is imported by get_template_env()
        # though, so we don't need to put this after the 'if dag' check.

        if dag and hasattr(dag, "get_template_env"):
            return dag.get_template_env(force_sandboxed=False)
        return SandboxedEnvironment(cache_size=0)

    def prepare_template(self) -> None:
        """
        Execute after the templated fields get replaced by their content.

        If you need your object to alter the content of the file before the
        template is rendered, it should override this method to do so.
        """

    def resolve_template_files(self) -> None:
        """Get the content of files for template_field / template_ext."""
        if self.template_ext:
            for field in self.template_fields:
                content = getattr(self, field, None)
                if isinstance(content, str) and content.endswith(tuple(self.template_ext)):
                    env = self.get_template_env()
                    try:
                        setattr(self, field, env.loader.get_source(env, content)[0])  # type: ignore
                    except Exception:
                        log.exception("Failed to resolve template field %r", field)
                elif isinstance(content, list):
                    env = self.get_template_env()
                    for i, item in enumerate(content):
                        if isinstance(item, str) and item.endswith(tuple(self.template_ext)):
                            try:
                                content[i] = env.loader.get_source(env, item)[0]  # type: ignore
                            except Exception:
                                log.exception("Failed to get source %s", item)
        self.prepare_template()

    def _should_render_native(self, dag: DAG | None = None) -> bool:
        # Operator explicitly set? Use that value, otherwise inherit from DAG
        render_op_template_as_native_obj = getattr(self, "render_template_as_native_obj", None)
        if render_op_template_as_native_obj is not None:
            return render_op_template_as_native_obj

        return dag.render_template_as_native_obj if dag else False

    def _iter_templated_fields(
        self,
        parent: Any,
        template_fields: Iterable[str],
    ) -> Iterator[tuple[str, Any]]:
        """
        Iterate over template fields yielding ``(attr_name, value)`` pairs for non-empty fields.

        Fields whose value is falsy are skipped.  Objects that do not support
        ``__bool__`` (e.g. Pandas DataFrames) are still yielded.
        """
        for attr_name in template_fields:
            try:
                value = getattr(parent, attr_name)
            except AttributeError:
                raise AttributeError(
                    f"{attr_name!r} is configured as a template field "
                    f"but {type(parent).__name__} does not have this attribute."
                )
            try:
                if not value:
                    continue
            except Exception:
                # This may happen if the templated field points to a class which does not support
                # ``__bool__``, such as Pandas DataFrames:
                # https://github.com/pandas-dev/pandas/blob/9135c3aaf12d26f857fcc787a5b64d521c51e379/pandas/core/generic.py#L1465
                if hasattr(self, "task_id"):
                    log.info(
                        "Unable to check if the value of type '%s' is False for task '%s', field '%s'.",
                        type(value).__name__,
                        self.task_id,
                        attr_name,
                    )
                else:
                    log.info(
                        "Unable to check if the value of type '%s' is False for field '%s'.",
                        type(value).__name__,
                        attr_name,
                    )
                # We may still want to render custom classes which do not support __bool__
            yield attr_name, value

    def _do_render_template_fields(
        self,
        parent: Any,
        template_fields: Iterable[str],
        context: Context,
        jinja_env: jinja2.Environment,
        seen_oids: set[int],
    ) -> None:
        """
        Render template fields on *parent* in-place.

        For each non-empty field yielded by :meth:`_iter_templated_fields`, the value is
        rendered (or called, when it is callable) and the result is written back via
        ``setattr``.  Rendering errors are logged with masked values before being re-raised.

        :param parent: The object whose attributes will be templated.
        :param template_fields: Names of the attributes to render.
        :param context: Context dict with values to apply on content.
        :param jinja_env: Jinja2 environment to use for rendering.
        :param seen_oids: Set of already-rendered object ids used to prevent infinite
            recursion on circular references.
        """
        for attr_name, value in self._iter_templated_fields(parent, template_fields):
            try:
                if callable(value):
                    rendered_content = value(context=context, jinja_env=jinja_env)
                else:
                    rendered_content = self.render_template(value, context, jinja_env, seen_oids)
            except Exception:
                # Mask sensitive values in the template before logging
                from airflow.sdk._shared.secrets_masker import redact

                masked_value = redact(value)
                if hasattr(self, "task_id"):
                    log.exception(
                        "Exception rendering Jinja template for task '%s', field '%s'. Template: %r",
                        self.task_id,
                        attr_name,
                        masked_value,
                    )
                else:
                    log.exception(
                        "Exception rendering Jinja template for %s, field '%s'. Template: %r",
                        type(parent).__name__,
                        attr_name,
                        masked_value,
                    )
                raise
            else:
                setattr(parent, attr_name, rendered_content)

    def _render(self, template, context, dag=None) -> Any:
        if self._should_render_native(dag):
            return render_template_as_native(template, context)
        return render_template_to_string(template, context)

    def render_template(
        self,
        content: Any,
        context: Context,
        jinja_env: jinja2.Environment | None = None,
        seen_oids: set[int] | None = None,
    ) -> Any:
        """
        Render a templated string.

        If *content* is a collection holding multiple templated strings, strings
        in the collection will be templated recursively.

        :param content: Content to template. Only strings can be templated (may
            be inside a collection).
        :param context: Dict with values to apply on templated content
        :param jinja_env: Jinja environment. Can be provided to avoid
            re-creating Jinja environments during recursion.
        :param seen_oids: template fields already rendered (to avoid
            *RecursionError* on circular dependencies)
        :return: Templated content
        """
        # "content" is a bad name, but we're stuck to it being public API.
        value = content
        del content

        if seen_oids is not None:
            oids = seen_oids
        else:
            oids = set()

        if id(value) in oids:
            return value

        if not jinja_env:
            jinja_env = self.get_template_env()

        if isinstance(value, str):
            if value.endswith(tuple(self.template_ext)):  # A filepath.
                template = jinja_env.get_template(value)
            else:
                template = jinja_env.from_string(value)
            return self._render(template, context)
        if isinstance(value, ObjectStoragePath):
            return self._render_object_storage_path(value, context, jinja_env)

        if not isinstance(value, os.PathLike) and (resolve := getattr(value, "resolve", None)):
            return resolve(context)

        # Fast path for common built-in collections.
        if value.__class__ is tuple:
            return tuple(self.render_template(element, context, jinja_env, oids) for element in value)
        if isinstance(value, tuple):  # Special case for named tuples.
            return value.__class__(*(self.render_template(el, context, jinja_env, oids) for el in value))
        if isinstance(value, list):
            return [self.render_template(element, context, jinja_env, oids) for element in value]
        if isinstance(value, dict):
            return {k: self.render_template(v, context, jinja_env, oids) for k, v in value.items()}
        if isinstance(value, set):
            return {self.render_template(element, context, jinja_env, oids) for element in value}

        # More complex collections.
        self._render_nested_template_fields(value, context, jinja_env, oids)
        return value

    def _render_object_storage_path(
        self, value: ObjectStoragePath, context: Context, jinja_env: jinja2.Environment
    ) -> ObjectStoragePath:
        serialized_path = value.serialize()
        path_version = value.__version__
        serialized_path["path"] = self._render(jinja_env.from_string(serialized_path["path"]), context)
        return value.deserialize(data=serialized_path, version=path_version)

    def _render_nested_template_fields(
        self,
        value: Any,
        context: Context,
        jinja_env: jinja2.Environment,
        seen_oids: set[int],
    ) -> None:
        if id(value) in seen_oids:
            return
        seen_oids.add(id(value))
        try:
            nested_template_fields = value.template_fields
        except AttributeError:
            # content has no inner template fields
            return
        self._do_render_template_fields(value, nested_template_fields, context, jinja_env, seen_oids)


class _AirflowEnvironmentMixin:
    def __init__(self, **kwargs):
        super().__init__(**kwargs)

        self.filters.update(FILTERS)

    def is_safe_attribute(self, obj, attr, value):
        """
        Allow access to ``_`` prefix vars (but not ``__``).

        Unlike the stock SandboxedEnvironment, we allow access to "private" attributes (ones starting with
        ``_``) whilst still blocking internal or truly private attributes (``__`` prefixed ones).
        """
        return not jinja2.sandbox.is_internal_attribute(obj, attr)


class NativeEnvironment(_AirflowEnvironmentMixin, jinja2.nativetypes.NativeEnvironment):
    """NativeEnvironment for Airflow task templates."""


class SandboxedEnvironment(_AirflowEnvironmentMixin, jinja2.sandbox.SandboxedEnvironment):
    """SandboxedEnvironment for Airflow task templates."""


def ds_filter(value: datetime.date | datetime.time | None) -> str | None:
    """Date filter."""
    if value is None:
        return None
    return value.strftime("%Y-%m-%d")


def ds_nodash_filter(value: datetime.date | datetime.time | None) -> str | None:
    """Date filter without dashes."""
    if value is None:
        return None
    return value.strftime("%Y%m%d")


def ts_filter(value: datetime.date | datetime.time | None) -> str | None:
    """Timestamp filter."""
    if value is None:
        return None
    return value.isoformat()


def ts_nodash_filter(value: datetime.date | datetime.time | None) -> str | None:
    """Timestamp filter without dashes."""
    if value is None:
        return None
    return value.strftime("%Y%m%dT%H%M%S")


def ts_nodash_with_tz_filter(value: datetime.date | datetime.time | None) -> str | None:
    """Timestamp filter with timezone."""
    if value is None:
        return None
    return value.isoformat().replace("-", "").replace(":", "")


FILTERS = {
    "ds": ds_filter,
    "ds_nodash": ds_nodash_filter,
    "ts": ts_filter,
    "ts_nodash": ts_nodash_filter,
    "ts_nodash_with_tz": ts_nodash_with_tz_filter,
}


def create_template_env(
    *,
    native: bool = False,
    searchpath: list[str] | None = None,
    template_undefined: type[jinja2.StrictUndefined] = jinja2.StrictUndefined,
    jinja_environment_kwargs: dict | None = None,
    user_defined_macros: dict | None = None,
    user_defined_filters: dict | None = None,
) -> jinja2.Environment:
    """Create a Jinja2 environment with the given settings."""
    # Default values (for backward compatibility)
    jinja_env_options = {
        "undefined": template_undefined,
        "extensions": ["jinja2.ext.do"],
        "cache_size": 0,
    }
    if searchpath:
        jinja_env_options["loader"] = jinja2.FileSystemLoader(searchpath)
    if jinja_environment_kwargs:
        jinja_env_options.update(jinja_environment_kwargs)

    env = NativeEnvironment(**jinja_env_options) if native else SandboxedEnvironment(**jinja_env_options)

    # Add any user defined items. Safe to edit globals as long as no templates are rendered yet.
    # http://jinja.pocoo.org/docs/2.10/api/#jinja2.Environment.globals
    if user_defined_macros:
        env.globals.update(user_defined_macros)
    if user_defined_filters:
        env.filters.update(user_defined_filters)

    return env
