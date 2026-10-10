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
import logging
import os
import posixpath
import zipfile
from collections.abc import Callable, Collection, Iterable, Iterator, Sequence
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import TYPE_CHECKING, Any

import jinja2
import jinja2.nativetypes
import jinja2.sandbox
from jinja2.loaders import split_template_path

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


def _find_zip_root(path: str) -> tuple[str, str] | None:
    """Return ``(archive, prefix)`` when *path* is a zip archive or a directory inside one."""
    candidate = Path(path)
    existing = next((p for p in (candidate, *candidate.parents) if os.path.exists(p)), None)
    if existing is None or not os.path.isfile(existing) or not zipfile.is_zipfile(existing):
        return None
    prefix = candidate.relative_to(existing).as_posix()
    if ".." in PurePosixPath(prefix).parts:
        return None
    return os.fspath(existing), "" if prefix == "." else prefix


class _ZipArchiveLoader(jinja2.BaseLoader):
    """Load templates from a directory inside a zip archive, reading members without extracting them."""

    def __init__(self, archive: str, prefix: str, encoding: str = "utf-8") -> None:
        self.archive = archive
        self.prefix = prefix
        self.encoding = encoding

    def get_source(
        self, environment: jinja2.Environment, template: str
    ) -> tuple[str, str, Callable[[], bool]]:
        member = posixpath.join(self.prefix, *split_template_path(template))
        mtime = os.path.getmtime(self.archive)
        # Opened per lookup: a handle kept across the task supervisor's fork would share its file offset.
        with zipfile.ZipFile(self.archive) as zf:
            try:
                source = zf.read(member).decode(self.encoding)
            except KeyError:
                raise jinja2.TemplateNotFound(template) from None

        def is_up_to_date() -> bool:
            try:
                return os.path.getmtime(self.archive) == mtime
            except OSError:
                return False

        return source, os.path.join(self.archive, member), is_up_to_date


class _SearchPathLoader(jinja2.BaseLoader):
    """Try each search path's loader in order, reporting the search paths like ``FileSystemLoader``."""

    def __init__(self, searchpath: list[str], loaders: list[jinja2.BaseLoader]) -> None:
        self.searchpath = searchpath
        self.loaders = loaders

    def get_source(
        self, environment: jinja2.Environment, template: str
    ) -> tuple[str, str | None, Callable[[], bool] | None]:
        for loader in self.loaders:
            try:
                return loader.get_source(environment, template)
            except jinja2.TemplateNotFound:
                continue
        plural = "path" if len(self.searchpath) == 1 else "paths"
        paths = ", ".join(repr(path) for path in self.searchpath)
        raise jinja2.TemplateNotFound(template, f"{template!r} not found in search {plural}: {paths}")


def _build_template_loader(searchpath: list[str]) -> jinja2.BaseLoader:
    zip_roots = [None if os.path.isdir(path) else _find_zip_root(path) for path in searchpath]
    if not any(zip_roots):
        return jinja2.FileSystemLoader(searchpath)
    return _SearchPathLoader(
        searchpath,
        [
            _ZipArchiveLoader(*zip_root) if zip_root else jinja2.FileSystemLoader(path)
            for path, zip_root in zip(searchpath, zip_roots, strict=True)
        ],
    )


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
        jinja_env_options["loader"] = _build_template_loader(searchpath)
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
