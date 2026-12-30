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

"""Coerce YAML scalars into the types a Dag, operator or timetable argument expects."""

from __future__ import annotations

import ast
import datetime
import functools
import inspect
import json
import re
from typing import TYPE_CHECKING, Any

import attrs
import pendulum
from dateutil.relativedelta import relativedelta

from airflow.sdk.importers.yaml_importer.envsub import EnvsubConversionError, EnvsubValue

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator, Mapping, Sequence


@attrs.frozen
class _Annotation:
    """
    What an annotation says about a string given for the argument.

    Only the types at its top level count, not those inside a container.
    """

    text: str
    converters: tuple[Callable[[str], Any], ...]
    """
    What parses a string as each type the annotation names, in the order to try.

    Each returns the string itself if it cannot parse it.
    """
    accepts_any: bool
    accepts_str: bool
    literals: frozenset[str]
    """The strings a ``Literal`` lists."""

    def allows_string(self, value: str) -> bool:
        """
        Whether *value* can be kept as a string.

        Any can if the annotation names no type to convert it to.
        """
        return not self.converters or self.accepts_str or value in self.literals


@functools.cache
def _parse_annotation(annotation: str) -> _Annotation:
    """
    Parse the union *annotation* spells.

    An annotation that is not an expression names no type.
    """
    names: set[str] = set()  # Unqualified. A generic is its origin.
    literals: set[str] = set()

    def _visit_text(text: str) -> None:
        try:
            node = ast.parse(text.strip(), mode="eval").body
        except SyntaxError:
            return
        _visit(node)

    def _visit(node: ast.expr) -> None:
        match node:
            case ast.BinOp(left=left, op=ast.BitOr(), right=right):
                _visit(left)
                _visit(right)
            case ast.Constant(value=str(quoted)):
                _visit_text(quoted)
            case ast.Name(id=name) | ast.Attribute(attr=name):
                names.add(name)
            case ast.Call(func=ast.Name(id="ForwardRef"), args=[referred, *_]):
                _visit(referred)
            case ast.Subscript(value=ast.Name(id=name) | ast.Attribute(attr=name), slice=index):
                items = index.elts if isinstance(index, ast.Tuple) else [index]
                match name:
                    case "Optional" | "Union":
                        for item in items:
                            _visit(item)
                    case "Annotated" | "InitVar":
                        _visit(items[0])
                    case "Literal":
                        literals.update(
                            item.value
                            for item in items
                            if isinstance(item, ast.Constant) and isinstance(item.value, str)
                        )
                    case _:
                        names.add(name)

    _visit_text(annotation)
    return _Annotation(
        text=annotation,
        converters=tuple(FieldCoercer.iter_string_converters(frozenset(names))),
        accepts_any="Any" in names,
        accepts_str=not names.isdisjoint(("str", "object")),
        literals=frozenset(literals),
    )


def _get_usable_annotation(annotation: Any) -> _Annotation | None:
    """Parse *annotation*, or return None if it is missing or accepts ``Any``."""
    if annotation is None or annotation is inspect.Parameter.empty:
        return None
    text = annotation if isinstance(annotation, str) else inspect.formatannotation(annotation)
    return None if (parsed := _parse_annotation(text)).accepts_any else parsed


def _iter_init_signatures(target: Any) -> Iterator[tuple[Any, inspect.Signature]]:
    """Yield each class in *target*'s MRO that defines ``__init__``, with the signature of that method."""
    if not isinstance(target, type):
        return
    for cls in target.__mro__:
        if cls is object or "__init__" not in cls.__dict__:
            continue
        try:
            signature = inspect.signature(cls.__dict__["__init__"])
        except (TypeError, ValueError):
            return
        _, *params = signature.parameters.values()
        yield cls, signature.replace(parameters=params)


def _find_annotations(target: Any, signature: inspect.Signature) -> dict[str, _Annotation]:
    """
    Find the annotation of each argument *target* takes.

    An argument a class passes on through ``**kwargs`` is looked up in the next
    class in the MRO. The closest annotation is used, even if it is narrower or
    wider than an ancestor's, since that class receives the value first. A
    missing annotation, or ``Any``, says nothing about the value, so the lookup
    goes on past it.
    """
    found: dict[str, _Annotation] = {}
    unannotated: set[str] = set()
    takes_more = True
    for owner, sig in ((target, signature), *_iter_init_signatures(target)):
        # An attrs __init__ drops the annotation of a field with a converter that has none.
        fields = (
            {field.alias: field.type for field in attrs.fields(owner)}
            if isinstance(owner, type) and attrs.has(owner)
            else {}
        )
        has_var_keyword = False
        for name, param in sig.parameters.items():
            if param.kind in (inspect.Parameter.VAR_POSITIONAL, inspect.Parameter.VAR_KEYWORD):
                has_var_keyword |= param.kind is inspect.Parameter.VAR_KEYWORD
                if owner is not target:
                    continue
            if name in found or not (takes_more or name in unannotated):
                continue
            annotation = fields.get(name) if param.annotation is param.empty else param.annotation
            if (usable := _get_usable_annotation(annotation)) is None:
                unannotated.add(name)
            else:
                found[name] = usable
        takes_more = takes_more and has_var_keyword
    return found


class FieldCoercer(dict):
    """
    Maps an argument name to the coercion for its declared type.

    This is built from a Dag or operator's constructor signature. An argument
    with no known coercion is simply absent, and ``__missing__`` supplies an
    identity no-op coercion.

    A coercion is chosen by an argument's type annotation (by text matching, not
    resolved, to reduce calculation cost). This is not theoratically perfect,
    but should be plenty good enough in practice.

    A value bound to ``datetime`` is promoted to a datetime. A YAML date becomes
    midnight. An ISO string is parsed.

    A value bound to ``date`` is parsed from an ISO string; a YAML date or
    datetime is passed through, so a datetime keeps its time rather than being
    narrowed.

    A value bound to ``timedelta``, ``relativedelta``, or ``pendulum.Duration``
    is parsed from a duration string.

    The concrete type follows the annotation. A ``pendulum`` annotation
    (``DateTime``, ``Date``, or ``Duration``) yields a Pendulum value, and a
    standard library or ``dateutil`` annotation yields a value of that type. A
    datetime passed to a ``date`` argument is the one exception, keeping its
    stdlib type.

    An :class:`EnvsubValue` is also converted to a boolean, integer or float,
    and must be a value the annotation accepts. An argument of none of these
    types is left untouched.
    """

    _TYPE_NAME_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_.]*")

    # Datetime arguments, stdlib or pendulum.
    _DATETIME_TYPE_NAMES = frozenset({"datetime", "DateTime"})
    # Date arguments, stdlib or pendulum.
    _DATE_TYPE_NAMES = frozenset({"date", "Date"})
    # Time-delta arguments, stdlib timedelta or dateutil relativedelta.
    _DELTA_TYPE_NAMES = frozenset({"timedelta", "relativedelta", "Duration"})
    # Arguments that take a boolean or a number.
    _JSON_TYPE_NAMES = frozenset({"bool", "int", "float"})

    # ISO 8601 duration format.
    _ISO_DURATION_RE = re.compile(
        r"^P(?=[\dYMWDT])(?:(\d+)Y)?(?:(\d+)M)?(?:(\d+)W)?(?:(\d+)D)?"
        r"(?:T(?=[\dHMS])(?:(\d+)H)?(?:(\d+)M)?(?:(\d+)S)?)?$"
    )

    # Short-hand duration format (e.g. 5m, 1h).
    _SHORT_DURATION_RE = re.compile(r"^(?=\d)(?:(\d+)w)?(?:(\d+)d)?(?:(\d+)h)?(?:(\d+)m)?(?:(\d+)s)?$")

    _signature: inspect.Signature | None = None
    """The signature of the target, to bind a call to; None if it has none."""

    _annotations: Mapping[str, _Annotation] = {}
    """The annotation of each argument that has a usable one."""

    @classmethod
    @functools.cache
    def for_class(cls, target: type) -> FieldCoercer:
        """
        Get the coercer for *target*'s constructor arguments, cached.

        A class is hashable and lives as long as its module, so caching it
        keeps nothing alive that would otherwise be freed.
        """
        return cls.build_for(target)

    @classmethod
    def build_for(cls, target: Callable[..., Any]) -> FieldCoercer:
        """
        Build the coercer for *target*'s arguments.

        *target* is any callable; a class's arguments are its constructor's.
        This is not cached, so *target* need not be hashable.
        """
        coercer = cls()
        try:
            coercer._signature = inspect.signature(target)
        except (TypeError, ValueError):
            return coercer
        coercer._annotations = _find_annotations(target, coercer._signature)
        for name, annotation in coercer._annotations.items():
            if allowed := cls._match_datetime_annotation(annotation.text):
                coercer[name] = functools.partial(cls._to_datetime, allowed=allowed)
            elif allowed := cls._match_date_annotation(annotation.text):
                coercer[name] = functools.partial(cls._to_date, allowed=allowed)
            elif allowed := cls._match_delta_annotation(annotation.text):
                coercer[name] = functools.partial(cls._to_delta, allowed=allowed)
        return coercer

    def __missing__(self, name: str) -> Callable[[Any], Any]:
        return lambda value: value

    def coerce(self, name: str, value: Any) -> Any:
        """Coerce *value* for argument *name*."""
        if isinstance(value, EnvsubValue):
            return self._coerce_envsub(name, value.value)
        return self[name](value)

    def _coerce_envsub(self, name: str, value: str) -> Any:
        """
        Convert a string from ``$envsub`` for argument *name*.

        Each type the annotation names is tried, and the first that parses the
        string wins. If none does, *value* itself is returned if the annotation
        allows it.

        :raises EnvsubConversionError: if the annotation does not.
        """
        if (annotation := self._annotations.get(name)) is None:
            return value
        for convert in annotation.converters:
            if not isinstance(result := convert(value), str):
                return result
        if annotation.allows_string(value):
            return value
        raise EnvsubConversionError(f"argument {name!r} takes {annotation.text}, but $envsub gave {value!r}")

    @classmethod
    def iter_string_converters(cls, names: frozenset[str]) -> Iterator[Callable[[str], Any]]:
        """
        Yield what parses a string as each type in *names*, in the order to try them.

        Each returns the string itself if it cannot parse it.
        """
        for type_names, convert in (
            (cls._DATETIME_TYPE_NAMES, cls._to_datetime),
            (cls._DATE_TYPE_NAMES, cls._to_date),
            (cls._DELTA_TYPE_NAMES, cls._to_delta),
            (cls._JSON_TYPE_NAMES, cls._to_json_scalar),
        ):
            if allowed := names.intersection(type_names):
                yield functools.partial(convert, allowed=allowed)

    def coerce_call(
        self, args: Sequence[Any], kwargs: Mapping[str, Any]
    ) -> tuple[tuple[Any, ...], dict[str, Any]]:
        """
        Coerce the arguments of a call to the target, positional ones included.

        The call is bound to the target's signature, so a positional argument is
        coerced by the parameter it fills, and each item of ``*args`` or
        ``**kwargs`` by that parameter's annotation. The result is ready to call
        the target with.

        If the call cannot be bound (the target has no signature, or the call
        does not fit it), keyword arguments are coerced by name. Positional ones
        are left as they are, an ``$envsub`` one as its string, so calling the
        target reports the problem.
        """

        def _bind() -> inspect.BoundArguments | None:
            if self._signature is None:
                return None
            try:
                return self._signature.bind_partial(*args, **kwargs)
            except TypeError:
                return None

        if (bound := _bind()) is None:
            return (
                tuple(arg.value if isinstance(arg, EnvsubValue) else arg for arg in args),
                {name: self.coerce(name, value) for name, value in kwargs.items()},
            )
        for name, value in bound.arguments.items():
            bound.arguments[name] = self._coerce_bound(bound.signature.parameters[name], value)
        return bound.args, bound.kwargs

    def _coerce_bound(self, param: inspect.Parameter, value: Any) -> Any:
        """Coerce the value bound to *param*; each item of a ``*args`` or ``**kwargs`` one."""
        match param.kind:
            case inspect.Parameter.VAR_POSITIONAL:
                return tuple(self.coerce(param.name, item) for item in value)
            case inspect.Parameter.VAR_KEYWORD:
                return {
                    key: self.coerce(key if key in self._annotations else param.name, item)
                    for key, item in value.items()
                }
            case _:
                return self.coerce(param.name, value)

    @classmethod
    def _to_json_scalar(cls, value: str, allowed: frozenset[str]) -> bool | int | float | str:
        """
        Parse a boolean, in any letter case, or a number.

        ``int()`` and ``float()`` accept more than JSON does, such as
        ``2024_01`` and ``nan``, which may be meant as strings.
        """
        try:
            result = json.loads(value.lower(), parse_int=int if "int" in allowed else float)
        except ValueError:
            return value
        return result if type(result).__name__ in allowed else value

    @classmethod
    def _match_datetime_annotation(cls, annotation: str) -> frozenset[str]:
        """Return the datetime type names *annotation* mentions, stdlib or pendulum."""
        names = (ref.rsplit(".", 1)[-1] for ref in cls._TYPE_NAME_RE.findall(annotation))
        return frozenset(name for name in names if name in cls._DATETIME_TYPE_NAMES)

    @classmethod
    def _to_datetime(cls, value: Any, allowed: frozenset[str]) -> Any:
        if isinstance(value, str):
            try:
                result = datetime.datetime.fromisoformat(value)
            except ValueError:
                return value
        elif isinstance(value, datetime.datetime):
            result = value
        elif isinstance(value, datetime.date):
            result = datetime.datetime.combine(value, datetime.time.min)
        else:
            return value
        if "DateTime" in allowed:
            return pendulum.instance(result)
        return result

    @classmethod
    def _match_date_annotation(cls, annotation: str) -> frozenset[str]:
        """Return the date type names *annotation* mentions, stdlib or pendulum."""
        names = (ref.rsplit(".", 1)[-1] for ref in cls._TYPE_NAME_RE.findall(annotation))
        return frozenset(name for name in names if name in cls._DATE_TYPE_NAMES)

    @classmethod
    def _to_date(cls, value: Any, allowed: frozenset[str]) -> Any:
        if isinstance(value, str):
            try:
                result = datetime.date.fromisoformat(value)
            except ValueError:
                return value
        elif isinstance(value, datetime.date):
            result = value
        else:
            return value
        # A datetime is a date subtype, so it is left as-is; only a plain date is
        # wrapped for a ``pendulum.Date`` annotation.
        if "Date" in allowed and type(result) is datetime.date:
            return pendulum.instance(result)
        return result

    @classmethod
    def _match_delta_annotation(cls, annotation: str) -> frozenset[str]:
        """Return the duration delta type names *annotation* mentions, stdlib, dateutil, or pendulum."""
        names = (ref.rsplit(".", 1)[-1] for ref in cls._TYPE_NAME_RE.findall(annotation))
        return frozenset(name for name in names if name in cls._DELTA_TYPE_NAMES)

    @classmethod
    def _to_delta(cls, value: Any, allowed: frozenset[str]) -> Any:
        """
        Parse a duration string into a Python type.

        This can produce a :class:`datetime.timedelta`,
        :class:`dateutil.relativedelta.relativedelta`, or ``pendulum.Duration``.

        An ISO-8601 format duration (e.g. ``P1DT6H``, ``P1Y2M``) and a short
        form (``5m``, ``1h30m``) are accepted. A value that cannot be parsed
        into the target duration type is returned unchanged.

        The short form does not support specifying years or months. Similarly,
        when ``timedelta`` is the only accepted duration type on an argument, an
        ISO duration string carrying year or month components would be left
        unparsed. A ``relativedelta`` or ``pendulum.Duration`` argument would
        accept those components, so the same ISO duration string would be parsed.

        The concrete type follows the annotation. When more than one annotated
        type can hold the value, a ``timedelta`` is preferred for a value without
        years or months, and a ``relativedelta`` over a ``pendulum.Duration`` for
        years and months (which ``pendulum.Duration`` only approximates).
        """
        if not isinstance(value, str):
            return value
        if (parts := cls._parse_iso_duration(value)) is not None:
            if parts["years"] or parts["months"]:
                if "relativedelta" in allowed:
                    return cls._as_relativedelta(parts)
                if "Duration" in allowed:
                    return cls._as_duration(parts)
                return value
            if "timedelta" in allowed:
                return cls._as_timedelta(parts)
            if "Duration" in allowed:
                return cls._as_duration(parts)
            if "relativedelta" in allowed:
                return cls._as_relativedelta(parts)
            return value
        if (parts := cls._parse_short_duration(value)) is not None:
            if "timedelta" in allowed:
                return datetime.timedelta(**parts)
            if "Duration" in allowed:
                return pendulum.Duration(**parts)
            return value
        return value

    @classmethod
    def _as_relativedelta(cls, parts: dict[str, int]) -> relativedelta:
        """Build a relativedelta from duration component ints."""
        return relativedelta(
            years=parts["years"],
            months=parts["months"],
            weeks=parts["weeks"],
            days=parts["days"],
            hours=parts["hours"],
            minutes=parts["minutes"],
            seconds=parts["seconds"],
        )

    @classmethod
    def _as_timedelta(cls, parts: dict[str, int]) -> datetime.timedelta:
        """Build a timedelta from duration component ints (years/months ignored)."""
        return datetime.timedelta(
            weeks=parts["weeks"],
            days=parts["days"],
            hours=parts["hours"],
            minutes=parts["minutes"],
            seconds=parts["seconds"],
        )

    @classmethod
    def _as_duration(cls, parts: dict[str, int]) -> pendulum.Duration:
        """Build a pendulum.Duration from duration component ints."""
        return pendulum.Duration(
            years=parts["years"],
            months=parts["months"],
            weeks=parts["weeks"],
            days=parts["days"],
            hours=parts["hours"],
            minutes=parts["minutes"],
            seconds=parts["seconds"],
        )

    @classmethod
    def _parse_iso_duration(cls, value: str) -> dict[str, int] | None:
        """Parse an ISO-8601 duration into component ints."""
        match = cls._ISO_DURATION_RE.match(value)
        if match is None or not any(match.groups()):
            return None
        years, months, weeks, days, hours, minutes, seconds = match.groups()
        return {
            "years": int(years or 0),
            "months": int(months or 0),
            "weeks": int(weeks or 0),
            "days": int(days or 0),
            "hours": int(hours or 0),
            "minutes": int(minutes or 0),
            "seconds": int(seconds or 0),
        }

    @classmethod
    def _parse_short_duration(cls, value: str) -> dict[str, int] | None:
        """Parse a short duration (e.g. ``1h30m``) into timedelta kwargs."""
        match = cls._SHORT_DURATION_RE.match(value)
        if match is None or not any(match.groups()):
            return None
        weeks, days, hours, minutes, seconds = match.groups()
        return {
            "weeks": int(weeks or 0),
            "days": int(days or 0),
            "hours": int(hours or 0),
            "minutes": int(minutes or 0),
            "seconds": int(seconds or 0),
        }
