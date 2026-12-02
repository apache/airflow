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

"""Coerce YAML scalars into the temporal types a Dag, operator or timetable argument expects."""

from __future__ import annotations

import datetime
import functools
import inspect
import re
from typing import TYPE_CHECKING, Any

import pendulum
from dateutil.relativedelta import relativedelta

if TYPE_CHECKING:
    from collections.abc import Callable


def coerce_temporal(mapping: dict[str, Any], target: type) -> dict[str, Any]:
    """
    Coerce scalars to datetime or time delta types expected by *target*.

    Coercion follows how each argument is typed in the argument list. A value
    bound to ``datetime`` is promoted to a datetime. A YAML date becomes
    midnight. An ISO string is parsed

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

    An argument of none of these types is left untouched.
    """
    coercer = FieldCoercer.for_target(target)
    return {key: coercer.coerce(key, value) for key, value in mapping.items()}


class FieldCoercer(dict):
    """
    Maps an argument name to the coercion for its declared type.

    This is built from a Dag or operator's constructor signature. An argument
    with no known coercion is simply absent, and ``__missing__`` supplies an
    identity no-op coercion.

    A coercion is chosen by an argument's type annotation (by text matching, not
    resolved, to reduce calculation cost). This is not theoratically perfect,
    but should be plenty good enough in practice.
    """

    _TYPE_NAME_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_.]*")

    # Datetime arguments, stdlib or pendulum.
    _DATETIME_TYPE_NAMES = frozenset({"datetime", "DateTime"})
    # Date arguments, stdlib or pendulum.
    _DATE_TYPE_NAMES = frozenset({"date", "Date"})
    # Time-delta arguments, stdlib timedelta or dateutil relativedelta.
    _DELTA_TYPE_NAMES = frozenset({"timedelta", "relativedelta", "Duration"})

    # ISO 8601 duration format.
    _ISO_DURATION_RE = re.compile(
        r"^P(?=[\dYMWDT])(?:(\d+)Y)?(?:(\d+)M)?(?:(\d+)W)?(?:(\d+)D)?"
        r"(?:T(?=[\dHMS])(?:(\d+)H)?(?:(\d+)M)?(?:(\d+)S)?)?$"
    )

    # Short-hand duration format (e.g. 5m, 1h).
    _SHORT_DURATION_RE = re.compile(r"^(?=\d)(?:(\d+)w)?(?:(\d+)d)?(?:(\d+)h)?(?:(\d+)m)?(?:(\d+)s)?$")

    @classmethod
    @functools.cache
    def for_target(cls, target: type) -> FieldCoercer:
        """Build the coercer for *target*'s constructor arguments."""
        coercer = cls()
        try:
            params = inspect.signature(target).parameters
        except (TypeError, ValueError):
            return coercer
        for name, param in params.items():
            annotation = str(param.annotation)
            if allowed := cls._match_datetime_annotation(annotation):
                coercer[name] = functools.partial(cls._to_datetime, allowed=allowed)
            elif allowed := cls._match_date_annotation(annotation):
                coercer[name] = functools.partial(cls._to_date, allowed=allowed)
            elif allowed := cls._match_delta_annotation(annotation):
                coercer[name] = functools.partial(cls._to_delta, allowed=allowed)
        return coercer

    def __missing__(self, name: str) -> Callable[[Any], Any]:
        return lambda value: value

    def coerce(self, name: str, value: Any) -> Any:
        """Coerce *value* for argument *name*."""
        return self[name](value)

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
