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

from abc import ABC, abstractmethod
from datetime import datetime, timedelta
from enum import Enum
from typing import TYPE_CHECKING, Any, ClassVar

import attrs

from airflow._shared.timezones.timezone import utc

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable
    from datetime import tzinfo


def _require_day_one(dt: datetime, window_cls: type) -> None:
    """
    Raise ``ValueError`` if *dt* is not on day 1 of its month.

    Month-aligned windows expand by month-step arithmetic, which is only
    safe when the period starts on day 1 (otherwise e.g.
    ``replace(month=feb)`` on Jan 31 raises ``ValueError: day is out of
    range for month``). Built-in temporal upstream mappers normalise to
    day 1, but a custom ``PartitionMapper.decode_downstream`` could return
    any day — checking here turns a confusing scheduler-tick crash into
    an explicit signal about the upstream-mapper contract.
    """
    if dt.day != 1:
        raise ValueError(
            f"{window_cls.__name__} expects a period start on day 1 of the month, "
            f"got {dt.isoformat()}. The paired upstream mapper's decode_downstream "
            "must normalise to day 1."
        )


def _shift_months(dt: datetime, months: int) -> datetime:
    """
    Return *dt* shifted forward by *months*, wrapping the year as needed.

    Caller is responsible for ensuring *dt* is on day 1 (see
    :func:`_require_day_one`) so that ``replace(month=...)`` is always valid.
    """
    total = dt.month - 1 + months
    return dt.replace(year=dt.year + total // 12, month=total % 12 + 1)


def _build_directional_steps(
    period_start: datetime,
    count: int,
    step: Callable[[datetime, int], datetime],
    direction: Window.Direction,
) -> Iterable[datetime]:
    """
    Enumerate *count* period-starts beginning at or ending at *period_start*.

    *step* maps ``(base, i) -> base`` advanced by ``i`` units (e.g. ``i`` minutes
    for an hour window, ``i`` months for a year window). For ``FORWARD`` the
    sequence starts at *period_start*; for ``BACKWARD`` it is the trailing
    sequence whose last member is *period_start* (the mirror of ``FORWARD``),
    computed by stepping the base back ``count - 1`` units first. Callers that
    need a day-1 precondition must enforce it before calling this — it is not
    checked here.
    """
    base = step(period_start, -(count - 1)) if direction is Window.Direction.BACKWARD else period_start
    return (step(base, i) for i in range(count))


class Window(ABC):
    """
    Describes a rollup window: which decoded upstream items make up one decoded downstream period.

    Paired with a upstream mapper inside a :class:`RollupMapper`. The window
    operates purely in the upstream mapper's *decoded* form (``datetime`` for
    temporal mappers, domain-specific types for future segment / runtime
    mappers). It does not touch key strings, timezones, or formats — those
    belong to the upstream mapper. ``RollupMapper`` orchestrates the three:
    decode the downstream key, expand via the window, encode each upstream.

    The shipped temporal windows describe contiguous, non-overlapping periods
    in which each upstream key feeds exactly one downstream key. Sliding /
    overlapping semantics — one upstream key contributing to multiple adjacent
    downstream periods, e.g. a rolling 7-day window or the
    ``modifies-past-2-hours`` example from the AIP-76 spec — cannot be
    expressed by subclassing ``Window`` alone: ``Window.to_upstream`` only
    enumerates which upstream keys one downstream needs. The complementary
    direction (which downstreams an upstream key feeds) lives on the paired
    :meth:`PartitionMapper.to_downstream`, which already supports returning an
    iterable to fan out one source key across multiple target APDRs. Sliding
    therefore requires customizing **both** ``Window.to_upstream`` and the
    paired ``PartitionMapper.to_downstream`` consistently, so the schema
    invariant ``upstream_key in window.to_upstream(D) ⇔ D in
    mapper.to_downstream(upstream_key)`` holds.
    """

    class Direction(str, Enum):
        """Direction of a :class:`Window` fan-out relative to the upstream key."""

        BACKWARD = "backward"
        """Yield the trailing period ending at the upstream key (the mirror of FORWARD)."""

        FORWARD = "forward"
        """Default; yield the period starting at the upstream key (forward in time)."""

    #: Type that ``to_upstream`` expects as its ``decoded_downstream`` argument.
    #: ``RollupMapper.__init__`` uses this to reject pairings where the upstream
    #: mapper's ``decode_downstream`` leaves the value as ``str`` (base identity)
    #: but the window needs a different type. Temporal windows declare ``datetime``.
    expected_decoded_type: ClassVar[type] = str

    def __init__(self, *, direction: Window.Direction = Direction.FORWARD) -> None:
        self.direction = self.Direction(direction)

    @abstractmethod
    def to_upstream(self, decoded_downstream: Any) -> Iterable[Any]:
        """
        Yield each decoded upstream item composing *decoded_downstream*.

        This is the stable one-argument public contract: custom ``Window``
        subclasses only need to implement this method. Calendar-sensitive
        windows that vary with the upstream mapper's timezone override
        :meth:`to_upstream_tz` instead of changing this signature.
        """

    def to_upstream_tz(self, decoded_downstream: Any, tz: tzinfo | None) -> Iterable[Any]:
        """
        Yield decoded upstream items for *decoded_downstream*, with an optional timezone.

        Extension point for calendar-sensitive windows (currently
        :class:`DayWindow` across DST transitions). The base implementation
        ignores *tz* and delegates to :meth:`to_upstream`, so existing custom
        subclasses that only implement the one-argument ``to_upstream`` keep
        working unchanged.

        :class:`~airflow.partition_mappers.base.RollupMapper` always calls this
        method and passes the upstream mapper's
        :attr:`~airflow.partition_mappers.base.PartitionMapper.tzinfo`.
        """
        return self.to_upstream(decoded_downstream)

    def serialize(self) -> dict[str, Any]:
        return {"direction": self.direction.value}

    @classmethod
    def deserialize(cls, data: dict[str, Any]) -> Window:
        return cls(direction=cls.Direction(data["direction"]))


class HourWindow(Window):
    """Sixty consecutive minute period-starts making up one hour."""

    expected_decoded_type: ClassVar[type] = datetime

    def to_upstream(self, period_start: datetime) -> Iterable[datetime]:
        return _build_directional_steps(
            period_start, 60, lambda s, i: s + timedelta(minutes=i), self.direction
        )


class DayWindow(Window):
    """
    The hourly period-starts making up one calendar day.

    With a UTC, fixed-offset, or naive upstream mapper a local day is always
    24 hours, so the window yields the canonical 24 steps. When paired with a
    local-timezone upstream mapper (e.g.
    ``StartOfDayMapper(timezone="America/New_York")``),
    :class:`~airflow.partition_mappers.base.RollupMapper` passes that mapper's
    timezone through :meth:`to_upstream_tz` and the window enumerates the
    *real* local hours of the calendar day: 23 on a spring-forward day (the
    skipped local hour is omitted instead of expecting a key no producer ever
    emits) and 25 on a fall-back day. Enumeration steps in UTC between the
    local day boundaries, so a DST transition at midnight (e.g.
    ``America/Havana`` or ``America/Santiago``) is handled like any other.

    Direct calls to :meth:`to_upstream` remain timezone-agnostic and always
    yield 24 naive hourly steps. ``direction=Window.Direction.BACKWARD`` yields
    the real hours of the open-closed interval ``(previous local day start,
    anchor]``, the DST-aware mirror of the forward day.

    .. note::

        On a fall-back day the repeated local hour occurs at two different
        instants. If the upstream mapper's ``input_format`` carries the UTC
        offset (``%z``), the two occurrences encode as distinct keys and the
        rollup expects 25 keys. Without ``%z`` both occurrences encode to the
        same wall-clock key, which collapses in the expected set to 24 distinct
        keys — matching the 24 distinct keys an hourly producer emits for that
        day, so the rollup still completes.
    """

    expected_decoded_type: ClassVar[type] = datetime

    def to_upstream(self, period_start: datetime) -> Iterable[datetime]:
        # Timezone-agnostic fixed 24 naive hourly steps; DST-aware enumeration
        # lives on to_upstream_tz.
        return _build_directional_steps(period_start, 24, lambda s, i: s + timedelta(hours=i), self.direction)

    def to_upstream_tz(self, period_start: datetime, tz: tzinfo | None) -> Iterable[datetime]:
        """Yield the real local hours of the calendar day when *tz* is set."""
        if tz is None:
            return self.to_upstream(period_start)
        return self._local_hours(period_start, tz, self.direction)

    @staticmethod
    def _local_hours(
        period_start: datetime,
        tz: tzinfo,
        direction: Window.Direction,
    ) -> list[datetime]:
        """
        Enumerate the real local hour-starts of a one-day period in *tz*.

        ``FORWARD`` yields the closed-open interval ``[local day start, next local day start)``
        and ``BACKWARD`` the open-closed interval ``(previous local day start, local day
        start]``, stepping one hour in UTC (where hourly arithmetic is unambiguous) and
        converting each instant back to *tz*. That gives 23 members on a spring-forward day,
        25 on a fall-back day, and 24 otherwise.
        """
        if period_start.tzinfo is not None:
            # Normalise an aware anchor (e.g. decode_downstream with %z in output_format)
            # to its wall-clock representation in the mapper timezone.
            anchor = period_start.astimezone(tz).replace(tzinfo=None)
        else:
            anchor = period_start

        if direction is Window.Direction.BACKWARD:
            start = _earliest_local_instant(anchor - timedelta(days=1), tz)
            end = _earliest_local_instant(anchor, tz)
        else:
            start = _earliest_local_instant(anchor, tz)
            end = _earliest_local_instant(anchor + timedelta(days=1), tz)

        step = timedelta(hours=1)
        hours: list[datetime] = []
        if direction is Window.Direction.BACKWARD:
            current = start + step
            while current <= end:
                hours.append(current.astimezone(tz))
                current += step
        else:
            current = start
            while current < end:
                hours.append(current.astimezone(tz))
                current += step
        return hours


def _earliest_local_instant(naive: datetime, tz: tzinfo) -> datetime:
    """
    Return the earliest UTC instant matching the local wall-clock *naive* in *tz*.

    ``fold=0`` selects the first occurrence of an ambiguous wall time (e.g. a
    fall-back day whose midnight repeats) and, for a nonexistent wall time in a
    spring-forward gap (zones such as ``America/Santiago`` transitioning at
    midnight), resolves to the first valid instant after the gap.
    ``make_aware`` cannot be used for day boundaries because it forces
    ``fold=1`` (the second occurrence), which would start a repeated-midnight
    day an hour late and drop an hour from the window.
    """
    return naive.replace(fold=0).replace(tzinfo=tz).astimezone(utc)


class WeekWindow(Window):
    """Seven consecutive daily period-starts making up one week."""

    expected_decoded_type: ClassVar[type] = datetime

    def to_upstream(self, period_start: datetime) -> Iterable[datetime]:
        return _build_directional_steps(period_start, 7, lambda s, i: s + timedelta(days=i), self.direction)


class MonthWindow(Window):
    """
    All daily period-starts making up one calendar month.

    Requires *period_start* to be on day 1 of the month (built-in temporal
    upstream mappers normalise to day 1). Iterates from day 1 to the last
    day of that calendar month, so the yielded count varies between 28 and
    31 depending on the month. A non-day-1 input raises ``ValueError``.
    """

    expected_decoded_type: ClassVar[type] = datetime

    def to_upstream(self, period_start: datetime) -> Iterable[datetime]:
        # Not expressible via _build_directional_steps: the member count is not fixed (28-31)
        # and BACKWARD is an open-closed (prev_month_start, anchor] generator, not a
        # shift-then-forward mirror of FORWARD.
        _require_day_one(period_start, type(self))
        if self.direction is Window.Direction.BACKWARD:
            # Backward yields the trailing period ending at the anchor (period_start),
            # analogous to WeekWindow BACKWARD which yields the 7 days ending at the
            # anchor rather than a calendar week.  The members are the open-closed
            # interval (prev_month_start, anchor] — every day from the day after the
            # previous month's 1st up to and including anchor itself.  This does NOT
            # align to a calendar month: anchor=Mar 1 yields Feb 2…Mar 1 (29 days in
            # 2024), not the full calendar February.
            prev = _shift_months(period_start, -1)
            days = (period_start - prev).days
            return (prev + timedelta(days=i + 1) for i in range(days))
        next_start = _shift_months(period_start, 1)
        days = (next_start - period_start).days
        return (period_start + timedelta(days=i) for i in range(days))


class QuarterWindow(Window):
    """Three monthly period-starts making up one calendar quarter (e.g. Jan/Feb/Mar for Q1)."""

    expected_decoded_type: ClassVar[type] = datetime

    def to_upstream(self, period_start: datetime) -> Iterable[datetime]:
        _require_day_one(period_start, type(self))
        return _build_directional_steps(period_start, 3, _shift_months, self.direction)


class YearWindow(Window):
    """Twelve consecutive monthly period-starts making up one calendar year."""

    expected_decoded_type: ClassVar[type] = datetime

    def to_upstream(self, period_start: datetime) -> Iterable[datetime]:
        _require_day_one(period_start, type(self))
        return _build_directional_steps(period_start, 12, _shift_months, self.direction)


def _convert_segments(segments: Iterable[str]) -> frozenset[str]:
    """
    Validate and convert *segments* to a ``frozenset[str]``.

    Validates each element for type and non-emptiness (with index reporting)
    before collapsing into a frozenset, then checks the result is non-empty.
    """
    validated: list[str] = []
    for i, item in enumerate(segments):
        if not isinstance(item, str):
            raise ValueError(
                f"SegmentWindow segment keys must be str; got {type(item).__name__!r} at index {i}: {item!r}"
            )
        if not item:
            raise ValueError(
                f"SegmentWindow segment keys must be non-empty; got an empty string at index {i}."
            )
        validated.append(item)
    result = frozenset(validated)
    if not result:
        raise ValueError("SegmentWindow requires at least one segment key; got an empty iterable.")
    return result


@attrs.define
class SegmentWindow(Window):
    """
    A fixed categorical set of string keys that constitute one downstream period.

    Paired with :class:`~airflow.partition_mappers.fixed_key.FixedKeyMapper` inside a
    :class:`~airflow.partition_mappers.base.RollupMapper` to express a categorical
    rollup: the scheduler holds the downstream run until every declared segment key
    has arrived from the upstream producer, then fires once.

    ``to_upstream`` returns the complete segment set regardless of the downstream
    anchor value — the anchor is intentionally ignored because all segments map onto
    a single downstream partition key, not a time-based period.

    :param segments: Non-empty iterable of non-empty string segment keys. Duplicates
        are silently de-duplicated.
    :raises ValueError: if *segments* is empty, contains a non-``str`` element, or
        contains an empty-string element.
    """

    expected_decoded_type: ClassVar[type] = str

    _segments: frozenset[str] = attrs.field(converter=_convert_segments)

    def to_upstream(self, decoded_downstream: Any) -> frozenset[str]:
        """Return the full declared segment set, ignoring the downstream anchor."""
        return self._segments

    def serialize(self) -> dict[str, Any]:
        return {"segments": sorted(self._segments)}

    @classmethod
    def deserialize(cls, data: dict[str, Any]) -> SegmentWindow:
        return cls(data["segments"])
