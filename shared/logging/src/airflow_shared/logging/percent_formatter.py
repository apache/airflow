#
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

import collections.abc
import datetime
import operator
import re
import sys
import time
from io import StringIO
from typing import TYPE_CHECKING, ClassVar

import structlog.dev
from structlog.dev import ConsoleRenderer
from structlog.processors import NAME_TO_LEVEL, CallsiteParameter

if TYPE_CHECKING:
    from structlog.dev import ColumnStyles
    from structlog.typing import EventDict, WrappedLogger

# The sub-second digits of a formatted timestamp, e.g. "2026-11-28T01:02:03.045678Z".
_TIMESTAMP_FRACTION = re.compile(r":\d{2}[.,](\d+)")


class _LazyLogRecordDict(collections.abc.Mapping):
    __slots__ = ("event", "styles", "level_styles", "method_name", "no_colors")

    def __init__(
        self, event: EventDict, method_name: str, level_styles: dict[str, str], styles: ColumnStyles
    ):
        self.event = event
        self.method_name = method_name
        self.level_styles = level_styles
        self.styles = styles
        self.no_colors = self.styles.reset == ""

    def __getitem__(self, key):
        # Roughly compatible with names from https://github.com/python/cpython/blob/v3.13.7/Lib/logging/__init__.py#L571
        # Plus with ColoredLog added in

        # If there is no callsite info (often for stdout/stderr), show the same sort of thing that stdlib
        # logging would
        # https://github.com/python/cpython/blob/d3c888b4ec15dbd7d6b6ef4f15b558af77c228af/Lib/logging/__init__.py#L1652C34-L1652C48
        if key == "lineno":
            return self.event.get("lineno") or 0
        # process and thread are numeric callsite params formatted with %d, so fall back to a
        # number (like lineno above) rather than the "(unknown)" string used for text params;
        # otherwise "%(process)d"/"%(thread)d" raises TypeError when the callsite info is absent
        # (e.g. warnings routed through the logging bridge).
        if key == "process" or key == "thread":
            return self.event.get(key) or 0
        if key == "filename":
            return self.event.get("filename", "(unknown file)")
        if key == "funcName":
            return self.event.get("funcName", "(unknown function)")
        if key in PercentFormatRender.callsite_parameters:
            return self.event.get(PercentFormatRender.callsite_parameters[key].value, "(unknown)")
        if key == "name":
            return self.event.get("logger") or self.event.get("logger_name", "(unknown)")
        if key == "levelname":
            return self.event.get("level", self.method_name).upper()
        if key == "levelno":
            return NAME_TO_LEVEL.get(self.event.get("level", self.method_name).lower(), 0)
        if key == "msecs":
            return self._msecs()
        if key == "asctime" or key == "created":
            return self.event.get("timestamp", None) or datetime.datetime.now(tz=datetime.UTC).isoformat()
        if key == "message":
            return self.event["event"]

        if key in ("red", "green", "yellow", "blue", "purple", "cyan"):
            if self.no_colors:
                return ""
            return getattr(structlog.dev, key.upper(), "")
        if key == "reset":
            return self.styles.reset
        if key == "log_color":
            if self.no_colors:
                return ""
            return self.level_styles.get(self.event.get("level", self.method_name), "")

        return self.event.get(key)

    def _msecs(self) -> int:
        # The LogRecord is gone by now, so read the milliseconds from the event's timestamp: it can be
        # older than this call, as a supervisor re-emits a subprocess's lines with their own timestamp.
        timestamp = self.event.get("timestamp")
        if isinstance(timestamp, datetime.datetime):
            return timestamp.microsecond // 1000
        if isinstance(timestamp, str) and (fraction := _TIMESTAMP_FRACTION.search(timestamp)):
            return int(fraction[1][:3].ljust(3, "0"))
        # No sub-second digits, e.g. with log_timestamp_format = "%Y-%m-%d %H:%M:%S". Rendering runs in
        # the log call, so the current time is when the event was logged.
        return time.time_ns() // 1_000_000 % 1000

    def __iter__(self):
        return self.event.__iter__()

    def __len__(self):
        return len(self.event)


class PercentFormatRender(ConsoleRenderer):
    """A Structlog processor that uses a stdlib-like percent based format string."""

    _fmt: str

    # From https://github.com/python/cpython/blob/v3.12.11/Lib/logging/__init__.py#L563-L587
    callsite_parameters: ClassVar[dict[str, CallsiteParameter]] = {
        "pathname": CallsiteParameter.PATHNAME,
        "filename": CallsiteParameter.FILENAME,
        "module": CallsiteParameter.MODULE,
        "lineno": CallsiteParameter.LINENO,
        "funcName": CallsiteParameter.FUNC_NAME,
        "thread": CallsiteParameter.THREAD,
        "threadName": CallsiteParameter.THREAD_NAME,
        "process": CallsiteParameter.PROCESS,
        # This one isn't listed in the docs until 3.14, but it's worked for a long time
        "processName": CallsiteParameter.PROCESS_NAME,
    }

    special_keys = {
        "event",
        "name",
        "logger",
        "logger_name",
        "timestamp",
        "level",
    } | set(map(operator.attrgetter("value"), callsite_parameters.values()))

    @classmethod
    def callsite_params_from_fmt_string(cls, fmt: str) -> collections.abc.Iterable[CallsiteParameter]:
        # Pattern based on https://github.com/python/cpython/blob/v3.12.11/Lib/logging/__init__.py#L441, but
        # with added grouping, and comments to aid clarity, even if we don't care about anything beyond the
        # mapping key
        pattern = re.compile(
            r"""
                 %\( (?P<key> \w+ ) \) # The mapping key (in parenthesis. The bit we care about)
                 [#0+ -]* # Conversion flags
                 (?: \*|\d+ )? # Minimum field width
                 (?: \. (?: \* | \d+ ) )? # Precision (floating point)
                 [diouxefgcrsa%]  # Conversion type
            """,
            re.I | re.X,
        )

        for match in pattern.finditer(fmt):
            if param := cls.callsite_parameters.get(match["key"]):
                yield param

    def __init__(self, fmt: str, **kwargs):
        super().__init__(**kwargs)
        self._fmt = fmt

    def __call__(self, logger: WrappedLogger, method_name: str, event_dict: EventDict):
        exc = event_dict.pop("exception", None)
        exc_info = event_dict.pop("exc_info", None)
        stack = event_dict.pop("stack", None)
        params = _LazyLogRecordDict(
            event_dict,
            method_name,
            # To maintain compat with old log levels, we don't want to color info, just everything else
            {**ConsoleRenderer.get_default_level_styles(), "info": ""},
            self._styles,
        )

        sio = StringIO()
        sio.write(self._fmt % params)

        sio.write(
            "".join(
                " " + self._default_column_formatter(key, val)
                for key, val in event_dict.items()
                if key not in self.special_keys
            ).rstrip(" ")
        )

        if stack is not None:
            sio.write("\n" + stack)
            if exc_info or exc is not None:
                sio.write("\n\n" + "=" * 79 + "\n")

        if exc_info:
            if isinstance(exc_info, BaseException):
                exc_info = (exc_info.__class__, exc_info, exc_info.__traceback__)
            if not isinstance(exc_info, tuple):
                if (exc_info := sys.exc_info()) == (None, None, None):
                    exc_info = None
            if exc_info:
                self._exception_formatter(sio, exc_info)
        elif exc is not None:
            sio.write("\n" + exc)

        return sio.getvalue()
