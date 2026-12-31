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
import copy
import datetime
import functools
import operator
from typing import TYPE_CHECKING, Any, Literal

from airflow._shared.timezones import timezone
from airflow._shared.timezones.rfc3339 import is_iso8601_datetime, is_rfc3339_datetime
from airflow.exceptions import ParamValidationError
from airflow.serialization.definitions.notset import NOTSET, is_arg_set

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator, Mapping

# The ajv-formats keywords that bound a date param by another param, given as {"$data": "1/<param>"}.
_DATE_BOUNDS: dict[str, tuple[Callable[[Any, Any], bool], str]] = {
    "formatMinimum": (operator.ge, "on or after"),
    "formatExclusiveMinimum": (operator.gt, "after"),
}
_DATE_PARSERS: dict[str, Callable[[str], Any]] = {
    "date": datetime.date.fromisoformat,
    "date-time": functools.partial(timezone.parse, strict=True),
}


def _check_date_time(value: Any) -> bool:
    return is_rfc3339_datetime(value) or is_iso8601_datetime(value)


class SerializedParam:
    """Server-side param class for deserialization."""

    def __init__(
        self,
        default: Any = NOTSET,
        description: str | None = None,
        source: Literal["dag", "task"] | None = None,
        **schema,
    ):
        # No validation needed - the SDK already validated the default.
        self.value = default
        self.description = description
        self.schema = schema
        self.source = source

    def resolve(self, *, raises: bool = False) -> Any:
        """
        Run the validations and returns the param's final value.

        Different from SDK Param, this function never raises by default. *None*
        is returned if validation fails, no value is available, or the return
        value is not JSON-serializable.

        :param raises: All exceptions during validation are suppressed by
            default. They are only raised if this is set to *True* instead.
        """
        from jsonschema import FormatChecker, validate

        format_checker = FormatChecker()
        format_checker.checks("date-time")(_check_date_time)
        try:
            if not is_arg_set(value := self.value):
                raise ValueError("No value passed")
            validate(
                value,
                self.schema,
                format_checker=format_checker,
            )
        except Exception:
            if not raises:
                return None
            raise
        return value

    def dump(self) -> dict[str, Any]:
        """Return the full param spec for API consumers."""
        return {
            "value": self.resolve(),
            "schema": self.schema,
            "description": self.description,
            "source": self.source,
        }


def _coerce_param(v: Any) -> SerializedParam:
    if isinstance(v, SerializedParam):
        return v
    return SerializedParam(v)


def _collect_params(container: Mapping[str, Any] | None) -> Iterator[tuple[str, SerializedParam]]:
    if not container:
        return
    for k, v in container.items():
        yield k, _coerce_param(v)


class SerializedParamsDict(collections.abc.Mapping[str, Any]):
    """Server-side ParamsDict class for deserialization."""

    __dict: dict[str, SerializedParam]

    def __init__(self, d: Mapping[str, Any] | None = None) -> None:
        self.__dict = dict(_collect_params(d))

    def __eq__(self, other: Any) -> bool:
        """Compare params dicts using their dumped content, matching SDK behavior."""
        if hasattr(other, "dump"):  # ParamsDict or SerializedParamsDict
            return self.dump() == other.dump()
        if isinstance(other, collections.abc.Mapping):
            return self.dump() == other
        return NotImplemented

    def __hash__(self):
        return hash(self.dump())

    def __contains__(self, key: object) -> bool:
        return key in self.__dict

    def __len__(self) -> int:
        return len(self.__dict)

    def __iter__(self) -> Iterator[str]:
        return iter(self.__dict)

    def __getitem__(self, key: str) -> Any:
        """
        Get the resolved value for this key.

        This matches SDK ParamsDict behavior.
        """
        return self.__dict[key].value

    def get_param(self, key: str) -> SerializedParam:
        """Get the internal SerializedParam object for this key."""
        return self.__dict[key]

    def items(self):
        return collections.abc.ItemsView(self.__dict)

    def values(self):
        return collections.abc.ValuesView(self.__dict)

    def validate(self) -> dict[str, Any]:
        """Validate & returns all the params stored in the dictionary."""

        def _validate_one(k: str, v: SerializedParam):
            try:
                return v.resolve(raises=True)
            except Exception as e:
                raise ParamValidationError(f"Invalid input for param {k}: {e}") from None

        resolved = {k: _validate_one(k, v) for k, v in self.__dict.items()}
        for k, v in self.__dict.items():
            _check_date_bounds(k, v.schema, resolved)
        return resolved

    def dump(self) -> Mapping[str, Any]:
        """Dump the resolved values as a mapping."""
        return {k: v.resolve() for k, v in self.__dict.items()}

    def deep_merge(self, data: Mapping[str, Any] | None) -> SerializedParamsDict:
        """Create a new params dict by merging incoming data into this params dict."""
        params = copy.deepcopy(self)
        if not data:
            return params
        for k, v in data.items():
            if k not in params:
                params.__dict[k] = _coerce_param(v)
            elif isinstance(v, SerializedParam):
                params.__dict[k] = v
            else:
                params.__dict[k].value = v
        return params


def _check_date_bounds(name: str, schema: Mapping[str, Any], resolved: Mapping[str, Any]) -> None:
    """Check a date param against the params its date bounds reference; an empty value on either side passes."""
    parse = _DATE_PARSERS.get(schema.get("format", ""))
    if parse is None or (value := resolved[name]) is None:
        return
    for keyword, (compare, relation) in _DATE_BOUNDS.items():
        # A literal bound such as "2020-01-01" was never enforced; keep ignoring it so existing Dags still load.
        if not isinstance(schema.get(keyword), dict):
            continue
        pointer = schema[keyword].get("$data", "")
        other = pointer.removeprefix("1/")
        if not pointer.startswith("1/") or other not in resolved:
            raise ParamValidationError(
                f'Invalid input for param {name}: {keyword} must be {{"$data": "1/<param>"}}, not {schema[keyword]!r}'
            )
        if (bound := resolved[other]) is None:
            continue
        try:
            holds = compare(parse(value), parse(bound))
        except (TypeError, ValueError) as e:
            raise ParamValidationError(f"Invalid input for param {name}: {e}") from None
        if not holds:
            raise ParamValidationError(
                f"Invalid input for param {name}: {value!r} must be {relation} {other} ({bound!r})"
            )
