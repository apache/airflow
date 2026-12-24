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
"""Helpers for the Dag data that a language SDK serialized."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from airflow.serialization.enums import Encoding

if TYPE_CHECKING:
    from pydantic import ValidationError


def is_stored_form(value: Any) -> bool:
    """Whether *value* is ``{"__type": ..., "__var": ...}``, the form that a serialized Dag keeps."""
    return isinstance(value, dict) and Encoding.VAR in value


def describe_validation_error(error: ValidationError, subject: str, location: str) -> str:
    """
    Return one line for each value that pydantic refused in what a language SDK serialized.

    :param subject: what the SDK wrote, such as ``timetable``.
    :param location: the JSON pointer to it from the ``dag`` object, which each line extends to the value.
    """
    return "\n".join(
        f"Invalid {subject} at {'/'.join([location, *map(str, item['loc'])])}: "
        f"{item['msg'].removeprefix('Value error, ')}"
        for item in error.errors(include_url=False, include_input=False)
    )
