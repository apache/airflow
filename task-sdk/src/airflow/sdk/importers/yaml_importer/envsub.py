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
"""Substitute environment variables into a string, for the ``$envsub`` marker."""

from __future__ import annotations

import os
import re

import attrs

# ${NAME}, or ${NAME:-default} with a default holding no brace.
_REFERENCE_RE = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-([^{}]*))?\}")


@attrs.frozen
class EnvsubValue:
    """
    A string from ``$envsub`` that is the whole value of an argument.

    It tells :class:`~.coercion.FieldCoercer` to also convert the string to a
    number or boolean, which a string written in the document is not.
    """

    value: str


class EnvsubConversionError(ValueError):
    """A string from ``$envsub`` is not a value of the type its argument takes."""


def substitute_env(template: str) -> str:
    """
    Replace the environment variable references in *template* with their values.

    ``${NAME}`` needs the variable to be set. ``${NAME:-default}`` gives
    *default* if it is unset or empty. Any other ``${`` is an error, so more
    forms can be added later. A ``$`` not followed by ``{`` is literal.

    :raises ValueError: if a reference is malformed, a variable without a
        default is not set, or *template* references no variable.
    """
    parts: list[str] = []
    end = 0
    while (start := template.find("${", end)) != -1:
        if (match := _REFERENCE_RE.match(template, start)) is None:
            snippet = template[start:].partition("}")
            raise ValueError(
                f"$envsub does not support {snippet[0] + snippet[1]!r}; "
                f"write ${{NAME}} or ${{NAME:-default}}, with no brace in the default"
            )
        parts += template[end:start], _get_value(*match.groups())
        end = match.end()
    if not parts:
        raise ValueError(
            f"$envsub needs a variable reference such as ${{NAME}}, and {template!r} has none; "
            f"write a plain string instead"
        )
    return "".join((*parts, template[end:]))


def _get_value(name: str, default: str | None) -> str:
    value = os.environ.get(name)
    if default is not None:
        return value or default
    if value is None:
        raise ValueError(f"environment variable {name!r} used in $envsub is not set, and has no default")
    return value
