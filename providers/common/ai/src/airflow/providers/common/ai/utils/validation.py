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
"""Validation helpers for common.ai decorators."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from typing import Any

from airflow.providers.common.compat.standard.operators import is_async_callable


def reject_async_callable(python_callable: Callable, *, decorator_name: str) -> None:
    """
    Refuse an ``async def`` function: the decorated operators call it without awaiting it.

    Called when the operator is built: while the Dag is parsed, or at run time for a mapped or iterated
    task. Without it, the task fails on the coroutine it got instead of a value, or, when iterated, on
    an ``aexecute`` method the operator does not have.
    """
    if is_async_callable(python_callable):
        raise TypeError(
            f"{decorator_name} does not support an async function. Use a plain 'def', or run the agent "
            "from an async '@task' with PydanticAIHook.acreate_agent()."
        )


def validate_prompt(value: Any, *, decorator_name: str) -> None:
    """
    Validate the prompt returned by a decorator's python_callable.

    Accepted (mirrors pydantic-ai's ``Agent.run_sync`` user_prompt):
      - non-empty, non-whitespace ``str``
      - non-empty ``Sequence`` (other than ``str``/``bytes``/``bytearray``)
        of pydantic-ai ``UserContent`` items; item-level validation is
        delegated to pydantic-ai at ``Agent.run_sync`` time.

    Raises ``TypeError`` with an actionable message on any other shape.
    """
    if isinstance(value, str):
        if not value.strip():
            raise TypeError(
                f"The returned value from the {decorator_name} callable must be "
                f"a non-empty string or a non-empty Sequence[UserContent]."
            )
        return
    if isinstance(value, (bytes, bytearray)):
        raise TypeError(
            f"The returned value from the {decorator_name} callable must be "
            f"str or Sequence[UserContent], not {type(value).__name__}."
        )
    if isinstance(value, Sequence):
        if len(value) == 0:
            raise TypeError(
                f"The returned value from the {decorator_name} callable must be "
                f"a non-empty string or a non-empty Sequence[UserContent]."
            )
        for index, item in enumerate(value):
            if isinstance(item, (bytes, bytearray)):
                raise TypeError(
                    f"{decorator_name}: Sequence prompt item at index {index} is "
                    f"{type(item).__name__}; raw bytes are not a valid UserContent "
                    f"member. Wrap bytes in pydantic-ai's BinaryContent or upload "
                    f"to object storage and pass an ImageUrl/AudioUrl/DocumentUrl."
                )
        return
    raise TypeError(
        f"The returned value from the {decorator_name} callable must be "
        f"str or Sequence[UserContent], got {type(value).__name__}."
    )
