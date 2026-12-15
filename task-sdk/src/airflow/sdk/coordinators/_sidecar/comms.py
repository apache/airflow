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
"""
The messages between the supervisor and the Python sidecar of a language SDK task.

The sidecar sends only requests, as a task process does. It asks for a call with ``AwaitSidecarCall``, and
the supervisor answers with the next call once it has one. The sidecar answers a call with
``SidecarCallDone`` or ``SidecarCallFailed``, which is also how it asks for the next call.
"""

from __future__ import annotations

import re
from typing import Any, ClassVar, Generic, Literal, TypeVar

from pydantic import BaseModel, Field, JsonValue, TypeAdapter

from airflow.sdk.exceptions import ErrorType

ReplyT = TypeVar("ReplyT", bound=BaseModel)


_POLICY_METHODS = frozenset({"get_timeout", "get_fallback"})

CUT_SHORT_ERROR = "The Python sidecar call was cut short"
"""The error of a call that the supervisor cancels because the task is about to be stopped."""

_TIMED_OUT_ERROR = re.compile(
    r"\w+ (?:did not finish within its timeout of \S+s|ran \S+s past its timeout of \S+s)"
)


def call_timed_out_error(call_name: str, timeout: float | None) -> str:
    """Return the error of a call that the sidecar stopped, since it ran past ``timeout``."""
    return f"{call_name} did not finish within its timeout of {timeout}s"


def call_stuck_error(call_name: str, margin: float, timeout: float | None) -> str:
    """Return the error of a call that outlived its ``timeout`` by ``margin``, so the supervisor killed the sidecar."""
    return f"{call_name} ran {margin}s past its timeout of {timeout}s"


def is_timeout_failure(error: str) -> bool:
    """Say whether ``error`` is what ``call_timed_out_error`` or ``call_stuck_error`` returns."""
    return _TIMED_OUT_ERROR.fullmatch(error) is not None


class SidecarCallError(RuntimeError):
    """
    A Python sidecar call failed, or was never answered.

    For an exception raised in the sidecar, the message holds its type and message, since the exception
    itself does not cross the process boundary.
    """


class SidecarCall(BaseModel, Generic[ReplyT]):
    """
    A call that the supervisor sends the Python sidecar, which answers it with a ``ReplyT``.

    A call class names its reply as ``class LoadXCom(SidecarCall[XComValue])``, which also sets
    ``reply_type``. A call with more than one outcome names a union, as ``SidecarCall[Found | Missing]``,
    whose members tell themselves apart by a field such as a ``type`` literal. An outcome that the job
    expects belongs in the reply type, since ``SidecarCallFailed`` means the call did not complete.
    Payload fields set ``Field(repr=False)``, so that logging the call leaves them out. Each call class has
    a ``type`` literal of its own, such as ``type: Literal["LoadXCom"] = "LoadXCom"``, which tells the calls
    apart on the wire.

    A call class overrides only the policy it needs:

    - ``error_type`` is what the supervisor raises when the call fails.
    - ``error_code`` is what the runtime is told when that failure fails its request.
    - ``get_timeout()`` returns how many seconds the sidecar lets the call run, which must be a positive
      number. A call has no limit by default.
    - ``get_fallback(error)`` returns the reply that the supervisor uses when the call fails with
      ``error``, instead of failing it. A call has no fallback by default.
    """

    reply_type: ClassVar[Any]
    reply_adapter: ClassVar[TypeAdapter[Any]]
    """Validates and dumps the reply of this call."""
    error_type: ClassVar[type[SidecarCallError]] = SidecarCallError
    error_code: ClassVar[ErrorType] = ErrorType.GENERIC_ERROR

    def get_timeout(self) -> float | None:
        """Return the seconds the sidecar lets the call run before it fails the call, or None for no limit."""
        return None

    def get_fallback(self, error: str) -> ReplyT | None:
        """Return the reply to use when the call fails with ``error``, or None to fail the call."""
        return None

    @classmethod
    def __pydantic_init_subclass__(cls, **kwargs: Any) -> None:
        super().__pydantic_init_subclass__(**kwargs)
        if shadowing := sorted(set(cls.model_fields) & _POLICY_METHODS):
            raise TypeError(f"{cls.__name__} has fields named after its policy methods: {shadowing}")
        for base in cls.__mro__:
            metadata = getattr(base, "__pydantic_generic_metadata__", None)
            if metadata and metadata["origin"] is SidecarCall:
                cls.reply_type = metadata["args"][0]
                cls.reply_adapter = TypeAdapter(cls.reply_type)
                return
        raise TypeError(f"{cls.__name__} must name its reply type, as SidecarCall[ReplyType]")


class AwaitSidecarCall(BaseModel):
    """Sent by the sidecar when it is ready for its first call."""

    type: Literal["AwaitSidecarCall"] = "AwaitSidecarCall"


class SidecarCallDone(BaseModel):
    """Sent by the sidecar with the reply to its call, which the supervisor reads as the call's reply type."""

    reply: dict[str, JsonValue] = Field(repr=False)
    type: Literal["SidecarCallDone"] = "SidecarCallDone"


class SidecarCallFailed(BaseModel):
    """
    The failure of a call, which did not complete.

    A call fails when it raises or times out, when its reply is invalid, or when the sidecar crashes. The
    sidecar sends this for a call that raises or times out, and the supervisor builds it for the rest.
    """

    error: str
    type: Literal["SidecarCallFailed"] = "SidecarCallFailed"


class SidecarExit(BaseModel):
    """Sent by the supervisor to make the sidecar exit."""

    type: Literal["SidecarExit"] = "SidecarExit"
