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

from typing import Any, ClassVar, Generic, Literal, TypeVar

from pydantic import BaseModel, Field, JsonValue

ReplyT = TypeVar("ReplyT", bound=BaseModel)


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
    ``reply_type``. The supervisor raises ``error_type`` when the call fails. Payload fields set
    ``Field(repr=False)``, so that logging the call leaves them out.
    """

    reply_type: ClassVar[type[BaseModel]]
    error_type: ClassVar[type[SidecarCallError]] = SidecarCallError

    @classmethod
    def __pydantic_init_subclass__(cls, **kwargs: Any) -> None:
        super().__pydantic_init_subclass__(**kwargs)
        for base in cls.__mro__:
            metadata = getattr(base, "__pydantic_generic_metadata__", None)
            if metadata and metadata["origin"] is SidecarCall:
                cls.reply_type = metadata["args"][0]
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
    """The failure of a call: sent by the sidecar when the call raises, or built by the supervisor."""

    error: str
    type: Literal["SidecarCallFailed"] = "SidecarCallFailed"


class SidecarExit(BaseModel):
    """Sent by the supervisor to make the sidecar exit."""

    type: Literal["SidecarExit"] = "SidecarExit"
