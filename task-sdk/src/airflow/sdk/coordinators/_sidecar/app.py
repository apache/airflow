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
The calls that a Python sidecar takes, and the function that runs each.

Each job keeps a ``SidecarRouter`` and registers a handler per call with ``@router.handles(CallType)``. A
host, such as the supervisor of a task, builds a ``SidecarApp`` from the routers of the jobs it runs.

.. code-block:: python

    router = SidecarRouter()


    @router.handles(LoadXCom)
    def load(call: LoadXCom, ctx: SidecarContext) -> XComValue: ...


    app = SidecarApp.build(router)
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Literal, TypeVar, get_args, get_origin

import attrs

from airflow.sdk.coordinators._sidecar.context import SidecarContext

if TYPE_CHECKING:
    from airflow.sdk.coordinators._sidecar.comms import SidecarCall

SidecarCallHandler = Callable[[Any, SidecarContext], Any]
"""The function that runs one call with the context of its process, and returns the call's reply."""

HandlerT = TypeVar("HandlerT", bound=SidecarCallHandler)


class SidecarRouter:
    """The calls of one job of the Python sidecar, each with the function that runs it."""

    def __init__(self) -> None:
        self._handlers: dict[type[SidecarCall[Any]], SidecarCallHandler] = {}

    @property
    def handlers(self) -> Mapping[type[SidecarCall[Any]], SidecarCallHandler]:
        return MappingProxyType(self._handlers)

    def handles(self, call_type: type[SidecarCall[Any]]) -> Callable[[HandlerT], HandlerT]:
        """
        Register the decorated function as the handler of ``call_type``.

        :raises ValueError: when this router already has a handler for ``call_type``.
        """

        def register(handler: HandlerT) -> HandlerT:
            if call_type in self._handlers:
                raise ValueError(f"{call_type.__name__} already has a Python sidecar handler")
            self._handlers[call_type] = handler
            return handler

        return register


@attrs.frozen
class SidecarApp:
    """The calls that one kind of Python sidecar takes, from the routers of its jobs."""

    handlers: Mapping[type[SidecarCall[Any]], SidecarCallHandler]

    @classmethod
    def build(cls, *routers: SidecarRouter) -> SidecarApp:
        """
        Build the app that takes the calls of every router.

        :raises ValueError: when two routers take the same call, or two calls share a ``type`` literal.
        :raises TypeError: when a call has no ``type`` literal.
        """
        handlers: dict[type[SidecarCall[Any]], SidecarCallHandler] = {}
        call_type_names: dict[str, type[SidecarCall[Any]]] = {}
        for router in routers:
            for call_type, handler in router.handlers.items():
                if call_type in handlers:
                    raise ValueError(f"Two Python sidecar jobs take {call_type.__name__}")
                name = _get_call_type_name(call_type)
                if (other := call_type_names.setdefault(name, call_type)) is not call_type:
                    raise ValueError(f"{other.__name__} and {call_type.__name__} share the type {name!r}")
                handlers[call_type] = handler
        return cls(handlers=MappingProxyType(handlers))

    @property
    def call_types(self) -> tuple[type[SidecarCall[Any]], ...]:
        return tuple(self.handlers)

    def check_call_type(self, call: SidecarCall[Any]) -> None:
        """
        Check that the app takes calls of the type of ``call``.

        :raises ValueError: when the app takes no call of this type.
        """
        if type(call) not in self.handlers:
            raise ValueError(f"The Python sidecar takes no {type(call).__name__}")


def _get_call_type_name(call_type: type[SidecarCall[Any]]) -> str:
    """
    Return the ``type`` literal of ``call_type``, which tells it apart from the other calls on the wire.

    Checked here, in the supervisor, since a sidecar whose calls clash fails as it starts, with no clear error.
    """
    field = call_type.model_fields.get("type")
    values = (
        get_args(field.annotation) if field is not None and get_origin(field.annotation) is Literal else ()
    )
    if len(values) != 1 or not isinstance(values[0], str):
        raise TypeError(
            f"{call_type.__name__} must have a field such as `type: Literal[{call_type.__name__!r}]`"
        )
    return values[0]
