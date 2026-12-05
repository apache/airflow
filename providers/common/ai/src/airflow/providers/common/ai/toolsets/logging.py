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
"""Logging wrapper toolset for pydantic-ai tool calls."""

from __future__ import annotations

import asyncio
import json
import logging
import time
from contextvars import ContextVar
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from pydantic_ai.capabilities import AbstractCapability, CapabilityOrdering
from pydantic_ai.exceptions import (
    ApprovalRequired,
    CallDeferred,
    ModelRetry,
    SkipToolExecution,
    ToolFailed,
)
from pydantic_ai.toolsets.wrapper import WrapperToolset

if TYPE_CHECKING:
    from pydantic_ai.toolsets.abstract import AbstractToolset, ToolsetTool

    from airflow.sdk.types import Logger


@dataclass
class _LoggedToolCall:
    """The tool call a ``_LoggingToolset`` is logging, and whether the durable journal replayed it."""

    tool_call_id: str | None
    replayed: bool = False


_LOGGED_TOOL_CALL: ContextVar[_LoggedToolCall | None] = ContextVar("commonai_logged_tool_call", default=None)


def mark_tool_call_replayed(tool_call_id: str | None) -> None:
    """
    Tell the logging around a tool call that the durable journal replayed it instead of running it.

    The durable journal sits below the logging wrapper, so without this the log of a retry
    would time a call that did not run. Only the call with this ``tool_call_id`` is marked,
    so a replay inside a tool that is running live, such as one of a nested agent, does not
    mark the outer call.
    """
    logged = _LOGGED_TOOL_CALL.get()
    if logged is not None and tool_call_id is not None and logged.tool_call_id == tool_call_id:
        logged.replayed = True


@dataclass
class _LoggingToolset(WrapperToolset[Any]):
    """Wrap a toolset to log each tool call with timing; applied through ``ToolLoggingCapability``."""

    logger: Logger | logging.Logger = field(default_factory=lambda: logging.getLogger(__name__))

    async def call_tool(
        self,
        name: str,
        tool_args: dict[str, Any],
        ctx: Any,
        tool: ToolsetTool[Any],
    ) -> Any:
        self.logger.info("::group::Tool call: %s", name)
        if tool_args and self.logger.isEnabledFor(logging.DEBUG):
            try:
                serialized_args = json.dumps(tool_args, default=str)
            except (TypeError, ValueError):
                serialized_args = repr(tool_args)
            self.logger.debug("Tool args: %s", serialized_args)
        logged = _LoggedToolCall(tool_call_id=ctx.tool_call_id)
        token = _LOGGED_TOOL_CALL.set(logged)
        start = time.monotonic()
        try:
            result = await self.wrapped.call_tool(name, tool_args, ctx, tool)
            elapsed = time.monotonic() - start
            if logged.replayed:
                self.logger.info("Tool %s replayed from the durable journal", name)
            else:
                self.logger.info("Tool %s returned in %.2fs", name, elapsed)
            self.logger.info("::endgroup::")
            return result
        except asyncio.CancelledError:
            self.logger.info("::endgroup::")
            raise
        except ApprovalRequired as e:
            # Not a failure: the run pauses here until a person approves or rejects the call.
            elapsed = time.monotonic() - start
            if logged.replayed:
                self.logger.info("Tool %s replayed %s from the durable journal", name, type(e).__name__)
            else:
                self.logger.info("Tool %s is waiting to be approved after %.2fs", name, elapsed)
            self.logger.info("::endgroup::")
            raise
        except (ModelRetry, ToolFailed, CallDeferred, SkipToolExecution) as e:
            elapsed = time.monotonic() - start
            if logged.replayed:
                self.logger.info(
                    "Tool %s replayed %s from the durable journal: %s", name, type(e).__name__, e
                )
            else:
                self.logger.info("Tool %s requested %s after %.2fs: %s", name, type(e).__name__, elapsed, e)
            self.logger.info("::endgroup::")
            raise
        except Exception:
            elapsed = time.monotonic() - start
            self.logger.info("::endgroup::")
            self.logger.exception("Tool %s failed after %.2fs", name, elapsed)
            raise
        finally:
            _LOGGED_TOOL_CALL.reset(token)


@dataclass
class ToolLoggingCapability(AbstractCapability[Any]):
    """
    Apply tool-call logging to the assembled function toolset for an agent run.

    .. note:: Experimental; see :ref:`howto/stability`.
    """

    logger: Logger | logging.Logger = field(default_factory=lambda: logging.getLogger(__name__))

    @classmethod
    def get_serialization_name(cls) -> str | None:
        return None

    def get_ordering(self) -> CapabilityOrdering:
        """Place logging innermost so outer capability wrappers delegate base-tool calls through it."""
        return CapabilityOrdering(position="innermost")

    def get_wrapper_toolset(self, toolset: AbstractToolset[Any]) -> AbstractToolset[Any]:
        return _LoggingToolset(wrapped=toolset, logger=self.logger)
