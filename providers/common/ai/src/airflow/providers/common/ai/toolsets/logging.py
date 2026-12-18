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
import logging
import time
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

from airflow.providers.common.ai.utils.tool_call_logging import (
    DEFAULT_TOOL_LOG_MAX_CHARS,
    format_tool_error,
    log_tool_args,
    log_tool_result,
)

if TYPE_CHECKING:
    from pydantic_ai.toolsets.abstract import AbstractToolset, ToolsetTool

    from airflow.sdk.types import Logger


@dataclass
class _LoggingToolset(WrapperToolset[Any]):
    """Wrap a toolset to log each tool call with timing; applied through ``ToolLoggingCapability``."""

    logger: Logger | logging.Logger = field(default_factory=lambda: logging.getLogger(__name__))
    log_args: bool = True
    log_results: bool = False
    max_chars: int = DEFAULT_TOOL_LOG_MAX_CHARS

    async def call_tool(
        self,
        name: str,
        tool_args: dict[str, Any],
        ctx: Any,
        tool: ToolsetTool[Any],
    ) -> Any:
        self.logger.info("::group::Tool call: %s", name)
        log_tool_args(self.logger, tool_args, log_args=self.log_args, max_chars=self.max_chars)
        start = time.monotonic()
        try:
            result = await self.wrapped.call_tool(name, tool_args, ctx, tool)
            elapsed = time.monotonic() - start
            log_tool_result(
                self.logger,
                name,
                result,
                elapsed=elapsed,
                log_results=self.log_results,
                max_chars=self.max_chars,
            )
            self.logger.info("::endgroup::")
            return result
        except asyncio.CancelledError:
            self.logger.info("::endgroup::")
            raise
        except ApprovalRequired:
            # Not a failure: the run pauses here until a person approves or rejects the call.
            elapsed = time.monotonic() - start
            self.logger.info("Tool %s is waiting to be approved after %.2fs", name, elapsed)
            self.logger.info("::endgroup::")
            raise
        except (ModelRetry, ToolFailed, CallDeferred, SkipToolExecution) as e:
            elapsed = time.monotonic() - start
            self.logger.info(
                "Tool %s requested %s after %.2fs: %s",
                name,
                type(e).__name__,
                elapsed,
                format_tool_error(e, max_chars=self.max_chars),
            )
            self.logger.info("::endgroup::")
            raise
        except Exception:
            elapsed = time.monotonic() - start
            self.logger.info("::endgroup::")
            self.logger.exception("Tool %s failed after %.2fs", name, elapsed)
            raise


@dataclass
class ToolLoggingCapability(AbstractCapability[Any]):
    """
    Apply tool-call logging to the assembled function toolset for an agent run.

    Arguments and results are masked with Airflow's secret masker before they are logged.
    The masker hides the secrets Airflow has registered, such as connection passwords,
    and nothing else.

    .. note:: Experimental; see :ref:`howto/stability`.

    :param logger: Logger the lines are sent to. Defaults to this module's logger.
    :param log_args: Log each call's arguments at INFO. When ``False`` they are logged at DEBUG.
    :param log_results: Log each call's result at INFO. When ``False`` (default) a call logs
        the size of its result, and the result itself at DEBUG, because a result can hold
        data the masker does not know, such as the rows of a query or the content of a file.
    :param max_chars: The most characters of one call's arguments, result or error text to
        log. Longer arguments and results keep their start and end; an error keeps its end.
    """

    logger: Logger | logging.Logger = field(default_factory=lambda: logging.getLogger(__name__))
    log_args: bool = True
    log_results: bool = False
    max_chars: int = DEFAULT_TOOL_LOG_MAX_CHARS

    @classmethod
    def get_serialization_name(cls) -> str | None:
        return None

    def get_ordering(self) -> CapabilityOrdering:
        """Place logging innermost so outer capability wrappers delegate base-tool calls through it."""
        return CapabilityOrdering(position="innermost")

    def get_wrapper_toolset(self, toolset: AbstractToolset[Any]) -> AbstractToolset[Any]:
        return _LoggingToolset(
            wrapped=toolset,
            logger=self.logger,
            log_args=self.log_args,
            log_results=self.log_results,
            max_chars=self.max_chars,
        )
