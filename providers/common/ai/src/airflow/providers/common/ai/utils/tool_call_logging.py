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
"""What one tool call writes to the task log, shared by every path a tool is called through."""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any

from airflow.providers.common.ai.utils.masking import mask_secrets
from airflow.providers.common.ai.utils.tool_definition import serialize_for_llm
from airflow.providers.common.compat.sdk import redact

if TYPE_CHECKING:
    from airflow.sdk.types import Logger

# How much of one tool call's arguments, result or error text reaches the task log.
DEFAULT_TOOL_LOG_MAX_CHARS = 4000


def _keep_ends(text: str, max_chars: int) -> str:
    if len(text) <= max_chars:
        return text
    head = max_chars // 2
    omitted = len(text) - max_chars
    return f"{text[:head]} [... {omitted:,} characters omitted ...] {text[len(text) - (max_chars - head) :]}"


def _keep_tail(text: str, max_chars: int) -> str:
    if len(text) <= max_chars:
        return text
    return f"[... {len(text) - max_chars:,} earlier characters omitted ...] {text[len(text) - max_chars :]}"


def _render(value: Any) -> str | None:
    try:
        # redact() also hides what sits under a key that names a credential, such as
        # ``api_key`` or ``authorization``, which the model is shown but a log should not hold.
        return serialize_for_llm(redact(value))
    except Exception:
        # Whatever a tool was given or returned, logging it must not fail the call.
        return None


def log_tool_args(
    logger: Logger | logging.Logger,
    tool_args: Any,
    *,
    log_args: bool = True,
    max_chars: int = DEFAULT_TOOL_LOG_MAX_CHARS,
) -> None:
    """
    Log what a tool was called with: at INFO when ``log_args`` is set, at DEBUG otherwise.

    The arguments are masked before they are cut, since a secret split at the cut would no
    longer match the value Airflow registered. Text over ``max_chars`` keeps its start and end.
    """
    if not tool_args or not (log_args or logger.isEnabledFor(logging.DEBUG)):
        return
    text = _render(tool_args)
    message = "(could not be rendered)" if text is None else _keep_ends(text, max_chars)
    if log_args:
        logger.info("Tool args: %s", message)
    else:
        logger.debug("Tool args: %s", message)


def log_tool_result(
    logger: Logger | logging.Logger,
    name: str,
    content: Any,
    *,
    elapsed: float,
    is_error: bool = False,
    log_results: bool = False,
    max_chars: int = DEFAULT_TOOL_LOG_MAX_CHARS,
) -> None:
    """
    Log how a tool call ended: its status, how long it took and how large the result is.

    The size is that of the result as text, masked, which is what is logged when it is logged.
    The result itself is logged at INFO only when ``log_results`` is set, with its start and
    end kept, or when the tool reported an error, with its end kept, since that is where a
    command or a traceback says what went wrong. Otherwise it is logged at DEBUG. Masking
    hides the secrets Airflow has registered and nothing else, so a query's rows or a file's
    content would reach the task log as they are.
    """
    outcome = "returned an error" if is_error else "returned"
    text = _render(content)
    if text is None:
        logger.info("Tool %s %s in %.2fs (result could not be rendered)", name, outcome, elapsed)
        return
    if log_results:
        logger.info("Tool result: %s", _keep_ends(text, max_chars))
    elif is_error:
        logger.info("Tool result: %s", _keep_tail(text, max_chars))
    elif logger.isEnabledFor(logging.DEBUG):
        logger.debug("Tool result: %s", _keep_ends(text, max_chars))
    logger.info("Tool %s %s in %.2fs (%s characters)", name, outcome, elapsed, f"{len(text):,}")


def format_tool_error(error: BaseException, *, max_chars: int) -> str:
    """Return the end of an error a tool raised for the model, with registered secrets masked."""
    return _keep_tail(mask_secrets(str(error)), max_chars)
