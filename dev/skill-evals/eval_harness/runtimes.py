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
"""The agent runtimes the eval can use, and the promptfoo provider each one gets."""

from __future__ import annotations

import os
import sys
from pathlib import Path

SDK_PACKAGES = {
    "claude": "@anthropic-ai/claude-agent-sdk",
    "codex": "@openai/codex-sdk",
}
SUPPORTED_RUNTIMES = tuple(SDK_PACKAGES)


# Codex prefix-truncates project docs past project_doc_max_bytes, and the 32,768-byte
# default is already smaller than AGENTS.md — guidance appended at the end would be
# invisible to every arm while the eval still recorded a hash as proof it ran.
CODEX_PROJECT_DOC_MAX_BYTES = 1_048_576
OUTPUT_FORMAT = {
    "type": "json_schema",
    "schema": {
        "type": "object",
        "required": ["should_create", "type", "rationale"],
        "additionalProperties": False,
        "properties": {
            "should_create": {"type": "boolean"},
            "type": {
                "type": "string",
                "enum": ["bugfix", "feature", "improvement", "doc", "misc", "significant"],
            },
            "rationale": {"type": "string"},
        },
    },
}


def get_runtime() -> str:
    runtime = os.environ.get("AGENT_RUNTIME", "claude").lower()
    if runtime not in SUPPORTED_RUNTIMES:
        choices = ", ".join(SUPPORTED_RUNTIMES)
        raise ValueError(f"AGENT_RUNTIME must be one of: {choices}; got {runtime!r}")
    return runtime


def read_claude_token_env(runtime: str) -> dict[str, str]:
    """Return CLAUDE_CODE_OAUTH_TOKEN read from SKILL_EVAL_CLAUDE_TOKEN_FILE, if set.

    The token goes only into the promptfoo subprocess environment, so it does
    not have to be exported for the whole (agent) session.
    """
    token_file = os.environ.get("SKILL_EVAL_CLAUDE_TOKEN_FILE")
    if runtime != "claude" or not token_file:
        return {}
    try:
        token = Path(token_file).expanduser().read_text().strip()
    except OSError as e:
        print(f"Error: cannot read SKILL_EVAL_CLAUDE_TOKEN_FILE ({token_file}): {e}", file=sys.stderr)
        sys.exit(1)
    if not token:
        print(f"Error: SKILL_EVAL_CLAUDE_TOKEN_FILE ({token_file}) is empty.", file=sys.stderr)
        sys.exit(1)
    return {"CLAUDE_CODE_OAUTH_TOKEN": token}


def build_provider(
    label: str,
    working_dir: Path,
    model: str | None,
    skill_name: str | None = None,
    output_format: dict = OUTPUT_FORMAT,
) -> dict:
    config: dict = {
        "apiKeyRequired": False,
        "setting_sources": ["project"],
        "append_allowed_tools": ["Read", "Grep", "Glob"],
        "working_dir": str(working_dir),
        "output_format": output_format,
    }
    if model:
        config["model"] = model
    if skill_name:
        config["skills"] = [skill_name]
    return {"id": "anthropic:claude-agent-sdk", "label": label, "config": config}


def build_codex_provider(
    label: str,
    working_dir: Path,
    model: str | None,
    detect_skill_usage: bool = False,
    output_format: dict = OUTPUT_FORMAT,
) -> dict:
    config = {
        "approval_policy": "never",
        "cli_config": {
            "history": {"persistence": "none"},
            "project_doc_max_bytes": CODEX_PROJECT_DOC_MAX_BYTES,
        },
        "network_access_enabled": False,
        "output_schema": output_format["schema"],
        "sandbox_mode": "read-only",
        "web_search_mode": "disabled",
        "working_dir": str(working_dir),
    }
    if model:
        config["model"] = model
    if detect_skill_usage:
        config["enable_streaming"] = True
    return {
        "id": "openai:codex-sdk",
        "label": label,
        "config": config,
        "transform": "JSON.parse(output)",
    }
