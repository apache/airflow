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
from __future__ import annotations

import pytest
from eval_harness import runtimes
from eval_harness.exceptions import EvalSetupError


@pytest.mark.parametrize(
    ("configured", "expected"),
    [
        pytest.param(None, "claude", id="default"),
        pytest.param("Claude", "claude", id="case-insensitive"),
        pytest.param("codex", "codex", id="codex"),
    ],
)
def test_get_runtime(monkeypatch, configured, expected):
    if configured is None:
        monkeypatch.delenv("AGENT_RUNTIME", raising=False)
    else:
        monkeypatch.setenv("AGENT_RUNTIME", configured)

    assert runtimes.get_runtime() == expected


def test_get_runtime_rejects_unknown_runtime(monkeypatch):
    monkeypatch.setenv("AGENT_RUNTIME", "unknown")

    with pytest.raises(EvalSetupError, match="claude, codex"):
        runtimes.get_runtime()


def test_build_codex_provider(tmp_path):
    working_dir = tmp_path / "worktree"

    provider = runtimes.build_codex_provider("working", working_dir, "gpt-test", detect_skill_usage=True)

    assert provider == {
        "id": "openai:codex-sdk",
        "label": "working",
        "config": {
            "approval_policy": "never",
            "cli_config": {
                "history": {"persistence": "none"},
                "project_doc_max_bytes": runtimes.CODEX_PROJECT_DOC_MAX_BYTES,
            },
            "enable_streaming": True,
            "model": "gpt-test",
            "network_access_enabled": False,
            "output_schema": runtimes.OUTPUT_FORMAT["schema"],
            "sandbox_mode": "read-only",
            "web_search_mode": "disabled",
            "working_dir": str(working_dir),
        },
        "transform": "JSON.parse(output)",
    }


def test_output_schema_requires_every_property():
    schema = runtimes.OUTPUT_FORMAT["schema"]

    assert set(schema["required"]) == set(schema["properties"])


def test_build_codex_provider_uses_runtime_default_model(tmp_path):
    provider = runtimes.build_codex_provider("main", tmp_path / "worktree", None)

    assert "model" not in provider["config"]
    assert "enable_streaming" not in provider["config"]


@pytest.mark.parametrize(
    ("runtime", "token_file_content", "expected"),
    [
        pytest.param("claude", None, {}, id="unset"),
        pytest.param("claude", "tok-123\n", {"CLAUDE_CODE_OAUTH_TOKEN": "tok-123"}, id="claude"),
        pytest.param("codex", "", {}, id="codex-ignores-file"),
    ],
)
def test_read_claude_token_env(monkeypatch, tmp_path, runtime, token_file_content, expected):
    if token_file_content is None:
        monkeypatch.delenv("SKILL_EVAL_CLAUDE_TOKEN_FILE", raising=False)
    else:
        token_file = tmp_path / "token"
        token_file.write_text(token_file_content)
        monkeypatch.setenv("SKILL_EVAL_CLAUDE_TOKEN_FILE", str(token_file))

    assert runtimes.read_claude_token_env(runtime) == expected


@pytest.mark.parametrize("token_file_content", [None, "  \n"], ids=["missing", "empty"])
def test_read_claude_token_env_rejects_unusable_file(monkeypatch, tmp_path, token_file_content):
    token_file = tmp_path / "token"
    if token_file_content is not None:
        token_file.write_text(token_file_content)
    monkeypatch.setenv("SKILL_EVAL_CLAUDE_TOKEN_FILE", str(token_file))

    with pytest.raises(EvalSetupError, match="SKILL_EVAL_CLAUDE_TOKEN_FILE"):
        runtimes.read_claude_token_env("claude")
