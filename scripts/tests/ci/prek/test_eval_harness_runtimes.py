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
from eval_harness import repo, runtimes
from eval_harness.exceptions import EvalSetupError

RUNTIME_NAMES = ["claude", "codex"]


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


def test_output_schema_requires_every_property():
    schema = runtimes.OUTPUT_FORMAT["schema"]

    assert set(schema["required"]) == set(schema["properties"])


@pytest.fixture
def start_runtime(monkeypatch, tmp_path):
    """Start runtimes with their throwaway folders under tmp_path, stopping them afterwards."""
    monkeypatch.setattr(repo, "BUILD_DIR", tmp_path / "build")
    monkeypatch.setenv("CODEX_HOME", str(tmp_path / "user-codex"))
    started = []

    def start(name):
        runtime = runtimes.RUNTIMES[name]()
        started.append(runtime)
        runtime.start(tmp_path / "node_modules")
        return runtime

    yield start
    for runtime in started:
        runtime.stop()


@pytest.mark.parametrize("name", RUNTIME_NAMES)
def test_runtime_folder_lives_under_build_until_stop(start_runtime, name):
    runtime = start_runtime(name)
    root = runtime.root

    assert root.parent == repo.BUILD_DIR
    assert root.name.startswith(f"skill-eval-{name}-")
    runtime.stop()
    assert not root.exists()


@pytest.mark.parametrize("name", RUNTIME_NAMES)
def test_runtime_refuses_providers_before_start(tmp_path, name):
    runtime = runtimes.RUNTIMES[name]()

    with pytest.raises(RuntimeError, match="start must run before providers are built"):
        runtime.build_provider("main", tmp_path, None)


def test_codex_provider_replaces_both_homes(start_runtime, tmp_path):
    runtime = start_runtime("codex")

    provider = runtime.build_provider("working", tmp_path / "workspace", "gpt-test", "demo")

    assert provider == {
        "id": "openai:codex-sdk",
        "label": "working",
        "config": {
            "approval_policy": "never",
            "cli_config": {"project_doc_max_bytes": runtimes.CODEX_PROJECT_DOC_MAX_BYTES},
            "cli_env": {"CODEX_HOME": str(runtime.root / "codex-home"), "HOME": str(runtime.root / "home")},
            "enable_streaming": True,
            "model": "gpt-test",
            "network_access_enabled": False,
            "output_schema": runtimes.OUTPUT_FORMAT["schema"],
            "skip_git_repo_check": True,
            "web_search_mode": "disabled",
            "working_dir": str(tmp_path / "workspace"),
        },
        "transform": "JSON.parse(output)",
    }
    assert list((runtime.root / "home").iterdir()) == []
    assert (runtime.root / "codex-home" / "config.toml").is_file()


def test_codex_provider_uses_runtime_default_model(start_runtime, tmp_path):
    config = start_runtime("codex").build_provider("main", tmp_path / "workspace", None)["config"]

    assert "model" not in config
    assert "enable_streaming" not in config


@pytest.mark.parametrize("logged_in", [True, False], ids=["login", "no-login"])
def test_prepare_codex_home_links_only_the_login(monkeypatch, tmp_path, logged_in):
    user_home = tmp_path / "user-codex"
    (user_home / "skills" / "mine").mkdir(parents=True)
    (user_home / "config.toml").write_text("model = 'x'\n")
    if logged_in:
        (user_home / "auth.json").write_text("{}")
    monkeypatch.setenv("CODEX_HOME", str(user_home))

    home = runtimes.prepare_codex_home(tmp_path / "eval-home", tmp_path / "node_modules")

    assert sorted(p.name for p in home.iterdir()) == (
        ["auth.json", "config.toml"] if logged_in else ["config.toml"]
    )
    if logged_in:
        assert (home / "auth.json").resolve() == user_home / "auth.json"


def test_prepare_codex_home_limits_reads_to_the_workspace(tmp_path):
    tomllib = pytest.importorskip("tomllib")

    home = runtimes.prepare_codex_home(tmp_path / "eval-home", tmp_path / "node_modules")

    config = tomllib.loads((home / "config.toml").read_text())
    assert config["history"] == {"persistence": "none"}
    profile = config["default_permissions"]
    filesystem = config["permissions"][profile]["filesystem"]
    assert filesystem[":root"] == "deny"
    assert filesystem[":workspace_roots"] == {".": "read"}
    assert filesystem[str(home / "tmp")] == "read"
    assert filesystem[str(tmp_path / "node_modules" / "@openai")] == "read"


@pytest.mark.parametrize(("skill_name", "skills"), [(None, None), ("demo", ["demo"])])
def test_claude_provider_reads_only_inside_the_workspace(start_runtime, tmp_path, skill_name, skills):
    config = start_runtime("claude").build_provider("main", tmp_path, None, skill_name)["config"]

    assert config["custom_allowed_tools"] == []
    assert {"Bash", "Edit", "Write", "NotebookEdit", "WebFetch", "WebSearch"} <= set(
        config["disallowed_tools"]
    )
    assert config["setting_sources"] == ["project"]
    assert config["working_dir"] == str(tmp_path)
    assert config.get("skills") == skills


def test_claude_provider_replaces_the_config_folder_and_keeps_the_login(monkeypatch, start_runtime, tmp_path):
    monkeypatch.delenv("CLAUDE_SECURESTORAGE_CONFIG_DIR", raising=False)
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(tmp_path / "user-claude"))
    runtime = start_runtime("claude")

    config = runtime.build_provider("main", tmp_path / "workspace", None)["config"]

    config_dir = runtime.root / "claude-config"
    assert list(config_dir.iterdir()) == []
    assert config["env"] == {
        "CLAUDE_CONFIG_DIR": str(config_dir),
        "CLAUDE_SECURESTORAGE_CONFIG_DIR": str(tmp_path / "user-claude"),
        "CLAUDE_CODE_DISABLE_AUTO_MEMORY": "1",
    }
    assert config["strict_mcp_config"] is True
    assert config["persist_session"] is False


@pytest.mark.parametrize(
    ("environ", "expected"),
    [
        pytest.param({}, "", id="default-home"),
        pytest.param({"CLAUDE_CONFIG_DIR": "/c"}, "/c", id="own-config-dir"),
        pytest.param(
            {"CLAUDE_CONFIG_DIR": "/c", "CLAUDE_SECURESTORAGE_CONFIG_DIR": "/s"}, "/s", id="own-login-dir"
        ),
        pytest.param(
            {"CLAUDE_CONFIG_DIR": "/c", "CLAUDE_SECURESTORAGE_CONFIG_DIR": ""}, "", id="login-in-default-home"
        ),
    ],
)
def test_find_claude_login_dir(environ, expected):
    assert runtimes.find_claude_login_dir(environ) == expected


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
