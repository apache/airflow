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
"""The agent runtimes, Claude and Codex: the promptfoo provider each one gets, apart from the user's setup."""

from __future__ import annotations

import json
import os
import shutil
import tempfile
from abc import ABC, abstractmethod
from collections.abc import Mapping
from pathlib import Path
from typing import TYPE_CHECKING

from eval_harness import repo
from eval_harness.exceptions import EvalSetupError

if TYPE_CHECKING:
    from eval_harness.suites import Suite

# Codex prefix-truncates project docs past project_doc_max_bytes, and the 32,768-byte
# default is already smaller than AGENTS.md. Rules at the end would then reach no
# workspace, while the eval still recorded a hash for the run.
CODEX_PROJECT_DOC_MAX_BYTES = 1_048_576

# Everything a Claude agent can use: reading the workspace and loading skills. It is a
# list of what is allowed, so a tool that comes with the user's account or a newer
# Claude Code is never offered. Without "Skill" no skill can load.
CLAUDE_TOOLS = ["Read", "Grep", "Glob", "Skill"]

# Codex has no tool allowlist, so the eval turns off every feature of the pinned Codex
# that is on by default and gives the agent more than its shell and file tools: tools
# that act on the user's account, the web or the desktop, or that start other agents.
# What remains is kept read-only and offline by the sandbox. Recheck
# `codex features list` when the Codex pin changes.
CODEX_DISABLED_FEATURES = (
    "apps",
    "browser_use",
    "browser_use_external",
    "computer_use",
    "goals",
    "image_generation",
    "in_app_browser",
    "multi_agent",
    "plugin_sharing",
    "plugins",
    "remote_plugin",
    "skill_mcp_dependency_install",
)


class Runtime(ABC):
    """An agent that answers the cases as a promptfoo provider, apart from the user's own setup.

    Each agent reads the user's settings, skills, instructions, MCP servers, memory and
    past sessions from its own config folders. ``start`` creates one throwaway folder for
    the eval, the runtime points its agent's config folders into it, and ``stop`` deletes
    it with everything the agent wrote there. Only the user's login is carried over.

    The agent may only read its workspace and load skills, so a run changes nothing outside
    the workspace. A login can bring tools of the user's account with it, so each runtime
    states what the agent may use rather than what it may not.
    """

    name: str
    sdk_package: str
    hook: str
    default_model: str | None

    def __init__(self) -> None:
        self.root: Path | None = None

    def start(self, sdk_modules: Path) -> None:
        """Create the throwaway folder and the agent's config folders in it."""
        # Under .build, not the system temp folder: Codex refuses to create its sandbox
        # launcher alias under /tmp.
        repo.BUILD_DIR.mkdir(parents=True, exist_ok=True)
        self.root = Path(tempfile.mkdtemp(prefix=f"skill-eval-{self.name}-", dir=repo.BUILD_DIR))
        self.prepare_config(self.root, sdk_modules)

    def stop(self) -> None:
        if self.root:
            shutil.rmtree(self.root, ignore_errors=True)

    def get_root(self) -> Path:
        if self.root is None:
            raise RuntimeError(f"{type(self).__name__}.start must run before providers are built")
        return self.root

    @abstractmethod
    def prepare_config(self, root: Path, sdk_modules: Path) -> None: ...

    @abstractmethod
    def build_provider(self, label: str, workspace: Path, suite: Suite, model: str | None) -> dict: ...


class ClaudeRuntime(Runtime):
    """Claude through the Agent SDK, with a throwaway Claude config folder."""

    name = "claude"
    sdk_package = "@anthropic-ai/claude-agent-sdk"
    hook = "run-skill-eval"
    default_model: str | None = "claude-sonnet-4-6"

    def prepare_config(self, root: Path, sdk_modules: Path) -> None:
        (root / "claude-config").mkdir()

    def build_provider(self, label: str, workspace: Path, suite: Suite, model: str | None) -> dict:
        config: dict = {
            "apiKeyRequired": False,
            "working_dir": str(workspace),
            # The workspace's own AGENTS.md, skills and .claude/ settings, never the user's.
            # Every skill of the version is offered, so a case also shows whether the agent
            # picks the right one.
            "setting_sources": ["project"],
            "tools": CLAUDE_TOOLS,
            # Permission rules for those tools, which decide where they may act. Without an
            # explicit list promptfoo allows Read/Grep/Glob/LS on any path, so the agent could
            # read the real checkout, other workspaces or past eval transcripts. With none,
            # Claude Code reads only inside working_dir.
            "custom_allowed_tools": [],
            # A call the rules don't allow is denied. Left unset, what happens to it depends
            # on the default mode of the user's Claude Code, which can approve it.
            "permission_mode": "dontAsk",
            # claude.ai connectors come with the login, not from the config folder.
            "strict_mcp_config": True,
            # Every call of the eval shares the throwaway config folder, so no call may
            # leave a session or a memory there for a later call to read.
            "persist_session": False,
            "env": {
                # Settings, skills, CLAUDE.md, MCP servers (.claude.json), memory and
                # sessions are all read from here instead of the user's ~/.claude.
                "CLAUDE_CONFIG_DIR": str(self.get_root() / "claude-config"),
                "CLAUDE_SECURESTORAGE_CONFIG_DIR": find_claude_login_dir(os.environ),
                "CLAUDE_CODE_DISABLE_AUTO_MEMORY": "1",
            },
            "output_format": {"type": "json_schema", "schema": suite.output_schema},
        }
        if model:
            config["model"] = model
        return {"id": "anthropic:claude-agent-sdk", "label": label, "config": config}


class CodexRuntime(Runtime):
    """Codex through its SDK, with a throwaway Codex home and user home."""

    name = "codex"
    sdk_package = "@openai/codex-sdk"
    hook = "run-skill-eval-codex"
    default_model: str | None = None

    def prepare_config(self, root: Path, sdk_modules: Path) -> None:
        prepare_codex_home(root / "codex-home", sdk_modules)
        # Codex also loads skills from $HOME/.agents/skills, which CODEX_HOME does not cover.
        # Claude does not, and keeps HOME: its login location is derived from HOME.
        (root / "home").mkdir()

    def build_provider(self, label: str, workspace: Path, suite: Suite, model: str | None) -> dict:
        root = self.get_root()
        config: dict = {
            "approval_policy": "never",
            "cli_config": {"project_doc_max_bytes": CODEX_PROJECT_DOC_MAX_BYTES},
            # promptfoo starts Codex with a minimal environment plus these, so both homes
            # are replaced and the user's real ones are never read.
            "cli_env": {"CODEX_HOME": str(root / "codex-home"), "HOME": str(root / "home")},
            "network_access_enabled": False,
            "output_schema": suite.output_schema,
            # No sandbox_mode: the permission profile from prepare_codex_home decides what
            # Codex may read, and the legacy read-only sandbox lets it read the whole disk.
            # Workspaces have no .git, so that history can't give answers away.
            "skip_git_repo_check": True,
            "web_search_mode": "disabled",
            "working_dir": str(workspace),
        }
        if model:
            config["model"] = model
        # promptfoo detects Codex skill loads only from streamed events, and an agents-md
        # case can load a skill too.
        config["enable_streaming"] = True
        return {"id": "openai:codex-sdk", "label": label, "config": config, "transform": "JSON.parse(output)"}


RUNTIMES: dict[str, type[Runtime]] = {"claude": ClaudeRuntime, "codex": CodexRuntime}


def find_claude_login_dir(environ: Mapping[str, str]) -> str:
    """Return where Claude Code keeps the user's login: their config folder, or "" for ~/.claude.

    Claude Code reads the login from here, and on macOS names its keychain entry after
    it, so the login is used and refreshed in place while CLAUDE_CONFIG_DIR points
    everywhere else. The same fallback the Agent SDK applies on Windows.
    """
    return environ.get("CLAUDE_SECURESTORAGE_CONFIG_DIR", environ.get("CLAUDE_CONFIG_DIR", ""))


def prepare_codex_home(home: Path, sdk_modules: Path) -> Path:
    """Create a throwaway Codex home for the eval: the user's login plus an isolating config.

    Creates ``home`` with a link to the user's ``auth.json`` and a ``config.toml``.
    The user's own Codex config, skills, memories and past sessions stay out of the
    eval, and new sessions are written here, to be deleted with it.
    """
    home.mkdir(parents=True, exist_ok=True)
    auth = Path(os.environ.get("CODEX_HOME") or Path.home() / ".codex") / "auth.json"
    if auth.is_file():
        (home / "auth.json").symlink_to(auth)
    # Codex's read-only sandbox can still read the whole disk, so a permission profile
    # limits reads to the workspace (":workspace_roots") and what shell commands need
    # (":minimal"). Its sandbox launcher re-runs the Codex binary through an alias
    # under tmp/, so tmp/ and the Codex package must stay readable too.
    readable = [home / "tmp", sdk_modules / "@openai"]
    # Written here rather than passed as cli_config: the SDK turns nested config into
    # dotted --config keys, which cannot express keys such as ":root".
    (home / "config.toml").write_text(
        'default_permissions = "eval-workspace"\n'
        "\n"
        "[history]\n"
        'persistence = "none"\n'
        "\n"
        "[features]\n" + "".join(f"{feature} = false\n" for feature in CODEX_DISABLED_FEATURES) + "\n"
        "[permissions.eval-workspace.filesystem]\n"
        '":root" = "deny"\n'
        '":minimal" = "read"\n'
        + "".join(f'{json.dumps(str(path))} = "read"\n' for path in readable)
        + '":workspace_roots" = { "." = "read" }\n'
    )
    return home


def read_claude_token_env(runtime: str) -> dict[str, str]:
    """Return CLAUDE_CODE_OAUTH_TOKEN read from SKILL_EVAL_CLAUDE_TOKEN_FILE, if set.

    The token goes only into the promptfoo subprocess environment, so it does
    not have to be exported for the whole (agent) session. Raises EvalSetupError for a
    file that can't be read or is empty.
    """
    token_file = os.environ.get("SKILL_EVAL_CLAUDE_TOKEN_FILE")
    if runtime != "claude" or not token_file:
        return {}
    try:
        token = Path(token_file).expanduser().read_text().strip()
    except OSError as e:
        raise EvalSetupError(f"cannot read SKILL_EVAL_CLAUDE_TOKEN_FILE ({token_file}): {e}") from e
    if not token:
        raise EvalSetupError(f"SKILL_EVAL_CLAUDE_TOKEN_FILE ({token_file}) is empty.")
    return {"CLAUDE_CODE_OAUTH_TOKEN": token}
