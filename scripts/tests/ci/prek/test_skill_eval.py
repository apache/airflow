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

import importlib.util
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

REPO_ROOT = Path(__file__).resolve().parents[4]
MODULE_PATH = REPO_ROOT / "dev" / "skill-evals" / "eval.py"
SUITE_DIRS = sorted(
    path.parent for path in (REPO_ROOT / "dev" / "skill-evals" / "suites").glob("*/suite.yaml")
)
SCHEMA = {"type": "object", "required": ["answer"], "properties": {"answer": {"type": "string"}}}


@pytest.fixture(scope="module")
def skill_eval_module():
    spec = importlib.util.spec_from_file_location("skill_eval", MODULE_PATH)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    # Dataclasses resolve their annotations through sys.modules.
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    yield module
    del sys.modules[spec.name]


@pytest.mark.parametrize(
    ("configured", "expected"),
    [
        pytest.param(None, "claude", id="default"),
        pytest.param("Claude", "claude", id="case-insensitive"),
        pytest.param("codex", "codex", id="codex"),
    ],
)
def test_get_runtime(monkeypatch, skill_eval_module, configured, expected):
    if configured is None:
        monkeypatch.delenv("AGENT_RUNTIME", raising=False)
    else:
        monkeypatch.setenv("AGENT_RUNTIME", configured)

    assert skill_eval_module.get_runtime() == expected


def test_get_runtime_rejects_unknown_runtime(monkeypatch, skill_eval_module):
    monkeypatch.setenv("AGENT_RUNTIME", "unknown")

    with pytest.raises(ValueError, match="claude, codex"):
        skill_eval_module.get_runtime()


def test_build_codex_provider(skill_eval_module, tmp_path):
    working_dir = tmp_path / "worktree"

    codex_home = tmp_path / "codex-home"

    provider = skill_eval_module.build_codex_provider(
        "working", working_dir, "gpt-test", SCHEMA, codex_home, detect_skill_usage=True
    )

    assert provider == {
        "id": "openai:codex-sdk",
        "label": "working",
        "config": {
            "approval_policy": "never",
            "cli_config": {"project_doc_max_bytes": skill_eval_module.CODEX_PROJECT_DOC_MAX_BYTES},
            "cli_env": {"CODEX_HOME": str(codex_home)},
            "enable_streaming": True,
            "model": "gpt-test",
            "network_access_enabled": False,
            "output_schema": SCHEMA,
            "skip_git_repo_check": True,
            "web_search_mode": "disabled",
            "working_dir": str(working_dir),
        },
        "transform": "JSON.parse(output)",
    }


@pytest.mark.parametrize("suite_dir", SUITE_DIRS, ids=[d.name for d in SUITE_DIRS])
def test_suite_output_schema_requires_every_property(skill_eval_module, suite_dir):
    """Strict structured output (Codex) rejects schemas with optional properties."""
    schema = skill_eval_module.load_suite(suite_dir).output_schema

    assert set(schema["required"]) == set(schema["properties"])


def test_build_codex_provider_uses_runtime_default_model(skill_eval_module, tmp_path):
    provider = skill_eval_module.build_codex_provider("main", tmp_path / "worktree", None, SCHEMA, tmp_path)

    assert "model" not in provider["config"]
    assert "enable_streaming" not in provider["config"]


@pytest.fixture
def promptfoo_layout(monkeypatch, skill_eval_module, tmp_path):
    """Build a prek-style node env and return an SDK installer for either location.

    ``install_root`` mirrors a package listed in the hook's
    additional_dependencies; ``bundled`` mirrors promptfoo's own optional
    dependency, nested inside its package.
    """
    install_root = tmp_path / "node_modules"
    promptfoo = install_root / "promptfoo"
    bundled = promptfoo / "node_modules"
    promptfoo.mkdir(parents=True)
    (promptfoo / "package.json").write_text("{}")
    promptfoo_bin = promptfoo / "promptfoo"
    promptfoo_bin.touch()
    monkeypatch.setattr(skill_eval_module.shutil, "which", lambda _: str(promptfoo_bin))
    monkeypatch.setattr(
        skill_eval_module,
        "run",
        lambda *args, **kwargs: SimpleNamespace(stdout=f"{skill_eval_module.PROMPTFOO_VERSION}\n"),
    )

    def install(location: Path, package: str) -> None:
        sdk = location.joinpath(*package.split("/"))
        sdk.mkdir(parents=True)
        (sdk / "package.json").write_text('{"version": "1.2.3"}')

    return SimpleNamespace(install_root=install_root, bundled=bundled, install=install)


@pytest.mark.parametrize("runtime", ["claude", "codex"])
def test_find_sdk_modules_resolves_the_hook_installed_copy(skill_eval_module, promptfoo_layout, runtime):
    promptfoo_layout.install(promptfoo_layout.install_root, skill_eval_module.SDK_PACKAGES[runtime])

    assert skill_eval_module.find_sdk_modules(runtime) == promptfoo_layout.install_root


@pytest.mark.parametrize("runtime", ["claude", "codex"])
def test_find_sdk_modules_ignores_the_copy_bundled_with_promptfoo(
    skill_eval_module, promptfoo_layout, runtime
):
    promptfoo_layout.install(promptfoo_layout.bundled, skill_eval_module.SDK_PACKAGES[runtime])

    with pytest.raises(SystemExit) as exit_info:
        skill_eval_module.find_sdk_modules(runtime)

    assert exit_info.value.code == 1


def test_find_sdk_modules_requires_the_selected_runtimes_sdk(skill_eval_module, promptfoo_layout):
    promptfoo_layout.install(promptfoo_layout.install_root, skill_eval_module.SDK_PACKAGES["claude"])

    with pytest.raises(SystemExit) as exit_info:
        skill_eval_module.find_sdk_modules("codex")

    assert exit_info.value.code == 1


def test_find_sdk_modules_runs_version_check_with_repo_local_config(
    monkeypatch, skill_eval_module, promptfoo_layout
):
    promptfoo_layout.install(promptfoo_layout.install_root, skill_eval_module.SDK_PACKAGES["claude"])
    calls = []

    def fake_run(cmd, **kwargs):
        calls.append(kwargs)
        return SimpleNamespace(stdout=f"{skill_eval_module.PROMPTFOO_VERSION}\n")

    monkeypatch.setattr(skill_eval_module, "run", fake_run)

    skill_eval_module.find_sdk_modules("claude")

    assert calls[0]["env"]["PROMPTFOO_CONFIG_DIR"] == str(skill_eval_module.PROMPTFOO_STATE_DIR)


@pytest.mark.parametrize(
    ("runtime", "token_file_content", "expected"),
    [
        pytest.param("claude", None, {}, id="unset"),
        pytest.param("claude", "tok-123\n", {"CLAUDE_CODE_OAUTH_TOKEN": "tok-123"}, id="claude"),
        pytest.param("codex", "", {}, id="codex-ignores-file"),
    ],
)
def test_read_claude_token_env(
    monkeypatch, skill_eval_module, tmp_path, runtime, token_file_content, expected
):
    if token_file_content is None:
        monkeypatch.delenv("SKILL_EVAL_CLAUDE_TOKEN_FILE", raising=False)
    else:
        token_file = tmp_path / "token"
        token_file.write_text(token_file_content)
        monkeypatch.setenv("SKILL_EVAL_CLAUDE_TOKEN_FILE", str(token_file))

    assert skill_eval_module.read_claude_token_env(runtime) == expected


@pytest.mark.parametrize("token_file_content", [None, "  \n"], ids=["missing", "empty"])
def test_read_claude_token_env_rejects_unusable_file(
    monkeypatch, skill_eval_module, tmp_path, token_file_content
):
    token_file = tmp_path / "token"
    if token_file_content is not None:
        token_file.write_text(token_file_content)
    monkeypatch.setenv("SKILL_EVAL_CLAUDE_TOKEN_FILE", str(token_file))

    with pytest.raises(SystemExit) as exit_info:
        skill_eval_module.read_claude_token_env("claude")

    assert exit_info.value.code == 1


@pytest.fixture
def source_repo(monkeypatch, skill_eval_module, tmp_path):
    """A repo whose .gitattributes marks a tracked directory export-ignore."""
    global_config = tmp_path / "gitconfig"
    global_config.write_text("")
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", str(global_config))
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    repo = tmp_path / "repo"
    (repo / "docs").mkdir(parents=True)

    def git(*args):
        return subprocess.run(
            ["git", "-C", str(repo), "-c", "user.name=t", "-c", "user.email=t@example.com", *args],
            check=True,
            capture_output=True,
            text=True,
        ).stdout.strip()

    git("init", "--quiet")
    (repo / ".gitattributes").write_text("docs export-ignore\n")
    (repo / "AGENTS.md").write_text("main guidance\n")
    (repo / "docs" / "rules.md").write_text("full rules\n")
    git("add", "-A")
    git("commit", "--quiet", "-m", "init")
    monkeypatch.setattr(skill_eval_module, "REPO_ROOT", repo)
    return SimpleNamespace(path=repo, sha=git("rev-parse", "HEAD"), git=git)


def test_export_tree_keeps_export_ignored_files_and_leaves_no_git(skill_eval_module, source_repo, tmp_path):
    index_before = (source_repo.path / ".git" / "index").read_bytes()

    tree = skill_eval_module.export_tree(source_repo.sha, tmp_path / "base")

    assert (tree / "docs" / "rules.md").read_text() == "full rules\n"
    assert not (tree / ".git").exists()
    assert not (tmp_path / "base.index").exists()
    assert (source_repo.path / ".git" / "index").read_bytes() == index_before


def test_create_arm_replaces_guidance_and_hard_links_the_rest(skill_eval_module, tmp_path):
    base = tmp_path / "base"
    base.mkdir()
    (base / "AGENTS.md").write_text("main guidance\n")
    (base / "other.txt").write_text("unchanged\n")

    arm = skill_eval_module.create_arm(
        tmp_path / "working", base, ["AGENTS.md"], {"AGENTS.md": b"working guidance\n"}
    )

    assert (arm / "AGENTS.md").read_text() == "working guidance\n"
    assert (base / "AGENTS.md").read_text() == "main guidance\n"
    assert (arm / "other.txt").stat().st_ino == (base / "other.txt").stat().st_ino


def test_create_arm_baseline_has_no_guidance(skill_eval_module, tmp_path):
    base = tmp_path / "base"
    base.mkdir()
    (base / "AGENTS.md").write_text("main guidance\n")

    arm = skill_eval_module.create_arm(tmp_path / "baseline", base, ["AGENTS.md"], None)

    assert not (arm / "AGENTS.md").exists()
    assert (base / "AGENTS.md").exists()


@pytest.fixture
def guidance_repo(monkeypatch, skill_eval_module, tmp_path):
    """A repo on ``main`` with AGENTS.md and a skill dir, committed twice (``first`` and ``main``)."""
    global_config = tmp_path / "gitconfig"
    global_config.write_text("")
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", str(global_config))
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    repo = tmp_path / "repo"
    skill = repo / ".agents" / "skills" / "demo"
    skill.mkdir(parents=True)

    def git(*args):
        return subprocess.run(
            ["git", "-C", str(repo), "-c", "user.name=t", "-c", "user.email=t@example.com", *args],
            check=True,
            capture_output=True,
            text=True,
        ).stdout.strip()

    git("init", "--quiet", "-b", "main")
    (repo / "AGENTS.md").write_text("rule v1\n")
    (skill / "SKILL.md").write_text("skill v1\n")
    (skill / "link.md").symlink_to("SKILL.md")
    git("add", "-A")
    git("commit", "--quiet", "-m", "first")
    first = git("rev-parse", "HEAD")
    (repo / "AGENTS.md").write_text("rule v2\n")
    (skill / "extra.md").write_text("extra v2\n")
    git("add", "-A")
    git("commit", "--quiet", "-m", "second")
    monkeypatch.setattr(skill_eval_module, "REPO_ROOT", repo)
    return SimpleNamespace(path=repo, first=first)


def make_suite(skill_eval_module, directory, modes=None):
    return skill_eval_module.Suite(
        name="demo",
        directory=directory,
        guidance=["AGENTS.md", ".agents/skills/demo/"],
        output_schema=SCHEMA,
        modes=modes or {"agent": {}},
    )


@pytest.mark.parametrize("modes", ["{}", "{chat: {}}"], ids=["none", "unknown"])
def test_load_suite_rejects_missing_or_unknown_modes(skill_eval_module, tmp_path, modes):
    (tmp_path / "suite.yaml").write_text(f"guidance: [AGENTS.md]\noutput_schema: s.json\nmodes: {modes}\n")

    with pytest.raises(ValueError, match="'modes' must name"):
        skill_eval_module.load_suite(tmp_path)


def test_load_cases_defaults_mode_and_keeps_engine_keys_from_promptfoo(skill_eval_module, tmp_path):
    (tmp_path / "cases.yaml").write_text(
        "- description: a\n  before: abc123\n  vars: {request: q}\n- description: b\n  mode: agent\n"
    )

    cases = skill_eval_module.load_cases(make_suite(skill_eval_module, tmp_path))

    assert [(c.mode, c.before) for c in cases] == [("agent", "abc123"), ("agent", None)]
    assert cases[0].test == {"description": "a", "vars": {"request": "q"}}
    assert cases[1].test == {"description": "b"}


def test_load_cases_rejects_undeclared_mode(skill_eval_module, tmp_path):
    (tmp_path / "cases.yaml").write_text("- description: a\n  mode: guide\n")

    with pytest.raises(ValueError, match="undeclared mode 'guide'"):
        skill_eval_module.load_cases(make_suite(skill_eval_module, tmp_path))


def test_read_guidance_at_ref_keeps_regular_files_only(skill_eval_module, guidance_repo):
    files = skill_eval_module.read_guidance(
        guidance_repo.first, ["AGENTS.md", ".agents/skills/demo/", "NEW.md"]
    )

    assert files == {"AGENTS.md": b"rule v1\n", ".agents/skills/demo/SKILL.md": b"skill v1\n"}


def test_read_guidance_from_working_tree_includes_uncommitted_edits(skill_eval_module, guidance_repo):
    (guidance_repo.path / "AGENTS.md").write_text("rule v3\n")

    files = skill_eval_module.read_guidance(None, ["AGENTS.md"])

    assert files == {"AGENTS.md": b"rule v3\n"}


def test_apply_guidance_replaces_the_whole_directory(skill_eval_module, tmp_path):
    skill = tmp_path / ".agents" / "skills" / "demo"
    skill.mkdir(parents=True)
    (skill / "stale.md").write_text("only in the base checkout\n")
    (tmp_path / "AGENTS.md").write_text("base\n")

    skill_eval_module.apply_guidance(
        tmp_path, ["AGENTS.md", ".agents/skills/demo/"], {".agents/skills/demo/SKILL.md": b"version\n"}
    )

    assert not (tmp_path / "AGENTS.md").exists()
    assert sorted(p.name for p in skill.iterdir()) == ["SKILL.md"]


@pytest.mark.parametrize(
    ("edit_working_tree", "full", "expected"),
    [
        pytest.param(False, False, ["main"], id="unchanged"),
        pytest.param(True, False, ["main", "working"], id="changed"),
        pytest.param(False, True, ["main", "baseline"], id="full"),
    ],
)
def test_plan_runs_versions(skill_eval_module, guidance_repo, tmp_path, edit_working_tree, full, expected):
    if edit_working_tree:
        (guidance_repo.path / ".agents/skills/demo/SKILL.md").write_text("skill v3\n")
    suite = make_suite(skill_eval_module, tmp_path)

    case = skill_eval_module.Case(test={"description": "a"}, mode="agent")

    runs = skill_eval_module.plan_runs(suite, [case], "main", full=full, validate=False)

    assert [[v.label for v in r.versions] for r in runs] == [expected]
    assert runs[0].versions[0].files[".agents/skills/demo/extra.md"] == b"extra v2\n"


def test_plan_runs_validate_adds_a_before_run_for_the_cases_that_name_it(
    skill_eval_module, guidance_repo, tmp_path
):
    suite = make_suite(skill_eval_module, tmp_path)
    with_before = skill_eval_module.Case(test={"description": "a"}, mode="agent", before=guidance_repo.first)
    without = skill_eval_module.Case(test={"description": "b"}, mode="agent")

    runs = skill_eval_module.plan_runs(suite, [with_before, without], "main", full=False, validate=True)

    assert [r.cases for r in runs] == [[with_before, without], [with_before]]
    before = runs[1].versions[0]
    assert before.label == f"before {guidance_repo.first}"
    assert before.files["AGENTS.md"] == b"rule v1\n"


def test_main_rejects_skill_name(monkeypatch, skill_eval_module, capsys):
    monkeypatch.setenv("SKILL_NAME", "airflow-translations")

    assert skill_eval_module.main() == 1
    assert "Use SUITE=<suite name>" in capsys.readouterr().err


@pytest.mark.parametrize("logged_in", [True, False], ids=["login", "no-login"])
def test_prepare_codex_home_links_only_the_login(monkeypatch, skill_eval_module, tmp_path, logged_in):
    user_home = tmp_path / "user-codex"
    user_home.mkdir()
    (user_home / "config.toml").write_text("model = 'x'\n")
    if logged_in:
        (user_home / "auth.json").write_text("{}")
    monkeypatch.setenv("CODEX_HOME", str(user_home))

    home = skill_eval_module.prepare_codex_home(tmp_path / "eval-home", tmp_path / "node_modules")

    assert sorted(p.name for p in home.iterdir()) == (
        ["auth.json", "config.toml"] if logged_in else ["config.toml"]
    )
    if logged_in:
        assert (home / "auth.json").resolve() == user_home / "auth.json"


def test_prepare_codex_home_config_parses_as_toml(skill_eval_module, tmp_path):
    tomllib = pytest.importorskip("tomllib")

    home = skill_eval_module.prepare_codex_home(tmp_path / "eval-home", tmp_path / "node_modules")

    config = tomllib.loads((home / "config.toml").read_text())
    assert config["default_permissions"] == "eval-arm"
    filesystem = config["permissions"]["eval-arm"]["filesystem"]
    assert filesystem[":root"] == "deny"
    assert filesystem[str(home / "tmp")] == "read"
    assert filesystem[str(tmp_path / "node_modules" / "@openai")] == "read"
    assert filesystem[":workspace_roots"] == {".": "read"}


def test_prepare_base_removes_the_eval_dir_and_claude_symlinks(skill_eval_module, source_repo, tmp_path):
    repo = source_repo.path
    (repo / "dev" / "skill-evals" / "suites").mkdir(parents=True)
    (repo / "dev" / "skill-evals" / "suites" / "cases.yaml").write_text("expected answers\n")
    (repo / "dev" / "other.py").write_text("kept\n")
    (repo / "CLAUDE.md").symlink_to("AGENTS.md")
    (repo / "docs" / "CLAUDE.md").symlink_to("rules.md")
    source_repo.git("add", "-A")
    source_repo.git("commit", "--quiet", "-m", "eval files")

    base = skill_eval_module.prepare_base(source_repo.git("rev-parse", "HEAD"), tmp_path / "base")

    assert not (base / "dev" / "skill-evals").exists()
    assert (base / "dev" / "other.py").exists()
    assert not (base / "CLAUDE.md").is_symlink()
    assert not (base / "docs" / "CLAUDE.md").is_symlink()
    assert (base / "AGENTS.md").exists()


def test_get_base_rejects_unknown_ref(skill_eval_module, source_repo, tmp_path):
    with pytest.raises(ValueError, match="start_from 'no-such-ref' is not a commit"):
        skill_eval_module.get_base("no-such-ref", tmp_path, {})


def test_load_cases_reads_start_from_and_setup(skill_eval_module, tmp_path):
    (tmp_path / "cases.yaml").write_text(
        "- description: a\n  start_from: abc123\n  setup:\n"
        "    - edit_json: {files: [x.json], keys: [k], set: TODO}\n"
    )

    (case,) = skill_eval_module.load_cases(make_suite(skill_eval_module, tmp_path))

    assert case.start_from == "abc123"
    assert case.setup == [{"edit_json": {"files": ["x.json"], "keys": ["k"], "set": "TODO"}}]
    assert case.test == {"description": "a"}


@pytest.mark.parametrize(
    "step",
    ["{unknown_step: {}}", "{edit_json: {}, start_from: x}", "edit_json"],
    ids=["unknown", "two-keys", "not-a-map"],
)
def test_load_cases_rejects_invalid_setup_steps(skill_eval_module, tmp_path, step):
    (tmp_path / "cases.yaml").write_text(f"- description: a\n  setup:\n    - {step}\n")

    with pytest.raises(ValueError, match="invalid setup step"):
        skill_eval_module.load_cases(make_suite(skill_eval_module, tmp_path))


def test_plan_runs_groups_cases_by_start_and_setup(skill_eval_module, guidance_repo, tmp_path):
    suite = make_suite(skill_eval_module, tmp_path)
    hide = [{"edit_json": {"files": ["x.json"], "keys": ["k"], "set": "TODO"}}]
    plain = skill_eval_module.Case(test={"description": "plain"}, mode="agent")
    old = skill_eval_module.Case(test={"description": "old"}, mode="agent", start_from="abc")
    hidden = skill_eval_module.Case(test={"description": "hidden"}, mode="agent", setup=hide)
    old_too = skill_eval_module.Case(
        test={"description": "old too"}, mode="agent", start_from="abc", before=guidance_repo.first
    )

    runs = skill_eval_module.plan_runs(
        suite, [plain, old, hidden, old_too], "main", full=False, validate=True
    )

    assert [([c.test["description"] for c in r.cases], r.start_from, r.setup) for r in runs] == [
        (["plain"], None, []),
        (["old", "old too"], "abc", []),
        (["old too"], "abc", []),
        (["hidden"], None, hide),
    ]
    assert runs[2].versions[0].label == f"before {guidance_repo.first}"


@pytest.fixture
def locale_arm(tmp_path):
    """An arm with two locale files whose base copies are hard-linked elsewhere."""
    base = tmp_path / "base"
    (base / "locales" / "zh-CN").mkdir(parents=True)
    (base / "locales" / "zh-TW").mkdir(parents=True)
    (base / "locales" / "zh-CN" / "admin.json").write_text(
        '{"providers": {"provider_one": "示例套件", "title": "管理"}, "Providers": "示例套件"}\n'
    )
    (base / "locales" / "zh-TW" / "admin.json").write_text('{"providers": {"provider_one": "示例套件"}}\n')
    arm = tmp_path / "arm"
    shutil.copytree(base, arm, copy_function=os.link)
    return SimpleNamespace(base=base, arm=arm)


def test_edit_json_sets_keys_without_touching_linked_copies(skill_eval_module, locale_arm):
    skill_eval_module.apply_setup(
        locale_arm.arm,
        [
            {
                "edit_json": {
                    "files": ["locales/zh-CN/*.json"],
                    "keys": ["providers.provider_one"],
                    "set": "TODO",
                }
            }
        ],
    )

    edited = json.loads((locale_arm.arm / "locales/zh-CN/admin.json").read_text())
    assert edited == {"providers": {"provider_one": "TODO", "title": "管理"}, "Providers": "示例套件"}
    assert "示例套件" in (locale_arm.base / "locales/zh-CN/admin.json").read_text()


def test_edit_json_hides_matching_values_in_every_file(skill_eval_module, locale_arm):
    skill_eval_module.apply_setup(
        locale_arm.arm,
        [{"edit_json": {"files": ["locales/*/admin.json"], "values_matching": "示例套件", "set": "TODO"}}],
    )

    for locale in ("zh-CN", "zh-TW"):
        assert "示例套件" not in (locale_arm.arm / "locales" / locale / "admin.json").read_text()
    assert "管理" in (locale_arm.arm / "locales/zh-CN/admin.json").read_text()


@pytest.mark.parametrize(
    ("args", "match"),
    [
        pytest.param({"files": ["locales/*/admin.json"], "set": "x"}, "needs", id="no-selector"),
        pytest.param(
            {"files": ["missing/*.json"], "keys": ["a"], "set": "x"}, "no files match", id="no-files"
        ),
        pytest.param(
            {"files": ["locales/*/admin.json"], "keys": ["providers.typo"], "set": "x"}, "not found", id="key"
        ),
        pytest.param(
            {"files": ["locales/*/admin.json"], "values_matching": "absent", "set": "x"},
            "matches",
            id="regex",
        ),
    ],
)
def test_edit_json_fails_loudly_when_nothing_is_hidden(skill_eval_module, locale_arm, args, match):
    with pytest.raises(ValueError, match=match):
        skill_eval_module.edit_json(locale_arm.arm, args)


def make_guide_suite(skill_eval_module, directory):
    return make_suite(
        skill_eval_module,
        directory,
        modes={"agent": {}, "guide": {"system": ["AGENTS.md", ".agents/skills/demo/{page}.md"]}},
    )


def test_load_cases_rejects_agent_setup_in_guide_mode(skill_eval_module, tmp_path):
    (tmp_path / "cases.yaml").write_text("- description: a\n  mode: guide\n  start_from: abc\n")

    with pytest.raises(ValueError, match="only apply to agent mode"):
        skill_eval_module.load_cases(make_guide_suite(skill_eval_module, tmp_path))


def test_plan_runs_groups_guide_cases_by_their_resolved_guide_files(
    skill_eval_module, guidance_repo, tmp_path
):
    suite = make_guide_suite(skill_eval_module, tmp_path)
    Case = skill_eval_module.Case
    skill_case = Case(test={"description": "s", "vars": {"page": "SKILL"}}, mode="guide")
    extra_case = Case(test={"description": "e", "vars": {"page": "extra"}}, mode="guide")
    agent_case = Case(test={"description": "a"}, mode="agent")

    runs = skill_eval_module.plan_runs(
        suite, [skill_case, extra_case, agent_case], "main", full=True, validate=False
    )

    assert [(r.mode, r.system) for r in runs] == [
        ("guide", ["AGENTS.md", ".agents/skills/demo/SKILL.md"]),
        ("guide", ["AGENTS.md", ".agents/skills/demo/extra.md"]),
        ("agent", []),
    ]
    main, baseline = runs[1].versions[0], runs[1].versions[-1]
    assert skill_eval_module.render_guide(main, runs[1].system) == "rule v2\n\n\nextra v2\n"
    assert skill_eval_module.render_guide(baseline, runs[1].system) == ""


def test_plan_runs_rejects_guide_file_outside_guidance(skill_eval_module, guidance_repo, tmp_path):
    suite = make_guide_suite(skill_eval_module, tmp_path)
    case = skill_eval_module.Case(test={"description": "x", "vars": {"page": "missing"}}, mode="guide")

    with pytest.raises(ValueError, match=r"not guidance: \['.agents/skills/demo/missing.md'\]"):
        skill_eval_module.plan_runs(suite, [case], "main", full=False, validate=False)


def test_render_guide_skips_files_missing_at_that_version(skill_eval_module):
    version = skill_eval_module.Version("before x", {"AGENTS.md": b"old rule\n"})

    assert (
        skill_eval_module.render_guide(version, ["AGENTS.md", ".agents/skills/demo/SKILL.md"]) == "old rule\n"
    )


@pytest.mark.parametrize(
    ("guide", "expected"), [("the guide", "the guide"), ("", "Answer the user's request.")]
)
def test_build_provider_guide_mode_runs_without_repo_or_user_settings(skill_eval_module, guide, expected):
    config = skill_eval_module.build_provider("main", None, None, SCHEMA, system_prompt=guide)["config"]

    assert "working_dir" not in config
    assert config["tools"] == []
    assert config["setting_sources"] == []
    assert config["custom_system_prompt"] == expected


def test_format_summary_counts_provider_errors_apart_from_wrong_answers(skill_eval_module):
    run = skill_eval_module.Run([skill_eval_module.Version("main", {})], [])
    result = {"testCase": {"description": "case"}, "provider": {"label": "main"}}
    run.results = [
        {
            **result,
            "success": True,
            "response": {
                "cost": 0.1,
                "metadata": {"toolCalls": [{"name": "Read"}, {"name": "StructuredOutput"}]},
            },
        },
        {**result, "success": False, "response": {"cost": 0.1}},
        {**result, "success": False, "response": {"error": "You've hit your limit\ndetails"}},
    ]

    summary = skill_eval_module.format_summary([run])

    assert "[agent] case" in summary
    assert "1/2 +1 err" in summary
    assert "1 x provider error: You've hit your limit" in summary
    assert "tool calls: Read 1, StructuredOutput 1" in summary


def test_load_cases_protects_text_vars_from_promptfoo_templating(skill_eval_module, tmp_path):
    (tmp_path / "cases.yaml").write_text(
        "- description: a\n"
        "  vars:\n"
        "    source: 'x = \"{{count, number}} Task\"'\n"
        "    plain: no placeholders\n"
        "    expect: [{excludes: ['{{count']}]\n"
    )

    (case,) = skill_eval_module.load_cases(make_suite(skill_eval_module, tmp_path))

    assert case.test["vars"] == {
        "source": '{% raw %}x = "{{count, number}} Task"{% endraw %}',
        "plain": "no placeholders",
        "expect": [{"excludes": ["{{count"]}],
    }


@pytest.mark.parametrize(
    ("result", "expected"),
    [
        pytest.param({"response": {"output": "x"}}, None, id="answered"),
        pytest.param({"response": {"error": "limit"}}, "limit", id="provider-error"),
        pytest.param({"error": "Template render error"}, "Template render error", id="no-response"),
    ],
)
def test_find_call_error(skill_eval_module, result, expected):
    assert skill_eval_module.find_call_error(result) == expected


def test_build_provider_agent_mode_offers_no_shell_or_editing_tools(skill_eval_module, tmp_path):
    config = skill_eval_module.build_provider("main", tmp_path, None, SCHEMA)["config"]

    assert {"Bash", "Edit", "Write"} <= set(config["disallowed_tools"])
    assert config["custom_allowed_tools"] == []


@pytest.fixture
def two_suites(monkeypatch, skill_eval_module, tmp_path):
    """A repo with two suites, ``fresh`` (recorded hash matches) and ``stale`` (it does not)."""
    repo = tmp_path / "repo"
    suites = repo / "suites"
    for name in ("fresh", "stale"):
        (suites / name).mkdir(parents=True)
        (suites / name / "suite.yaml").write_text(
            "guidance: [AGENTS.md]\noutput_schema: schema.json\nmodes: {guide: {system: [AGENTS.md]}}\n"
        )
        (suites / name / "schema.json").write_text("{}")
    (repo / "AGENTS.md").write_text("rule\n")
    subprocess.run(["git", "init", "--quiet", str(repo)], check=True)
    subprocess.run(["git", "-C", str(repo), "add", "-A"], check=True)
    monkeypatch.setattr(skill_eval_module, "REPO_ROOT", repo)
    fresh = suites / "fresh"
    skill_eval_module.write_recorded_hash(
        skill_eval_module.compute_suite_hash(fresh, repo), fresh / skill_eval_module.HASH_FILE_NAME
    )
    return suites


@pytest.mark.parametrize(
    ("selected", "expected"),
    [
        pytest.param(None, ["stale"], id="default-runs-only-suites-needing-a-run"),
        pytest.param("fresh", ["fresh"], id="named"),
        pytest.param("all", ["fresh", "stale"], id="all"),
    ],
)
def test_load_suites_selection(skill_eval_module, two_suites, selected, expected):
    assert [s.name for s in skill_eval_module.load_suites(two_suites, selected)] == expected


def test_load_suites_rejects_unknown_name(skill_eval_module, two_suites):
    with pytest.raises(ValueError, match="available: fresh, stale, all"):
        skill_eval_module.load_suites(two_suites, "missing")
