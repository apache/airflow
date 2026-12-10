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
SUITES_DIR = REPO_ROOT / "dev" / "skill-evals" / "suites"
SUITE_DIRS = sorted(path.parent for path in SUITES_DIR.rglob("cases.yaml"))
SCHEMA = {"type": "object", "required": ["answer"], "properties": {"answer": {"type": "string"}}}
CASE = "- description: a\n  vars: {request: q}\n"
DEMO_SUBJECT = ["AGENTS.md", ".agents/skills/demo"]
RUNTIME_CLASSES = ["ClaudeRuntime", "CodexRuntime"]
ANSWER = {"response": {"output": "x"}}
NO_ANSWER = {"response": {"error": "limit"}}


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


def make_git(repo: Path):
    def git(*args):
        return subprocess.run(
            ["git", "-C", str(repo), "-c", "user.name=t", "-c", "user.email=t@example.com", *args],
            check=True,
            capture_output=True,
            text=True,
        ).stdout.strip()

    return git


@pytest.fixture
def isolated_git(monkeypatch, tmp_path):
    global_config = tmp_path / "gitconfig"
    global_config.write_text("")
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", str(global_config))
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")


@pytest.fixture
def repo(monkeypatch, skill_eval_module, isolated_git, tmp_path):
    """A repo on ``main`` with AGENTS.md and a skill ``demo``, in three commits.

    ``first`` adds them, ``second`` changes AGENTS.md and adds ``demo/extra.md`` (the
    commit that "added a rule"), and ``docs`` changes only README.md. Suites are
    written under ``suites/``.
    """
    root = tmp_path / "repo"
    skill = root / ".agents" / "skills" / "demo"
    skill.mkdir(parents=True)
    git = make_git(root)
    git("init", "--quiet", "-b", "main")
    (root / "AGENTS.md").write_text("rule v1\n")
    (root / "dev").mkdir()
    (root / "dev" / "AGENTS.md").write_text("dev rules\n")
    (skill / "SKILL.md").write_text("skill v1\n")
    (skill / "link.md").symlink_to("SKILL.md")
    git("add", "-A")
    git("commit", "--quiet", "-m", "first")
    first = git("rev-parse", "HEAD")
    (root / "AGENTS.md").write_text("rule v2\n")
    (skill / "extra.md").write_text("extra v2\n")
    git("add", "-A")
    git("commit", "--quiet", "-m", "second")
    second = git("rev-parse", "HEAD")
    (root / "README.md").write_text("docs\n")
    git("add", "-A")
    git("commit", "--quiet", "-m", "docs")
    monkeypatch.setattr(skill_eval_module, "REPO_ROOT", root)
    return SimpleNamespace(
        path=root, suites=root / "suites", first=first, second=second, docs=git("rev-parse", "HEAD")
    )


def write_suite(suites_dir: Path, name: str, cases_yaml: str = CASE, schema: dict | None = SCHEMA) -> Path:
    directory = suites_dir / name
    directory.mkdir(parents=True)
    (directory / "cases.yaml").write_text(cases_yaml)
    if schema is not None:
        (directory / "schema.json").write_text(json.dumps(schema))
    return directory


def make_suite(skill_eval_module, directory, cases=(), skill=None):
    return skill_eval_module.Suite(
        name="demo",
        directory=directory,
        subject=DEMO_SUBJECT,
        skill=skill,
        output_schema=SCHEMA,
        cases=list(cases),
    )


def load_cases(skill_eval_module, directory, cases_yaml):
    (directory / "cases.yaml").write_text(cases_yaml)
    return skill_eval_module.load_cases("demo", directory, ["AGENTS.md"])


def test_read_options_defaults(skill_eval_module):
    options = skill_eval_module.read_options([], {})

    assert (
        options.runtime,
        options.model,
        options.suite,
        options.full,
        options.validate,
        options.repeat,
    ) == (
        "claude",
        None,
        None,
        False,
        False,
        1,
    )
    assert options.claude_token_file is None


def test_read_options_reads_environment_and_argv(skill_eval_module, tmp_path):
    options = skill_eval_module.read_options(
        ["--full", "--filter-pattern", "x"],
        {
            "AGENT_RUNTIME": "Codex",
            "MODEL": "m",
            "SUITE": "agents-md",
            "EVAL_MODE": "validate",
            "EVAL_REPEAT": "3",
            "SKILL_EVAL_CLAUDE_TOKEN_FILE": str(tmp_path / "token"),
        },
    )

    assert (
        options.runtime,
        options.model,
        options.suite,
        options.full,
        options.validate,
        options.repeat,
    ) == (
        "codex",
        "m",
        "agents-md",
        True,
        True,
        3,
    )
    assert options.claude_token_file == tmp_path / "token"
    assert options.promptfoo_args == ["--filter-pattern", "x"]


@pytest.mark.parametrize(
    ("environ", "match"),
    [
        pytest.param({"AGENT_RUNTIME": "unknown"}, "claude, codex", id="runtime"),
        pytest.param({"EVAL_REPEAT": "0"}, "positive integer", id="repeat"),
        pytest.param({"SKILL_NAME": "airflow-translations"}, "Use SUITE=<name>", id="skill-name"),
    ],
)
def test_read_options_rejects(skill_eval_module, environ, match):
    with pytest.raises(ValueError, match=match):
        skill_eval_module.read_options([], environ)


@pytest.mark.parametrize("suite_dir", SUITE_DIRS, ids=[d.name for d in SUITE_DIRS])
def test_suite_output_schema_requires_every_property(skill_eval_module, suite_dir):
    """Strict structured output (Codex) rejects schemas with optional properties."""
    schema = json.loads(skill_eval_module.find_schema_file(suite_dir, SUITES_DIR).read_text())

    assert set(schema["required"]) == set(schema["properties"])


@pytest.mark.parametrize(
    ("name", "subject", "skill"),
    [
        pytest.param("agents-md", ["AGENTS.md"], None, id="agents-md"),
        pytest.param("dev/agents-md", ["dev/AGENTS.md"], None, id="nested-agents-md"),
        pytest.param("demo", [".agents/skills/demo"], "demo", id="skill"),
        pytest.param(
            "demo/extra",
            [".agents/skills/demo/SKILL.md", ".agents/skills/demo/extra.md"],
            "demo",
            id="skill-file",
        ),
    ],
)
def test_load_suite_tests_what_its_folder_names(skill_eval_module, repo, name, subject, skill):
    directory = write_suite(repo.suites, name)

    suite = skill_eval_module.load_suite(directory, repo.suites)

    assert (suite.name, suite.subject, suite.skill, suite.output_schema) == (name, subject, skill, SCHEMA)


@pytest.mark.parametrize(
    ("own_schema", "title"),
    [
        pytest.param(None, "group", id="from-group"),
        pytest.param({**SCHEMA, "title": "own"}, "own", id="own-wins"),
    ],
)
def test_load_suite_uses_the_nearest_schema(skill_eval_module, repo, own_schema, title):
    (repo.suites / "demo").mkdir(parents=True)
    (repo.suites / "demo" / "schema.json").write_text(json.dumps({**SCHEMA, "title": "group"}))
    directory = write_suite(repo.suites, "demo/extra", schema=own_schema)

    assert skill_eval_module.load_suite(directory, repo.suites).output_schema["title"] == title


@pytest.mark.parametrize(
    ("name", "cases_yaml", "schema", "match"),
    [
        pytest.param("agents-md", CASE, None, "no schema.json in the suite folder", id="no-schema"),
        pytest.param("agents-md", "[]\n", SCHEMA, "cases.yaml has no cases", id="no-cases"),
        pytest.param("no-such-skill", CASE, SCHEMA, "names no skill", id="unknown-skill"),
        pytest.param("demo/missing", CASE, SCHEMA, "names nothing in the skill", id="unknown-file"),
    ],
)
def test_load_suite_rejects(skill_eval_module, repo, name, cases_yaml, schema, match):
    directory = write_suite(repo.suites, name, cases_yaml, schema)

    with pytest.raises(ValueError, match=match):
        skill_eval_module.load_suite(directory, repo.suites)


def test_load_cases_keeps_engine_keys_from_promptfoo(skill_eval_module, repo, tmp_path):
    cases = load_cases(
        skill_eval_module,
        tmp_path,
        f"- description: a\n  rule_added_in: {repo.second[:10]}\n  vars: {{request: q}}\n"
        "- description: b\n  vars: {request: r}\n",
    )

    assert [c.rule_added_in for c in cases] == [repo.second, None]
    assert cases[0].test == {"description": "a", "vars": {"request": "q"}}


@pytest.mark.parametrize(
    "case_yaml",
    [
        pytest.param("- description: a\n", id="no-vars"),
        pytest.param("- description: a\n  vars: {request: ' '}\n", id="blank"),
    ],
)
def test_load_cases_requires_a_request(skill_eval_module, tmp_path, case_yaml):
    with pytest.raises(ValueError, match="needs vars.request"):
        load_cases(skill_eval_module, tmp_path, case_yaml)


def test_load_cases_rejects_a_rule_commit_that_changed_nothing_the_suite_tests(
    skill_eval_module, repo, tmp_path
):
    with pytest.raises(ValueError, match="changed nothing the suite tests"):
        load_cases(skill_eval_module, tmp_path, f"{CASE}  rule_added_in: {repo.docs}\n")


@pytest.mark.parametrize("key", ["rule_added_in", "start_from"])
def test_load_cases_rejects_unknown_commits(skill_eval_module, repo, tmp_path, key):
    with pytest.raises(ValueError, match=f"{key} 'no-such-ref' is not a commit"):
        load_cases(skill_eval_module, tmp_path, f"{CASE}  {key}: no-such-ref\n")


def test_load_cases_reads_start_from_and_setup(skill_eval_module, repo, tmp_path):
    (case,) = load_cases(
        skill_eval_module,
        tmp_path,
        f"{CASE}  start_from: main\n  setup:\n    - edit_json: {{files: [x.json], keys: [k], set: TODO}}\n",
    )

    assert case.start_from == repo.docs
    assert case.setup == [{"edit_json": {"files": ["x.json"], "keys": ["k"], "set": "TODO"}}]
    assert case.test == {"description": "a", "vars": {"request": "q"}}


@pytest.mark.parametrize(
    ("step", "match"),
    [
        pytest.param("{unknown_step: {}}", "invalid setup step", id="unknown"),
        pytest.param("{edit_json: {}, start_from: x}", "invalid setup step", id="two-keys"),
        pytest.param("edit_json", "invalid setup step", id="not-a-map"),
        pytest.param("{edit_json: {files: [x.json], set: x}}", "edit_json needs", id="no-selector"),
        pytest.param(
            "{edit_json: {files: [x.json], values_matching: '(', set: x}}",
            "invalid values_matching",
            id="bad-regex",
        ),
    ],
)
def test_load_cases_rejects_invalid_setup_steps(skill_eval_module, tmp_path, step, match):
    with pytest.raises(ValueError, match=match):
        load_cases(skill_eval_module, tmp_path, f"{CASE}  setup:\n    - {step}\n")


def test_load_cases_protects_text_from_promptfoo_templating(skill_eval_module, tmp_path):
    (case,) = load_cases(
        skill_eval_module,
        tmp_path,
        "- description: a\n"
        "  vars:\n"
        "    request: 'translate \"{{count, number}} Task\"'\n"
        "    nested: [{text: '{{count}}'}]\n"
        "  assert:\n"
        "    - {type: not-contains, value: '{{count}}', transform: output.x}\n"
        "    - {type: javascript, value: output.ok}\n",
    )

    assert case.test["vars"] == {
        "request": '{% raw %}translate "{{count, number}} Task"{% endraw %}',
        "nested": [{"text": "{{count}}"}],
    }
    assert case.test["assert"] == [
        {"type": "not-contains", "value": "{% raw %}{{count}}{% endraw %}", "transform": "output.x"},
        {"type": "javascript", "value": "output.ok"},
    ]


@pytest.fixture
def two_suites(skill_eval_module, repo):
    """``agents-md`` (recorded hash matches) and ``demo/extra`` (no recorded hash)."""
    fresh = write_suite(repo.suites, "agents-md")
    write_suite(repo.suites, "demo/extra")
    skill_eval_module.write_recorded_hash(
        skill_eval_module.compute_suite_hash(fresh, repo.suites, repo.path),
        fresh / skill_eval_module.HASH_FILE_NAME,
    )
    return repo.suites


@pytest.mark.parametrize(
    ("selected", "expected"),
    [
        pytest.param(None, ["demo/extra"], id="default-runs-only-suites-needing-a-run"),
        pytest.param("agents-md", ["agents-md"], id="named"),
        pytest.param("demo", ["demo/extra"], id="group"),
        pytest.param("all", ["agents-md", "demo/extra"], id="all"),
    ],
)
def test_load_suites_selection(skill_eval_module, two_suites, selected, expected):
    assert [s.name for s in skill_eval_module.load_suites(two_suites, selected)] == expected


def test_load_suite_ignores_a_schema_outside_the_suite_and_its_groups(skill_eval_module, repo):
    # A schema directly in suites/ belongs to no group, so the suite's hash would not cover it.
    repo.suites.mkdir()
    (repo.suites / "schema.json").write_text(json.dumps(SCHEMA))
    directory = write_suite(repo.suites, "agents-md", schema=None)

    with pytest.raises(ValueError, match="no schema.json"):
        skill_eval_module.load_suite(directory, repo.suites)


def test_load_suites_rejects_unknown_name(skill_eval_module, two_suites):
    with pytest.raises(ValueError, match="available: agents-md, demo/extra, all"):
        skill_eval_module.load_suites(two_suites, "missing")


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
        pytest.param(
            {"files": ["missing/*.json"], "keys": ["a"], "set": "x"}, "no files match", id="no-files"
        ),
        pytest.param(
            {"files": ["locales/*/admin.json"], "keys": ["providers.typo"], "set": "x"},
            "nothing in 'locales/\\*/admin.json'",
            id="key",
        ),
        pytest.param(
            {"files": ["locales/*/admin.json"], "keys": ["providers.provider_one", "typo"], "set": "x"},
            r"keys \['typo'\] not found",
            id="one-key-of-two",
        ),
        pytest.param(
            {"files": ["locales/*/admin.json"], "values_matching": "absent", "set": "x"},
            "nothing in",
            id="regex",
        ),
        pytest.param(
            {
                "files": ["locales/zh-CN/*.json", "locales/zh-TW/*.json"],
                "values_matching": "管理",
                "set": "x",
            },
            "nothing in 'locales/zh-TW/\\*.json'",
            id="one-pattern-of-two",
        ),
        pytest.param(
            {
                "files": ["locales/zh-CN/*.json"],
                "keys": ["providers.title"],
                "values_matching": "typo",
                "set": "x",
            },
            "values_matching 'typo' matches nothing",
            id="regex-typo-next-to-a-found-key",
        ),
    ],
)
def test_edit_json_fails_loudly_when_a_pattern_hides_nothing(skill_eval_module, locale_arm, args, match):
    with pytest.raises(ValueError, match=match):
        skill_eval_module.edit_json(locale_arm.arm, args)


def test_read_subject_at_ref_keeps_regular_files_only(skill_eval_module, repo):
    files = skill_eval_module.read_subject(repo.first, ["AGENTS.md", ".agents/skills/demo", "NEW.md"])

    assert files == {"AGENTS.md": b"rule v1\n", ".agents/skills/demo/SKILL.md": b"skill v1\n"}


def test_read_subject_from_working_tree_includes_uncommitted_edits(skill_eval_module, repo):
    (repo.path / "AGENTS.md").write_text("rule v3\n")

    assert skill_eval_module.read_subject(None, ["AGENTS.md"]) == {"AGENTS.md": b"rule v3\n"}


def test_apply_subject_replaces_the_whole_directory(skill_eval_module, tmp_path):
    skill = tmp_path / ".agents" / "skills" / "demo"
    skill.mkdir(parents=True)
    (skill / "stale.md").write_text("only in the base checkout\n")
    (tmp_path / "AGENTS.md").write_text("base\n")

    skill_eval_module.apply_subject(
        tmp_path, ["AGENTS.md", ".agents/skills/demo/"], {".agents/skills/demo/SKILL.md": b"version\n"}
    )

    assert not (tmp_path / "AGENTS.md").exists()
    assert sorted(p.name for p in skill.iterdir()) == ["SKILL.md"]


@pytest.fixture
def source_repo(monkeypatch, skill_eval_module, isolated_git, tmp_path):
    """A repo whose .gitattributes marks a tracked directory export-ignore."""
    root = tmp_path / "repo"
    (root / "docs").mkdir(parents=True)
    git = make_git(root)
    git("init", "--quiet")
    (root / ".gitattributes").write_text("docs export-ignore\n")
    (root / "AGENTS.md").write_text("main rules\n")
    (root / "docs" / "rules.md").write_text("full rules\n")
    git("add", "-A")
    git("commit", "--quiet", "-m", "init")
    monkeypatch.setattr(skill_eval_module, "REPO_ROOT", root)
    return SimpleNamespace(path=root, sha=git("rev-parse", "HEAD"), git=git)


def test_export_tree_keeps_export_ignored_files_and_leaves_no_git(skill_eval_module, source_repo, tmp_path):
    index_before = (source_repo.path / ".git" / "index").read_bytes()

    tree = skill_eval_module.export_tree(source_repo.sha, tmp_path / "base")

    assert (tree / "docs" / "rules.md").read_text() == "full rules\n"
    assert not (tree / ".git").exists()
    assert not (tmp_path / "base.index").exists()
    assert (source_repo.path / ".git" / "index").read_bytes() == index_before


def test_prepare_base_removes_the_eval_dir_and_claude_symlinks(skill_eval_module, source_repo, tmp_path):
    root = source_repo.path
    (root / "dev" / "skill-evals" / "suites").mkdir(parents=True)
    (root / "dev" / "skill-evals" / "suites" / "cases.yaml").write_text("expected answers\n")
    (root / "dev" / "other.py").write_text("kept\n")
    (root / "CLAUDE.md").symlink_to("AGENTS.md")
    (root / "docs" / "CLAUDE.md").symlink_to("rules.md")
    source_repo.git("add", "-A")
    source_repo.git("commit", "--quiet", "-m", "eval files")

    base = skill_eval_module.prepare_base(source_repo.git("rev-parse", "HEAD"), tmp_path / "base")

    assert not (base / "dev" / "skill-evals").exists()
    assert (base / "dev" / "other.py").exists()
    assert not (base / "CLAUDE.md").is_symlink()
    assert not (base / "docs" / "CLAUDE.md").is_symlink()
    assert (base / "AGENTS.md").exists()


def test_create_arm_replaces_the_subject_and_hard_links_the_rest(skill_eval_module, tmp_path):
    base = tmp_path / "base"
    base.mkdir()
    (base / "AGENTS.md").write_text("main rules\n")
    (base / "other.txt").write_text("unchanged\n")

    arm = skill_eval_module.create_arm(
        tmp_path / "working", base, ["AGENTS.md"], {"AGENTS.md": b"working rules\n"}
    )

    assert (arm / "AGENTS.md").read_text() == "working rules\n"
    assert (base / "AGENTS.md").read_text() == "main rules\n"
    assert (arm / "other.txt").stat().st_ino == (base / "other.txt").stat().st_ino


def test_create_arm_baseline_has_no_subject(skill_eval_module, tmp_path):
    base = tmp_path / "base"
    base.mkdir()
    (base / "AGENTS.md").write_text("main rules\n")

    arm = skill_eval_module.create_arm(tmp_path / "baseline", base, ["AGENTS.md"], None)

    assert not (arm / "AGENTS.md").exists()
    assert (base / "AGENTS.md").exists()


@pytest.fixture
def codex_runtime(monkeypatch, skill_eval_module, tmp_path):
    monkeypatch.setattr(skill_eval_module, "BUILD_DIR", tmp_path / "build")
    monkeypatch.setenv("CODEX_HOME", str(tmp_path / "user-codex"))
    runtime = skill_eval_module.CodexRuntime()
    runtime.start(tmp_path / "node_modules")
    yield runtime
    runtime.stop()


def test_codex_provider_replaces_both_homes(skill_eval_module, codex_runtime, tmp_path):
    suite = make_suite(skill_eval_module, tmp_path, skill="demo")

    provider = codex_runtime.build_provider("working", tmp_path / "arm", suite, "gpt-test")

    assert provider == {
        "id": "openai:codex-sdk",
        "label": "working",
        "config": {
            "approval_policy": "never",
            "cli_config": {"project_doc_max_bytes": skill_eval_module.CODEX_PROJECT_DOC_MAX_BYTES},
            "cli_env": {
                "CODEX_HOME": str(codex_runtime.root / "codex-home"),
                "HOME": str(codex_runtime.root / "home"),
            },
            "enable_streaming": True,
            "model": "gpt-test",
            "network_access_enabled": False,
            "output_schema": SCHEMA,
            "skip_git_repo_check": True,
            "web_search_mode": "disabled",
            "working_dir": str(tmp_path / "arm"),
        },
        "transform": "JSON.parse(output)",
    }
    assert sorted(p.name for p in (codex_runtime.root / "home").iterdir()) == []
    assert (codex_runtime.root / "codex-home" / "config.toml").is_file()


def test_codex_provider_streams_only_to_detect_a_skill(skill_eval_module, codex_runtime, tmp_path):
    suite = make_suite(skill_eval_module, tmp_path, skill=None)

    config = codex_runtime.build_provider("main", tmp_path / "arm", suite, None)["config"]

    assert "enable_streaming" not in config
    assert "model" not in config


def test_codex_stop_removes_its_homes(codex_runtime):
    root = codex_runtime.root

    codex_runtime.stop()

    assert not root.exists()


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


@pytest.mark.parametrize("skill", [None, "demo"])
def test_claude_provider_reads_only_inside_the_arm_and_offers_every_skill(skill_eval_module, tmp_path, skill):
    suite = make_suite(skill_eval_module, tmp_path, skill=skill)

    config = skill_eval_module.ClaudeRuntime().build_provider("main", tmp_path, suite, None)["config"]

    assert {"Bash", "Edit", "Write"} <= set(config["disallowed_tools"])
    assert config["custom_allowed_tools"] == []
    assert config["setting_sources"] == ["project"]
    assert config["working_dir"] == str(tmp_path)
    assert "skills" not in config


@pytest.mark.parametrize(
    ("token_file_content", "expected"),
    [
        pytest.param(None, {}, id="unset"),
        pytest.param("tok-123\n", {"CLAUDE_CODE_OAUTH_TOKEN": "tok-123"}, id="set"),
    ],
)
def test_claude_runtime_env_carries_the_token(skill_eval_module, tmp_path, token_file_content, expected):
    token_file = None
    if token_file_content is not None:
        token_file = tmp_path / "token"
        token_file.write_text(token_file_content)
    runtime = skill_eval_module.ClaudeRuntime(token_file)

    runtime.start(tmp_path)

    assert runtime.get_env() == expected


@pytest.mark.parametrize("token_file_content", [None, "  \n"], ids=["missing", "empty"])
def test_claude_runtime_rejects_unusable_token_file(skill_eval_module, tmp_path, token_file_content):
    token_file = tmp_path / "token"
    if token_file_content is not None:
        token_file.write_text(token_file_content)

    with pytest.raises(ValueError, match="SKILL_EVAL_CLAUDE_TOKEN_FILE"):
        skill_eval_module.ClaudeRuntime(token_file).start(tmp_path)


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
    calls = []

    def fake_run(cmd, **kwargs):
        calls.append(kwargs)
        return SimpleNamespace(stdout=f"{skill_eval_module.PROMPTFOO_VERSION}\n")

    monkeypatch.setattr(skill_eval_module, "run", fake_run)

    def install(location: Path, package: str) -> None:
        sdk = location.joinpath(*package.split("/"))
        sdk.mkdir(parents=True)
        (sdk / "package.json").write_text('{"version": "1.2.3"}')

    return SimpleNamespace(install_root=install_root, bundled=bundled, install=install, calls=calls)


@pytest.mark.parametrize("runtime_class", RUNTIME_CLASSES)
def test_find_sdk_modules_resolves_the_hook_installed_copy(
    skill_eval_module, promptfoo_layout, runtime_class
):
    runtime = getattr(skill_eval_module, runtime_class)()
    promptfoo_layout.install(promptfoo_layout.install_root, runtime.sdk_package)

    assert skill_eval_module.find_sdk_modules(runtime) == promptfoo_layout.install_root
    assert promptfoo_layout.calls[0]["env"]["PROMPTFOO_CONFIG_DIR"] == str(
        skill_eval_module.PROMPTFOO_STATE_DIR
    )


@pytest.mark.parametrize("runtime_class", RUNTIME_CLASSES)
def test_find_sdk_modules_ignores_the_copy_bundled_with_promptfoo(
    skill_eval_module, promptfoo_layout, runtime_class
):
    runtime = getattr(skill_eval_module, runtime_class)()
    promptfoo_layout.install(promptfoo_layout.bundled, runtime.sdk_package)

    with pytest.raises(ValueError, match=f"prek run {runtime.hook} "):
        skill_eval_module.find_sdk_modules(runtime)


def test_find_sdk_modules_requires_the_selected_runtimes_sdk(skill_eval_module, promptfoo_layout):
    promptfoo_layout.install(promptfoo_layout.install_root, skill_eval_module.ClaudeRuntime.sdk_package)

    with pytest.raises(ValueError, match="@openai/codex-sdk not found"):
        skill_eval_module.find_sdk_modules(skill_eval_module.CodexRuntime())


@pytest.mark.parametrize(
    ("edit_working_tree", "full", "expected"),
    [
        pytest.param(False, False, ["main"], id="unchanged"),
        pytest.param(True, False, ["main", "working"], id="changed"),
        pytest.param(False, True, ["main", "baseline"], id="full"),
    ],
)
def test_plan_runs_versions(skill_eval_module, repo, tmp_path, edit_working_tree, full, expected):
    if edit_working_tree:
        (repo.path / ".agents/skills/demo/SKILL.md").write_text("skill v3\n")
    suite = make_suite(skill_eval_module, tmp_path, [skill_eval_module.Case(test={"description": "a"})])

    runs = skill_eval_module.plan_runs(suite, "main", full=full, validate=False)

    assert [[v.label for v in r.versions] for r in runs] == [expected]
    assert runs[0].versions[0].files[".agents/skills/demo/extra.md"] == b"extra v2\n"


def test_plan_runs_validate_asks_with_the_subject_from_before_the_rule(skill_eval_module, repo, tmp_path):
    Case = skill_eval_module.Case
    with_rule = Case(test={"description": "a"}, rule_added_in=repo.second)
    without = Case(test={"description": "b"})
    suite = make_suite(skill_eval_module, tmp_path, [with_rule, without])

    runs = skill_eval_module.plan_runs(suite, "main", full=False, validate=True)

    assert [r.cases for r in runs] == [[with_rule, without], [with_rule]]
    before = runs[1].versions[0]
    assert before.label == f"before {repo.second[:10]}"
    assert before.files["AGENTS.md"] == b"rule v1\n"


def test_plan_runs_groups_cases_by_start_and_setup(skill_eval_module, repo, tmp_path):
    Case = skill_eval_module.Case
    hide = [{"edit_json": {"files": ["x.json"], "keys": ["k"], "set": "TODO"}}]
    plain = Case(test={"description": "plain"})
    old = Case(test={"description": "old"}, start_from="abc")
    hidden = Case(test={"description": "hidden"}, setup=hide)
    old_too = Case(test={"description": "old too"}, start_from="abc", rule_added_in=repo.second)
    suite = make_suite(skill_eval_module, tmp_path, [plain, old, hidden, old_too])

    runs = skill_eval_module.plan_runs(suite, "main", full=False, validate=True)

    assert [([c.test["description"] for c in r.cases], r.start_from, r.setup) for r in runs] == [
        (["plain"], None, []),
        (["old", "old too"], "abc", []),
        (["old too"], "abc", []),
        (["hidden"], None, hide),
    ]
    assert runs[2].versions[0].label == f"before {repo.second[:10]}"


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


def make_check(passed, metric=None):
    return {"pass": passed, "assertion": {"type": "contains", **({"metric": metric} if metric else {})}}


def test_get_metric_results_passes_a_metric_only_when_all_its_checks_pass(skill_eval_module):
    result = {
        "gradingResult": {
            "componentResults": [
                make_check(False, "answer"),
                make_check(True, "answer"),
                make_check(True, "skill-use"),
                make_check(False),
            ]
        }
    }

    assert skill_eval_module.get_metric_results(result) == {"answer": False, "skill-use": True}


def test_find_read_files_from_claude_reads_through_relay_links(skill_eval_module, tmp_path):
    guide = tmp_path / ".agents" / "skills" / "demo" / "locales" / "xx.md"
    guide.parent.mkdir(parents=True)
    guide.write_text("guide\n")
    (tmp_path / ".claude" / "skills").mkdir(parents=True)
    (tmp_path / ".claude" / "skills" / "demo").symlink_to(tmp_path / ".agents" / "skills" / "demo")
    result = {
        "response": {
            "metadata": {
                "toolCalls": [
                    {
                        "name": "Read",
                        "input": {"file_path": str(tmp_path / ".claude/skills/demo/locales/xx.md")},
                    },
                    {"name": "Grep", "input": {"path": str(tmp_path / ".agents/skills/demo/other.md")}},
                ]
            }
        }
    }

    read = skill_eval_module.find_read_files(
        result, [".agents/skills/demo/locales/xx.md", ".agents/skills/demo/other.md"]
    )

    assert read == {".agents/skills/demo/locales/xx.md"}


@pytest.mark.parametrize(
    ("read", "expected"),
    [
        pytest.param("providers/sftp/pyproject.toml", True, id="file-in-folder"),
        pytest.param("providers/sftp/src/hooks/sftp.py", True, id="file-below-folder"),
        pytest.param("providers/sftp/AGENTS.md", True, id="the-file-itself"),
        pytest.param("providers/sftpx/pyproject.toml", False, id="sibling-folder"),
        pytest.param("providers/pyproject.toml", False, id="parent-folder"),
    ],
)
def test_find_read_files_counts_a_nested_agents_md_claude_loads_with_its_folder(
    skill_eval_module, read, expected
):
    result = {
        "response": {"metadata": {"toolCalls": [{"name": "Read", "input": {"file_path": f"/arm/{read}"}}]}}
    }

    found = skill_eval_module.find_read_files(result, ["providers/sftp/AGENTS.md"])

    assert found == ({"providers/sftp/AGENTS.md"} if expected else set())


def test_find_read_files_counts_a_nested_agents_md_codex_only_when_a_command_names_it(skill_eval_module):
    def run(command):
        raw = {"items": [{"type": "command_execution", "command": command}]}
        return skill_eval_module.find_read_files(
            {"response": {"raw": json.dumps(raw)}}, ["providers/sftp/AGENTS.md"]
        )

    assert run("rg -n version providers/sftp/pyproject.toml") == set()
    assert run("cat providers/sftp/AGENTS.md") == {"providers/sftp/AGENTS.md"}


@pytest.mark.parametrize(
    ("path", "reported"),
    [
        pytest.param("AGENTS.md", False, id="root-agents-md"),
        pytest.param(".agents/skills/demo/SKILL.md", False, id="skill-entry"),
        pytest.param("providers/sftp/AGENTS.md", True, id="nested-agents-md"),
        pytest.param(".agents/skills/demo/locales/xx.md", True, id="skill-file"),
    ],
)
def test_is_reported_file(skill_eval_module, path, reported):
    assert skill_eval_module.is_reported_file(path) == reported


def test_find_read_files_from_codex_commands(skill_eval_module):
    raw = {
        "items": [
            {"type": "command_execution", "command": "sed -n 1,80p .agents/skills/demo/locales/xx.md"},
            {"type": "agent_message", "text": ".agents/skills/demo/other.md"},
        ]
    }

    read = skill_eval_module.find_read_files(
        {"response": {"raw": json.dumps(raw)}},
        [".agents/skills/demo/locales/xx.md", ".agents/skills/demo/other.md"],
    )

    assert read == {".agents/skills/demo/locales/xx.md"}


@pytest.mark.parametrize(
    ("answered", "passed", "k", "pass_hat_k", "pass_at_k"),
    [
        pytest.param(5, 3, 2, 0.3, 0.9, id="3-of-5"),
        pytest.param(3, 3, 3, 1.0, 1.0, id="all-pass"),
        pytest.param(3, 0, 1, 0.0, 0.0, id="none-pass"),
        pytest.param(4, 1, 1, 0.25, 0.25, id="k-1-is-the-pass-rate"),
    ],
)
def test_pass_k_estimators(skill_eval_module, answered, passed, k, pass_hat_k, pass_at_k):
    assert skill_eval_module.compute_pass_hat_k(answered, passed, k) == pytest.approx(pass_hat_k)
    assert skill_eval_module.compute_pass_at_k(answered, passed, k) == pytest.approx(pass_at_k)


def make_outcome(skill_eval_module, results, cases=1, versions=("main",), returncode=0):
    run_plan = skill_eval_module.Run(
        [skill_eval_module.Version(label, {}) for label in versions],
        [skill_eval_module.Case(test={"description": f"c{i}"}) for i in range(cases)],
    )
    return skill_eval_module.RunOutcome(run_plan, returncode, results)


def make_result(description, label, success, checks=(), reads=()):
    return {
        "testCase": {"description": description},
        "provider": {"label": label},
        "success": success,
        "gradingResult": {"componentResults": list(checks)},
        "response": {
            "cost": 0.1,
            "metadata": {
                "toolCalls": [{"name": "Read", "input": {"file_path": f"/arm/{path}"}} for path in reads]
            },
        },
    }


def test_format_summary_counts_provider_errors_apart_from_wrong_answers(skill_eval_module):
    result = {"testCase": {"description": "case"}, "provider": {"label": "main"}}
    outcome = make_outcome(
        skill_eval_module,
        [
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
        ],
    )

    summary = skill_eval_module.format_summary([outcome], [], 1)

    assert "1/2 +1 err" in summary
    assert "1 x provider error: You've hit your limit" in summary
    assert "tool calls: Read 1, StructuredOutput 1" in summary


def test_format_summary_reports_pass_rates_metrics_and_reads_per_version(skill_eval_module):
    guide = "skills/demo/xx.md"
    answer_ok, skill_ok = make_check(True, "answer"), make_check(True, "skill-use")
    results = [
        make_result("c1", "main", True, [answer_ok, skill_ok], reads=[guide]),
        make_result("c1", "main", True, [answer_ok, skill_ok], reads=[guide]),
        make_result("c2", "main", True, [answer_ok, skill_ok]),
        make_result("c2", "main", False, [make_check(False, "answer"), skill_ok]),
        make_result("c1", "before x", False, [make_check(False, "answer"), make_check(False, "skill-use")]),
        make_result("c1", "before x", True, [answer_ok, skill_ok]),
    ]
    outcome = make_outcome(skill_eval_module, results, cases=2, versions=("main", "before x"))

    rows = {
        line.split("  ")[0]: line.split()[-2:]
        for line in skill_eval_module.format_summary([outcome], [guide], 2).splitlines()
    }

    # main: c1 passes 2/2, c2 passes 1/2; before x has only c1, 1/2.
    assert rows["pass^1"] == ["0.75", "0.50"]
    assert rows["pass^2"] == ["0.50", "0.00"]
    assert rows["pass@2"] == ["1.00", "1.00"]
    assert rows["metric answer"] == ["3/4", "1/2"]
    assert rows["metric skill-use"] == ["4/4", "1/2"]
    assert rows[f"read {guide}"] == ["2/4", "0/2"]


def test_format_summary_reports_a_nested_agents_md_as_in_context(skill_eval_module):
    outcome = make_outcome(
        skill_eval_module, [make_result("c1", "main", True, reads=["providers/sftp/pyproject.toml"])]
    )

    summary = skill_eval_module.format_summary([outcome], ["providers/sftp/AGENTS.md"], 1)

    assert "in context providers/sftp/AGENTS.md" in summary
    assert "read providers/sftp/AGENTS.md" not in summary


def test_format_summary_leaves_pass_k_blank_when_a_case_has_too_few_answers(skill_eval_module):
    outcome = make_outcome(skill_eval_module, [make_result("c1", "main", True)])

    rows = {
        line.split("  ")[0]: line.split()[-1]
        for line in skill_eval_module.format_summary([outcome], [], 2).splitlines()
    }

    assert rows["pass^1"] == "1.00"
    assert rows["pass^2"] == "-"


@pytest.mark.parametrize(
    ("results", "repeat", "returncode", "recorded"),
    [
        pytest.param([ANSWER, ANSWER, ANSWER, ANSWER], 1, 0, True, id="every-answer"),
        pytest.param([ANSWER] * 4, 1, 100, True, id="every-answer-some-checks-failed"),
        pytest.param([ANSWER] * 8, 2, 0, True, id="every-repeated-answer"),
        pytest.param([ANSWER, ANSWER, ANSWER, NO_ANSWER], 1, 0, False, id="provider-error"),
        pytest.param([ANSWER, ANSWER], 1, 0, False, id="filtered"),
        pytest.param([ANSWER] * 4, 2, 0, False, id="repeat-missing"),
        pytest.param([ANSWER] * 8, 1, 0, False, id="repeat-flag-instead-of-env"),
        pytest.param([ANSWER] * 4, 1, 1, False, id="promptfoo-failed"),
    ],
)
def test_record_hash_only_when_every_planned_answer_arrived(
    monkeypatch, skill_eval_module, tmp_path, results, repeat, returncode, recorded
):
    monkeypatch.setattr(skill_eval_module, "REPO_ROOT", tmp_path)
    suite = make_suite(skill_eval_module, tmp_path)
    outcome = make_outcome(
        skill_eval_module, results, cases=2, versions=("main", "working"), returncode=returncode
    )
    hash_file = tmp_path / skill_eval_module.HASH_FILE_NAME

    skill_eval_module.record_hash_if_complete(suite, "abc", [outcome], repeat)

    assert hash_file.exists() == recorded
