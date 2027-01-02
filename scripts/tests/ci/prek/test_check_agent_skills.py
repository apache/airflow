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

import subprocess
from pathlib import Path
from unittest import mock

import pytest
import yaml
from ci.prek import check_agent_skills
from ci.prek.check_agent_skills import RELAY_DIRS, Problem

GITIGNORE = ".claude/*\n!.claude/skills/\n.claude/skills/*\n!.claude/skills/alpha\n"
VALID_HEADER = "---\nname: {name}\ndescription: Does a thing. Use when asked to do it.\n---\n\nBody.\n"


def run_git(root: Path, *args: str) -> None:
    subprocess.run(["git", *args], cwd=root, check=True, capture_output=True)


def write_skill(root: Path, name: str, content: str | None = None) -> None:
    skill_dir = root / ".agents" / "skills" / name
    skill_dir.mkdir(parents=True, exist_ok=True)
    (skill_dir / "SKILL.md").write_text(VALID_HEADER.format(name=name) if content is None else content)


def write_relay(root: Path, relay_dir: str, name: str, target: str | None = None) -> None:
    (root / relay_dir).mkdir(parents=True, exist_ok=True)
    (root / relay_dir / name).symlink_to(target or f"../../.agents/skills/{name}")


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    """A repository with one complete, staged skill: ``alpha``."""
    run_git(tmp_path, "init", "-q")
    write_skill(tmp_path, "alpha")
    for relay_dir in RELAY_DIRS:
        write_relay(tmp_path, relay_dir, "alpha")
    (tmp_path / ".gitignore").write_text(GITIGNORE)
    run_git(tmp_path, "add", "-A")
    return tmp_path


def test_complete_skill_passes(repo: Path):
    # A SKILL.md below a skill's own folder is one of its files, not another skill.
    (repo / ".agents" / "skills" / "alpha" / "examples").mkdir()
    (repo / ".agents" / "skills" / "alpha" / "examples" / "SKILL.md").write_text("An example.\n")
    run_git(repo, "add", "-A")

    assert check_agent_skills.check_agent_skills(repo) == []


@pytest.mark.parametrize("relay_dir", RELAY_DIRS)
def test_reports_missing_relay(repo: Path, relay_dir: str):
    run_git(repo, "rm", "-q", "--cached", f"{relay_dir}/alpha")

    assert check_agent_skills.check_agent_skills(repo) == [
        Problem(
            f"{relay_dir}/alpha",
            "missing",
            f"ln -s ../../.agents/skills/alpha {relay_dir}/alpha && git add {relay_dir}/alpha",
        )
    ]


def test_reports_relays_of_new_skill_that_were_not_staged(repo: Path):
    write_skill(repo, "beta")
    for relay_dir in RELAY_DIRS:
        write_relay(repo, relay_dir, "beta")
    run_git(repo, "add", ".agents/skills/beta")

    problems = check_agent_skills.check_agent_skills(repo)

    assert [(problem.path, problem.message) for problem in problems] == [
        (".gitignore", "ignores .claude/skills/beta, so `git add` skips it"),
        (".claude/skills/beta", "missing"),
        (".github/skills/beta", "missing"),
    ]


def test_ignores_files_that_are_not_staged(repo: Path, tmp_path_factory: pytest.TempPathFactory):
    personal_skill = tmp_path_factory.mktemp("personal-skill")
    write_relay(repo, ".claude/skills", "personal", target=str(personal_skill))
    write_skill(repo, "work-in-progress", content="no header yet")
    (repo / ".agents" / "skills" / "alpha" / "SKILL.md").write_text("header removed on disk only")
    (repo / ".gitignore").write_text(".claude/\n")

    assert check_agent_skills.check_agent_skills(repo) == []


@pytest.mark.parametrize("relay_dir", RELAY_DIRS)
def test_reports_relay_that_is_a_file(repo: Path, relay_dir: str):
    relay = repo / relay_dir / "alpha"
    relay.unlink()
    relay.write_text("../../.agents/skills/alpha")
    run_git(repo, "add", "-A")

    assert check_agent_skills.check_agent_skills(repo) == [
        Problem(
            f"{relay_dir}/alpha",
            "a file, not a symlink",
            f"rm -rf {relay_dir}/alpha && ln -s ../../.agents/skills/alpha {relay_dir}/alpha "
            f"&& git add {relay_dir}/alpha",
        )
    ]


@pytest.mark.parametrize("relay_dir", RELAY_DIRS)
def test_reports_relay_that_is_a_folder(repo: Path, relay_dir: str):
    relay = repo / relay_dir / "alpha"
    relay.unlink()
    relay.mkdir()
    (relay / "SKILL.md").write_text(VALID_HEADER.format(name="alpha"))
    run_git(repo, "add", "-A")

    assert check_agent_skills.check_agent_skills(repo) == [
        Problem(
            f"{relay_dir}/alpha",
            "a folder, not a symlink",
            f"rm -rf {relay_dir}/alpha && ln -s ../../.agents/skills/alpha {relay_dir}/alpha "
            f"&& git add {relay_dir}/alpha",
        )
    ]


@pytest.mark.parametrize("relay_dir", RELAY_DIRS)
def test_reports_relay_with_wrong_target(repo: Path, relay_dir: str):
    relay = repo / relay_dir / "alpha"
    relay.unlink()
    relay.symlink_to(repo / ".agents" / "skills" / "alpha")
    run_git(repo, "add", "-A")

    assert check_agent_skills.check_agent_skills(repo) == [
        Problem(
            f"{relay_dir}/alpha",
            f"points to {repo}/.agents/skills/alpha, not ../../.agents/skills/alpha",
            f"rm -rf {relay_dir}/alpha && ln -s ../../.agents/skills/alpha {relay_dir}/alpha && git add {relay_dir}/alpha",
        )
    ]


@pytest.mark.parametrize("relay_dir", RELAY_DIRS)
def test_reports_relay_left_after_skill_was_renamed(repo: Path, relay_dir: str):
    write_relay(repo, relay_dir, "old-alpha", target="../../.agents/skills/old-alpha")
    run_git(repo, "add", "-f", f"{relay_dir}/old-alpha")

    assert check_agent_skills.check_agent_skills(repo) == [
        Problem(
            f"{relay_dir}/old-alpha",
            "points to ../../.agents/skills/old-alpha, but there is no skill .agents/skills/old-alpha",
            f"git rm -f {relay_dir}/old-alpha, or rename it to the name of its skill",
        )
    ]


@pytest.mark.parametrize(
    ("gitignore", "relay"),
    [
        pytest.param(GITIGNORE.replace("!.claude/skills/alpha\n", ""), ".claude/skills/alpha", id="claude"),
        pytest.param(GITIGNORE + ".github/skills/*\n", ".github/skills/alpha", id="github"),
    ],
)
def test_reports_relay_ignored_by_gitignore_even_when_staged(repo: Path, gitignore: str, relay: str):
    (repo / ".gitignore").write_text(gitignore)
    run_git(repo, "add", ".gitignore")

    assert check_agent_skills.check_agent_skills(repo) == [
        Problem(
            ".gitignore",
            f"ignores {relay}, so `git add` skips it",
            f"add !{relay} to .gitignore, below the rule that ignores it",
        )
    ]


def test_names_ignored_relay_of_non_ascii_skill_as_it_is(repo: Path):
    name = "skill-" + chr(0xE9)
    write_skill(repo, name)
    for relay_dir in RELAY_DIRS:
        write_relay(repo, relay_dir, name)
    run_git(repo, "add", "-A")

    problems = check_agent_skills.check_agent_skills(repo)

    assert problems[0] == Problem(
        ".gitignore",
        f"ignores .claude/skills/{name}, so `git add` skips it",
        f"add !.claude/skills/{name} to .gitignore, below the rule that ignores it",
    )


def test_repository_without_skills_or_gitignore_passes(tmp_path: Path):
    run_git(tmp_path, "init", "-q")

    assert check_agent_skills.check_agent_skills(tmp_path) == []


@mock.patch.object(check_agent_skills.subprocess, "run", autospec=True)
def test_raises_when_check_ignore_fails(mock_run):
    mock_run.side_effect = [
        subprocess.CompletedProcess(args=[], returncode=0),
        subprocess.CompletedProcess(args=[], returncode=128, stdout="", stderr="fatal: broken"),
    ]

    with pytest.raises(RuntimeError, match="git check-ignore failed:\nfatal: broken"):
        check_agent_skills.find_paths_ignored_by_repo("", [".claude/skills/alpha"])


@pytest.mark.parametrize("source", ["global-excludes-file", "repo-info-exclude", "init-template"])
def test_ignores_contributors_own_ignore_rules(
    repo: Path, tmp_path_factory: pytest.TempPathFactory, monkeypatch: pytest.MonkeyPatch, source: str
):
    home = tmp_path_factory.mktemp("home")
    global_config = home / "gitconfig"
    if source == "global-excludes-file":
        (home / "gitignore").write_text(".claude/\n")
        global_config.write_text(f"[core]\n\texcludesFile = {home / 'gitignore'}\n")
    elif source == "repo-info-exclude":
        (repo / ".git" / "info").mkdir(exist_ok=True)
        (repo / ".git" / "info" / "exclude").write_text(".claude/\n")
    else:
        (home / "template" / "info").mkdir(parents=True)
        (home / "template" / "info" / "exclude").write_text(".claude/\n")
        global_config.write_text(f"[init]\n\ttemplateDir = {home / 'template'}\n")
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", str(global_config))

    assert check_agent_skills.check_agent_skills(repo) == []


@pytest.mark.parametrize(
    ("content", "expected"),
    [
        pytest.param("name: alpha\n", "must start with a `---` line that opens the header", id="no-header"),
        pytest.param("---\nname: alpha\n", "has no `---` line that closes the header", id="unclosed-header"),
        pytest.param(
            "  ---\nname: alpha\ndescription: Does a thing.\n---\n",
            "must start with a `---` line that opens the header",
            id="indented-opening-line",
        ),
        pytest.param(
            "---\nname: alpha\ndescription: |\n  ---\n  Does a thing.\n---\n",
            None,
            id="indented-dashes-inside-description",
        ),
        pytest.param(
            "---\njust text\n---\n",
            "the header is not a set of `key: value` fields",
            id="header-not-a-mapping",
        ),
        pytest.param(
            "---\nname: beta\ndescription: Does a thing.\n---\n",
            "the header must have `name: alpha`, the name of its folder",
            id="name-of-other-folder",
        ),
        pytest.param(
            "---\ndescription: Does a thing.\n---\n",
            "the header must have `name: alpha`, the name of its folder",
            id="no-name",
        ),
        pytest.param(
            "---\nname: alpha\ndescription: '  '\n---\n",
            "the header must have a `description` that says what the skill does and when to use it",
            id="blank-description",
        ),
        pytest.param(
            "---\nname: alpha\ndescription: >\n  Does a thing.\n  Use when asked.\nlicense: Apache-2.0\n---\n",
            None,
            id="folded-description",
        ),
        pytest.param(
            "---\nname: alpha\ndescription: Does a thing.\nlicense: Apache-2.0\n"
            "when_to_use: When asked.\nallowed-tools: [Bash, Read]\nmetadata:\n  owner: someone\n---\n",
            None,
            id="extra-fields",
        ),
        pytest.param(
            "---\nname: beta\nname: alpha\ndescription: Does a thing.\n---\n",
            "the header is not valid YAML: found key 'name' more than once (line 3)",
            id="repeated-key",
        ),
        pytest.param(
            "---\nname: alpha\ndescription: Does a thing.\nmetadata:\n  owner: a\n  owner: b\n---\n",
            "the header is not valid YAML: found key 'owner' more than once (line 6)",
            id="repeated-nested-key",
        ),
        pytest.param(
            "---\nname: alpha\ndescription: Does a thing.\n? [a, b]\n: c\n---\n",
            "the header is not valid YAML: found unhashable key (line 4)",
            id="unhashable-key",
        ),
        pytest.param(
            "---\nname: alpha\ndescription: Does a \x07 thing.\n---\n",
            "the header is not valid YAML: unacceptable character #x0007: special characters are not "
            "allowed (line 3)",
            id="character-not-allowed",
        ),
    ],
)
def test_checks_skill_header(repo: Path, content: str, expected: str | None):
    write_skill(repo, "alpha", content=content)
    run_git(repo, "add", "-A")

    expected_problems = [Problem(".agents/skills/alpha/SKILL.md", expected)] if expected else []
    assert check_agent_skills.check_agent_skills(repo) == expected_problems


def test_describes_yaml_error_without_position_on_one_line():
    error = yaml.YAMLError("something\n  went wrong")

    assert check_agent_skills.describe_yaml_error(error, "name: alpha") == "something went wrong"


def test_reports_byte_order_mark(repo: Path):
    write_skill(repo, "alpha", content="\ufeff" + VALID_HEADER.format(name="alpha"))
    run_git(repo, "add", "-A")

    assert check_agent_skills.check_agent_skills(repo) == [
        Problem(
            ".agents/skills/alpha/SKILL.md",
            "starts with a byte order mark (BOM)",
            "save it as UTF-8 without a BOM",
        )
    ]


@pytest.mark.parametrize(
    ("problems", "expected_exit_code", "expected_output"),
    [
        pytest.param([], 0, "", id="no-problems"),
        pytest.param(
            [Problem("a/SKILL.md", "the header is broken")],
            1,
            "ERROR: 1 problem with agent skills:\n\n"
            "a/SKILL.md: the header is broken\n\n"
            "The steps to add, rename or remove a skill are in\n"
            "contributing-docs/33_agent_assisted_contribution.md#adding-a-skill-to-this-repository\n",
            id="one-problem-without-fix",
        ),
        pytest.param(
            [Problem("a", "missing", "ln -s x a"), Problem("b", "a file, not a symlink", "git rm b")],
            1,
            "ERROR: 2 problems with agent skills:\n\n"
            "a: missing\n"
            "    fix: ln -s x a\n"
            "b: a file, not a symlink\n"
            "    fix: git rm b\n\n"
            "The steps to add, rename or remove a skill are in\n"
            "contributing-docs/33_agent_assisted_contribution.md#adding-a-skill-to-this-repository\n",
            id="problems-with-fixes",
        ),
    ],
)
@mock.patch.object(check_agent_skills, "check_agent_skills", autospec=True)
def test_main_prints_problems_and_link_to_docs(
    mock_check, capsys, problems: list[Problem], expected_exit_code: int, expected_output: str
):
    mock_check.return_value = problems

    assert check_agent_skills.main() == expected_exit_code
    assert capsys.readouterr().out == expected_output


SKILL_WITH_PATHS = VALID_HEADER.format(name="alpha") + (
    "Edit `docs/guide.md`, then `docs/missing.md`.\n"  # line 7
    "Prose is not checked: docs/missing.md.\n"
    "Folders count: `docs`, `docs/`. Patterns and placeholders do not: `docs/*.md`, `docs/.../x.md`.\n"
    "```bash\n"
    "cat docs/missing.md\n"
    "```\n"
    "``` `docs/also-missing.md` ``` is inline code, not a fence.\n"  # line 13
    "A URL is not a path: `https://example.com/docs/missing.md`.\n"
)


def test_reports_untracked_path_in_inline_code(repo: Path):
    (repo / "docs").mkdir()
    (repo / "docs" / "guide.md").write_text("A guide.\n")
    write_skill(repo, "alpha", SKILL_WITH_PATHS)
    run_git(repo, "add", "-A")

    fix = "correct the path, or add it to UNTRACKED_PATHS_NAMED_ON_PURPOSE if the skill names it on purpose"
    assert check_agent_skills.check_agent_skills(repo) == [
        Problem(
            ".agents/skills/alpha/SKILL.md:7",
            "names docs/missing.md, which git does not track (it is missing, renamed or ignored)",
            fix,
        ),
        Problem(
            ".agents/skills/alpha/SKILL.md:13",
            "names docs/also-missing.md, which git does not track (it is missing, renamed or ignored)",
            fix,
        ),
    ]


def test_reports_path_that_git_ignores(repo: Path):
    # The file exists, but git ignores it, like a generated build fingerprint.
    (repo / "docs").mkdir()
    (repo / "docs" / "guide.md").write_text("A guide.\n")
    (repo / "docs" / ".gitignore").write_text("hash.txt\n")
    (repo / "docs" / "hash.txt").write_text("abc\n")
    write_skill(repo, "alpha", VALID_HEADER.format(name="alpha") + "Commit `docs/hash.txt`.\n")
    run_git(repo, "add", "-A")

    assert [problem.path for problem in check_agent_skills.check_agent_skills(repo)] == [
        ".agents/skills/alpha/SKILL.md:7"
    ]


def test_skips_paths_named_on_purpose(repo: Path):
    (repo / "docs").mkdir()
    (repo / "docs" / "guide.md").write_text("A guide.\n")
    write_skill(repo, "alpha", VALID_HEADER.format(name="alpha") + "Run in `docs/tmp/run` and `docs/tmp`.\n")
    run_git(repo, "add", "-A")

    with mock.patch.dict(check_agent_skills.UNTRACKED_PATHS_NAMED_ON_PURPOSE, {"docs/tmp": "a test folder"}):
        assert check_agent_skills.check_agent_skills(repo) == []
