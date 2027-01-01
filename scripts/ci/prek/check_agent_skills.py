#!/usr/bin/env python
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
"""
Check that every agent skill in ``.agents/skills`` can be loaded by the agents that use this repository.

A skill is the folder ``.agents/skills/<name>`` with a ``SKILL.md`` in it. Agents that only look in
``.claude/skills`` or ``.github/skills`` find it through a symlink ``<dir>/<name>`` that points to
``../../.agents/skills/<name>``, which ``.gitignore`` must not ignore. The hook reports, without
changing anything:

* a ``SKILL.md`` whose header has no ``description`` or a ``name`` other than its folder's,
* a skill without both symlinks, or with a symlink that is not one or points somewhere else,
* a symlink into ``.agents/skills`` left behind after its skill was removed or renamed,
* a symlink that ``.gitignore`` ignores, which ``git add`` would skip silently,
* a repository path in an inline code span of a skill's Markdown, such as
  ``providers/fab/README.rst``, that git does not track. Paths a skill names on purpose are
  listed in ``UNTRACKED_PATHS_NAMED_ON_PURPOSE``.

It reads what is staged in git rather than the files on disk, so the result is the same on every
machine and in CI. Contributors' own skills in ``.claude/skills`` and skill folders they have not
added yet are left alone, and so is a symlink that a checkout without symlink support wrote as a
plain file.
"""

from __future__ import annotations

import os
import re
import subprocess
import sys
import tempfile
from collections.abc import Hashable
from pathlib import Path
from typing import NamedTuple

import yaml
from common_prek_utils import AIRFLOW_ROOT_PATH, console, git_env_without_repo_overrides

SKILLS_DIR = ".agents/skills"
RELAY_DIRS = (".claude/skills", ".github/skills")
RELAY_TARGET_PREFIX = "../../.agents/skills/"
SYMLINK_MODE = "120000"
# A path followed by one of these is a pattern or a placeholder, not a file.
PLACEHOLDER_CHARS = "*<{$"
# Paths that skills name although git does not track them, and why. A path below one of these
# is allowed too.
UNTRACKED_PATHS_NAMED_ON_PURPOSE = {
    "dev/.perf-base": "the worktree that airflow-performance-harness creates",
    "docs/.latest-doc-only-change.txt": "relative to a provider folder",
    "docs/index.rst": "relative to a provider folder",
    "providers/fab/www-hash.txt": "named by upgrade-fab-provider to say it is git-ignored",
    "airflow-core/src/airflow/ui/public/i18n/locales/de/README.md": "the guide the German skill replaced",
}
DOCS_LINK = "contributing-docs/33_agent_assisted_contribution.md#adding-a-skill-to-this-repository"


class IndexEntry(NamedTuple):
    mode: str
    object_id: str


class Problem(NamedTuple):
    """One problem the hook reports: the path it is about, what is wrong, and how to fix it."""

    path: str
    message: str
    fix: str = ""


def read_index(root: Path) -> dict[str, IndexEntry]:
    """Return the staged entries under the skill and relay folders, keyed by path."""
    result = subprocess.run(
        ["git", "ls-files", "--stage", "-z", "--", SKILLS_DIR, *RELAY_DIRS],
        cwd=root,
        capture_output=True,
        check=True,
    )
    entries: dict[str, IndexEntry] = {}
    for record in result.stdout.decode().split("\0"):
        if not record:
            continue
        info, path = record.split("\t", 1)
        mode, object_id, _stage = info.split(" ")
        entries[path] = IndexEntry(mode, object_id)
    return entries


def read_blobs(root: Path, object_ids: set[str]) -> dict[str, bytes]:
    """Return the content of each git object, read with one ``git cat-file`` call."""
    result = subprocess.run(
        ["git", "cat-file", "--batch"],
        cwd=root,
        input="".join(f"{object_id}\n" for object_id in sorted(object_ids)).encode(),
        capture_output=True,
        check=True,
    )
    blobs: dict[str, bytes] = {}
    output = result.stdout
    position = 0
    while position < len(output):
        header_end = output.index(b"\n", position)
        object_id, _type, size = output[position:header_end].decode().split(" ")
        content_start = header_end + 1
        blobs[object_id] = output[content_start : content_start + int(size)]
        # Each object's content is followed by a newline that is not part of it.
        position = content_start + int(size) + 1
    return blobs


def read_staged_gitignore(root: Path) -> str:
    result = subprocess.run(
        ["git", "show", ":.gitignore"], cwd=root, capture_output=True, text=True, check=False
    )
    return result.stdout


def find_paths_ignored_by_repo(gitignore: str, paths: list[str]) -> set[str]:
    """
    Return the paths that the repository's ``.gitignore`` ignores.

    The rules are evaluated in an empty repository so that a contributor's global excludes file
    and ``.git/info/exclude`` cannot change the result. A global ``.claude/`` rule, for example,
    hides every rule of the repository's ``.gitignore`` below ``.claude``.
    """
    env = git_env_without_repo_overrides()
    with tempfile.TemporaryDirectory() as empty_repo:
        # An empty --template keeps the user's init.templateDir, which may hold an info/exclude, out.
        subprocess.run(["git", "init", "-q", "--template=", empty_repo], env=env, check=True)
        Path(empty_repo, ".gitignore").write_text(gitignore)
        result = subprocess.run(
            ["git", "-c", f"core.excludesFile={os.devnull}", "check-ignore", "--no-index", "-z", "--stdin"],
            cwd=empty_repo,
            env=env,
            input="".join(f"{path}\0" for path in paths),
            capture_output=True,
            text=True,
            check=False,
        )
    # check-ignore exits 1 when no path is ignored; anything above 1 is a real failure.
    if result.returncode > 1:
        raise RuntimeError(f"git check-ignore failed:\n{result.stderr}")
    return {path for path in result.stdout.split("\0") if path}


class UniqueKeyLoader(yaml.SafeLoader):
    """
    A safe YAML loader that rejects a key given twice in one mapping.

    PyYAML keeps the last value of a repeated key without a warning, while other YAML parsers
    reject the whole document, so an agent could fail to load a header that PyYAML accepts.
    """

    def construct_mapping(self, node, deep=False):
        keys = set()
        for key_node, _ in node.value:
            key = self.construct_object(key_node, deep=deep)
            # An unhashable key is left to the base class, which rejects it with its own error.
            if isinstance(key, Hashable):
                if key in keys:
                    raise yaml.constructor.ConstructorError(
                        problem=f"found key {key!r} more than once", problem_mark=key_node.start_mark
                    )
                keys.add(key)
        return super().construct_mapping(node, deep=deep)


def describe_yaml_error(error: yaml.YAMLError, header: str) -> str:
    """Describe a YAML error in the header on one line, with its line number in ``SKILL.md``."""
    # PyYAML counts the lines of the header from 0, and the header starts on line 2 of the file.
    if isinstance(error, yaml.reader.ReaderError):
        problem = str(error).splitlines()[0]
        line = header.count("\n", 0, error.position) + 2
        return f"{problem} (line {line})"
    if isinstance(error, yaml.MarkedYAMLError) and error.problem and error.problem_mark:
        return f"{error.problem} (line {error.problem_mark.line + 2})"
    return " ".join(str(error).split())


def read_skill_header(skill_md: str, content: str) -> tuple[dict | None, list[Problem]]:
    """Return the YAML header at the top of ``SKILL.md``, or the problem that prevents reading it."""
    if content.startswith("\ufeff"):
        return None, [
            Problem(skill_md, "starts with a byte order mark (BOM)", "save it as UTF-8 without a BOM")
        ]
    lines = content.splitlines()
    if not lines or lines[0].rstrip() != "---":
        return None, [Problem(skill_md, "must start with a `---` line that opens the header")]
    try:
        header_end = next(i for i, line in enumerate(lines[1:], start=1) if line.rstrip() == "---")
    except StopIteration:
        return None, [Problem(skill_md, "has no `---` line that closes the header")]
    header_text = "\n".join(lines[1:header_end])
    try:
        header = yaml.load(header_text, Loader=UniqueKeyLoader)
    except yaml.YAMLError as error:
        return None, [
            Problem(skill_md, f"the header is not valid YAML: {describe_yaml_error(error, header_text)}")
        ]
    if not isinstance(header, dict):
        return None, [Problem(skill_md, "the header is not a set of `key: value` fields")]
    return header, []


def check_header_fields(skill_md: str, header: dict) -> list[Problem]:
    """Check the header fields that agents need to list and load the skill; other fields are allowed."""
    name = Path(skill_md).parent.name
    problems = []
    if header.get("name") != name:
        problems.append(Problem(skill_md, f"the header must have `name: {name}`, the name of its folder"))
    description = header.get("description")
    if not isinstance(description, str) or not description.strip():
        problems.append(
            Problem(
                skill_md,
                "the header must have a `description` that says what the skill does and when to use it",
            )
        )
    return problems


def check_skill_header(skill_md: str, content: str) -> list[Problem]:
    header, problems = read_skill_header(skill_md, content)
    if header is None:
        return problems
    return check_header_fields(skill_md, header)


def check_relays(
    index: dict[str, IndexEntry], blobs: dict[str, bytes], skill_names: list[str]
) -> list[Problem]:
    """Check each skill's relay symlinks, and that no relay points to a skill that is gone."""
    problems = []
    for relay_dir in RELAY_DIRS:
        for name in skill_names:
            relay = f"{relay_dir}/{name}"
            target = RELAY_TARGET_PREFIX + name
            create = f"ln -s {target} {relay} && git add {relay}"
            # `git add` of the new symlink also unstages whatever was at its path before. `git rm`
            # would not work here: it refuses a path staged but not committed, and it deletes the
            # relay folder when the path was the last entry in it.
            replace = f"rm -rf {relay} && {create}"
            entry = index.get(relay)
            if entry is None:
                if any(path.startswith(f"{relay}/") for path in index):
                    problems.append(Problem(relay, "a folder, not a symlink", replace))
                else:
                    problems.append(Problem(relay, "missing", create))
            elif entry.mode != SYMLINK_MODE:
                problems.append(Problem(relay, "a file, not a symlink", replace))
            elif (actual := blobs[entry.object_id].decode()) != target:
                problems.append(Problem(relay, f"points to {actual}, not {target}", replace))

        for path, entry in sorted(index.items()):
            parent, _, name = path.rpartition("/")
            if parent != relay_dir or name in skill_names or entry.mode != SYMLINK_MODE:
                continue
            actual = blobs[entry.object_id].decode()
            if actual.startswith(RELAY_TARGET_PREFIX):
                problems.append(
                    Problem(
                        path,
                        f"points to {actual}, but there is no skill {SKILLS_DIR}/{name}",
                        f"git rm -f {path}, or rename it to the name of its skill",
                    )
                )
    return problems


def read_tracked_paths(root: Path) -> set[str]:
    """Return every path staged in git, and every folder above one, across the whole repository."""
    result = subprocess.run(["git", "ls-files", "-z"], cwd=root, capture_output=True, check=True)
    paths = set()
    for path in result.stdout.decode().split("\0"):
        parts = path.split("/")
        paths.update("/".join(parts[:i]) for i in range(1, len(parts) + 1) if path)
    return paths


def repo_path_pattern(tracked: set[str]) -> re.Pattern[str]:
    """Match a path that starts with a top-level folder, unless a pattern character follows it."""
    top_dirs = sorted({path.split("/", 1)[0] for path in tracked if "/" in path}, key=len, reverse=True)
    return re.compile(
        rf"(?<![\w./-])((?:{'|'.join(map(re.escape, top_dirs))})/[\w./-]*[\w-])"
        rf"(?![\w./-]*[{re.escape(PLACEHOLDER_CHARS)}])"
    )


def inline_code(content: str):
    """
    Yield ``(line number, code)`` for each inline code span outside code blocks.

    Code blocks are skipped: besides commands they hold prompt templates, whose prose has words
    like ``docs/metadata`` that are not paths.
    """
    fence = ""
    for number, line in enumerate(content.splitlines(), start=1):
        marker = re.match(r" {0,3}(`{3,}|~{3,})(.*)", line)
        if fence:
            # A fence closes on a line of only the same character, at least as many of them.
            if marker and marker[1][0] == fence[0] and len(marker[1]) >= len(fence) and not marker[2].strip():
                fence = ""
            continue
        # A backtick fence has no backtick after it, so a line like ``` `x` ``` is inline code.
        if marker and not (marker[1][0] == "`" and "`" in marker[2]):
            fence = marker[1]
            continue
        for span in re.findall(r"(`+)(.+?)(?<!`)\1(?!`)", line):
            yield number, span[1].strip()


def is_named_on_purpose(name: str) -> bool:
    return any(name == path or name.startswith(f"{path}/") for path in UNTRACKED_PATHS_NAMED_ON_PURPOSE)


def check_repo_paths(path: str, content: str, tracked: set[str], pattern: re.Pattern[str]) -> list[Problem]:
    """
    Report each repository path in a skill's inline code that git does not track.

    Placeholders like ``java-sdk/.../Client.kt`` are left alone.
    """
    problems = []
    for number, code in inline_code(content):
        for name in dict.fromkeys(match.group(1) for match in pattern.finditer(code)):
            if "..." in name or name in tracked or is_named_on_purpose(name):
                continue
            problem = Problem(
                f"{path}:{number}",
                f"names {name}, which git does not track (it is missing, renamed or ignored)",
                "correct the path, or add it to UNTRACKED_PATHS_NAMED_ON_PURPOSE if the skill names it on purpose",
            )
            if problem not in problems:
                problems.append(problem)
    return problems


def check_agent_skills(root: Path) -> list[Problem]:
    index = read_index(root)
    skill_mds = sorted(
        path
        for path in index
        if path.startswith(f"{SKILLS_DIR}/") and path.endswith("/SKILL.md") and path.count("/") == 3
    )
    skill_names = [Path(path).parent.name for path in skill_mds]
    skill_docs = sorted(
        path for path, entry in index.items() if path.startswith(f"{SKILLS_DIR}/") and path.endswith(".md")
    )
    blobs = read_blobs(
        root,
        {index[path].object_id for path in skill_mds + skill_docs}
        | {entry.object_id for entry in index.values() if entry.mode == SYMLINK_MODE},
    )

    problems = []
    for skill_md in skill_mds:
        problems += check_skill_header(skill_md, blobs[index[skill_md].object_id].decode(errors="replace"))
    # Reported before the relays, because `git add` skips an ignored relay until this is fixed.
    ignored = find_paths_ignored_by_repo(
        read_staged_gitignore(root),
        [f"{relay_dir}/{name}" for relay_dir in RELAY_DIRS for name in skill_names],
    )
    for relay in sorted(ignored):
        problems.append(
            Problem(
                ".gitignore",
                f"ignores {relay}, so `git add` skips it",
                f"add !{relay} to .gitignore, below the rule that ignores it",
            )
        )
    problems += check_relays(index, blobs, skill_names)
    tracked = read_tracked_paths(root)
    pattern = repo_path_pattern(tracked)
    for path in skill_docs:
        content = blobs[index[path].object_id].decode(errors="replace")
        problems += check_repo_paths(path, content, tracked, pattern)
    return problems


def format_problems(problems: list[Problem]) -> str:
    count = f"{len(problems)} problem{'' if len(problems) == 1 else 's'}"
    lines = [f"ERROR: {count} with agent skills:", ""]
    for problem in problems:
        lines.append(f"{problem.path}: {problem.message}")
        if problem.fix:
            lines.append(f"    fix: {problem.fix}")
    lines += ["", f"The steps to add, rename or remove a skill are in\n{DOCS_LINK}"]
    return "\n".join(lines)


def main() -> int:
    problems = check_agent_skills(AIRFLOW_ROOT_PATH)
    if not problems:
        return 0
    console.print(format_problems(problems), markup=False, highlight=False)
    return 1


if __name__ == "__main__":
    sys.exit(main())
