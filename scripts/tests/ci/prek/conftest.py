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

import json
import subprocess
import textwrap
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml
from ci.prek import lang_sdk_compat_matrix as matrix
from eval_harness import repo, runtimes, subjects, suites


@pytest.fixture
def write_python_file(tmp_path):
    """Factory fixture: write dedented Python code to a temp .py file and return its Path."""

    def _write(code: str) -> Path:
        path = tmp_path / "code.py"
        path.write_text(textwrap.dedent(code))
        return path

    return _write


@pytest.fixture
def write_text_file(tmp_path):
    """Factory fixture: write text content to a temp file and return its Path."""

    def _write(content: str) -> Path:
        path = tmp_path / "content.txt"
        path.write_text(content)
        return path

    return _write


@pytest.fixture
def write_workflow_file(tmp_path):
    """Factory fixture: write a workflow dict as YAML to a temp file and return its Path."""

    def _write(content: dict) -> Path:
        path = tmp_path / "workflow.yml"
        path.write_text(yaml.dump(content))
        return path

    return _write


@pytest.fixture
def create_provider_tree(tmp_path):
    """Factory fixture: create a directory tree with provider.yaml and return a file path inside it."""

    def _create(relative_path: str) -> Path:
        provider_dir = tmp_path / relative_path
        provider_dir.mkdir(parents=True, exist_ok=True)
        (provider_dir / "provider.yaml").touch()
        hooks_dir = provider_dir / "hooks"
        hooks_dir.mkdir(exist_ok=True)
        test_file = hooks_dir / "hook.py"
        test_file.touch()
        return test_file

    return _create


@pytest.fixture
def capabilities_entry():
    """Factory fixture: one dimension entry of a ``capabilities.yaml`` manifest."""

    def _entry(
        supported: bool, since: str | None = None, sdk_version: str | None = None, note: str = ""
    ) -> dict:
        return {"supported": supported, "since": since, "sdk_version": sdk_version, "note": note}

    return _entry


@pytest.fixture
def capabilities_doc(capabilities_entry):
    """Factory fixture: a fully-populated, valid capabilities document for an SDK."""

    def _doc(sdk_id: str = "go", **overrides) -> dict:
        doc = {
            "sdk": sdk_id,
            "supervisor_schema_version": "2026-06-16",
            "min_airflow_version": "3.3",
            "states": {state: capabilities_entry(True, since="3.3") for state, _ in matrix.STATE_DIMENSIONS},
            "capabilities": {
                cap.name: {mode: capabilities_entry(True, since="3.3") for mode in matrix.AUTHORING_MODES}
                if cap.name in matrix.SHARED_CAPABILITY_NAMES
                else capabilities_entry(True, since="3.3")
                for cap in matrix.CAPABILITY_DIMENSIONS
            },
        }
        doc.update(overrides)
        return doc

    return _doc


@pytest.fixture
def capabilities_doc_without_dag_definition(capabilities_doc, capabilities_entry):
    """Factory fixture: a valid document for an SDK that does not define Dags in its own language."""

    def _doc(sdk_id: str = "go") -> dict:
        doc = capabilities_doc(sdk_id)
        doc["capabilities"][matrix.DAG_DEFINITION_GATE] = capabilities_entry(False)
        for row in matrix.build_matrix_parts().dag_definition.groups[0].rows:
            if not row.gated:
                continue
            if row.name in matrix.SHARED_CAPABILITY_NAMES:
                doc["capabilities"][row.name][matrix.DAG_DEFINITION_MODE] = capabilities_entry(False)
            else:
                doc["capabilities"][row.name] = capabilities_entry(False)
        return doc

    return _doc


# Shared by the skill-eval tests (test_eval*.py, test_check_eval_hash.py).
EVAL_SCHEMA = {"type": "object", "required": ["answer"], "properties": {"answer": {"type": "string"}}}
EVAL_CASE = "- description: case\n  vars:\n    request: do it\n"
EVAL_SKILL = ".agents/skills/demo"


@pytest.fixture
def make_suite():
    """Return a factory for a ``Suite`` with defaults, for code that only reads its fields."""

    def make(name="agents-md", skill=None, cases=(), directory=Path("/suites/agents-md")):
        return suites.Suite(
            name=name,
            directory=directory,
            subject=["AGENTS.md"] if skill is None else [f".agents/skills/{skill}"],
            skill=skill,
            output_schema=EVAL_SCHEMA,
            cases=list(cases),
            content_hash="hash",
        )

    return make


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


@pytest.fixture
def source_repo(monkeypatch, tmp_path):
    """A repo with guidance at several levels, skill links, two suites and an export-ignored folder."""
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", str(tmp_path / "gitconfig"))
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    root = tmp_path / "repo"

    def git(*args):
        return subprocess.run(
            ["git", "-C", str(root), *args], check=True, capture_output=True, text=True
        ).stdout.strip()

    files = {
        "AGENTS.md": "main guidance\n",
        "providers/AGENTS.md": "provider guidance\n",
        ".agents/skills/demo/SKILL.md": "main skill\n",
        ".agents/skills/demo/run.sh": "#!/bin/sh\n",
        ".agents/skills/other/SKILL.md": "other skill\n",
        "dev/skill-evals/suites/agents-md/cases.yaml": EVAL_CASE,
        "dev/skill-evals/suites/agents-md/schema.json": json.dumps(EVAL_SCHEMA),
        "dev/skill-evals/suites/demo/cases.yaml": EVAL_CASE,
        "dev/skill-evals/suites/demo/schema.json": json.dumps(EVAL_SCHEMA),
        "dev/other.py": "kept\n",
        "docs/rules.md": "full rules\n",
        "docs/answer.json": '{"answer": "42"}\n',
        ".gitattributes": "docs export-ignore\n",
        ".gitignore": "*.tmp\n",
    }
    for name, content in files.items():
        (root / name).parent.mkdir(parents=True, exist_ok=True)
        (root / name).write_text(content)
    (root / ".agents/skills/demo/run.sh").chmod(0o755)
    for folder in (".claude/skills", ".github/skills"):
        (root / folder).mkdir(parents=True)
        (root / folder / "demo").symlink_to("../../.agents/skills/demo")
    git("init", "--quiet")
    git("add", "-A")
    git("-c", "user.name=t", "-c", "user.email=t@example.com", "commit", "--quiet", "-m", "init")
    monkeypatch.setattr(repo, "REPO_ROOT", root)
    suites_dir = root / "dev/skill-evals/suites"
    monkeypatch.setattr(subjects, "SUITES_DIR", suites_dir)

    def write_cases(text, suite="agents-md"):
        (suites_dir / suite / "cases.yaml").write_text(text)
        return suites_dir / suite

    return SimpleNamespace(
        path=root, sha=git("rev-parse", "HEAD"), suites=suites_dir, case=EVAL_CASE, write_cases=write_cases
    )


@pytest.fixture
def suites_repo(tmp_path):
    """A git repo with AGENTS.md, dev/AGENTS.md, a skill ``demo`` with two locale guides, and a suite for each.

    Suites: ``agents-md``, ``dev/agents-md``, and ``demo/locales/xx`` and
    ``demo/locales/yy`` in the group ``demo``, whose ``schema.json`` both share.
    """
    root = tmp_path / "repo"
    (root / EVAL_SKILL / "locales").mkdir(parents=True)
    (root / "AGENTS.md").write_text("golden rule\n")
    (root / "dev").mkdir()
    (root / "dev" / "AGENTS.md").write_text("dev rules\n")
    (root / EVAL_SKILL / "SKILL.md").write_text("skill body\n")
    for locale in ("xx", "yy"):
        (root / EVAL_SKILL / "locales" / f"{locale}.md").write_text(f"{locale} rules\n")
    suites = root / "suites"
    for name in ("agents-md", "dev/agents-md", "demo/locales/xx", "demo/locales/yy"):
        suite = suites / name
        suite.mkdir(parents=True)
        (suite / "cases.yaml").write_text("- description: case\n")
    (suites / "demo" / "schema.json").write_text('{"type": "object", "required": []}\n')
    (root / ".claude" / "skills").mkdir(parents=True)
    (root / ".claude" / "skills" / "demo").symlink_to("../../.agents/skills/demo")
    subprocess.run(["git", "init", "--quiet", str(root)], check=True)
    subprocess.run(["git", "-C", str(root), "add", "-A"], check=True)
    return SimpleNamespace(
        root=root,
        suites=suites,
        agents_md=suites / "agents-md",
        dev=suites / "dev/agents-md",
        xx=suites / "demo/locales/xx",
    )
