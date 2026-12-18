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

import pytest
from eval_harness import hashing, subjects, suites
from eval_harness.exceptions import EvalSetupError

CASE = "- description: case\n  vars:\n    request: do it\n"


def find_unrequired_properties(schema, path="$"):
    """Yield every object property its schema does not require; Codex structured output needs all."""
    if isinstance(schema, dict):
        properties = schema.get("properties") or {}
        for name in sorted(set(properties) - set(schema.get("required", []))):
            yield f"{path}.{name}"
        for name, child in properties.items():
            yield from find_unrequired_properties(child, f"{path}.{name}")
        if "items" in schema:
            yield from find_unrequired_properties(schema["items"], f"{path}[]")


@pytest.mark.parametrize(
    "schema_file",
    sorted(subjects.SUITES_DIR.rglob("schema.json")),
    ids=lambda path: path.parent.name,
)
def test_suite_schema_requires_every_property(schema_file):
    assert list(find_unrequired_properties(json.loads(schema_file.read_text()))) == []


def test_plan_runs_groups_cases_by_their_exclude_list(make_suite):
    case = suites.Case
    cases = [
        case({"description": "a"}, 1),
        case({"description": "b"}, 2, ("x",)),
        case({"description": "c"}, 3),
    ]

    runs = suites.plan_runs(make_suite(cases=cases), [])

    assert [([c.test["description"] for c in run.cases], run.exclude_files) for run in runs] == [
        (["a", "c"], ()),
        (["b"], ("x",)),
    ]


def test_load_cases_keeps_the_engine_keys_out_of_the_promptfoo_test(source_repo):
    directory = source_repo.write_cases(
        "- description: case\n"
        "  exclude_files: [docs/answer.json]\n"
        "  vars:\n"
        "    request: 'Translate {{count, number}}'\n"
        "  assert:\n"
        "    - type: contains\n"
        "      value: '{{count}}'\n",
    )

    (case,) = suites.load_cases("agents-md", directory, source_repo.sha)

    assert case.exclude_files == ("docs/answer.json",)
    assert case.number == 1
    assert case.test == {
        "description": "case",
        "metadata": {"skill_eval_case": 1},
        "vars": {"request": "{% raw %}Translate {{count, number}}{% endraw %}"},
        "assert": [{"type": "contains", "value": "{% raw %}{{count}}{% endraw %}"}],
    }


@pytest.mark.parametrize(
    ("text", "match"),
    [
        pytest.param("", "has no cases", id="empty"),
        pytest.param("- description: case\n", "needs vars.request", id="no-request"),
        pytest.param(
            "- description: case\n  vars:\n    request: ' '\n", "needs vars.request", id="blank-request"
        ),
        pytest.param(CASE + "  exclude_files: docs/answer.json\n", "must be a list", id="exclude-not-list"),
        pytest.param(
            CASE + "  exclude_files: [docs/answer.json, docs/typo.json]\n",
            "'docs/typo.json' matches no file",
            id="exclude-typo-beside-a-match",
        ),
        pytest.param(
            CASE + "  exclude_files: ['**/SKILL.md']\n",
            r"matches guidance \(\.agents/skills/demo/SKILL\.md",
            id="guidance",
        ),
        pytest.param(
            CASE + "  assert:\n    - type: skill-used\n      value: demo\n",
            "remove the skill-used check",
            id="skill-used",
        ),
        pytest.param(
            CASE + "  assert:\n    - type: not-skill-used\n      value: demo\n",
            "remove the not-skill-used check",
            id="not-skill-used",
        ),
        pytest.param(
            CASE + "  metadata:\n    skill_eval_case: 7\n",
            "metadata.skill_eval_case is set by the harness",
            id="reserved-metadata-key",
        ),
    ],
)
def test_load_cases_rejects_a_case_the_engine_cannot_run(source_repo, text, match):
    directory = source_repo.write_cases(text)

    with pytest.raises(EvalSetupError, match=match):
        suites.load_cases("agents-md", directory, source_repo.sha)


def test_find_schema_file_prefers_the_suite_folder_over_its_group(tmp_path):
    suite = tmp_path / "group" / "inner" / "suite"
    suite.mkdir(parents=True)
    (tmp_path / "group" / "schema.json").write_text("{}")

    assert suites.find_schema_file(suite, tmp_path) == tmp_path / "group" / "schema.json"
    (suite / "schema.json").write_text("{}")
    assert suites.find_schema_file(suite, tmp_path) == suite / "schema.json"


def test_find_schema_file_ignores_a_schema_outside_the_suites(tmp_path):
    suites_dir = tmp_path / "suites"
    (suites_dir / "agents-md").mkdir(parents=True)
    (tmp_path / "schema.json").write_text("{}")

    with pytest.raises(EvalSetupError, match="agents-md: no schema.json"):
        suites.find_schema_file(suites_dir / "agents-md", suites_dir)


def test_load_suite_takes_the_hash_when_it_reads_the_cases(source_repo):
    suite = suites.load_suite(source_repo.suites / "demo", source_repo.suites, source_repo.sha)

    assert suite.skill == "demo"
    assert suite.subject == [".agents/skills/demo", ".claude/skills/demo", ".github/skills/demo"]
    assert suite.output_schema == json.loads((source_repo.suites / "demo" / "schema.json").read_text())
    (source_repo.path / ".agents/skills/demo/SKILL.md").write_text("edited during the run\n")
    assert suite.content_hash != hashing.compute_suite_hash(
        source_repo.suites / "demo", source_repo.suites, source_repo.path, hashing.RUN_VERSION
    )


def record_hashes(source_repo):
    for directory in subjects.find_suite_dirs(source_repo.suites):
        hashing.write_recorded_hash(
            hashing.compute_suite_hash(directory, source_repo.suites, source_repo.path, hashing.RUN_VERSION),
            directory / hashing.HASH_FILE_NAME,
        )


@pytest.mark.parametrize(
    ("selected", "chosen"),
    [
        pytest.param(None, ["demo"], id="due"),
        pytest.param("agents-md", ["agents-md"], id="name"),
        pytest.param("all", ["agents-md", "demo"], id="all"),
    ],
)
def test_select_suites(source_repo, selected, chosen):
    record_hashes(source_repo)
    (source_repo.path / ".agents/skills/demo/SKILL.md").write_text("changed\n")

    dirs, others = suites.select_suites(source_repo.suites, selected)

    assert [d.name for d in dirs] == chosen
    assert others == sorted({"agents-md", "demo"} - set(chosen))


def test_select_suites_runs_every_suite_of_a_group(tmp_path):
    for name in ("tr/locales/xx", "tr/locales/yy", "trx"):
        (tmp_path / name).mkdir(parents=True)
        (tmp_path / name / "cases.yaml").write_text(CASE)

    dirs, others = suites.select_suites(tmp_path, "tr")

    assert dirs == [tmp_path / "tr/locales/xx", tmp_path / "tr/locales/yy"]
    assert others == ["trx"]


def test_select_suites_rejects_an_unknown_name(source_repo):
    with pytest.raises(EvalSetupError, match="SUITE='nope' not found; available: agents-md, demo, all"):
        suites.select_suites(source_repo.suites, "nope")
