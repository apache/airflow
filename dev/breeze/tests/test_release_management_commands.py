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

import os
import subprocess
from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import pytest
from click.testing import CliRunner

from airflow_breeze import global_constants
from airflow_breeze.commands import release_management_commands
from airflow_breeze.commands.main_command import main
from airflow_breeze.commands.release_management_commands import (
    KEEP_EXPLICIT_NONE_FIELDS,
    _build_local_build_image,
    _ensure_default_python_for_reproducible_client,
    _insert_after_model_dump,
    _is_initial_provider_release,
    _should_include_provider_in_issue,
    find_linked_issue_numbers,
    get_linked_issues,
    get_logins_to_mention,
    get_package_version_possibly_from_stable_txt,
    get_prs_for_package,
    get_prs_from_git_log_for_new_provider,
    get_rc_suffix_from_published_version,
    get_suffix_from_package_in_dist,
    get_versions_from_packages_file,
    is_package_in_dist,
    publish_docs_to_s3,
)
from airflow_breeze.commands.release_management_group import release_management_group
from airflow_breeze.global_constants import DEFAULT_PYTHON_MAJOR_MINOR_VERSION
from airflow_breeze.params.shell_params import ShellParams
from airflow_breeze.utils import publish_docs_to_s3 as s3_publisher, shared_options
from airflow_breeze.utils.confirm import Answer
from airflow_breeze.utils.path_utils import (
    SCRIPTS_CI_DOCKER_COMPOSE_LOCAL_YAML_PATH,
    SCRIPTS_CI_DOCKER_COMPOSE_MOUNT_UV_LOCK_PATH,
)
from airflow_breeze.utils.publish_docs_to_s3 import S3DocsPublish


@mock.patch("airflow_breeze.commands.release_management_commands.execute_command_in_shell", autospec=True)
def test_generate_constraints_uses_container_lockfile(mock_execute):
    shell_params = ShellParams(airflow_constraints_mode="constraints-no-providers")
    assert str(SCRIPTS_CI_DOCKER_COMPOSE_MOUNT_UV_LOCK_PATH) in shell_params.compose_file.split(os.pathsep)
    mock_execute.return_value.returncode = 0

    release_management_commands.run_generate_constraints(shell_params, output=None)

    container_params = mock_execute.call_args.args[0]
    compose_files = container_params.compose_file.split(os.pathsep)
    assert str(SCRIPTS_CI_DOCKER_COMPOSE_MOUNT_UV_LOCK_PATH) not in compose_files
    assert str(SCRIPTS_CI_DOCKER_COMPOSE_LOCAL_YAML_PATH) in compose_files


@pytest.mark.parametrize(
    ("provider_yaml_dict", "expected"),
    [
        ({"versions": ["0.1.0"]}, True),
        ({"versions": ["2.1.0", "2.0.0"]}, False),
        ({"versions": []}, False),
        (None, False),
    ],
)
def test_is_initial_provider_release(provider_yaml_dict: dict | None, expected: bool):
    assert _is_initial_provider_release(provider_yaml_dict) is expected


@pytest.mark.parametrize(
    ("provider_yaml_dict", "prs_for_current_release", "prs_after_exclusions", "expected"),
    [
        ({"versions": ["0.1.0"]}, [12345], [12345], True),
        ({"versions": ["0.1.0"]}, [], [], True),
        ({"versions": ["0.2.0", "0.1.0"]}, [], [], False),
        ({"versions": ["0.1.0"]}, [12345], [], False),
    ],
)
def test_should_include_provider_in_issue(
    provider_yaml_dict: dict | None,
    prs_for_current_release: list[int],
    prs_after_exclusions: list[int],
    expected: bool,
):
    assert (
        _should_include_provider_in_issue(
            provider_yaml_dict=provider_yaml_dict,
            prs_for_current_release=prs_for_current_release,
            prs_after_exclusions=prs_after_exclusions,
        )
        is expected
    )


def test_get_prs_from_git_log_for_new_provider(monkeypatch):
    git_output = (
        # Release-management commits must be skipped (release-process noise).
        "Prepare provider documentation 2026-06-16 (#68642)\n"
        "Bump `clickhouse-connect>=1.3.0` (#68400)\n"
        "docs: clarify when to use custom `handler` (#68345)\n"
        "Prepare providers release 2026-06-08 (#68203)\n"
        # A real provider PR whose title merely starts with "Prepare" must NOT be filtered.
        "Prepare bteq command with subprocess arg list (#67999)\n"
        "Add ClickHouse Provider (#67080)\n"
        # A duplicate PR reference must be collected only once.
        "Add ClickHouse Provider (#67080)\n"
        # A commit without a PR reference must be ignored.
        "Initial scaffolding commit"
    )
    monkeypatch.setattr(
        "airflow_breeze.commands.release_management_commands.get_provider_details",
        lambda provider_id: SimpleNamespace(root_provider_path=Path("/repo/providers/clickhousedb")),
    )
    monkeypatch.setattr(
        "airflow_breeze.commands.release_management_commands.run_command",
        lambda *args, **kwargs: SimpleNamespace(returncode=0, stdout=git_output, stderr=""),
    )

    prs = get_prs_from_git_log_for_new_provider("clickhousedb")

    assert prs == [68400, 68345, 67999, 67080]


@pytest.mark.parametrize(
    "commented_out_marker",
    [
        ".. Below changes are excluded from the changelog. Move them to",
        ".. Review and move the new changes to one of the sections above:",
    ],
)
def test_get_prs_for_package_extracts_multiple_prs_per_line(
    tmp_path: Path, monkeypatch, commented_out_marker: str
):
    changelog = tmp_path / "changelog.rst"
    changelog.write_text(
        "\n".join(
            [
                "1.15.0",
                "......",
                "",
                "Features",
                "~~~~~~~~",
                "",
                "* ``Add Kafka Event Producer publishing DagRun and TaskInstance state-change events (#68082, #70014)``",
                "* ``Add Amazon MSK IAM (OAUTHBEARER) support to Apache Kafka provider (#69427)``",
                "",
                commented_out_marker,
                "",
                "   * ``Release prep commit (#99999)``",
                "",
                "1.14.0",
                "......",
            ]
        )
    )
    monkeypatch.setattr(
        "airflow_breeze.commands.release_management_commands.get_provider_details",
        lambda provider_id: SimpleNamespace(changelog_path=changelog),
    )

    prs = get_prs_for_package("apache.kafka", current_release_version="1.15.0")

    assert prs == [68082, 70014, 69427]


@mock.patch("github.Github", autospec=True)
def test_generate_issue_content_providers_excludes_commented_out_pr_only_from_its_own_provider(
    mock_github, tmp_path: Path, monkeypatch
):
    changelogs = {
        "google": [
            "1.1.0",
            ".....",
            "",
            "* ``Google change (#11111)``",
            "",
            ".. Review and move the new changes to one of the sections above:",
            "   * ``Change in two providers (#22222)``",
            "",
        ],
        "openlineage": ["1.1.0", ".....", "", "* ``Change in two providers (#22222)``", ""],
    }
    for provider_id, lines in changelogs.items():
        (tmp_path / f"{provider_id}.rst").write_text("\n".join(lines))
    monkeypatch.setattr(
        release_management_commands,
        "get_provider_distributions_metadata",
        lambda: {
            provider_id: {
                "versions": ["1.1.0", "1.0.0"],
                "package-name": f"apache-airflow-providers-{provider_id}",
            }
            for provider_id in changelogs
        },
    )
    monkeypatch.setattr(
        release_management_commands,
        "get_provider_details",
        lambda provider_id: SimpleNamespace(changelog_path=tmp_path / f"{provider_id}.rst"),
    )
    monkeypatch.setattr(release_management_commands, "retrieve_github_token", lambda *args, **kwargs: "token")
    monkeypatch.setattr(release_management_commands, "user_confirm", lambda *args, **kwargs: Answer.NO)
    mock_github.return_value.get_repo.return_value.get_pull.side_effect = lambda number: SimpleNamespace(
        number=number,
        title=f"PR {number}",
        html_url=f"https://github.com/apache/airflow/pull/{number}",
        body=None,
        user=SimpleNamespace(login="author"),
    )
    output_file = tmp_path / "issue.md"

    release_management_commands.generate_issue_content_providers.callback(
        disable_progress=True,
        excluded_pr_list="",
        github_token="token",
        only_available_in_dist=False,
        output_file=output_file,
        packages_file=None,
        provider_distributions=["google", "openlineage"],
    )

    _, google_section, openlineage_section = output_file.read_text().split("## Provider ")
    assert "(#11111)" in google_section
    assert "(#22222)" not in google_section
    assert "(#22222)" in openlineage_section


@mock.patch("github.Github", autospec=True)
def test_generate_issue_content_providers_takes_rc_from_packages_file_and_skips_bots(
    mock_github, tmp_path: Path, monkeypatch
):
    for provider_id in ("google", "openlineage"):
        (tmp_path / f"{provider_id}.rst").write_text(
            "\n".join(["1.1.0", ".....", "", f"* ``{provider_id} change (#1{len(provider_id)})``", ""])
        )
    monkeypatch.setattr(
        release_management_commands,
        "get_provider_distributions_metadata",
        lambda: {
            provider_id: {
                "versions": ["1.1.0", "1.0.0"],
                "package-name": f"apache-airflow-providers-{provider_id}",
            }
            for provider_id in ("google", "openlineage")
        },
    )
    monkeypatch.setattr(
        release_management_commands,
        "get_provider_details",
        lambda provider_id: SimpleNamespace(changelog_path=tmp_path / f"{provider_id}.rst"),
    )
    monkeypatch.setattr(release_management_commands, "retrieve_github_token", lambda *args, **kwargs: "token")
    monkeypatch.setattr(release_management_commands, "user_confirm", lambda *args, **kwargs: Answer.NO)
    mock_github.return_value.get_repo.return_value.get_pull.side_effect = lambda number: SimpleNamespace(
        number=number,
        title=f"PR {number}",
        html_url=f"https://github.com/apache/airflow/pull/{number}",
        body=None,
        user=SimpleNamespace(login="github-actions[bot]"),
    )
    monkeypatch.setattr(
        release_management_commands,
        "get_linked_issues",
        lambda repo, pr: [
            SimpleNamespace(
                number=number,
                html_url=f"https://github.com/apache/airflow/issues/{number}",
                user=SimpleNamespace(login=login),
            )
            for number, login in ((501, "dependabot[bot]"), (502, "reporter"))
        ],
    )
    packages_file = tmp_path / "packages.txt"
    packages_file.write_text("https://pypi.org/project/apache-airflow-providers-google/1.1.0rc2/\n")
    output_file = tmp_path / "issue.md"

    release_management_commands.generate_issue_content_providers.callback(
        disable_progress=True,
        excluded_pr_list="",
        github_token="token",
        only_available_in_dist=False,
        output_file=output_file,
        packages_file=packages_file,
        provider_distributions=["google", "openlineage"],
    )

    content = output_file.read_text()
    assert (
        "## Provider [google: 1.1.0rc2](https://pypi.org/project/apache-airflow-providers-google/1.1.0rc2)"
        in (content)
    )
    assert "openlineage" not in content
    mock_github.return_value.get_repo.return_value.get_pull.assert_called_once_with(16)
    assert "[PR 16 (#16)](https://github.com/apache/airflow/pull/16)\n" in content
    assert "[Linked Issue #501](https://github.com/apache/airflow/issues/501)\n" in content
    assert "[Linked Issue #502](https://github.com/apache/airflow/issues/502): @reporter\n" in content
    assert "[bot]" not in content
    assert content.endswith("All users involved in the PRs:\n")


@pytest.mark.parametrize(
    ("subject", "is_release_commit"),
    [
        ("Prepare provider documentation 2026-06-16 (#68642)", True),
        ("Prepare providers release 2026-06-08 (#68203)", True),
        ("Prepare Providers Release 2026-06-08 (#1)", True),
        ("Prepare provider's documentation (#2)", True),
        ("Prepare ad-hoc RC2 providers release (#3)", True),
        ("Prepare documentation for next release of providers (#4)", True),
        # Real provider PRs that must not be mistaken for release-management commits.
        ("Prepare bteq command with subprocess arg list (#67999)", False),
        ("Add ClickHouse Provider (#67080)", False),
        ("Bump `clickhouse-connect>=1.3.0` (#68400)", False),
    ],
)
def test_release_management_commit_pattern(subject: str, is_release_commit: bool):
    from airflow_breeze.commands.release_management_commands import RELEASE_MANAGEMENT_COMMIT_PATTERN

    assert bool(RELEASE_MANAGEMENT_COMMIT_PATTERN.match(subject)) is is_release_commit


def test_get_prs_from_git_log_for_new_provider_returns_empty_on_git_failure(monkeypatch):
    monkeypatch.setattr(
        "airflow_breeze.commands.release_management_commands.get_provider_details",
        lambda provider_id: SimpleNamespace(root_provider_path=Path("/repo/providers/clickhousedb")),
    )
    monkeypatch.setattr(
        "airflow_breeze.commands.release_management_commands.run_command",
        lambda *args, **kwargs: SimpleNamespace(returncode=128, stdout="", stderr="fatal: bad revision"),
    )

    assert get_prs_from_git_log_for_new_provider("clickhousedb") == []


@mock.patch.object(release_management_commands, "AIRFLOW_BUILD_DOCKERFILE_DOCKERIGNORE_PATH", autospec=True)
@mock.patch.object(release_management_commands, "AIRFLOW_BUILD_DOCKERFILE_PATH", autospec=True)
@mock.patch("airflow_breeze.commands.release_management_commands.run_command", autospec=True)
def test_local_build_image_is_labelled_as_an_airflow_image(mock_run_command, _dockerfile, _dockerignore):
    _build_local_build_image()

    assert mock_run_command.call_args.args[0][-2:] == ["--label", "org.apache.airflow.image=airflow-build"]


def _fake_version_info(version: str) -> SimpleNamespace:
    major, minor = (int(part) for part in version.split("."))
    return SimpleNamespace(major=major, minor=minor, micro=0, releaselevel="final", serial=0)


def test_ensure_default_python_for_reproducible_client_passes_on_default(monkeypatch):
    monkeypatch.setattr(
        "airflow_breeze.commands.release_management_commands.sys.version_info",
        _fake_version_info(DEFAULT_PYTHON_MAJOR_MINOR_VERSION),
    )
    # Must not raise / exit when running under the default Python.
    _ensure_default_python_for_reproducible_client()


@pytest.mark.parametrize("wrong_version", ["3.12", "3.13", "3.9"])
def test_ensure_default_python_for_reproducible_client_exits_on_mismatch(monkeypatch, wrong_version):
    assert wrong_version != DEFAULT_PYTHON_MAJOR_MINOR_VERSION
    monkeypatch.setattr(
        "airflow_breeze.commands.release_management_commands.sys.version_info",
        _fake_version_info(wrong_version),
    )
    with pytest.raises(SystemExit) as exc_info:
        _ensure_default_python_for_reproducible_client()
    assert exc_info.value.code == 1


GENERATED_MODEL_SOURCE = """
from types import SimpleNamespace


class Body:
    model_fields = {
        "connection_id": SimpleNamespace(alias=None),
        "host": SimpleNamespace(alias=None),
        "port": SimpleNamespace(alias=None),
        "var_schema": SimpleNamespace(alias="schema"),
        "logical_date": SimpleNamespace(alias=None),
    }

    excluded = set()

    def __init__(self, **kwargs):
        self.values = kwargs
        self.model_fields_set = set(kwargs)

    def __getattr__(self, name):
        return self.values.get(name)

    def model_dump(self, by_alias, exclude, exclude_none):
        return {
            self.model_fields[name].alias or name: value
            for name, value in self.values.items()
            if value is not None and name not in exclude
        }

    def to_dict(self):
        excluded_fields = set(self.excluded)
        _dict = self.model_dump(by_alias=True, exclude=excluded_fields, exclude_none=True)
        return _dict
"""


def _patched_model(statements: str):
    namespace: dict = {}
    exec(_insert_after_model_dump(GENERATED_MODEL_SOURCE, statements), namespace)
    return namespace["Body"]


@pytest.mark.parametrize(
    ("fields", "expected"),
    [
        ({"connection_id": "c"}, {"connection_id": "c"}),
        (
            {"connection_id": "c", "host": None, "port": None, "var_schema": None},
            {"connection_id": "c", "host": None, "port": None, "schema": None},
        ),
        (
            {"connection_id": "c", "host": "h", "var_schema": None},
            {"connection_id": "c", "host": "h", "schema": None},
        ),
    ],
)
def test_keep_explicit_none_fields_sends_only_fields_that_were_set(fields, expected):
    body = _patched_model(KEEP_EXPLICIT_NONE_FIELDS)(**fields)
    assert body.to_dict() == expected


def test_keep_explicit_none_fields_keeps_field_order():
    body = _patched_model(KEEP_EXPLICIT_NONE_FIELDS)(var_schema=None, connection_id="c", port=None)
    assert list(body.to_dict()) == ["connection_id", "port", "schema"]


def test_keep_explicit_none_fields_leaves_excluded_values_out():
    model = _patched_model(KEEP_EXPLICIT_NONE_FIELDS)
    model.excluded = {"host"}
    assert model(connection_id="c", host="h", port=None).to_dict() == {"connection_id": "c", "port": None}


def test_insert_after_model_dump_adds_logical_date():
    model = _patched_model('if "logical_date" not in _dict:\n    _dict["logical_date"] = None')
    assert model(connection_id="c").to_dict() == {"connection_id": "c", "logical_date": None}


# A short provider id must not be matched as a prefix of a longer one. The classic trap is
# ``git`` vs ``github`` - their distribution filenames share the ``..._git`` / ``...-git`` prefix.
GIT_AND_GITHUB_DIST_FILES = [
    "apache_airflow_providers_github-2.11.3.tar.gz",
    "apache_airflow_providers_github-2.11.3-py3-none-any.whl",
    "apache-airflow-providers-github-2.11.3.tar.gz",
    "apache_airflow_providers_apache_spark-6.1.0rc1-py3-none-any.whl",
]


@pytest.mark.parametrize(
    ("dist_files", "package", "expected"),
    [
        # github files present, git files absent -> git must NOT be reported as in dist
        (GIT_AND_GITHUB_DIST_FILES, "git", False),
        (GIT_AND_GITHUB_DIST_FILES, "github", True),
        # exact match for a regular provider
        (GIT_AND_GITHUB_DIST_FILES, "apache.spark", True),
        # git really present alongside github
        (
            [*GIT_AND_GITHUB_DIST_FILES, "apache_airflow_providers_git-0.4.0-py3-none-any.whl"],
            "git",
            True,
        ),
        ([], "git", False),
    ],
)
def test_is_package_in_dist(dist_files: list[str], package: str, expected: bool):
    assert is_package_in_dist(dist_files, package) is expected


@pytest.mark.parametrize(
    ("dist_files", "package", "expected"),
    [
        # github sdist present, git absent -> must not leak github's suffix to git
        (["apache_airflow_providers_github-2.11.3rc1.tar.gz"], "git", None),
        (["apache_airflow_providers_github-2.11.3rc1.tar.gz"], "github", "rc1"),
        (["apache_airflow_providers_git-0.4.0rc2.tar.gz"], "git", "rc2"),
        (["apache_airflow_providers_apache_spark-6.1.0.tar.gz"], "apache.spark", ""),
    ],
)
def test_get_suffix_from_package_in_dist(dist_files: list[str], package: str, expected: str | None):
    assert get_suffix_from_package_in_dist(dist_files, package) == expected


def test_get_versions_from_packages_file():
    lines = [
        "https://pypi.org/project/apache-airflow-providers-amazon/9.43.0rc1/",
        "",
        "https://pypi.org/project/apache-airflow-providers-modal/0.2.0rc2",
    ]
    assert get_versions_from_packages_file(lines) == {
        "apache-airflow-providers-amazon": "9.43.0rc1",
        "apache-airflow-providers-modal": "0.2.0rc2",
    }


def test_get_versions_from_packages_file_rejects_other_lines():
    with pytest.raises(ValueError, match="Not a PyPI release link"):
        get_versions_from_packages_file(["apache-airflow-providers-amazon==9.43.0rc1"])


@pytest.mark.parametrize(
    ("published_version", "provider_version", "expected"),
    [
        ("0.2.0rc2", "0.2.0", "rc2"),
        ("9.43.0rc1", "9.43.0", "rc1"),
        ("9.43.0", "9.43.0", ""),
        ("9.42.0rc1", "9.43.0", None),
        ("9.43.0.dev0", "9.43.0", None),
    ],
)
def test_get_rc_suffix_from_published_version(
    published_version: str, provider_version: str, expected: str | None
):
    assert get_rc_suffix_from_published_version(published_version, provider_version) == expected


def test_get_logins_to_mention_leaves_out_bots():
    logins = ["potiuk", "github-actions[bot]", "dependabot[bot]", "jscheffl", "potiuk", ""]
    assert get_logins_to_mention(logins) == ["@jscheffl", "@potiuk"]


@pytest.mark.parametrize(
    ("stable_txt_content", "expected_version"),
    [
        # No stable.txt staged (docs not built for this ref) -> None, not an error
        (None, None),
        ("0.1.0\n", "0.1.0"),
    ],
)
def test_get_package_version_possibly_from_stable_txt_for_java_sdk(
    tmp_path: Path, monkeypatch, stable_txt_content: str | None, expected_version: str | None
):
    monkeypatch.setattr(release_management_commands, "AIRFLOW_ROOT_PATH", tmp_path)
    if stable_txt_content is not None:
        stable_txt = tmp_path / "generated" / "_build" / "docs" / "java-sdk" / "stable.txt"
        stable_txt.parent.mkdir(parents=True)
        stable_txt.write_text(stable_txt_content)
    assert get_package_version_possibly_from_stable_txt("java-sdk") == expected_version


def test_get_package_version_possibly_from_stable_txt_for_mypy(monkeypatch):
    monkeypatch.setattr(release_management_commands, "get_airflow_mypy_version", lambda: "0.2.0")

    assert get_package_version_possibly_from_stable_txt("apache-airflow-mypy") == "0.2.0"


@pytest.mark.parametrize(
    ("stable_txt_content", "expected_version"),
    [
        # No stable.txt staged (docs not built for this ref) -> version read from ts-sdk/package.json
        (None, "0.2.0-alpha.1"),
        ("0.1.0\n", "0.1.0"),
    ],
)
def test_get_package_version_possibly_from_stable_txt_for_ts_sdk(
    tmp_path: Path, monkeypatch, stable_txt_content: str | None, expected_version: str
):
    monkeypatch.setattr(release_management_commands, "AIRFLOW_ROOT_PATH", tmp_path)
    monkeypatch.setattr(global_constants, "AIRFLOW_ROOT_PATH", tmp_path)
    package_json = tmp_path / "ts-sdk" / "package.json"
    package_json.parent.mkdir(parents=True)
    package_json.write_text('{"name": "@apache-airflow/ts-sdk", "version": "0.2.0-alpha.1"}\n')
    if stable_txt_content is not None:
        stable_txt = tmp_path / "generated" / "_build" / "docs" / "ts-sdk" / "stable.txt"
        stable_txt.parent.mkdir(parents=True)
        stable_txt.write_text(stable_txt_content)
    assert get_package_version_possibly_from_stable_txt("ts-sdk") == expected_version


@pytest.mark.parametrize(
    ("body", "expected"),
    [
        ("Some description closes: #12345 and more text", [12345]),
        # reference at the very end of the body (e.g. "Fixes #53843" as the last line)
        ("Generated-by: some agent Fixes #53843", [53843]),
        ("related: #111, also see #222", [111]),
        ("related: #111, #222 and apache/airflow#333", [111, 222, 333]),
        ("related: #111, #222, and #333", [111, 222, 333]),
        ("These changes are related\n\n#111 is out of scope", []),
        ("See tools/fix#111", []),
        ("closes #222 #111\n#333 is another matter", [111, 222]),
        ("closes: #111\nrelated: #222", [111, 222]),
        ("Resolved #111 and solves #222", [111, 222]),
        ("**Closes:** #111", [111]),
        ("Related to #111", [111]),
        ("fixes https://github.com/apache/airflow/issues/111", [111]),
        ("closes apache/airflow#111", [111]),
        ("follow-up of #111, same approach as #222", []),
        ("unrelated #111 and a prefix #222", []),
        ("closes https://github.com/apache/airflow/pull/111", []),
        ("no references here", []),
        ("PR#123 without space is not a reference", []),
    ],
)
def test_find_linked_issue_numbers(body: str, expected: list[int]):
    assert find_linked_issue_numbers(body) == expected


def test_get_linked_issues_keeps_only_existing_issues_outside_code_blocks():
    from github import UnknownObjectException

    issue = SimpleNamespace(number=111, pull_request=None)
    pull_request = SimpleNamespace(number=222, pull_request=SimpleNamespace(url="pull/222"))

    def get_issue(number: int):
        if number == 333:
            raise UnknownObjectException(404, None, None)
        return {111: issue, 222: pull_request}[number]

    repo = mock.Mock(spec_set=["get_issue"])
    repo.get_issue.side_effect = get_issue
    pr = SimpleNamespace(body="closes: #111\nrelated: #222\nfixes #333\n`closes #444`\n```\nfixes #555\n```")

    assert get_linked_issues(repo, pr) == [issue]
    assert [call.args[0] for call in repo.get_issue.call_args_list] == [111, 222, 333]


def test_get_linked_issues_without_body():
    repo = mock.Mock(spec_set=["get_issue"])

    assert get_linked_issues(repo, SimpleNamespace(body=None)) == []
    repo.get_issue.assert_not_called()


@pytest.mark.parametrize(
    ("skip_git_fetch", "expected_fetches"),
    [
        pytest.param(False, 1, id="fetch-by-default"),
        pytest.param(True, 0, id="skipped-when-requested"),
    ],
)
def test_prepare_provider_distributions_skip_git_fetch(
    monkeypatch, tmp_path, skip_git_fetch, expected_fetches
):
    fetches = []
    monkeypatch.setattr(
        release_management_commands,
        "make_sure_remote_apache_exists_and_fetch",
        lambda **kwargs: fetches.append(kwargs),
    )
    for name in (
        "perform_environment_checks",
        "check_flit_worktree_compatibility",
        "fix_ownership_using_docker",
        "cleanup_python_generated_files",
        "run_command",
    ):
        monkeypatch.setattr(release_management_commands, name, lambda *args, **kwargs: None)
    monkeypatch.setattr(release_management_commands, "AIRFLOW_ROOT_PATH", tmp_path)
    monkeypatch.setattr(release_management_commands, "get_packages_list_to_act_on", lambda **kwargs: [])

    with pytest.raises(SystemExit) as exc_info:
        release_management_commands.prepare_provider_distributions.callback(
            clean_dist=False,
            distributions_list="",
            github_repository="apache/airflow",
            include_not_ready_providers=False,
            include_removed_providers=False,
            distribution_format="wheel",
            distributions_list_file=None,
            provider_distributions=(),
            skip_deleting_generated_files=False,
            skip_git_fetch=skip_git_fetch,
            skip_tag_check=False,
            version_suffix="",
        )

    assert exc_info.value.code == 0
    assert len(fetches) == expected_fetches


@pytest.mark.parametrize(
    ("push_urls", "expected_remote"),
    [
        pytest.param({"upstream": "https://github.com/apache/airflow.git"}, "upstream", id="upstream"),
        pytest.param({"upstream": "https://github.com/apache/airflow"}, "upstream", id="no-git-suffix"),
        pytest.param(
            {
                "upstream": "https://github.com/someone/airflow.git",
                "origin": "git@github.com:apache/airflow.git",
            },
            "origin",
            id="falls-through-to-origin",
        ),
        pytest.param(
            {"upstream": "https://github.com/myapache/airflow.git"}, None, id="no-apache-airflow-remote"
        ),
    ],
)
def test_tag_providers_detects_push_remote_in_dry_run(monkeypatch, tmp_path, push_urls, expected_remote):
    commands: list[list[str]] = []

    def fake_run_command(cmd, **kwargs):
        commands.append(cmd)
        if cmd[:4] == ["git", "remote", "get-url", "--push"]:
            if shared_options.get_dry_run(kwargs.get("dry_run_override")):
                return SimpleNamespace(returncode=0, stdout="")
            if cmd[-1] in push_urls:
                return SimpleNamespace(returncode=0, stdout=f"{push_urls[cmd[-1]]}\n")
            raise subprocess.CalledProcessError(2, cmd)
        return SimpleNamespace(returncode=0, stdout="")

    monkeypatch.setattr(release_management_commands, "run_command", fake_run_command)
    monkeypatch.setattr(release_management_commands, "AIRFLOW_DIST_PATH", tmp_path)
    (tmp_path / "apache_airflow_providers_amazon-9.29.0-py3-none-any.whl").touch()

    expectation = (
        pytest.raises(ValueError, match="Could not find the remote")
        if expected_remote is None
        else nullcontext()
    )
    shared_options.set_dry_run(True)
    try:
        with expectation:
            release_management_commands.tag_providers.callback(clean_tags=False, release_date="2026-08-06")
    finally:
        shared_options.set_dry_run(False)

    pushes = [cmd for cmd in commands if cmd[:2] == ["git", "push"]]
    expected_pushes = [["git", "push", expected_remote, "providers-amazon/9.29.0"]] if expected_remote else []
    assert pushes == expected_pushes


DOCS_DESTINATION = "s3://staging-docs-airflow-apache-org/docs/"


@pytest.mark.parametrize(
    "args",
    [
        pytest.param(["publish-docs-to-s3", "--stable-versions", "--source-dir-path", "docs"], id="docs"),
        pytest.param(["publish-schemas-to-s3", "--dag", "schema.json"], id="schemas"),
    ],
)
@pytest.mark.parametrize(
    ("before", "after"), [(["--dry-run"], []), ([], ["--dry-run"])], ids=["global", "local"]
)
# The root callback can regenerate provider metadata in the checkout during parallel tests.
@mock.patch.object(main, "callback", None)
@mock.patch.object(s3_publisher, "check_async_run_results", autospec=True)
@mock.patch.object(s3_publisher, "run_with_pool", autospec=True)
@mock.patch.object(s3_publisher, "subprocess", autospec=True)
@mock.patch.object(s3_publisher, "get_cloudfront_client", autospec=True)
@mock.patch.object(s3_publisher, "get_s3_client", autospec=True)
def test_publish_to_s3_dry_run(
    get_s3,
    get_cloudfront,
    mock_subprocess,
    run_with_pool,
    _check_results,
    before,
    after,
    args,
    tmp_path,
    monkeypatch,
):
    monkeypatch.chdir(tmp_path)
    package = tmp_path / "docs" / "apache-airflow"
    package.mkdir(parents=True)
    (package / "stable.txt").write_text("3.0.0")
    (tmp_path / "schema.json").write_text('{"version":"2026-01-01"}')

    monkeypatch.setitem(main.commands, "release-management", release_management_group)
    get_s3.return_value.list_objects_v2.return_value = {"KeyCount": 0}
    inline_pool = SimpleNamespace(apply_async=lambda func, kwds: func(**kwds))
    run_with_pool.return_value = nullcontext((inline_pool, []))

    result = CliRunner().invoke(
        main,
        [*before, "release-management", *args, "--destination-location", "s3://dummy-bucket/test", *after],
        env={"DRY_RUN": "false"},
        catch_exceptions=False,
    )

    assert result.exit_code == 0, result.output
    get_s3.return_value.list_objects_v2.assert_called_once()
    mock_subprocess.run.assert_not_called()
    get_s3.return_value.put_object.assert_not_called()
    get_cloudfront.return_value.create_invalidation.assert_not_called()


@mock.patch.object(S3DocsPublish, "publish_stable_version_docs", autospec=True)
@mock.patch.object(S3DocsPublish, "generate_packages_metadata", autospec=True)
def test_publish_docs_to_s3_packages_metadata_only(mock_generate_packages_metadata, mock_publish_stable):
    result = CliRunner().invoke(
        publish_docs_to_s3,
        ["--destination-location", DOCS_DESTINATION, "--packages-metadata-only"],
        catch_exceptions=False,
    )

    assert result.exit_code == 0
    mock_generate_packages_metadata.assert_called_once()
    mock_publish_stable.assert_not_called()


@mock.patch.object(S3DocsPublish, "publish_stable_version_docs", autospec=True)
def test_publish_docs_to_s3_forwards_skip_packages_metadata(mock_publish_stable):
    result = CliRunner().invoke(
        publish_docs_to_s3,
        [
            "--destination-location",
            DOCS_DESTINATION,
            "--source-dir-path",
            "/tmp/docs-archive",
            "--stable-versions",
            "--skip-packages-metadata",
        ],
        catch_exceptions=False,
    )

    assert result.exit_code == 0
    (publisher,) = mock_publish_stable.call_args.args
    assert publisher.skip_packages_metadata is True


@pytest.mark.parametrize(
    "args",
    [
        pytest.param(["--stable-versions"], id="source_dir_path_missing"),
        pytest.param(
            ["--packages-metadata-only", "--stable-versions"], id="metadata_only_with_stable_versions"
        ),
        pytest.param(
            ["--packages-metadata-only", "--publish-all-docs"], id="metadata_only_with_publish_all_docs"
        ),
        pytest.param(
            ["--packages-metadata-only", "--skip-packages-metadata"], id="metadata_only_with_skip_metadata"
        ),
    ],
)
@mock.patch.object(S3DocsPublish, "publish_stable_version_docs", autospec=True)
@mock.patch.object(S3DocsPublish, "publish_all_docs", autospec=True)
@mock.patch.object(S3DocsPublish, "generate_packages_metadata", autospec=True)
def test_publish_docs_to_s3_rejects_invalid_options(
    mock_generate_packages_metadata, mock_publish_all, mock_publish_stable, args
):
    result = CliRunner().invoke(publish_docs_to_s3, ["--destination-location", DOCS_DESTINATION, *args])

    assert result.exit_code == 1
    mock_generate_packages_metadata.assert_not_called()
    mock_publish_all.assert_not_called()
    mock_publish_stable.assert_not_called()


@pytest.mark.parametrize(
    ("slim_flag", "expected_constraints_mode"),
    [
        pytest.param([], None, id="regular-uses-dockerfile-default"),
        pytest.param(["--slim-images"], "constraints-no-providers", id="slim-without-providers"),
    ],
)
@mock.patch.object(release_management_commands, "check_docker_buildx_plugin", autospec=True)
@mock.patch.object(release_management_commands, "perform_environment_checks", autospec=True)
@mock.patch.object(release_management_commands, "check_remote_ghcr_io_commands", autospec=True)
@mock.patch.object(release_management_commands, "check_airflow_cache_builder_configured", autospec=True)
@mock.patch.object(release_management_commands, "run_command", autospec=True)
def test_release_prod_images_constraints_mode(
    mock_run_command,
    mock_builder,
    mock_ghcr,
    mock_environment,
    mock_buildx,
    slim_flag,
    expected_constraints_mode,
    tmp_path,
):
    result = CliRunner().invoke(
        release_management_commands.release_prod_images,
        [
            "--airflow-version",
            "3.2.0",
            "--python",
            "3.12",
            "--platform",
            "linux/amd64",
            "--metadata-folder",
            str(tmp_path),
            "--skip-latest",
            *slim_flag,
        ],
        catch_exceptions=False,
    )

    assert result.exit_code == 0
    command = mock_run_command.call_args.args[0]
    build_args = dict(command[i + 1].split("=", 1) for i, arg in enumerate(command) if arg == "--build-arg")
    assert build_args.get("AIRFLOW_CONSTRAINTS_MODE") == expected_constraints_mode
    assert "AIRFLOW_CONSTRAINTS" not in build_args


STABLE_GLOBAL_CONSTANTS = """
DEFAULT_PYTHON_MAJOR_MINOR_VERSION = ALLOWED_PYTHON_MAJOR_MINOR_VERSIONS[0]
DEFAULT_PYTHON_MAJOR_MINOR_VERSION_FOR_IMAGES = (
    "3.13"  # "highest complete" python version (where all providers are included)
)
"""


@pytest.fixture
def clear_default_python_for_images_cache():
    release_management_commands.get_default_python_for_images.cache_clear()
    yield
    release_management_commands.get_default_python_for_images.cache_clear()


def test_default_python_for_images_pattern_reads_this_branch_constant():
    # The stable branches are read with this pattern, so it must keep matching the constant's layout.
    text = Path(global_constants.__file__).read_text()
    match = release_management_commands.DEFAULT_PYTHON_FOR_IMAGES_PATTERN.search(text)
    assert match
    assert match[1] == global_constants.DEFAULT_PYTHON_MAJOR_MINOR_VERSION_FOR_IMAGES


@pytest.mark.usefixtures("clear_default_python_for_images_cache")
@mock.patch("requests.get", autospec=True)
@mock.patch.object(release_management_commands, "get_airflow_version", autospec=True, return_value="3.5.0")
def test_default_python_for_images_of_this_branch_line_is_its_own(mock_airflow_version, mock_get):
    assert (
        release_management_commands.get_default_python_for_images("3.5.1rc1")
        == global_constants.DEFAULT_PYTHON_MAJOR_MINOR_VERSION_FOR_IMAGES
    )
    mock_get.assert_not_called()


@pytest.mark.usefixtures("clear_default_python_for_images_cache")
@mock.patch.object(release_management_commands, "console_print", autospec=True)
@mock.patch("requests.get", autospec=True)
@mock.patch.object(release_management_commands, "get_airflow_version", autospec=True, return_value="3.5.0")
def test_default_python_for_images_of_another_line_comes_from_its_stable_branch(
    mock_airflow_version, mock_get, mock_console_print
):
    mock_get.return_value = SimpleNamespace(status_code=200, text=STABLE_GLOBAL_CONSTANTS)

    assert release_management_commands.get_default_python_for_images("3.4.2") == "3.13"
    mock_get.assert_called_once_with(
        "https://raw.githubusercontent.com/apache/airflow/v3-4-stable"
        "/dev/breeze/src/airflow_breeze/global_constants.py",
        timeout=60,
    )


@pytest.mark.parametrize(
    "response",
    [
        pytest.param(SimpleNamespace(status_code=404, text="404: Not Found"), id="no-stable-branch"),
        pytest.param(SimpleNamespace(status_code=200, text="X = 1\n"), id="constant-missing"),
    ],
)
@pytest.mark.usefixtures("clear_default_python_for_images_cache")
@mock.patch.object(release_management_commands, "console_print", autospec=True)
@mock.patch("requests.get", autospec=True)
@mock.patch.object(release_management_commands, "get_airflow_version", autospec=True, return_value="3.5.0")
def test_default_python_for_images_fails_when_the_stable_branch_cannot_be_read(
    mock_airflow_version, mock_get, mock_console_print, response
):
    mock_get.return_value = response

    with pytest.raises(SystemExit):
        release_management_commands.get_default_python_for_images("3.4.2")


@mock.patch.object(release_management_commands, "time", autospec=True)
@mock.patch.object(release_management_commands, "console_print", autospec=True)
@mock.patch.object(release_management_commands, "alias_image", autospec=True)
@mock.patch.object(
    release_management_commands, "get_default_python_for_images", autospec=True, return_value="3.13"
)
def test_alias_images_point_plain_and_latest_tags_to_the_line_default_python(
    mock_default_python, mock_alias_image, mock_console_print, mock_time
):
    release_management_commands.alias_images("3.4.1", "apache/airflow", ["3.13", "3.14"], image_prefix="")

    aliases = [call.args for call in mock_alias_image.call_args_list]
    assert ("apache/airflow:3.4.1-python3.13", "apache/airflow:3.4.1") in aliases
    assert ("apache/airflow:3.4.1", "apache/airflow:latest") in aliases
    assert ("apache/airflow:3.4.1-python3.14", "apache/airflow:3.4.1") not in aliases
    mock_default_python.assert_called_once_with("3.4.1")


STAGED_DIGEST = "sha256:" + "a" * 64
STAGING_REPO = "ghcr.io/apache/airflow/release-staging"


@mock.patch.object(release_management_commands, "alias_images", autospec=True)
@mock.patch.object(release_management_commands, "get_index_annotations_from_labels", autospec=True)
@mock.patch.object(release_management_commands, "check_regctl_installed", autospec=True)
@mock.patch.object(release_management_commands, "check_docker_buildx_plugin", autospec=True)
@mock.patch.object(release_management_commands, "perform_environment_checks", autospec=True)
@mock.patch.object(release_management_commands, "check_remote_ghcr_io_commands", autospec=True)
@mock.patch.object(release_management_commands, "run_command", autospec=True)
def test_merge_prod_images_staged_records_digests_and_skips_aliases(
    mock_run_command,
    mock_ghcr,
    mock_environment,
    mock_buildx,
    mock_regctl,
    mock_annotations,
    mock_alias_images,
    tmp_path,
):
    mock_annotations.return_value = []
    mock_run_command.return_value = subprocess.CompletedProcess([], 0, stdout=f"{STAGED_DIGEST}\n")
    metadata_folder = tmp_path / "dist"
    metadata_folder.mkdir()
    (metadata_folder / "metadata-3.4.1-slim-linux_amd64-3.13.json").write_text(
        '{"containerimage.digest": "sha256:1"}'
    )
    staged_folder = tmp_path / "staged"

    result = CliRunner().invoke(
        release_management_commands.merge_prod_images,
        [
            "--airflow-version",
            "3.4.1",
            "--python",
            "3.13",
            "--slim-images",
            "--dockerhub-repo",
            STAGING_REPO,
            "--metadata-folder",
            str(metadata_folder),
            "--staged-digests-folder",
            str(staged_folder),
            "--staging-tag-suffix",
            "run-7-1",
        ],
        catch_exceptions=False,
    )

    assert result.exit_code == 0
    staged_image = f"{STAGING_REPO}:slim-3.4.1-python3.13-run-7-1"
    assert mock_run_command.call_args_list[0].args[0][-2:] == ["-t", staged_image]
    mock_run_command.assert_called_with(
        ["regctl", "image", "digest", staged_image], capture_output=True, text=True
    )
    assert (
        release_management_commands.read_staged_digest(staged_folder, "slim-3.4.1-python3.13")
        == STAGED_DIGEST
    )
    mock_alias_images.assert_not_called()


@mock.patch.object(release_management_commands, "run_command", autospec=True)
def test_merge_prod_images_staged_needs_a_staging_tag_suffix(mock_run_command, tmp_path):
    result = CliRunner().invoke(
        release_management_commands.merge_prod_images,
        [
            "--airflow-version",
            "3.4.1",
            "--metadata-folder",
            str(tmp_path),
            "--staged-digests-folder",
            str(tmp_path / "staged"),
        ],
    )

    assert result.exit_code == 1
    mock_run_command.assert_not_called()


@pytest.mark.parametrize(
    ("files", "expected_error"),
    [
        pytest.param({}, "found 0", id="missing"),
        pytest.param(
            {
                "a/staged-3.4.1-python3.13.json": STAGED_DIGEST,
                "b/staged-3.4.1-python3.13.json": STAGED_DIGEST,
            },
            "found 2",
            id="ambiguous",
        ),
        pytest.param({"a/staged-3.4.1-python3.13.json": "3.4.1"}, "is not valid", id="not-a-digest"),
    ],
)
@mock.patch.object(release_management_commands, "console_print", autospec=True)
def test_read_staged_digest_fails_without_exactly_one_valid_digest(
    mock_console_print, files, expected_error, tmp_path
):
    for name, digest in files.items():
        (tmp_path / name).parent.mkdir(exist_ok=True)
        (tmp_path / name).write_text(f'{{"tag": "3.4.1-python3.13", "digest": "{digest}"}}')

    with pytest.raises(SystemExit):
        release_management_commands.read_staged_digest(tmp_path, "3.4.1-python3.13")
    assert expected_error in mock_console_print.call_args.args[0]


@mock.patch.object(release_management_commands, "alias_images", autospec=True)
@mock.patch.object(release_management_commands, "alias_image", autospec=True)
@mock.patch.object(release_management_commands, "check_docker_buildx_plugin", autospec=True)
@mock.patch.object(release_management_commands, "check_regctl_installed", autospec=True)
@mock.patch.object(release_management_commands, "perform_environment_checks", autospec=True)
def test_publish_prod_images_copies_the_staged_digests_to_dockerhub(
    mock_environment, mock_regctl, mock_buildx, mock_alias_image, mock_alias_images, tmp_path
):
    (tmp_path / "staged-digests-3.13").mkdir()
    (tmp_path / "staged-digests-3.13" / "staged-slim-3.4.1-python3.13.json").write_text(
        f'{{"tag": "slim-3.4.1-python3.13", "digest": "{STAGED_DIGEST}"}}'
    )

    result = CliRunner().invoke(
        release_management_commands.publish_prod_images,
        [
            "--airflow-version",
            "3.4.1",
            "--python",
            "3.13",
            "--slim-images",
            "--staging-repo",
            STAGING_REPO,
            "--staged-digests-folder",
            str(tmp_path),
        ],
        catch_exceptions=False,
    )

    assert result.exit_code == 0
    mock_alias_image.assert_called_once_with(
        f"{STAGING_REPO}@{STAGED_DIGEST}", "apache/airflow:slim-3.4.1-python3.13"
    )
    mock_alias_images.assert_called_once_with(
        "3.4.1", "apache/airflow", ["3.13"], image_prefix="slim-", skip_latest=False
    )
