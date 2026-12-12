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
from pathlib import Path

import ci.prek.common_prek_utils as common_prek_utils
import pytest
from ci.prek.common_prek_utils import (
    ConsoleDiff,
    changed_since_merge_base,
    check_list_sorted,
    fetch_target_branch_ref,
    get_changed_files,
    get_commit_base_ref,
    get_imports_from_file,
    get_provider_base_dir_from_path,
    get_provider_id_from_path,
    get_provider_namespace_from_path,
    get_target_branch,
    initialize_breeze_prek,
    insert_documentation,
    is_duplicated_namespace_init,
    is_hidden_within_root,
    pre_process_mypy_files,
    read_airflow_branch,
    read_airflow_version,
    read_allowed_kubernetes_versions,
    read_allowed_python_major_minor_versions,
    read_current_mysql_versions,
    read_current_postgres_versions,
    read_default_python_major_minor_version_for_images,
    resolve_commit,
    resolve_github_token,
    retrieve_gh_token,
    temporary_tsc_project,
    temporary_worktree,
)

PROVIDERS_AMAZON_S3_PATH = "providers/amazon/hooks/s3.py"
AIRFLOW_MODELS_DAG_PATH = "airflow/models/dag.py"


def _completed_process(returncode: int, stdout: str = "") -> subprocess.CompletedProcess[str]:
    return subprocess.CompletedProcess(args=["gh"], returncode=returncode, stdout=stdout, stderr="")


class TestResolveGithubToken:
    def test_keeps_explicit_token(self, monkeypatch):
        def fail_if_called(*args, **kwargs):
            raise AssertionError("subprocess.run should not be called")

        monkeypatch.setattr(common_prek_utils.subprocess, "run", fail_if_called)

        assert (
            resolve_github_token(token="explicit-token", env={"GITHUB_TOKEN": "env-token"})
            == "explicit-token"
        )

    def test_prefers_clean_gh_auth_token_over_env_token(self, monkeypatch):
        calls = []

        def fake_run(*args, **kwargs):
            calls.append(kwargs)
            return _completed_process(returncode=0, stdout="stored-gh-token\n")

        monkeypatch.setattr(common_prek_utils.subprocess, "run", fake_run)

        assert (
            resolve_github_token(env={"GH_TOKEN": "env-gh-token", "GITHUB_TOKEN": "env-github-token"})
            == "stored-gh-token"
        )

        assert calls
        assert "GH_TOKEN" not in calls[0]["env"]
        assert "GITHUB_TOKEN" not in calls[0]["env"]

    @pytest.mark.parametrize(
        ("returncode", "stdout"),
        [
            pytest.param(1, "", id="gh-auth-failure"),
            pytest.param(0, "  \n", id="blank-gh-auth-token"),
        ],
    )
    def test_falls_back_to_env_token(self, monkeypatch, returncode, stdout):
        monkeypatch.setattr(
            common_prek_utils.subprocess,
            "run",
            lambda *args, **kwargs: _completed_process(returncode=returncode, stdout=stdout),
        )

        assert (
            resolve_github_token(env={"GH_TOKEN": "env-gh-token", "GITHUB_TOKEN": "env-github-token"})
            == "env-gh-token"
        )

    def test_falls_back_to_env_token_when_gh_is_missing(self, monkeypatch):
        def raise_file_not_found(*args, **kwargs):
            raise FileNotFoundError

        monkeypatch.setattr(common_prek_utils.subprocess, "run", raise_file_not_found)

        assert resolve_github_token(env={"GITHUB_TOKEN": "env-github-token"}) == "env-github-token"

    def test_retrieve_gh_token_exits_with_help_when_no_token_resolves(self, monkeypatch):
        class DummyConsole:
            def __init__(self):
                self.messages = []

            def print(self, message):
                self.messages.append(message)

        dummy_console = DummyConsole()
        monkeypatch.setattr(common_prek_utils, "console", dummy_console)
        monkeypatch.delenv("GH_TOKEN", raising=False)
        monkeypatch.delenv("GITHUB_TOKEN", raising=False)
        monkeypatch.setattr(
            common_prek_utils.subprocess,
            "run",
            lambda *args, **kwargs: _completed_process(returncode=1),
        )

        with pytest.raises(SystemExit):
            retrieve_gh_token(description="airflow-upgrade-important-versions", scopes="public_repo")

        assert dummy_console.messages
        assert "GITHUB_TOKEN environment variable is not set" in dummy_console.messages[0]


class TestPreProcessMypyFiles:
    def test_excludes_conftest(self):
        files = ["tests/conftest.py", "tests/test_foo.py"]
        result = pre_process_mypy_files(files)
        assert "tests/conftest.py" not in result
        assert "tests/test_foo.py" in result

    def test_excludes_init(self):
        files = ["airflow/__init__.py", AIRFLOW_MODELS_DAG_PATH]
        result = pre_process_mypy_files(files)
        assert "airflow/__init__.py" not in result
        assert AIRFLOW_MODELS_DAG_PATH in result

    def test_excludes_both(self):
        files = ["conftest.py", "__init__.py", "test_foo.py"]
        result = pre_process_mypy_files(files)
        assert result == ["test_foo.py"]

    def test_empty_list(self):
        assert pre_process_mypy_files([]) == []

    def test_on_non_main_branch_excludes_providers(self, monkeypatch):
        monkeypatch.setenv("DEFAULT_BRANCH", "v2-10-stable")
        files = [PROVIDERS_AMAZON_S3_PATH, AIRFLOW_MODELS_DAG_PATH]
        result = pre_process_mypy_files(files)
        assert PROVIDERS_AMAZON_S3_PATH not in result
        assert AIRFLOW_MODELS_DAG_PATH in result

    def test_on_main_branch_keeps_providers(self, monkeypatch):
        monkeypatch.setenv("DEFAULT_BRANCH", "main")
        files = [PROVIDERS_AMAZON_S3_PATH, AIRFLOW_MODELS_DAG_PATH]
        result = pre_process_mypy_files(files)
        assert PROVIDERS_AMAZON_S3_PATH in result
        assert AIRFLOW_MODELS_DAG_PATH in result

    def test_no_default_branch_keeps_providers(self, monkeypatch):
        monkeypatch.delenv("DEFAULT_BRANCH", raising=False)
        files = [PROVIDERS_AMAZON_S3_PATH]
        result = pre_process_mypy_files(files)
        assert PROVIDERS_AMAZON_S3_PATH in result


class TestIsHiddenWithinRoot:
    @pytest.mark.parametrize(
        ("relative_path", "expected"),
        [
            ("airflow-core/src/airflow/models/dag.py", False),
            (".build/mypy-venvs/foo.py", True),
            ("airflow-core/.venv/lib/foo.py", True),
            (".hidden.py", True),
        ],
    )
    def test_only_components_below_root_count(self, tmp_path, relative_path, expected):
        root = tmp_path / ".claude" / "worktrees"
        assert is_hidden_within_root(root / relative_path, root) is expected


class TestGetImportsFromFile:
    def test_simple_import(self, write_python_file):
        path = write_python_file("import os\nimport sys\n")
        result = get_imports_from_file(path, only_top_level=True)
        assert "os" in result
        assert "sys" in result

    def test_from_import(self, write_python_file):
        path = write_python_file("from collections import defaultdict\n")
        result = get_imports_from_file(path, only_top_level=True)
        assert "collections.defaultdict" in result

    def test_skips_future_imports(self, write_python_file):
        path = write_python_file("from __future__ import annotations\nimport os\n")
        result = get_imports_from_file(path, only_top_level=True)
        assert not any("__future__" in imp for imp in result)
        assert "os" in result

    def test_top_level_only_excludes_nested(self, write_python_file):
        code = """\
        import os

        def inner():
            import json
        """
        path = write_python_file(code)
        top_level = get_imports_from_file(path, only_top_level=True)
        assert "os" in top_level
        assert "json" not in top_level

    def test_all_levels_includes_nested(self, write_python_file):
        code = """\
        import os

        def inner():
            import json
        """
        path = write_python_file(code)
        all_level = get_imports_from_file(path, only_top_level=False)
        assert "os" in all_level
        assert "json" in all_level

    def test_multiple_from_imports(self, write_python_file):
        path = write_python_file("from pathlib import Path, PurePath\n")
        result = get_imports_from_file(path, only_top_level=True)
        assert "pathlib.Path" in result
        assert "pathlib.PurePath" in result

    def test_empty_file(self, write_python_file):
        path = write_python_file("")
        result = get_imports_from_file(path, only_top_level=True)
        assert result == []


class TestInsertDocumentation:
    def test_replaces_content_between_header_and_footer(self, write_text_file):
        path = write_text_file("before\n<!-- START -->\nold content\n<!-- END -->\nafter\n")
        result = insert_documentation(
            path,
            content=["new line 1\n", "new line 2\n"],
            header="<!-- START -->",
            footer="<!-- END -->",
        )
        assert result is True
        text = path.read_text()
        assert "new line 1" in text
        assert "new line 2" in text
        assert "old content" not in text
        assert "before" in text
        assert "after" in text

    def test_returns_false_when_content_unchanged(self, write_text_file):
        path = write_text_file("before\n<!-- START -->\nkept\n<!-- END -->\nafter\n")
        result = insert_documentation(
            path,
            content=["kept\n"],
            header="<!-- START -->",
            footer="<!-- END -->",
        )
        assert result is False

    def test_exits_when_header_not_found(self, write_text_file):
        path = write_text_file("no markers here\n")
        with pytest.raises(SystemExit):
            insert_documentation(
                path,
                content=["anything\n"],
                header="<!-- MISSING -->",
                footer="<!-- END -->",
            )

    def test_add_comment_prefixes_lines(self, write_text_file):
        path = write_text_file("before\n# START\nold\n# END\nafter\n")
        result = insert_documentation(
            path,
            content=["line one\n", "line two\n"],
            header="# START",
            footer="# END",
            add_comment=True,
        )
        assert result is True
        text = path.read_text()
        assert "# line one\n" in text
        assert "# line two\n" in text

    def test_add_comment_handles_blank_lines(self, write_text_file):
        path = write_text_file("# START\nold\n# END\n")
        result = insert_documentation(
            path,
            content=["\n"],
            header="# START",
            footer="# END",
            add_comment=True,
        )
        assert result is True
        text = path.read_text()
        assert "#\n" in text

    def test_preserves_header_and_footer_lines(self, write_text_file):
        path = write_text_file("<!-- START -->\nold\n<!-- END -->\n")
        insert_documentation(
            path,
            content=["new\n"],
            header="<!-- START -->",
            footer="<!-- END -->",
        )
        text = path.read_text()
        assert "<!-- START -->" in text
        assert "<!-- END -->" in text

    def test_header_with_leading_whitespace(self, write_text_file):
        path = write_text_file("  <!-- START -->\nold\n  <!-- END -->\n")
        result = insert_documentation(
            path,
            content=["new\n"],
            header="<!-- START -->",
            footer="<!-- END -->",
        )
        assert result is True
        assert "new" in path.read_text()

    def test_multiple_content_lines(self, write_text_file):
        path = write_text_file("header line\n## BEGIN\nreplaced\n## FINISH\nfooter line\n")
        insert_documentation(
            path,
            content=["a\n", "b\n", "c\n"],
            header="## BEGIN",
            footer="## FINISH",
        )
        text = path.read_text()
        assert "a\nb\nc\n" in text
        assert "replaced" not in text
        assert "header line" in text
        assert "footer line" in text


class TestReadAirflowVersion:
    def test_returns_version_string(self):
        version = read_airflow_version()
        assert isinstance(version, str)
        # Airflow version should look like X.Y.Z or X.Y.Z.devN
        parts = version.split(".")
        assert len(parts) >= 3
        assert parts[0].isdigit()
        assert parts[1].isdigit()


class TestReadAllowedKubernetesVersions:
    def test_returns_list_of_versions(self):
        versions = read_allowed_kubernetes_versions()
        assert isinstance(versions, list)
        assert len(versions) > 0

    def test_versions_have_no_v_prefix(self):
        versions = read_allowed_kubernetes_versions()
        for v in versions:
            assert not v.startswith("v"), f"Version {v!r} should not have 'v' prefix"

    def test_versions_look_like_semver(self):
        versions = read_allowed_kubernetes_versions()
        for v in versions:
            parts = v.split(".")
            assert len(parts) >= 2, f"Version {v!r} should have at least major.minor"
            assert parts[0].isdigit()
            assert parts[1].isdigit()


class TestReadDefaultPythonMajorMinorVersionForImages:
    def test_returns_version_string(self):
        version = read_default_python_major_minor_version_for_images()
        assert isinstance(version, str)

    def test_version_looks_like_major_minor(self):
        version = read_default_python_major_minor_version_for_images()
        parts = version.split(".")
        assert len(parts) == 2
        assert parts[0].isdigit()
        assert parts[1].isdigit()


class TestReadAllowedPythonMajorMinorVersions:
    def test_returns_list_of_versions(self):
        versions = read_allowed_python_major_minor_versions()
        assert isinstance(versions, list)
        assert len(versions) > 0

    def test_versions_look_like_major_minor(self):
        for version in read_allowed_python_major_minor_versions():
            parts = version.split(".")
            assert len(parts) == 2, f"Version {version!r} should be major.minor"
            assert parts[0].isdigit()
            assert parts[1].isdigit()


class TestReadCurrentPostgresVersions:
    def test_returns_list_of_versions(self):
        versions = read_current_postgres_versions()
        assert isinstance(versions, list)
        assert len(versions) > 0

    def test_versions_are_numeric_major_versions(self):
        for version in read_current_postgres_versions():
            assert version.isdigit(), f"Postgres version {version!r} should be a numeric major version"


class TestReadCurrentMysqlVersions:
    def test_returns_list_of_versions(self):
        versions = read_current_mysql_versions()
        assert isinstance(versions, list)
        assert len(versions) > 0

    def test_reads_annotated_assignment(self):
        # MYSQL_LTS_RELEASES is an annotated assignment (``NAME: list[str] = [...]``);
        # the reader must handle it, so its value must show up here.
        assert "8.4" in read_current_mysql_versions()


class TestReadAirflowBranch:
    @pytest.mark.parametrize(
        ("content", "expected"),
        [
            pytest.param('    AIRFLOW_BRANCH = "v2-2-test"\nAIRFLOW_BRANCH = "main"\n', "main", id="main"),
            pytest.param('AIRFLOW_BRANCH = "v3-4-test"\n', "v3-4-test", id="release-branch"),
        ],
    )
    def test_reads_branch_defaults(self, monkeypatch, tmp_path, content, expected):
        branch_defaults = tmp_path / "branch_defaults.py"
        branch_defaults.write_text(content)
        monkeypatch.setattr(common_prek_utils, "BRANCH_DEFAULTS_PATH", branch_defaults)

        assert read_airflow_branch() == expected

    def test_requires_the_branch_default(self, monkeypatch, tmp_path):
        branch_defaults = tmp_path / "branch_defaults.py"
        branch_defaults.write_text('DEFAULT_AIRFLOW_CONSTRAINTS_BRANCH = "constraints-main"\n')
        monkeypatch.setattr(common_prek_utils, "BRANCH_DEFAULTS_PATH", branch_defaults)

        with pytest.raises(RuntimeError, match="No AIRFLOW_BRANCH"):
            read_airflow_branch()

    def test_this_checkout_has_a_branch(self):
        assert read_airflow_branch()


class TestConsoleDiff:
    def test_dump_added_lines(self):
        diff = ConsoleDiff()
        lines = list(diff._dump("+", ["line1", "line2"], 0, 2))
        assert lines == ["[green]+ line1[/]", "[green]+ line2[/]"]

    def test_dump_removed_lines(self):
        diff = ConsoleDiff()
        lines = list(diff._dump("-", ["line1"], 0, 1))
        assert lines == ["[red]- line1[/]"]

    def test_dump_unchanged_lines(self):
        diff = ConsoleDiff()
        lines = list(diff._dump(" ", ["line1", "line2"], 0, 2))
        assert lines == ["  line1", "  line2"]

    def test_dump_range(self):
        diff = ConsoleDiff()
        lines = list(diff._dump("+", ["a", "b", "c", "d"], 1, 3))
        assert lines == ["[green]+ b[/]", "[green]+ c[/]"]


class TestCheckListSorted:
    def test_sorted_list_returns_true(self):
        errors: list[str] = []
        result = check_list_sorted(["a", "b", "c"], "test list", errors)
        assert result is True
        assert errors == []

    def test_unsorted_list_returns_false(self):
        errors: list[str] = []
        result = check_list_sorted(["c", "a", "b"], "test list", errors)
        assert result is False
        assert len(errors) == 1
        assert "not sorted" in errors[0]

    def test_duplicates_returns_false(self):
        errors: list[str] = []
        result = check_list_sorted(["a", "a", "b"], "test list", errors)
        assert result is False
        assert len(errors) == 1

    def test_empty_list_returns_true(self):
        errors: list[str] = []
        result = check_list_sorted([], "empty", errors)
        assert result is True
        assert errors == []

    def test_single_element_returns_true(self):
        errors: list[str] = []
        result = check_list_sorted(["only"], "single", errors)
        assert result is True
        assert errors == []


class TestGetProviderIdFromPath:
    def test_simple_provider(self, create_provider_tree):
        file_path = create_provider_tree("providers/amazon")
        result = get_provider_id_from_path(file_path)
        assert result == "amazon"

    def test_nested_provider(self, create_provider_tree):
        file_path = create_provider_tree("providers/apache/hive")
        result = get_provider_id_from_path(file_path)
        assert result == "apache.hive"

    def test_no_provider_yaml(self, tmp_path):
        some_dir = tmp_path / "no_provider"
        some_dir.mkdir()
        test_file = some_dir / "file.py"
        test_file.touch()
        result = get_provider_id_from_path(test_file)
        assert result is None

    def test_no_providers_parent(self, tmp_path):
        # provider.yaml exists but no "providers" parent directory
        some_dir = tmp_path / "something" / "else"
        some_dir.mkdir(parents=True)
        (some_dir / "provider.yaml").touch()
        test_file = some_dir / "file.py"
        test_file.touch()
        result = get_provider_id_from_path(test_file)
        assert result is None


class TestGetProviderBaseDirFromPath:
    def test_finds_provider_dir(self, tmp_path):
        provider_dir = tmp_path / "providers" / "amazon"
        provider_dir.mkdir(parents=True)
        (provider_dir / "provider.yaml").touch()
        sub_file = provider_dir / "hooks" / "s3.py"
        sub_file.parent.mkdir()
        sub_file.touch()
        result = get_provider_base_dir_from_path(sub_file)
        assert result == provider_dir

    def test_returns_none_without_provider_yaml(self, tmp_path):
        some_dir = tmp_path / "no_provider"
        some_dir.mkdir()
        test_file = some_dir / "file.py"
        test_file.touch()
        result = get_provider_base_dir_from_path(test_file)
        assert result is None

    def test_finds_nearest_provider_yaml(self, tmp_path):
        outer = tmp_path / "providers" / "google"
        inner = outer / "cloud"
        inner.mkdir(parents=True)
        (outer / "provider.yaml").touch()
        test_file = inner / "hooks.py"
        test_file.touch()
        result = get_provider_base_dir_from_path(test_file)
        assert result == outer


class TestGetProviderNamespaceFromPath:
    @pytest.mark.parametrize(
        ("provider_path", "expected"),
        [
            pytest.param("providers/apache/hive", "apache", id="nested-provider"),
            pytest.param("providers/acme/widget", "acme", id="unknown-nested-provider"),
            pytest.param("providers/amazon", None, id="top-level-provider"),
        ],
    )
    def test_namespace_comes_from_the_directory_tree(self, create_provider_tree, provider_path, expected):
        assert get_provider_namespace_from_path(create_provider_tree(provider_path)) == expected

    def test_returns_none_outside_any_provider(self, tmp_path):
        unrelated = tmp_path / "file.py"
        unrelated.touch()
        assert get_provider_namespace_from_path(unrelated) is None


class TestIsDuplicatedNamespaceInit:
    @staticmethod
    def _make_provider(tmp_path, provider_path: str, init_relative_path: str):
        provider_dir = tmp_path / provider_path
        provider_dir.mkdir(parents=True)
        (provider_dir / "provider.yaml").touch()
        init_file = provider_dir / init_relative_path
        init_file.parent.mkdir(parents=True, exist_ok=True)
        init_file.touch()
        return init_file

    @pytest.mark.parametrize(
        ("provider_path", "init_relative_path", "expected"),
        [
            pytest.param(
                "providers/apache/hive",
                "src/airflow/providers/apache/__init__.py",
                True,
                id="src-namespace-init",
            ),
            pytest.param(
                "providers/apache/hive", "tests/unit/apache/__init__.py", True, id="unit-namespace-init"
            ),
            pytest.param(
                "providers/apache/hive",
                "tests/integration/apache/__init__.py",
                True,
                id="integration-namespace-init",
            ),
            pytest.param(
                "providers/apache/hive", "tests/system/apache/__init__.py", True, id="system-namespace-init"
            ),
            pytest.param(
                "providers/acme/widget",
                "src/airflow/providers/acme/__init__.py",
                True,
                id="unknown-namespace-init",
            ),
            pytest.param(
                "providers/apache/hive",
                "src/airflow/providers/apache/hive/__init__.py",
                False,
                id="provider-own-init-is-unique",
            ),
            pytest.param(
                "providers/amazon",
                "src/airflow/providers/amazon/__init__.py",
                False,
                id="top-level-provider-init-is-unique",
            ),
            pytest.param(
                "providers/apache/hive",
                "src/airflow/providers/apache/hive/hooks/hive.py",
                False,
                id="not-an-init-file",
            ),
        ],
    )
    def test_only_repeated_namespace_inits_are_reported(
        self, tmp_path, provider_path, init_relative_path, expected
    ):
        init_file = self._make_provider(tmp_path, provider_path, init_relative_path)
        assert is_duplicated_namespace_init(init_file) is expected

    def test_returns_false_outside_any_provider(self, tmp_path):
        unrelated = tmp_path / "airflow" / "providers" / "apache" / "__init__.py"
        unrelated.parent.mkdir(parents=True)
        unrelated.touch()
        assert is_duplicated_namespace_init(unrelated) is False


class TestInitializeBreezePrek:
    def test_raises_when_not_main(self):
        with pytest.raises(SystemExit, match="intended to be executed"):
            initialize_breeze_prek("some_module", "script.py")

    def test_exits_when_skip_env_set(self, monkeypatch):
        monkeypatch.setenv("SKIP_BREEZE_PREK_HOOKS", "1")
        with pytest.raises(SystemExit) as exc_info:
            initialize_breeze_prek("__main__", "script.py")
        assert exc_info.value.code == 0

    def test_exits_when_breeze_not_found(self, monkeypatch):
        monkeypatch.delenv("SKIP_BREEZE_PREK_HOOKS", raising=False)
        monkeypatch.setattr("shutil.which", lambda _: None)
        with pytest.raises(SystemExit) as exc_info:
            initialize_breeze_prek("__main__", "script.py")
        assert exc_info.value.code == 1


class TestDescribeBreezeNotRunningFromLock:
    @staticmethod
    def _install(tmp_path, monkeypatch, breeze_body: str, setup_version: str = "2"):
        breeze_bin = tmp_path / "breeze"
        breeze_bin.write_text(breeze_body)
        setup_breeze = tmp_path / "setup_breeze"
        setup_breeze.write_text(f'SHIM_VERSION="{setup_version}"\n')
        monkeypatch.setattr(common_prek_utils, "SETUP_BREEZE_PATH", setup_breeze)
        monkeypatch.setattr(common_prek_utils, "BREEZE_LOCKED_VENV_PATH", tmp_path / "locked" / ".venv")
        monkeypatch.setattr(common_prek_utils.shutil, "which", lambda _: str(breeze_bin))
        return breeze_bin

    def _shim(self, version: int | None) -> str:
        version_line = f"# breeze-shim-version: {version}\n" if version is not None else ""
        return f"#!/usr/bin/env bash\n# {common_prek_utils.BREEZE_SHIM_MARKER}\n{version_line}"

    def test_reports_an_outdated_shim(self, tmp_path, monkeypatch):
        self._install(tmp_path, monkeypatch, self._shim(1))
        assert "needs to be upgraded" in common_prek_utils.describe_breeze_not_running_from_lock()

    def test_reports_a_shim_predating_versioning(self, tmp_path, monkeypatch):
        self._install(tmp_path, monkeypatch, self._shim(None))
        assert "pre-versioning" in common_prek_utils.describe_breeze_not_running_from_lock()

    def test_reports_a_legacy_global_install(self, tmp_path, monkeypatch):
        self._install(
            tmp_path, monkeypatch, "#!/usr/bin/env python\nfrom airflow_breeze.breeze import main\n"
        )
        assert "legacy global install" in common_prek_utils.describe_breeze_not_running_from_lock()

    def test_accepts_a_current_shim(self, tmp_path, monkeypatch):
        self._install(tmp_path, monkeypatch, self._shim(2))
        assert common_prek_utils.describe_breeze_not_running_from_lock() is None

    def test_accepts_the_locked_venv_ci_syncs(self, tmp_path, monkeypatch):
        venv_bin = tmp_path / "locked" / ".venv" / "bin"
        venv_bin.mkdir(parents=True)
        (venv_bin / "breeze").write_text("#!/usr/bin/env python\n")
        monkeypatch.setattr(common_prek_utils, "BREEZE_LOCKED_VENV_PATH", tmp_path / "locked" / ".venv")
        monkeypatch.setattr(common_prek_utils.shutil, "which", lambda _: str(venv_bin / "breeze"))
        assert common_prek_utils.describe_breeze_not_running_from_lock() is None

    def test_accepts_a_missing_breeze(self, monkeypatch):
        monkeypatch.setattr(common_prek_utils.shutil, "which", lambda _: None)
        assert common_prek_utils.describe_breeze_not_running_from_lock() is None


class TestTemporaryTscProject:
    def test_creates_temp_tsconfig(self, tmp_path):
        tsconfig = tmp_path / "tsconfig.json"
        tsconfig.write_text("{}")
        with temporary_tsc_project(tsconfig, ["src/app.ts", "src/main.ts"]) as temp:
            content = Path(temp.name).read_text()
            assert '"src/app.ts"' in content
            assert '"src/main.ts"' in content
            assert f"./{tsconfig.name}" in content

    def test_raises_when_tsconfig_missing(self, tmp_path):
        missing = tmp_path / "nonexistent.json"
        with pytest.raises(RuntimeError, match="Cannot find"):
            with temporary_tsc_project(missing, []):
                pass

    def test_extends_original_tsconfig(self, tmp_path):
        tsconfig = tmp_path / "tsconfig.base.json"
        tsconfig.write_text("{}")
        with temporary_tsc_project(tsconfig, ["file.ts"]) as temp:
            content = Path(temp.name).read_text()
            assert f'"extends": "./{tsconfig.name}"' in content
            assert '"include": ["file.ts"]' in content


def _git(repo: Path, *args: str | Path) -> str:
    return subprocess.run(["git", *args], cwd=repo, capture_output=True, text=True, check=True).stdout


@pytest.fixture
def git_repo(tmp_path, monkeypatch):
    """A repository with two commits, as the current directory."""
    monkeypatch.delenv("PRE_COMMIT_FROM_REF", raising=False)
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", os.fspath(tmp_path.joinpath("gitconfig")))
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    for name in ("AUTHOR", "COMMITTER"):
        monkeypatch.setenv(f"GIT_{name}_NAME", "Test")
        monkeypatch.setenv(f"GIT_{name}_EMAIL", "test@example.com")
    repo = tmp_path.joinpath("repo")
    subprocess.run(["git", "init", "-q", "-b", "main", repo], check=True)
    for content in ("one", "two"):
        repo.joinpath("file.txt").write_text(content)
        _git(repo, "add", "file.txt")
        _git(repo, "commit", "-q", "-m", content)
    monkeypatch.chdir(repo)
    return repo


class TestGetCommitBaseRef:
    def test_from_ref_is_used(self, git_repo, monkeypatch):
        monkeypatch.setenv("PRE_COMMIT_FROM_REF", "main~1")
        assert get_commit_base_ref("file.txt") == "main~1"
        assert get_commit_base_ref() == "main~1"

    def test_staged_change_means_head(self, git_repo):
        git_repo.joinpath("file.txt").write_text("three")
        _git(git_repo, "add", "file.txt")
        assert get_commit_base_ref("file.txt") == "HEAD"

    def test_unrelated_staged_change_has_no_base(self, git_repo):
        # As with ``prek run --files file.txt`` while something else is staged.
        git_repo.joinpath("other.txt").write_text("other")
        _git(git_repo, "add", "other.txt")
        assert get_commit_base_ref("file.txt") is None

    def test_no_paths_has_no_base(self, git_repo):
        git_repo.joinpath("file.txt").write_text("three")
        _git(git_repo, "add", "file.txt")
        assert get_commit_base_ref() is None

    def test_committed_tree_has_no_base(self, git_repo):
        # As when CI checks a list of files: the tree is HEAD itself.
        git_repo.joinpath("file.txt").write_text("unstaged")
        assert get_commit_base_ref("file.txt") is None


class TestResolveCommit:
    def test_resolves_to_commit(self, git_repo):
        assert resolve_commit("HEAD") == _git(git_repo, "rev-parse", "HEAD").strip()
        assert resolve_commit("main~1") == _git(git_repo, "rev-parse", "HEAD~1").strip()

    def test_unknown_ref_is_none(self, git_repo):
        assert resolve_commit("no-such-ref") is None


class TestChangedSinceMergeBase:
    def test_path_changed_on_branch(self, git_repo):
        _git(git_repo, "checkout", "-q", "-b", "feature")
        git_repo.joinpath("versions").mkdir()
        git_repo.joinpath("versions", "v1.py").write_text("v1")
        _git(git_repo, "add", "versions")
        _git(git_repo, "commit", "-q", "-m", "Add a version")
        assert changed_since_merge_base("main", "versions") is True
        assert changed_since_merge_base("main", "file.txt") is False

    def test_staged_change_counts(self, git_repo):
        git_repo.joinpath("versions").mkdir()
        git_repo.joinpath("versions", "v1.py").write_text("v1")
        _git(git_repo, "add", "versions")
        assert changed_since_merge_base("main", "versions") is True

    def test_unknown_ref_is_unchanged(self, git_repo):
        assert changed_since_merge_base("no-such-ref", "file.txt") is False


class TestTemporaryWorktree:
    def test_checks_out_ref_and_cleans_up(self, git_repo):
        with temporary_worktree("main~1") as worktree_path:
            assert worktree_path.joinpath("file.txt").read_text() == "one"
        assert not worktree_path.exists()
        assert _git(git_repo, "worktree", "list").count("\n") == 1

    def test_checked_out_branch_can_be_used(self, git_repo):
        # Detached, so a branch checked out elsewhere does not conflict.
        with temporary_worktree("main") as worktree_path:
            assert worktree_path.joinpath("file.txt").read_text() == "two"

    def test_cleans_up_on_error(self, git_repo):
        with pytest.raises(RuntimeError), temporary_worktree("HEAD") as worktree_path:
            raise RuntimeError("boom")
        assert not worktree_path.exists()
        assert _git(git_repo, "worktree", "list").count("\n") == 1


class TestGetTargetBranch:
    @pytest.mark.parametrize(
        ("github_base_ref", "default_branch", "expected"),
        [
            ("v3-1-test", "main", "v3-1-test"),
            (None, "v3-0-test", "v3-0-test"),
            ("", "v3-0-test", "v3-0-test"),
            (None, None, "main"),
            ("", "", "main"),
        ],
    )
    def test_resolves_target_branch(self, monkeypatch, github_base_ref, default_branch, expected):
        if github_base_ref is None:
            monkeypatch.delenv("GITHUB_BASE_REF", raising=False)
        else:
            monkeypatch.setenv("GITHUB_BASE_REF", github_base_ref)
        if default_branch is None:
            monkeypatch.delenv("DEFAULT_BRANCH", raising=False)
        else:
            monkeypatch.setenv("DEFAULT_BRANCH", default_branch)
        assert get_target_branch() == expected


class TestGetChangedFiles:
    def test_returns_explicit_filenames(self):
        assert get_changed_files(["a.py", "b.py"]) == ["a.py", "b.py"]

    def test_falls_back_to_staged_files(self, git_repo):
        git_repo.joinpath("staged.py").write_text("x = 1\n")
        _git(git_repo, "add", "staged.py")
        assert get_changed_files([]) == ["staged.py"]

    def test_returns_empty_when_nothing_staged(self, git_repo):
        assert get_changed_files([]) == []


class TestFetchTargetBranchRef:
    def test_fetches_target_branch_from_remote(self, git_repo, tmp_path, monkeypatch):
        monkeypatch.setenv("GITHUB_BASE_REF", "release-branch")
        origin = tmp_path.joinpath("origin.git")
        subprocess.run(["git", "init", "-q", "--bare", "-b", "main", origin], check=True)
        _git(git_repo, "remote", "add", "origin", origin)
        _git(git_repo, "push", "-q", "origin", "HEAD:release-branch")
        _git(git_repo, "update-ref", "-d", "refs/remotes/origin/release-branch")

        ref = fetch_target_branch_ref()
        assert ref == "origin/release-branch"
        assert resolve_commit(ref) == resolve_commit("HEAD")

    def test_returns_ref_even_when_fetch_fails(self, git_repo, monkeypatch):
        monkeypatch.delenv("GITHUB_BASE_REF", raising=False)
        monkeypatch.delenv("DEFAULT_BRANCH", raising=False)
        assert fetch_target_branch_ref() == "origin/main"
