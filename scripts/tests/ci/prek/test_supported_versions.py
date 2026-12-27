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

import textwrap

import pytest
from ci.prek import supported_versions as hook

README = textwrap.dedent(
    """\
    |            | Main version (dev)  | Stable version (3.3.0)   | Deprecate version (2.11.2)   |
    |------------|---------------------|--------------------------|------------------------------|
    files in the orphan `constraints-main` and `constraints-2-0` branches.

    pip install 'apache-airflow==3.3.0' \\
     --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.3.0/constraints-3.11.txt"

    pip install 'apache-airflow[postgres,google]==3.3.0' \\
     --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.3.0/constraints-3.11.txt"
    """
)


class TestUpdateStableVersionInReadme:
    def test_updates_header_and_pins(self):
        result = hook.update_stable_version_in_readme(README, "3.3.2")

        assert result == README.replace("3.3.0", "3.3.2")

    def test_keeps_table_cell_width(self):
        result = hook.update_stable_version_in_readme(README, "3.3.10")

        header, separator = result.splitlines()[:2]
        assert "| Stable version (3.3.10)  |" in header
        assert len(header) == len(separator)

    def test_is_idempotent(self):
        once = hook.update_stable_version_in_readme(README, "3.3.2")

        assert hook.update_stable_version_in_readme(once, "3.3.2") == once

    @pytest.mark.parametrize(
        "removed",
        [
            pytest.param(["Stable version (3.3.0)"], id="header"),
            pytest.param(["'apache-airflow==3.3.0'", "'apache-airflow[postgres,google]==3.3.0'"], id="pip"),
            pytest.param(["/apache/airflow/constraints-3.3.0/"], id="constraints"),
        ],
    )
    def test_raises_when_a_pin_site_disappears(self, removed):
        text = README
        for snippet in removed:
            text = text.replace(snippet, "")

        with pytest.raises(RuntimeError, match="not found in README.md"):
            hook.update_stable_version_in_readme(text, "3.3.2")


def test_latest_published_version_is_current_patch_of_newest_line() -> None:
    assert hook.get_latest_published_airflow_version() == hook.SUPPORTED_VERSIONS[0][1]


def test_generated_constant_files_match_renderer() -> None:
    version = hook.get_latest_published_airflow_version()
    docs_py = hook.DOCS_PY_PATH.read_text()

    assert (
        hook.PYTHON_CONSTANT_START
        + hook.render_python_latest_published_airflow_version(version)
        + hook.PYTHON_CONSTANT_END
        in docs_py
    )
    assert hook.TS_CONSTANT_PATH.read_text() == hook.render_typescript_latest_published_airflow_version(
        version
    )


def test_write_generated_latest_published_constants_skips_unchanged_ts_file(tmp_path, monkeypatch) -> None:
    version = hook.get_latest_published_airflow_version()
    docs_py = tmp_path / "docs.py"
    docs_py.write_text(
        hook.PYTHON_CONSTANT_START
        + hook.render_python_latest_published_airflow_version("0.0.0")
        + hook.PYTHON_CONSTANT_END
    )
    ts_file = tmp_path / "latestPublishedAirflowVersion.ts"

    monkeypatch.setattr(hook, "DOCS_PY_PATH", docs_py)
    monkeypatch.setattr(hook, "TS_CONSTANT_PATH", ts_file)

    hook.write_generated_latest_published_constants()
    expected_ts = hook.render_typescript_latest_published_airflow_version(version)
    assert ts_file.read_text() == expected_ts
    assert (
        hook.PYTHON_CONSTANT_START
        + hook.render_python_latest_published_airflow_version(version)
        + hook.PYTHON_CONSTANT_END
        == docs_py.read_text()
    )

    with monkeypatch.context() as m:
        write_calls: list[str] = []
        original_write_text = type(ts_file).write_text

        def tracked_write_text(self, data, *args, **kwargs):
            write_calls.append(str(self))
            return original_write_text(self, data, *args, **kwargs)

        m.setattr(type(ts_file), "write_text", tracked_write_text)
        hook.write_generated_latest_published_constants()

    assert write_calls == []

    ts_file.write_text("outdated\n")
    hook.write_generated_latest_published_constants()
    assert ts_file.read_text() == expected_ts


@pytest.mark.parametrize(
    "content",
    [
        pytest.param("END\n", id="missing-start"),
        pytest.param("START\n", id="missing-end"),
        pytest.param("END\nSTART\n", id="inverted-markers"),
    ],
)
def test_replace_text_between_raises_on_invalid_markers(tmp_path, content) -> None:
    target = tmp_path / "sample.py"
    target.write_text(content)

    with pytest.raises(RuntimeError, match="marker"):
        hook.replace_text_between(target, "START\n", "END\n", "VALUE\n")
