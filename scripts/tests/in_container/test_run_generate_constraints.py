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
import re
from pathlib import Path
from threading import Barrier
from types import SimpleNamespace
from unittest import mock

import pytest
import run_generate_constraints as m
from packaging.requirements import Requirement


@pytest.mark.parametrize(
    ("python_version", "hdfs_requirements"),
    [("3.12", ["apache-airflow-providers-apache-hdfs"]), ("3.15", [])],
)
@mock.patch.object(m, "download_latest_constraint_file", autospec=True)
@mock.patch.object(m, "find_pre_release_provider_pins", autospec=True, return_value={})
@mock.patch.object(m, "build_pinned_provider_requirements", autospec=True)
@mock.patch.object(m, "run_command", autospec=True, side_effect=RuntimeError("installation captured"))
def test_pypi_install_preserves_extras_for_selected_providers(
    mock_run, mock_requirements, mock_candidates, mock_download, tmp_path, python_version, hdfs_requirements
):
    selected_providers = ["apache-airflow-providers-amazon==9.10.0", *hdfs_requirements]
    mock_requirements.return_value = selected_providers
    config = _config(tmp_path / "latest.txt", tmp_path / "current.txt")
    config.python = python_version
    config.fail_on_pending_provider_candidates = False
    config.github_actions = False

    with pytest.raises(RuntimeError, match="installation captured"):
        m.generate_constraints_pypi_providers(config)

    command = mock_run.call_args.kwargs["cmd"]
    root = Requirement(
        next(arg for arg in command if arg.startswith(("apache-airflow[", "apache-airflow==")))
    )
    assert str(root.specifier) == f"=={m.AIRFLOW_VERSION}"
    assert {"apache-atlas", "async", "ldap", "memray", "sentry"} <= root.extras
    assert {"aiobotocore", "amazon-aws-auth", "s3fs"} <= root.extras
    assert ("apache-webhdfs" in root.extras) == bool(hdfs_requirements)
    assert root.extras.isdisjoint({"all", "google-auth", "pandas"})
    assert f"apache-airflow-core[all]=={m.AIRFLOW_CORE_VERSION}" in command
    assert set(selected_providers) <= set(command)


def _config(
    latest: Path,
    current: Path,
    constraints_dir: Path | None = None,
    allow_pre_releases: bool = False,
) -> SimpleNamespace:
    return SimpleNamespace(
        latest_constraints_file=latest,
        current_constraints_file=current,
        constraints_dir=constraints_dir if constraints_dir is not None else latest.parent,
        python="3.11",
        allow_pre_releases=allow_pre_releases,
    )


def _file(
    *, yanked: bool = False, requires_python: str | None = ">=3.11", uploaded: str | None = None
) -> dict:
    pypi_file: dict = {"yanked": yanked, "requires_python": requires_python}
    if uploaded is not None:
        pypi_file["upload_time_iso_8601"] = f"{uploaded}T12:00:00.000000Z"
    return pypi_file


class _FakeResponse:
    def __init__(self, payload: dict, status_code: int = 200):
        self._payload = payload
        self.status_code = status_code

    def json(self) -> dict:
        return self._payload

    def raise_for_status(self) -> None:
        if self.status_code >= 400:
            raise AssertionError(f"Unexpected status {self.status_code}")


class TestReadProviderVersionsFromConstraints:
    def test_extracts_only_providers_and_strips_markers(self, tmp_path):
        constraints = tmp_path / "constraints.txt"
        constraints.write_text(
            "requests==2.0.0\n"
            "apache-airflow-providers-amazon==8.0.0\n"
            "apache-airflow-providers-http==4.0.0; python_version < '3.11'\n"
            "  apache-airflow-providers-google==10.0.0  \n"
            "apache-airflow-providers-broken-no-version\n"
        )
        assert m._read_provider_versions_from_constraints(constraints) == {
            "apache-airflow-providers-amazon": "8.0.0",
            "apache-airflow-providers-http": "4.0.0",
            "apache-airflow-providers-google": "10.0.0",
        }


class TestFindPreReleaseProviderPins:
    def test_returns_only_the_providers_pinned_at_a_pre_release(self, tmp_path):
        constraints = tmp_path / "constraints.txt"
        constraints.write_text(
            "opentelemetry-exporter-prometheus==0.65b0\n"
            "apache-airflow-providers-amazon==9.39.0\n"
            "apache-airflow-providers-common-ai==1.1.0rc1\n"
            "apache-airflow-providers-openlineage==2.21.0b1\n"
            "apache-airflow-providers-broken==not-a-version\n"
        )

        assert m.find_pre_release_provider_pins(constraints) == {
            "apache-airflow-providers-common-ai": "1.1.0rc1",
            "apache-airflow-providers-openlineage": "2.21.0b1",
        }

    def test_missing_baseline_has_no_pins(self, tmp_path):
        assert m.find_pre_release_provider_pins(tmp_path / "missing.txt") == {}


class TestCheckBaselinePreReleasesUnchanged:
    def test_passes_when_the_baseline_candidates_did_not_change(self, tmp_path):
        latest = tmp_path / "latest.txt"
        latest.write_text(
            "apache-airflow-providers-common-ai==1.1.0rc1\napache-airflow-providers-amazon==9.0.1\n"
        )

        m.check_baseline_pre_releases_unchanged(
            _config(latest, tmp_path / "current.txt"), {"apache-airflow-providers-common-ai": "1.1.0rc1"}
        )

    def test_fails_when_a_candidate_was_published_during_the_generation(self, tmp_path):
        latest = tmp_path / "latest.txt"
        latest.write_text("apache-airflow-providers-common-ai==1.1.0rc1\n")

        with pytest.raises(SystemExit) as exc_info:
            m.check_baseline_pre_releases_unchanged(_config(latest, tmp_path / "current.txt"), {})

        assert exc_info.value.code == 1


class TestCheckProvidersNotDowngraded:
    def test_exits_and_writes_slack_payload_when_a_provider_is_downgraded(self, tmp_path, monkeypatch):
        monkeypatch.delenv("SLACK_CHANNEL", raising=False)
        monkeypatch.setenv("GITHUB_SERVER_URL", "https://github.com")
        monkeypatch.setenv("GITHUB_REPOSITORY", "apache/airflow")
        monkeypatch.setenv("GITHUB_RUN_ID", "12345")
        latest = tmp_path / "latest.txt"
        current = tmp_path / "current.txt"
        latest.write_text("apache-airflow-providers-amazon==8.0.0\napache-airflow-providers-google==10.0.0\n")
        # amazon is downgraded, google is upgraded.
        current.write_text(
            "apache-airflow-providers-amazon==7.5.0\napache-airflow-providers-google==10.1.0\n"
        )
        with pytest.raises(SystemExit) as exc_info:
            m.check_providers_not_downgraded(_config(latest, current, constraints_dir=tmp_path))
        assert exc_info.value.code == 1
        payload = json.loads((tmp_path / "provider-downgrade-slack-message.json").read_text())
        assert payload["channel"] == "internal-airflow-ci-cd"
        assert payload["unfurl_links"] is False
        assert payload["unfurl_media"] is False
        text_blocks = json.dumps(payload["blocks"])
        assert "apache-airflow-providers-amazon" in text_blocks
        assert "apache-airflow-providers-google" not in text_blocks
        assert "https://github.com/apache/airflow/actions/runs/12345" in text_blocks

    def test_slack_channel_is_overridable_via_env(self, tmp_path, monkeypatch):
        monkeypatch.setenv("SLACK_CHANNEL", "some-other-channel")
        m.write_provider_downgrade_slack_message(
            _config(tmp_path / "latest.txt", tmp_path / "current.txt", constraints_dir=tmp_path),
            [("apache-airflow-providers-amazon", "8.0.0", "7.5.0")],
        )
        payload = json.loads((tmp_path / "provider-downgrade-slack-message.json").read_text())
        assert payload["channel"] == "some-other-channel"

    def test_skips_the_check_for_a_release_candidate(self, tmp_path):
        latest = tmp_path / "latest.txt"
        current = tmp_path / "current.txt"
        latest.write_text("apache-airflow-providers-amazon==8.0.0\n")
        current.write_text("apache-airflow-providers-amazon==7.5.0\n")

        m.check_providers_not_downgraded(_config(latest, current, allow_pre_releases=True))

        assert not (tmp_path / "provider-downgrade-slack-message.json").exists()

    def test_a_candidate_in_the_baseline_is_not_a_downgrade(self, tmp_path):
        latest = tmp_path / "latest.txt"
        current = tmp_path / "current.txt"
        latest.write_text("apache-airflow-providers-common-ai==1.1.0rc1\n")
        current.write_text("apache-airflow-providers-common-ai==1.0.0\n")

        m.check_providers_not_downgraded(_config(latest, current))

        assert not (tmp_path / "provider-downgrade-slack-message.json").exists()

    def test_passes_when_no_provider_is_downgraded(self, tmp_path):
        latest = tmp_path / "latest.txt"
        current = tmp_path / "current.txt"
        latest.write_text("apache-airflow-providers-amazon==8.0.0\n")
        current.write_text(
            "apache-airflow-providers-amazon==8.1.0\napache-airflow-providers-google==10.0.0\n"
        )
        m.check_providers_not_downgraded(_config(latest, current))

    def test_passes_when_provider_removed_from_current(self, tmp_path):
        latest = tmp_path / "latest.txt"
        current = tmp_path / "current.txt"
        latest.write_text("apache-airflow-providers-amazon==8.0.0\n")
        current.write_text("apache-airflow-providers-google==10.0.0\n")
        m.check_providers_not_downgraded(_config(latest, current))

    def test_skips_when_latest_file_missing(self, tmp_path):
        current = tmp_path / "current.txt"
        current.write_text("apache-airflow-providers-amazon==7.0.0\n")
        m.check_providers_not_downgraded(_config(tmp_path / "missing.txt", current))

    def test_skips_uncomparable_versions_without_error(self, tmp_path):
        latest = tmp_path / "latest.txt"
        current = tmp_path / "current.txt"
        latest.write_text("apache-airflow-providers-amazon==not-a-version\n")
        current.write_text("apache-airflow-providers-amazon==also-bad\n")
        m.check_providers_not_downgraded(_config(latest, current))


class TestFindNewestVersionInPypi:
    @pytest.mark.parametrize(
        "releases, allow_pre_releases, expected",
        [
            pytest.param(
                {"1.0.0": [_file()], "1.1.0": [_file()]},
                False,
                "1.1.0",
                id="newest-final-release",
            ),
            pytest.param(
                {"1.1.0": [_file()], "1.2.0rc1": [_file()]},
                True,
                "1.2.0rc1",
                id="candidate-newer-than-the-release-wins-when-allowed",
            ),
            pytest.param(
                {"1.1.0": [_file()], "1.2.0rc1": [_file()]},
                False,
                "1.1.0",
                id="candidate-is-ignored-when-not-allowed",
            ),
            pytest.param(
                {"1.1.0rc1": [_file()], "1.1.0": [_file()]},
                True,
                "1.1.0",
                id="superseded-candidate-loses-to-its-release",
            ),
            pytest.param(
                {"1.0.0": [_file()], "1.1.0": [_file(yanked=True)]},
                False,
                "1.0.0",
                id="yanked-version-is-passed-over",
            ),
            pytest.param(
                {"1.0.0": [_file()], "1.1.0": []},
                False,
                "1.0.0",
                id="version-with-no-files-is-passed-over",
            ),
            pytest.param(
                {"1.0.0": [_file()], "1.1.0": [_file(requires_python=">=3.12")]},
                False,
                "1.0.0",
                id="version-excluded-by-requires-python-is-passed-over",
            ),
            pytest.param(
                {"1.0.0": [_file()], "not-a-version": [_file()]},
                False,
                "1.0.0",
                id="unparseable-version-is-passed-over",
            ),
            pytest.param(
                {"1.0.0": [_file(requires_python=None)]},
                False,
                "1.0.0",
                id="file-without-requires-python-is-installable",
            ),
            pytest.param(
                {"1.0.0": [_file(requires_python="not-a-specifier")]},
                False,
                "1.0.0",
                id="file-with-broken-requires-python-is-not-excluded",
            ),
            pytest.param(
                {"1.22.0": [_file(uploaded="2026-12-01")], "2.0.0rc1": [_file(uploaded="2026-11-20")]},
                True,
                "1.22.0",
                id="candidate-uploaded-before-the-last-release-is-passed-over",
            ),
            pytest.param(
                {
                    "1.22.0": [_file(uploaded="2026-12-01")],
                    "2.0.0rc1": [_file(uploaded="2026-11-20")],
                    "2.0.0rc2": [_file(uploaded="2026-12-02")],
                },
                True,
                "2.0.0rc2",
                id="candidate-uploaded-after-the-last-release-wins",
            ),
            pytest.param(
                {
                    "1.22.0": [_file(uploaded="2026-12-01"), _file(uploaded="2026-12-03", yanked=True)],
                    "2.0.0rc1": [_file(uploaded="2026-12-02")],
                },
                True,
                "2.0.0rc1",
                id="release-upload-time-ignores-uninstallable-files",
            ),
            pytest.param(
                {
                    "1.22.0": [_file(uploaded="2026-12-01")],
                    "1.23.0": [_file(uploaded="2026-12-05", yanked=True)],
                    "2.0.0rc1": [_file(uploaded="2026-12-02")],
                },
                True,
                "2.0.0rc1",
                id="yanked-release-does-not-make-a-candidate-stale",
            ),
            pytest.param(
                {
                    "1.22.0": [_file(uploaded="2026-12-01")],
                    "2.0.0rc1": [_file(uploaded="2026-12-02")],
                    "1.23.0rc1": [_file(uploaded="2026-12-04")],
                },
                True,
                "1.23.0rc1",
                id="candidate-uploaded-before-a-newer-pending-candidate-is-passed-over",
            ),
            pytest.param(
                {
                    "1.22.0": [_file(uploaded="2026-12-01")],
                    "1.23.0rc1": [_file(uploaded="2026-12-02")],
                    "1.23.0": [_file(uploaded="2026-12-05")],
                    "2.0.0rc1": [_file(uploaded="2026-12-06")],
                },
                True,
                "2.0.0rc1",
                id="released-candidate-does-not-block-a-later-candidate",
            ),
            pytest.param(
                {
                    "1.22.0": [_file(uploaded="2026-12-01")],
                    "2.0.0rc1": [_file(uploaded="2026-12-02")],
                    "1.23.0rc1": [_file(uploaded="2026-12-04", yanked=True)],
                },
                True,
                "2.0.0rc1",
                id="yanked-candidate-does-not-block-an-earlier-candidate",
            ),
            pytest.param({"1.0.0": [_file(yanked=True)]}, False, None, id="nothing-installable-is-unpinned"),
            pytest.param({"1.0.0rc1": [_file()]}, False, None, id="only-a-candidate-is-unpinned"),
        ],
    )
    def test_picks_the_newest_installable_version(self, monkeypatch, releases, allow_pre_releases, expected):
        monkeypatch.setattr(m.requests, "get", lambda url, timeout: _FakeResponse({"releases": releases}))

        newest = m.find_newest_version_in_pypi("apache-airflow-providers-amazon", "3.11", allow_pre_releases)

        assert newest == expected

    @pytest.mark.parametrize(
        "releases, expected",
        [
            pytest.param(
                {"1.0.0": [_file()], "1.1.0rc1": [_file()]},
                "1.1.0rc1",
                id="candidate-the-baseline-pins-is-kept",
            ),
            pytest.param(
                {"1.0.0": [_file()], "1.1.0rc1": [_file()], "1.1.0rc2": [_file()]},
                "1.1.0rc1",
                id="other-candidates-stay-ignored",
            ),
            pytest.param(
                {"1.0.0": [_file()], "1.1.0rc1": [_file()], "1.1.0": [_file()]},
                "1.1.0",
                id="released-candidate-gives-way-to-its-release",
            ),
            pytest.param(
                {"1.0.0": [_file()], "1.1.0rc1": [_file(yanked=True)]},
                "1.0.0",
                id="yanked-candidate-is-dropped",
            ),
            pytest.param(
                {"1.0.0": [_file(uploaded="2026-12-01")], "1.1.0rc1": [_file(uploaded="2026-11-20")]},
                "1.0.0",
                id="kept-candidate-overtaken-by-a-later-release-is-dropped",
            ),
        ],
    )
    def test_keeps_the_candidate_the_baseline_pins(self, monkeypatch, releases, expected):
        monkeypatch.setattr(m.requests, "get", lambda url, timeout: _FakeResponse({"releases": releases}))

        newest = m.find_newest_version_in_pypi(
            "apache-airflow-providers-common-ai", "3.11", False, kept_pre_release="1.1.0rc1"
        )

        assert newest == expected

    def test_unpublished_distribution_is_unpinned(self, monkeypatch):
        monkeypatch.setattr(m.requests, "get", lambda url, timeout: _FakeResponse({}, status_code=404))

        assert m.find_newest_version_in_pypi("apache-airflow-providers-brand-new", "3.11", True) is None


@mock.patch.object(m.requests.Session, "close", autospec=True)
@mock.patch.object(m.requests.Session, "get", autospec=True)
@pytest.mark.parametrize("workers", [1, 2])
def test_provider_lookups_reuse_and_close_the_worker_session(mock_get, mock_close, monkeypatch, workers):
    monkeypatch.setattr(m, "PYPI_LOOKUP_PARALLELISM", workers)
    monkeypatch.setattr(m, "get_all_active_provider_distributions", lambda _: ["a", "b"])
    ready = Barrier(workers, timeout=10)

    def respond(session, url, timeout):
        ready.wait()
        return _FakeResponse({"releases": {"1.0": [_file()]}})

    mock_get.side_effect = respond
    assert m.build_pinned_provider_requirements("3.11", False) == ["a==1.0", "b==1.0"]
    sessions = {call.args[0] for call in mock_get.call_args_list}
    assert len(sessions) == workers
    assert mock_close.call_count == workers
    mock_close.assert_has_calls([mock.call(session) for session in sessions], any_order=True)


class TestBuildPinnedProviderRequirements:
    """Providers are pinned at what PyPI holds rather than left for the resolution to pick."""

    def test_every_provider_is_pinned_to_its_newest_pypi_version(self, monkeypatch):
        monkeypatch.setattr(
            m,
            "get_all_active_provider_distributions",
            lambda python_version=None: [
                "apache-airflow-providers-amazon",
                "apache-airflow-providers-cncf-kubernetes",
                "apache-airflow-providers-brand-new",
            ],
        )
        newest = {
            "apache-airflow-providers-amazon": "9.0.0rc1",
            "apache-airflow-providers-cncf-kubernetes": "10.20.0",
            "apache-airflow-providers-brand-new": None,
        }
        monkeypatch.setattr(
            m,
            "find_newest_version_in_pypi",
            lambda dist, python_version, allow_pre_releases, kept_pre_release: newest[dist],
        )

        assert m.build_pinned_provider_requirements("3.11", True) == [
            "apache-airflow-providers-amazon==9.0.0rc1",
            "apache-airflow-providers-cncf-kubernetes==10.20.0",
            "apache-airflow-providers-brand-new",
        ]

    @pytest.mark.parametrize(
        ("python_version", "provider_version", "expected"),
        [
            ("3.14", "6.20.0", ["apache-airflow-providers-snowflake==6.20.0"]),
            ("3.15", "6.20.0", []),
            ("3.15", "6.21.0rc1", []),
            ("3.15", "6.21.0", []),
            ("3.15", "6.22.0rc1", ["apache-airflow-providers-snowflake==6.22.0rc1"]),
            ("3.15", None, ["apache-airflow-providers-snowflake"]),
        ],
    )
    def test_snowflake_requires_a_release_with_python_315_support(
        self, monkeypatch, python_version, provider_version, expected
    ):
        monkeypatch.setattr(
            m, "get_all_active_provider_distributions", lambda _: ["apache-airflow-providers-snowflake"]
        )
        monkeypatch.setattr(m, "find_newest_version_in_pypi", lambda *args: provider_version)

        assert m.build_pinned_provider_requirements(python_version, True) == expected

    def test_the_python_version_and_the_pre_release_choice_reach_the_lookup(self, monkeypatch):
        """Providers excluded on a Python version must not be named, nor pinned to a version it cannot install."""
        seen_for_distributions: list[str | None] = []
        seen_for_lookup: list[tuple[str, bool]] = []

        def fake_distributions(python_version=None):
            seen_for_distributions.append(python_version)
            return ["apache-airflow-providers-amazon"]

        def fake_lookup(distribution, python_version, allow_pre_releases, kept_pre_release):
            seen_for_lookup.append((python_version, allow_pre_releases))
            return "9.0.0"

        monkeypatch.setattr(m, "get_all_active_provider_distributions", fake_distributions)
        monkeypatch.setattr(m, "find_newest_version_in_pypi", fake_lookup)

        m.build_pinned_provider_requirements("3.14", False)

        assert seen_for_distributions == ["3.14"]
        assert seen_for_lookup == [("3.14", False)]

    def test_baseline_candidates_reach_the_lookup_of_their_provider(self, monkeypatch):
        seen: dict[str, str | None] = {}

        def fake_lookup(distribution, python_version, allow_pre_releases, kept_pre_release):
            seen[distribution] = kept_pre_release
            return kept_pre_release or "9.0.0"

        monkeypatch.setattr(
            m,
            "get_all_active_provider_distributions",
            lambda python_version=None: [
                "apache-airflow-providers-amazon",
                "apache-airflow-providers-common-ai",
            ],
        )
        monkeypatch.setattr(m, "find_newest_version_in_pypi", fake_lookup)

        pins = m.build_pinned_provider_requirements(
            "3.11", False, kept_pre_releases={"apache-airflow-providers-common-ai": "1.1.0rc1"}
        )

        assert seen == {
            "apache-airflow-providers-amazon": None,
            "apache-airflow-providers-common-ai": "1.1.0rc1",
        }
        assert pins == [
            "apache-airflow-providers-amazon==9.0.0",
            "apache-airflow-providers-common-ai==1.1.0rc1",
        ]

    def test_final_release_fails_on_a_candidate_neither_released_nor_yanked(self, monkeypatch, capsys):
        seen_allow_pre_releases: list[bool] = []
        newest = {
            "apache-airflow-providers-amazon": "9.39.0",
            "apache-airflow-providers-common-ai": "1.1.0rc1",
            "apache-airflow-providers-microsoft-azure": "15.3.0rc1",
        }

        def fake_lookup(distribution, python_version, allow_pre_releases, kept_pre_release):
            seen_allow_pre_releases.append(allow_pre_releases)
            return newest[distribution]

        monkeypatch.setattr(
            m, "get_all_active_provider_distributions", lambda python_version=None: list(newest)
        )
        monkeypatch.setattr(m, "find_newest_version_in_pypi", fake_lookup)

        with pytest.raises(SystemExit) as exc_info:
            m.build_pinned_provider_requirements("3.11", False, fail_on_pending_candidates=True)

        assert exc_info.value.code == 1
        assert set(seen_allow_pre_releases) == {True}
        output = re.sub(r"\x1b\[[0-9;]*m", "", capsys.readouterr().out)
        assert "apache-airflow-providers-common-ai==1.1.0rc1" in output
        assert "apache-airflow-providers-microsoft-azure==15.3.0rc1" in output
        assert "apache-airflow-providers-amazon" not in output
        assert "release it" in output
        assert "yank it" in output

    def test_final_release_passes_once_every_candidate_is_released_or_yanked(self, monkeypatch):
        monkeypatch.setattr(
            m,
            "get_all_active_provider_distributions",
            lambda python_version=None: ["apache-airflow-providers-common-ai"],
        )
        monkeypatch.setattr(
            m,
            "find_newest_version_in_pypi",
            lambda dist, python_version, allow_pre_releases, kept_pre_release: "1.1.0",
        )

        assert m.build_pinned_provider_requirements("3.11", False, fail_on_pending_candidates=True) == [
            "apache-airflow-providers-common-ai==1.1.0"
        ]


class TestDownloadLatestConstraintFile:
    @staticmethod
    def _download_config(tmp_path: Path, mode: str = "constraints-source-providers") -> SimpleNamespace:
        return SimpleNamespace(
            latest_constraints_file=tmp_path / "original.txt",
            airflow_constraints_mode=mode,
            constraints_github_repository="apache/airflow",
            default_constraints_branch="constraints-main",
            python="3.15",
        )

    @staticmethod
    def _response(status_code: int = 200, text: str = "", payload: list | None = None) -> SimpleNamespace:
        def raise_for_status():
            if status_code >= 400:
                raise RuntimeError(f"HTTP {status_code}")

        return SimpleNamespace(
            status_code=status_code,
            text=text,
            json=lambda: payload or [],
            raise_for_status=raise_for_status,
        )

    def test_writes_the_downloaded_file(self, tmp_path, monkeypatch):
        config = self._download_config(tmp_path)
        monkeypatch.setattr(m.requests, "get", lambda *args, **kwargs: self._response(text="a==1\n"))

        m.download_latest_constraint_file(config)

        assert config.latest_constraints_file.read_text() == "a==1\n"

    def test_missing_file_for_a_new_python_bootstraps_an_empty_baseline(self, tmp_path, monkeypatch):
        config = self._download_config(tmp_path)
        listing = [
            {"name": "constraints-source-providers-3.14.txt"},
            {"name": "constraints-3.15.txt"},
            {"name": "README.md"},
        ]
        responses = iter([self._response(404), self._response(payload=listing)])
        monkeypatch.setattr(m.requests, "get", lambda *args, **kwargs: next(responses))

        m.download_latest_constraint_file(config)

        assert config.latest_constraints_file.read_text() == ""

    def test_missing_file_is_an_error_when_no_other_python_has_one(self, tmp_path, monkeypatch):
        config = self._download_config(tmp_path)
        listing = [
            {"name": "constraints-3.14.txt"},
            {"name": "constraints-no-providers-3.14.txt"},
            {"name": "constraints-source-providers-3.15.txt"},
        ]
        responses = iter([self._response(404), self._response(payload=listing)])
        monkeypatch.setattr(m.requests, "get", lambda *args, **kwargs: next(responses))

        with pytest.raises(RuntimeError, match="HTTP 404"):
            m.download_latest_constraint_file(config)

        assert not config.latest_constraints_file.exists()

    def test_other_http_errors_are_not_treated_as_a_first_publication(self, tmp_path, monkeypatch):
        config = self._download_config(tmp_path)
        monkeypatch.setattr(m.requests, "get", lambda *args, **kwargs: self._response(500))

        with pytest.raises(RuntimeError, match="HTTP 500"):
            m.download_latest_constraint_file(config)
