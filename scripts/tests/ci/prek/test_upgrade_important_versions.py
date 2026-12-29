#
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
"""Unit tests for ``scripts/ci/prek/upgrade_important_versions.py``."""

from __future__ import annotations

import json
from datetime import UTC
from unittest import mock

import pytest


@pytest.fixture
def fake_dockerhub_response(monkeypatch):
    """Patch `requests.get` used by `get_latest_image_version` to return a fixed tag list."""

    def _install(tag_names: list[str]) -> mock.MagicMock:
        from ci.prek import upgrade_important_versions as uiv

        response = mock.MagicMock()
        response.raise_for_status = mock.MagicMock()
        response.json = mock.MagicMock(return_value={"results": [{"name": n} for n in tag_names]})
        get = mock.MagicMock(return_value=response)
        monkeypatch.setattr(uiv.requests, "get", get)
        return get

    return _install


@pytest.mark.parametrize(
    ("tags", "expected"),
    [
        pytest.param(
            ["20260127", "3.23.5", "3.23", "3.22.0", "3", "latest", "edge"],
            "3.23.5",
            id="alpine-real-tag-mix-rejects-date-and-edge",
        ),
        pytest.param(
            ["1.37.0", "1.37", "1", "1.36.1", "musl", "stable"],
            "1.37.0",
            id="busybox-style-tags",
        ),
        pytest.param(
            ["v20260127", "v3.23.5"],
            "v3.23.5",
            id="v-prefixed-tags-with-date",
        ),
        pytest.param(
            ["20260127.1", "3.23.5"],
            "3.23.5",
            id="date-with-revision-suffix-still-rejected",
        ),
    ],
)
def test_get_latest_image_version_rejects_date_shaped_tags(fake_dockerhub_response, tags, expected):
    """A date-shaped daily-build tag must not be picked over a release tag.

    Regression for the alpine `20260127` bump in apache/airflow#66580 — the
    bumper used `packaging.version.Version` to sort tags, but PEP 440 happily
    parses `20260127` as a single-component version that sorts above `3.23`,
    so the script auto-pinned the daily edge image instead of the latest
    release. The fix filters date-shaped tags before the version sort.
    """
    fake_dockerhub_response(tags)
    from ci.prek.upgrade_important_versions import get_latest_image_version

    assert get_latest_image_version("alpine") == expected


def test_date_shaped_tag_regex_matches_only_date_stamps():
    """The pre-filter regex matches date-stamped tags, not legitimate releases."""
    from ci.prek.upgrade_important_versions import _DATE_SHAPED_TAG_RE

    # Date-shaped tags — should match (and therefore be skipped).
    for tag in ["20260127", "v20260127", "20260127.1", "v20260127.10"]:
        assert _DATE_SHAPED_TAG_RE.match(tag) is not None, f"expected match for {tag!r}"

    # Release tags — must not match.
    for tag in ["3.23", "3.23.5", "1.37.0", "v1.37.0", "1", "3", "latest", "stable"]:
        assert _DATE_SHAPED_TAG_RE.match(tag) is None, f"unexpected match for {tag!r}"


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("12 hours", 12.0),
        ("6 hours", 6.0),
        ("1 hour", 1.0),
        ("1 day", 24.0),
        ("4 days", 96.0),
        ("30 minutes", 0.5),
        ("2026-05-21T21:58:56Z", None),
        ("garbage", None),
        ("", None),
    ],
)
def test_parse_duration_hours(value, expected):
    """Duration strings used in `[tool.uv.exclude-newer-package]` translate into hours."""
    from ci.prek.upgrade_important_versions import _parse_duration_hours

    assert _parse_duration_hours(value) == expected


_EXAMPLE_PYPROJECT = """\
[tool.uv.exclude-newer-package]
# Automatically generated exclude-newer-package entries (update_airflow_pyproject_toml.py)
apache-airflow = false
apache-airflow-core = false
# End of automatically generated exclude-newer-package entries

# Manual overrides (kept outside the auto-generated block above so the
# update_airflow_pyproject_toml.py script doesn't clobber them).
# REMOVE BY 2026-05-01 — once 0.11.8 is older than the global 4-day cooldown
# this override is redundant and should be deleted along with the line below.
uv = "12 hours"

# REMOVE BY 2026-05-26 — once 1.0.1 is older than the global 4-day cooldown
# this override is redundant and should be deleted along with the line below.
starlette = "6 hours"

[tool.uv.pip]
exclude-newer = "4 days"

[tool.uv.pip.exclude-newer-package]
# Automatically generated exclude-newer-package-pip entries (update_airflow_pyproject_toml.py)
apache-airflow = false
# End of automatically generated exclude-newer-package-pip entries

# Manual overrides — see the matching block under
# `[tool.uv.exclude-newer-package]` above for rationale.
# REMOVE BY 2026-05-01 along with the matching entry above.
uv = "12 hours"

# REMOVE BY 2026-05-26 along with the matching entry above.
starlette = "6 hours"


[tool.uv.sources]
apache-airflow = {workspace = true}
"""


def test_parse_manual_overrides_returns_duration_entries_only():
    """Manual overrides parse into a {package: hours} mapping, skipping `= false` entries."""
    from ci.prek.upgrade_important_versions import _parse_manual_overrides

    overrides = _parse_manual_overrides(_EXAMPLE_PYPROJECT)
    assert overrides == {"uv": 12.0, "starlette": 6.0}


def test_remove_override_entry_drops_both_section_occurrences():
    """`_remove_override_entry` strips the entry plus its REMOVE BY comments in both sections."""
    from ci.prek.upgrade_important_versions import _remove_override_entry

    pruned = _remove_override_entry(_EXAMPLE_PYPROJECT, "starlette")

    assert "starlette" not in pruned
    # Both `# REMOVE BY 2026-05-26 …` markers are gone.
    assert "2026-05-26" not in pruned
    # The other override survives intact.
    assert 'uv = "12 hours"' in pruned
    assert "2026-05-01" in pruned
    # First-party `false` entries are untouched.
    assert "apache-airflow = false" in pruned
    # Section headers stay where they belong.
    assert "[tool.uv.pip.exclude-newer-package]" in pruned
    assert "[tool.uv.sources]" in pruned


def test_remove_override_entry_is_idempotent():
    """Running the removal twice yields the same output as running it once."""
    from ci.prek.upgrade_important_versions import _remove_override_entry

    once = _remove_override_entry(_EXAMPLE_PYPROJECT, "starlette")
    twice = _remove_override_entry(once, "starlette")
    assert once == twice


def test_remove_override_entry_no_match_is_noop():
    """Removing a package with no override entry returns the text unchanged."""
    from ci.prek.upgrade_important_versions import _remove_override_entry

    assert _remove_override_entry(_EXAMPLE_PYPROJECT, "nonexistent-package") == _EXAMPLE_PYPROJECT


def test_is_version_within_cooldown_uses_per_package_override():
    """A shorter per-package cooldown lets a release through that the global window would block."""
    from datetime import datetime, timedelta

    from ci.prek.upgrade_important_versions import _is_version_within_cooldown

    # Published 2 days ago — inside the 4-day global window, outside a 6-hour window.
    two_days_ago = (datetime.now(UTC) - timedelta(days=2)).isoformat()
    releases = {"1.0.1": [{"upload_time_iso_8601": two_days_ago.replace("+00:00", "Z")}]}

    # No override → global 4-day cooldown applies → version is "within cooldown".
    assert _is_version_within_cooldown(releases, "1.0.1") is True
    # 6-hour override → version is older than that → "outside cooldown".
    assert _is_version_within_cooldown(releases, "1.0.1", cooldown_hours=6) is False


def test_flit_core_upgrade_updates_provider_pyproject_template(monkeypatch):
    """Provider pyproject.toml files are regenerated from the template, so its pin must move with them."""
    from ci.prek import upgrade_important_versions as uiv

    monkeypatch.setattr(uiv, "UPGRADE_FLIT_CORE", True)
    monkeypatch.setattr(uiv, "UPGRADE_PYTHON", False)
    template = (
        uiv.AIRFLOW_ROOT_PATH
        / "dev"
        / "breeze"
        / "src"
        / "airflow_breeze"
        / "templates"
        / "pyproject_TEMPLATE.toml.jinja2"
    )
    files_to_update = dict(uiv.FILES_TO_UPDATE)
    assert template in files_to_update

    new_content = uiv.update_file_with_versions(
        template.read_text(), files_to_update[template], {"flit_core": "99.0.0"}, latest_python_versions={}
    )

    assert 'requires = ["flit_core==99.0.0"]' in new_content


def _catalog_responses(uiv, definitions: dict[str, str]):
    def get(url, **kwargs):
        response = mock.MagicMock(spec=uiv.requests.Response)
        response.text = next(text for debian, text in definitions.items() if f"/debian-{debian}/" in url)
        return response

    return mock.create_autospec(uiv.requests.get, side_effect=get)


@pytest.mark.parametrize(
    ("definitions", "expected"),
    [
        pytest.param(
            {
                "13": "tags:\n  - 3.14-debian13-dev\n  - 3.14.8-debian13-dev\nplatforms:\n",
                "12": "tags:\n  - 3.14-debian12-dev\n  - 3.14.8-debian12-dev\nplatforms:\n",
            },
            "3.14.8",
            id="floating-and-patchlevel-tags",
        ),
        pytest.param(
            {
                "13": "tags:\n  - 3.14.9-debian13-dev\n  - 3.14.15-debian13-dev\n",
                "12": "tags:\n  - 3.14.9-debian12-dev\n  - 3.14.15-debian12-dev\n",
            },
            "3.14.15",
            id="highest-patchlevel-wins-numerically",
        ),
        pytest.param(
            {
                "13": "tags:\n  - 3.14.9-debian13-dev\n",
                "12": "tags:\n  - 3.14.8-debian12-dev\n",
            },
            "3.14.8",
            id="patchlevel-published-for-every-debian-release",
        ),
    ],
)
def test_python_patchlevel_comes_from_the_hardened_image_catalog(monkeypatch, definitions, expected):
    from ci.prek import upgrade_important_versions as uiv

    get = _catalog_responses(uiv, definitions)
    monkeypatch.setattr(uiv.requests, "get", get)

    assert uiv.get_latest_python_version("3.14") == expected
    assert [call.args[0].split("/image/python/")[1] for call in get.call_args_list] == [
        "debian-13/3.14-dev.yaml",
        "debian-12/3.14-dev.yaml",
    ]


def test_python_patchlevel_exits_when_the_catalog_lists_no_tag(monkeypatch):
    from ci.prek import upgrade_important_versions as uiv

    response = mock.MagicMock(spec=uiv.requests.Response)
    response.text = "tags:\n  - 3.14-debian12-dev\n"
    monkeypatch.setattr(uiv.requests, "get", mock.create_autospec(uiv.requests.get, return_value=response))

    with pytest.raises(SystemExit):
        uiv.get_latest_python_version("3.14")


@pytest.mark.parametrize(
    ("package_name", "latest_package_managers", "expected_version"),
    [
        pytest.param("pip", True, "26.3.0", id="pip-latest-package-managers-bypasses-cooldown"),
        pytest.param("pip", False, "26.2.1", id="pip-default-respects-cooldown"),
        pytest.param("uv", True, "0.14.0", id="uv-latest-package-managers-bypasses-cooldown"),
        pytest.param("uv", False, "0.13.1", id="uv-default-respects-cooldown"),
        pytest.param(
            "rich",
            True,
            "13.6.0",
            id="non-package-manager-respects-cooldown-even-with-latest-package-managers",
        ),
    ],
)
def test_get_latest_pypi_version_latest_package_managers(
    monkeypatch, package_name, latest_package_managers, expected_version
):
    from datetime import datetime, timedelta

    from ci.prek import upgrade_important_versions as uiv

    monkeypatch.setattr(uiv, "LATEST_PACKAGE_MANAGERS", latest_package_managers)

    now = datetime.now(UTC)
    two_days_ago = (now - timedelta(days=2)).isoformat().replace("+00:00", "Z")
    ten_days_ago = (now - timedelta(days=10)).isoformat().replace("+00:00", "Z")

    pypi_data = {
        "info": {
            "version": "26.3.0" if package_name == "pip" else "0.14.0" if package_name == "uv" else "13.7.0"
        },
        "releases": {
            "26.2.1" if package_name == "pip" else "0.13.1" if package_name == "uv" else "13.6.0": [
                {"upload_time_iso_8601": ten_days_ago}
            ],
            "26.3.0" if package_name == "pip" else "0.14.0" if package_name == "uv" else "13.7.0": [
                {"upload_time_iso_8601": two_days_ago}
            ],
        },
    }

    response = mock.MagicMock()
    response.raise_for_status = mock.MagicMock()
    response.json = mock.MagicMock(return_value=pypi_data)
    monkeypatch.setattr(uiv.requests, "get", mock.MagicMock(return_value=response))

    assert uiv.get_latest_pypi_version(package_name, should_upgrade=True) == expected_version


OLD_DIGEST = "sha256:" + "0" * 64
NEW_DIGEST = "sha256:" + "1" * 64


def test_python_image_digests_repin_only_the_pinned_references():
    from ci.prek import upgrade_important_versions as uiv

    content = (
        f'ARG BASE_IMAGE="ghcr.io/apache/airflow/base/python:3.13.17-debian13-dev@{OLD_DIGEST}"\n'
        "See ghcr.io/apache/airflow/base/python:3.13.17-debian13-dev for the tag.\n"
    )

    new_content = uiv.update_python_image_digests(content, {"3.13.17-debian13-dev": NEW_DIGEST})

    assert new_content == (
        f'ARG BASE_IMAGE="ghcr.io/apache/airflow/base/python:3.13.17-debian13-dev@{NEW_DIGEST}"\n'
        "See ghcr.io/apache/airflow/base/python:3.13.17-debian13-dev for the tag.\n"
    )


@pytest.mark.parametrize(
    ("existing", "expected_changed"),
    [
        pytest.param({"3.13.16-debian13-dev": OLD_DIGEST}, True, id="moved"),
        pytest.param({"3.13.17-debian13-dev": NEW_DIGEST}, False, id="unchanged"),
    ],
)
def test_python_image_digests_are_written_to_the_pins_file(monkeypatch, tmp_path, existing, expected_changed):
    from ci.prek import upgrade_important_versions as uiv

    pins_file = tmp_path / "hardened_python_image_digests.json"
    pins_file.write_text(json.dumps(existing, indent=2) + "\n")

    assert uiv.write_pins_file(pins_file, {"3.13.17-debian13-dev": NEW_DIGEST}) is expected_changed
    assert json.loads(pins_file.read_text()) == {"3.13.17-debian13-dev": NEW_DIGEST}


@pytest.mark.parametrize(
    "path_name", ["PYTHON_IMAGE_DIGESTS_PATH", "LEGACY_PYTHON_VERSIONS_PATH", "OS_DEPS_IMAGE_DIGESTS_PATH"]
)
def test_pins_file_is_the_one_breeze_reads(path_name):
    from ci.prek import upgrade_important_versions as uiv

    assert getattr(uiv, path_name).is_file()


FTP_LISTING = (
    '<a href="3.13.9/">3.13.9/</a>\n<a href="3.13.10/">3.13.10/</a>\n'
    '<a href="3.13.11/">3.13.11/</a>\n<a href="3.14.2/">3.14.2/</a>\n'
)


@pytest.mark.parametrize(
    ("released", "expected"),
    [
        pytest.param({"3.13.9", "3.13.10", "3.13.11"}, "3.13.11", id="newest-release"),
        pytest.param({"3.13.9", "3.13.10"}, "3.13.10", id="skips-pre-release-only-directory"),
    ],
)
def test_legacy_python_version_is_the_newest_python_org_release(released, expected):
    from ci.prek import upgrade_important_versions as uiv

    def head(url, **kwargs):
        response = mock.MagicMock(spec=uiv.requests.Response)
        version = url.split("/")[-2]
        response.status_code = 200 if version in released else 404
        return response

    with mock.patch.object(uiv.requests, "head", autospec=True, side_effect=head):
        assert uiv.get_latest_released_python_version("3.13", FTP_LISTING) == expected


def test_legacy_python_version_exits_without_a_release():
    from ci.prek import upgrade_important_versions as uiv

    with pytest.raises(SystemExit):
        uiv.get_latest_released_python_version("3.15", FTP_LISTING)


def test_python_patchlevel_upgrade_also_repins_the_base_image(monkeypatch):
    from ci.prek import upgrade_important_versions as uiv

    monkeypatch.setattr(uiv, "UPGRADE_PYTHON", True)
    monkeypatch.setattr(uiv, "ALL_PYTHON_MAJOR_MINOR_VERSIONS", ["3.13"])
    monkeypatch.setattr(uiv, "DEFAULT_PROD_IMAGE_PYTHON_VERSION", "3.13")
    content = (
        f'ARG BASE_IMAGE="ghcr.io/apache/airflow/base/python:3.13.16-debian13-dev@{OLD_DIGEST}"\n'
        'ARG AIRFLOW_PYTHON_VERSION="3.13"\n'
    )

    new_content = uiv.update_file_with_versions(
        content,
        False,
        {},
        latest_python_versions={"3.13": "3.13.17"},
        python_image_digests={"3.13.17-debian13-dev": NEW_DIGEST},
    )

    assert new_content == (
        f'ARG BASE_IMAGE="ghcr.io/apache/airflow/base/python:3.13.17-debian13-dev@{NEW_DIGEST}"\n'
        'ARG AIRFLOW_PYTHON_VERSION="3.13"\n'
    )


def _ghcr_responses(uiv, status_code: int):
    token_response = mock.MagicMock(spec=uiv.requests.Response)
    token_response.json.return_value = {"token": "anonymous"}
    manifest_response = mock.MagicMock(spec=uiv.requests.Response)
    manifest_response.status_code = status_code
    manifest_response.headers = {"Docker-Content-Digest": NEW_DIGEST}
    get = mock.create_autospec(uiv.requests.get, return_value=token_response)
    head = mock.create_autospec(uiv.requests.head, return_value=manifest_response)
    return get, head


def test_python_image_digests_are_read_from_the_mirror(monkeypatch):
    from ci.prek import upgrade_important_versions as uiv

    get, head = _ghcr_responses(uiv, 200)
    monkeypatch.setattr(uiv.requests, "get", get)
    monkeypatch.setattr(uiv.requests, "head", head)

    assert uiv.fetch_python_image_digests({"3.13": "3.13.17"}) == {
        "3.13.17-debian13-dev": NEW_DIGEST,
        "3.13.17-debian12-dev": NEW_DIGEST,
    }
    assert [call.args[0] for call in head.call_args_list] == [
        "https://ghcr.io/v2/apache/airflow/base/python/manifests/3.13.17-debian13-dev",
        "https://ghcr.io/v2/apache/airflow/base/python/manifests/3.13.17-debian12-dev",
    ]


def test_python_image_digest_exits_when_the_tag_is_not_mirrored(monkeypatch):
    from ci.prek import upgrade_important_versions as uiv

    get, head = _ghcr_responses(uiv, 404)
    monkeypatch.setattr(uiv.requests, "get", get)
    monkeypatch.setattr(uiv.requests, "head", head)

    with pytest.raises(SystemExit):
        uiv.get_mirrored_python_image_digest("3.13.17-debian13-dev")


OS_DEPS_DIGEST = "sha256:" + "ab" * 32
CURRENT_OS_DEPS_DIGEST = "sha256:" + "cd" * 32


@pytest.mark.parametrize(
    ("built", "current_pins", "expected"),
    [
        pytest.param(
            {"ci", "dev", "runtime"},
            {},
            {
                "ci-3.13.17-debian13-dev": OS_DEPS_DIGEST,
                "dev-3.13.17-debian13-dev": OS_DEPS_DIGEST,
                "runtime-3.13.17-debian13-dev": OS_DEPS_DIGEST,
            },
            id="all-built",
        ),
        pytest.param(
            {"ci"},
            {"dev-3.13.17-debian13-dev": CURRENT_OS_DEPS_DIGEST, "ci-3.13.16-debian13-dev": OLD_DIGEST},
            {
                "ci-3.13.17-debian13-dev": OS_DEPS_DIGEST,
                "dev-3.13.17-debian13-dev": CURRENT_OS_DEPS_DIGEST,
            },
            id="not-published-keeps-the-current-pin-and-drops-old-patchlevels",
        ),
        pytest.param(
            set(),
            {"ci-3.13.16-debian13-dev": OLD_DIGEST},
            {},
            id="new-patchlevel-not-published-stays-unpinned",
        ),
    ],
)
def test_os_deps_image_digests_pin_the_latest_published_images(monkeypatch, built, current_pins, expected):
    from ci.prek import upgrade_important_versions as uiv

    looked_up = []

    def get_ghcr_image_digest(repository, tag):
        looked_up.append((repository, tag))
        return OS_DEPS_DIGEST if tag.split("-", 1)[0] in built else None

    monkeypatch.setattr(uiv, "get_ghcr_image_digest", get_ghcr_image_digest)

    pins = uiv.fetch_os_deps_image_digests(
        {"3.13.17-debian13-dev": NEW_DIGEST, "3.13.17-debian12-dev": OLD_DIGEST}, current_pins
    )

    assert pins == expected
    assert looked_up == [
        ("apache/airflow/base/os-deps", f"{image_type}-3.13.17-debian13-dev")
        for image_type in ("ci", "dev", "runtime")
    ]


@pytest.mark.parametrize(
    ("branch", "expected"),
    [
        pytest.param("main", {"ci-3.13.17-debian13-dev": OS_DEPS_DIGEST}, id="main-pins"),
        pytest.param("v3-4-test", {}, id="release-branch-pins-nothing"),
    ],
)
def test_only_main_pins_os_deps_images(monkeypatch, branch, expected):
    from ci.prek import upgrade_important_versions as uiv

    fetch = mock.create_autospec(uiv.fetch_os_deps_image_digests, return_value=expected)
    monkeypatch.setattr(uiv, "fetch_os_deps_image_digests", fetch)

    pins = uiv.compute_os_deps_image_pins(
        {"3.13.17-debian13-dev": NEW_DIGEST}, {"ci-3.13.17-debian13-dev": OLD_DIGEST}, branch
    )

    assert pins == expected
    assert fetch.called is (branch == "main")


def test_ghcr_image_digest_is_none_for_a_missing_tag(monkeypatch):
    from ci.prek import upgrade_important_versions as uiv

    get, head = _ghcr_responses(uiv, 404)
    monkeypatch.setattr(uiv.requests, "get", get)
    monkeypatch.setattr(uiv.requests, "head", head)

    assert uiv.get_ghcr_image_digest("apache/airflow/base/os-deps", "ci-3.13.17-debian13-dev") is None


def test_legacy_python_version_fails_on_a_server_error_instead_of_picking_an_older_release():
    from ci.prek import upgrade_important_versions as uiv

    response = mock.MagicMock(spec=uiv.requests.Response)
    response.status_code = 503
    response.raise_for_status.side_effect = uiv.requests.HTTPError("503")
    with mock.patch.object(uiv.requests, "head", autospec=True, return_value=response):
        with pytest.raises(uiv.requests.HTTPError):
            uiv.get_latest_released_python_version("3.13", FTP_LISTING)


REGCTL_SHA_NEW = "b" * 64


def _regctl_release(tag: str, days_ago: float, digest: str | None, prerelease: bool = False) -> dict:
    from datetime import datetime, timedelta

    published_at = (datetime.now(UTC) - timedelta(days=days_ago)).isoformat().replace("+00:00", "Z")
    return {
        "tag_name": tag,
        "draft": False,
        "prerelease": prerelease,
        "published_at": published_at,
        "assets": [
            {"name": "regctl-linux-amd64.sig", "digest": f"sha256:{'c' * 64}"},
            {"name": "regctl-linux-amd64", "digest": digest},
        ],
    }


@pytest.mark.parametrize(
    ("releases", "expected"),
    [
        pytest.param(
            [
                _regctl_release("v0.14.0", 1, f"sha256:{'d' * 64}"),
                _regctl_release("v0.13.0rc1", 10, f"sha256:{'e' * 64}", prerelease=True),
                _regctl_release("v0.13.0", 10, None),
                _regctl_release("v0.12.1", 20, f"sha256:{REGCTL_SHA_NEW}"),
            ],
            ("v0.12.1", REGCTL_SHA_NEW),
            id="skips-cooldown-prerelease-and-missing-digest",
        ),
        pytest.param([_regctl_release("v0.14.0", 1, f"sha256:{'d' * 64}")], ("", ""), id="none-qualifies"),
    ],
)
def test_latest_regctl_release_comes_with_its_checksum(monkeypatch, releases, expected):
    from ci.prek import upgrade_important_versions as uiv

    monkeypatch.setattr(uiv, "UPGRADE_REGCTL", True)
    response = mock.MagicMock(spec=uiv.requests.Response)
    response.json.return_value = releases
    monkeypatch.setattr(uiv.requests, "get", mock.create_autospec(uiv.requests.get, return_value=response))

    assert uiv.get_latest_regctl_release() == expected


@pytest.mark.parametrize(
    ("version", "sha256", "expect_change"),
    [
        pytest.param("v0.12.1", REGCTL_SHA_NEW, True, id="both"),
        pytest.param("v0.12.1", "", False, id="no-checksum"),
        pytest.param("", REGCTL_SHA_NEW, False, id="no-version"),
    ],
)
def test_regctl_version_and_checksum_move_together(monkeypatch, version, sha256, expect_change):
    """The release workflow's regctl pin is rewritten only when both the tag and its checksum are known."""
    from ci.prek import upgrade_important_versions as uiv

    monkeypatch.setattr(uiv, "UPGRADE_PYTHON", False)
    workflow = uiv.AIRFLOW_ROOT_PATH / ".github" / "workflows" / "release_single_dockerhub_image.yml"
    files_to_update = dict(uiv.FILES_TO_UPDATE)
    assert workflow in files_to_update
    original = workflow.read_text()

    new_content = uiv.update_file_with_versions(
        original,
        files_to_update[workflow],
        {"regctl": version, "regctl_sha256": sha256},
        latest_python_versions={},
    )

    if expect_change:
        assert f'REGCTL_VERSION: "{version}"' in new_content
        assert f'REGCTL_SHA256: "{sha256}"' in new_content
    else:
        assert new_content == original


def _npm_registry_document(now):
    from datetime import timedelta

    def iso(days_ago: float) -> str:
        return (now - timedelta(days=days_ago)).isoformat().replace("+00:00", "Z")

    return {
        "dist-tags": {"latest": "1.10.0"},
        "versions": {"1.2.0": {}, "1.9.0": {}, "1.10.0": {}, "2.0.0-beta.1": {}},
        "time": {"1.2.0": iso(30), "1.9.0": iso(10), "1.10.0": iso(1), "2.0.0-beta.1": iso(20)},
    }


@pytest.mark.parametrize(
    ("should_upgrade", "expected"),
    [
        pytest.param(True, "1.9.0", id="newest-stable-outside-cooldown"),
        pytest.param(False, "", id="disabled"),
    ],
)
def test_get_latest_npm_version(monkeypatch, should_upgrade, expected):
    from datetime import datetime

    from ci.prek import upgrade_important_versions as uiv

    response = mock.MagicMock(spec=uiv.requests.Response)
    response.json.return_value = _npm_registry_document(datetime.now(UTC))
    get = mock.create_autospec(uiv.requests.get, return_value=response)
    monkeypatch.setattr(uiv.requests, "get", get)

    assert uiv.get_latest_npm_version("@scope/pkg", should_upgrade) == expected
    if should_upgrade:
        assert get.call_args.args[0] == "https://registry.npmjs.org/@scope/pkg"


@pytest.mark.parametrize(
    "versions",
    [
        pytest.param({"1.10.0": {}}, id="only-release-inside-cooldown"),
        pytest.param({"2.0.0-beta.1": {}}, id="only-pre-release"),
    ],
)
def test_get_latest_npm_version_keeps_the_pin_when_no_release_qualifies(monkeypatch, versions):
    from datetime import datetime

    from ci.prek import upgrade_important_versions as uiv

    document = _npm_registry_document(datetime.now(UTC))
    document["versions"] = versions
    response = mock.MagicMock(spec=uiv.requests.Response)
    response.json.return_value = document
    monkeypatch.setattr(uiv.requests, "get", mock.create_autospec(uiv.requests.get, return_value=response))

    # An empty version leaves the pin as it is.
    assert uiv.get_latest_npm_version("pkg", should_upgrade=True) == ""


@pytest.mark.parametrize(
    ("pinned", "expected"),
    [
        pytest.param("1.10.0", "1.10.0", id="newer-pin-inside-cooldown-is-kept"),
        pytest.param("1.2.0", "1.9.0", id="older-pin-is-upgraded"),
    ],
)
def test_get_latest_npm_version_never_downgrades_the_pin(monkeypatch, tmp_path, pinned, expected):
    from datetime import datetime

    from ci.prek import upgrade_important_versions as uiv

    response = mock.MagicMock(spec=uiv.requests.Response)
    response.json.return_value = _npm_registry_document(datetime.now(UTC))
    monkeypatch.setattr(uiv.requests, "get", mock.create_autospec(uiv.requests.get, return_value=response))
    config = tmp_path / ".pre-commit-config.yaml"
    config.write_text(f"additional_dependencies: ['@scope/pkg@{pinned}']\n")

    assert uiv.get_latest_npm_version("@scope/pkg", should_upgrade=True, pinned_in=config) == expected


@pytest.mark.parametrize(
    "path_parts",
    [
        pytest.param((".pre-commit-config.yaml",), id="prek-config"),
        pytest.param(("dev", "skill-evals", "eval.py"), id="eval-harness"),
    ],
)
def test_skill_eval_node_pins_are_upgraded(monkeypatch, path_parts):
    from ci.prek import upgrade_important_versions as uiv

    monkeypatch.setattr(uiv, "UPGRADE_PROMPTFOO", True)
    monkeypatch.setattr(uiv, "UPGRADE_CLAUDE_AGENT_SDK", True)
    monkeypatch.setattr(uiv, "UPGRADE_CODEX_SDK", True)
    monkeypatch.setattr(uiv, "UPGRADE_PYTHON", False)
    path = uiv.AIRFLOW_ROOT_PATH.joinpath(*path_parts)
    files_to_update = dict(uiv.FILES_TO_UPDATE)
    assert path in files_to_update

    new_content = uiv.update_file_with_versions(
        path.read_text(),
        files_to_update[path],
        {"promptfoo": "9.9.9", "claude_agent_sdk": "8.8.8", "codex_sdk": "7.7.7"},
        latest_python_versions={},
    )

    if path.name == "eval.py":
        assert 'PROMPTFOO_VERSION = "9.9.9"' in new_content
    else:
        assert "'promptfoo@9.9.9'" in new_content
        assert "'@anthropic-ai/claude-agent-sdk@8.8.8'" in new_content
        assert "'@openai/codex-sdk@7.7.7'" in new_content
        assert "promptfoo@0." not in new_content


@pytest.mark.parametrize(
    ("new_pins", "expected"),
    [
        pytest.param("'promptfoo@1.0.0', '@anthropic-ai/claude-agent-sdk@2.0.0'", False, id="unchanged"),
        pytest.param("'promptfoo@1.1.0', '@anthropic-ai/claude-agent-sdk@2.0.0'", True, id="bumped"),
    ],
)
def test_report_skill_eval_pin_changes(tmp_path, new_pins, expected):
    from ci.prek import upgrade_important_versions as uiv

    config = tmp_path / ".pre-commit-config.yaml"
    config.write_text(
        "additional_dependencies: ['promptfoo@1.0.0', '@anthropic-ai/claude-agent-sdk@2.0.0']\n"
    )
    before = uiv.get_skill_eval_pins(config)
    config.write_text(f"additional_dependencies: [{new_pins}]\n")

    assert uiv.report_skill_eval_pin_changes(before, config) is expected
