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

import errno
import json
import logging
import os
import re
import subprocess
import sys
from fcntl import LOCK_UN, flock
from unittest import mock

import pytest
import yaml

from airflow.cli.commands import dag_bundle_command
from airflow.dag_processing.bundles import filesystem_artifact_store
from airflow.dag_processing.bundles.base import (
    DagBundlePublishCleanupError,
    DagBundlePublishFailedError,
    DagBundlePublishResult,
    DagBundlePublishUnconfirmedError,
    PublishableDagBundle,
)
from airflow.dag_processing.bundles.local import LocalDagBundle
from airflow.dag_processing.bundles.manager import _get_bundle_config_source

from tests_common.test_utils.config import conf_vars

MANIFEST_LOCAL_CLASSPATH = "airflow.dag_processing.bundles.manifest_local.ManifestLocalDagBundle"
STALE_VERSION = f"sha256-{'a' * 64}"


class PublishableNotABundle(PublishableDagBundle):
    def publish(self, source, *, expected_current_version=None):
        raise NotImplementedError


class FakePublishableDagBundle(LocalDagBundle, PublishableDagBundle):
    """A bundle type other than ManifestLocalDagBundle, publishing whatever its source names."""

    def __init__(self, *, release_prefix, **kwargs):
        super().__init__(**kwargs)
        self.release_prefix = release_prefix

    def publish(self, source, *, expected_current_version=None):
        return DagBundlePublishResult(
            bundle_name=self.name,
            version=f"{self.release_prefix}{source}",
            details={"replaced_version": expected_current_version, "file_count": 3, "pruned": False},
        )


class OutcomeDagBundle(LocalDagBundle, PublishableDagBundle):
    """Raise the publish outcome that ``source`` names."""

    def publish(self, source, *, expected_current_version=None):
        committed = DagBundlePublishResult(bundle_name=self.name, version="v2", details={"note": "kept"})
        raise {
            "failed": DagBundlePublishFailedError("nothing committed"),
            "unconfirmed": DagBundlePublishUnconfirmedError("durability unknown"),
            "cleanup": DagBundlePublishCleanupError("cleanup broke", result=committed),
        }[source]


@pytest.fixture
def source(tmp_path):
    source = tmp_path / "source"
    (source / "sub").mkdir(parents=True)
    (source / "dag.py").write_text("print('dag')")
    (source / "sub" / "helper.py").write_text("x = 1")
    return source


@pytest.fixture
def published_root(tmp_path):
    published_root = tmp_path / "published"
    published_root.mkdir()
    return published_root


# caplog keeps log lines out of the captured stdout that the tests parse as JSON.
def _publish_reporting_disabled_logging(self, source, *, expected_current_version=None):
    return DagBundlePublishResult(
        bundle_name=self.name, version="v1", details={"logging_disabled": logging.root.manager.disable}
    )


@pytest.fixture(autouse=True)
def bundle_config(tmp_path, source, published_root, caplog):
    (tmp_path / "not-a-dir").write_text("")
    config = [
        {
            "name": "manifest-local",
            "classpath": MANIFEST_LOCAL_CLASSPATH,
            "kwargs": {"published_root": str(published_root)},
        },
        # Publishing any other bundle must not need this class to be importable.
        {"name": "not-installed", "classpath": "not_installed_module.Bundle", "kwargs": {}},
        # Constructing this bundle fails, so it shows the type is checked first.
        {
            "name": "plain-local",
            "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
            "kwargs": {"unknown_kwarg": True},
        },
        {"name": "not-a-class", "classpath": "os.getcwd", "kwargs": {}},
        {"name": "not-a-bundle", "classpath": f"{__name__}.PublishableNotABundle", "kwargs": {}},
        {"name": "outcome", "classpath": f"{__name__}.OutcomeDagBundle", "kwargs": {}},
        {
            "name": "custom-publishable",
            "classpath": f"{__name__}.FakePublishableDagBundle",
            "kwargs": {"release_prefix": "release-of-"},
        },
        {"name": "no-published-root", "classpath": MANIFEST_LOCAL_CLASSPATH, "kwargs": {}},
        # The Dag processor refuses a team-scoped bundle unless multi-team mode is enabled.
        {
            "name": "team-scoped",
            "classpath": MANIFEST_LOCAL_CLASSPATH,
            "kwargs": {"published_root": str(published_root)},
            "team_name": "team-a",
        },
        {
            "name": "published-root-under-file",
            "classpath": MANIFEST_LOCAL_CLASSPATH,
            "kwargs": {"published_root": str(tmp_path / "not-a-dir" / "published")},
        },
    ]
    _get_bundle_config_source.cache_clear()
    with conf_vars(
        {
            ("core", "load_examples"): "False",
            ("core", "multi_team"): "False",
            ("dag_processor", "dag_bundle_config_list"): json.dumps(config),
            ("dag_processor", "dag_bundle_storage_path"): str(tmp_path / "cache"),
        }
    ):
        yield
    _get_bundle_config_source.cache_clear()


def _publish(parser, capsys, bundle_name, source_path, *extra_args):
    args = parser.parse_args(
        ["dag-bundles", "publish", bundle_name, str(source_path), "--output", "json", *extra_args]
    )
    dag_bundle_command.dag_bundle_publish(args)
    return json.loads(capsys.readouterr().out)


def _publish_until_exit(args, capsys) -> tuple[int | str | None, str, str]:
    """Run a publication that must exit, and return its exit status, stdout and stderr."""
    with pytest.raises(SystemExit) as exc_info:
        dag_bundle_command.dag_bundle_publish(args)
    captured = capsys.readouterr()
    return exc_info.value.code, captured.out, captured.err


def test_publish_releases_source_snapshot(parser, capsys, source, published_root):
    result = _publish(parser, capsys, "manifest-local", source)

    manifest_ref_path = published_root / "refs" / "manifest-local" / "latest.json"
    version_path = published_root / "versions" / "manifest-local" / result["version"]
    manifest_ref = json.loads(manifest_ref_path.read_text())
    assert result == {
        "bundle_name": "manifest-local",
        "version": manifest_ref["version"],
        "snapshot_locator": str(version_path),
        "ref_locator": str(manifest_ref_path),
        "manifest_sha256": manifest_ref["manifest"]["sha256"],
        "file_count": 2,
        "total_size": len("print('dag')") + len("x = 1"),
        "created_snapshot": True,
    }
    assert (version_path / "dag.py").read_text() == "print('dag')"
    assert (version_path / "sub" / "helper.py").read_text() == "x = 1"


def test_publish_outputs_typed_yaml(parser, capsys, source):
    args = parser.parse_args(["dag-bundles", "publish", "manifest-local", str(source), "--output", "yaml"])
    dag_bundle_command.dag_bundle_publish(args)

    result = yaml.safe_load(capsys.readouterr().out)
    assert result["bundle_name"] == "manifest-local"
    assert result["file_count"] == 2
    assert result["created_snapshot"] is True


@pytest.mark.parametrize("output_args", [[], ["--output", "plain"]], ids=["table", "plain"])
def test_publish_prints_the_version_as_text(parser, capsys, output_args):
    args = parser.parse_args(["dag-bundles", "publish", "custom-publishable", "src", *output_args])
    dag_bundle_command.dag_bundle_publish(args)

    assert "release-of-src" in capsys.readouterr().out


def test_publish_reports_a_reused_snapshot(parser, capsys, source):
    first = _publish(parser, capsys, "manifest-local", source)
    second = _publish(parser, capsys, "manifest-local", source)

    assert (second["version"], second["created_snapshot"]) == (first["version"], False)


@mock.patch.object(
    FakePublishableDagBundle, "publish", autospec=True, side_effect=_publish_reporting_disabled_logging
)
@pytest.mark.parametrize(
    ("verbose_args", "disabled_level"),
    [([], logging.CRITICAL), (["--verbose"], logging.NOTSET)],
    ids=["quiet", "verbose"],
)
def test_publish_silences_logging_unless_verbose(mock_publish, parser, capsys, verbose_args, disabled_level):
    result = _publish(parser, capsys, "custom-publishable", "src", *verbose_args)

    assert result["logging_disabled"] == disabled_level


def test_publish_accepts_any_publishable_bundle_type(parser, capsys):
    result = _publish(
        parser, capsys, "custom-publishable", "s3://bucket/dags", "--expected-current-version", "v1"
    )

    assert result == {
        "bundle_name": "custom-publishable",
        "version": "release-of-s3://bucket/dags",
        "replaced_version": "v1",
        "file_count": 3,
        "pruned": False,
    }


@pytest.mark.parametrize(
    ("bundle_name", "source_name", "extra_args", "message"),
    [
        pytest.param(
            "missing",
            "source",
            [],
            "Cannot load Dag bundle 'missing': Requested bundle 'missing' is not configured.",
            id="unconfigured",
        ),
        pytest.param(
            "not-installed",
            "source",
            [],
            "Cannot load Dag bundle 'not-installed': No module named 'not_installed_module'",
            id="class-not-importable",
        ),
        pytest.param(
            "no-published-root",
            "source",
            [],
            "Cannot load Dag bundle 'no-published-root': published_root must be provided",
            id="invalid-kwargs",
        ),
        pytest.param(
            "plain-local",
            "source",
            [],
            "Dag bundle 'plain-local' is configured with airflow.dag_processing.bundles.local.LocalDagBundle, "
            "which is not a Dag bundle implementing PublishableDagBundle",
            id="not-publishable",
        ),
        pytest.param(
            "not-a-class",
            "source",
            [],
            "Dag bundle 'not-a-class' is configured with os.getcwd, which is not a Dag bundle",
            id="not-a-class",
        ),
        pytest.param(
            "not-a-bundle",
            "source",
            [],
            "Dag bundle 'not-a-bundle' is configured with .*PublishableNotABundle, which is not a Dag bundle",
            id="publishable-not-a-bundle",
        ),
        pytest.param(
            "manifest-local",
            "source",
            ["--expected-current-version", STALE_VERSION],
            "Failed to publish Dag bundle 'manifest-local': Bundle 'manifest-local' has no published version",
            id="expected-version-before-first-release",
        ),
        pytest.param(
            "published-root-under-file",
            "source",
            [],
            "Failed to publish Dag bundle 'published-root-under-file': .*Not a directory",
            id="os-error",
        ),
        pytest.param(
            "manifest-local",
            "missing-source",
            [],
            "Failed to publish Dag bundle 'manifest-local': Bundle source path does not exist",
            id="missing-source",
        ),
        pytest.param(
            "manifest-local",
            "published/source",
            [],
            "Failed to publish Dag bundle 'manifest-local': source_path must not be inside published_root",
            id="overlapping-paths",
        ),
    ],
)
def test_publish_reports_expected_failures_without_traceback(
    parser, capsys, tmp_path, bundle_name, source_name, extra_args, message
):
    source_path = tmp_path / source_name
    if source_name != "missing-source":
        source_path.mkdir(parents=True, exist_ok=True)
        (source_path / "dag.py").write_text("print('dag')")
    args = parser.parse_args(["dag-bundles", "publish", bundle_name, str(source_path), *extra_args])

    status, out, err = _publish_until_exit(args, capsys)

    assert status == dag_bundle_command.EXIT_PUBLISH_FAILED
    assert out == ""
    assert re.match(message, err)
    assert "Traceback" not in err


@pytest.mark.parametrize(
    ("outcome", "status", "message", "stdout"),
    [
        pytest.param(
            "failed", 1, "Failed to publish Dag bundle 'outcome': nothing committed", "", id="failed"
        ),
        pytest.param(
            "unconfirmed",
            3,
            "Cannot confirm publication of Dag bundle 'outcome': durability unknown",
            "",
            id="unconfirmed",
        ),
        pytest.param(
            "cleanup",
            4,
            "Published Dag bundle 'outcome', but cleanup failed: cleanup broke",
            {"bundle_name": "outcome", "version": "v2", "note": "kept"},
            id="cleanup-failed",
        ),
    ],
)
def test_publish_exits_with_the_status_of_each_outcome(parser, capsys, outcome, status, message, stdout):
    args = parser.parse_args(["dag-bundles", "publish", "outcome", outcome, "--output", "json"])

    exit_status, out, err = _publish_until_exit(args, capsys)

    assert (exit_status, err) == (status, f"{message}\n")
    assert (json.loads(out) if out else "") == stdout


def test_publish_rejects_team_bundle_without_multi_team_before_writing(
    parser, capsys, source, published_root
):
    args = parser.parse_args(["dag-bundles", "publish", "team-scoped", str(source)])

    status, _, err = _publish_until_exit(args, capsys)

    assert status == dag_bundle_command.EXIT_PUBLISH_FAILED
    assert re.match(
        "Cannot load Dag bundle 'team-scoped': .*cannot have a team name when multi-team mode is disabled",
        err,
    )
    assert list(published_root.iterdir()) == []


def _fail_unlock(lock_file, operation):
    if operation == LOCK_UN:
        raise OSError(errno.EIO, "unlock failed")
    return flock(lock_file, operation)


@mock.patch.object(filesystem_artifact_store, "flock", autospec=True, side_effect=flock)
@pytest.mark.parametrize("verbose", [False, True])
def test_publish_reports_committed_release_when_unlock_fails(
    mock_flock, parser, capsys, source, published_root, verbose
):
    first = _publish(parser, capsys, "manifest-local", source)
    (source / "dag.py").write_text("print('new release')")
    mock_flock.side_effect = _fail_unlock
    args = parser.parse_args(
        ["dag-bundles", "publish", "manifest-local", str(source)]
        + ["--expected-current-version", first["version"], "--output", "json"]
    )
    args.verbose = verbose
    manifest_ref_path = published_root / "refs" / "manifest-local" / "latest.json"
    lock_path = published_root / "_locks" / "manifest-local.lock"

    status, out, err = _publish_until_exit(args, capsys)

    committed_version = json.loads(manifest_ref_path.read_text())["version"]
    assert committed_version != first["version"]
    assert (published_root / "versions" / "manifest-local" / committed_version / "dag.py").read_text() == (
        "print('new release')"
    )
    assert status == dag_bundle_command.EXIT_PUBLISH_CLEANUP_FAILED
    assert json.loads(out)["version"] == committed_version
    message = (
        f"Published Dag bundle 'manifest-local', but cleanup failed: Release {committed_version} was "
        f"committed to {manifest_ref_path} and need not be published again. Failed cleanup step: "
        f"Cannot release publication lock {lock_path}: [Errno {errno.EIO}] unlock failed\n"
    )
    if verbose:
        assert err.startswith("Traceback")
        assert "BundleManifestLockReleaseError" in err
        assert err.endswith(message)
    else:
        assert err == message


_real_fdopen = os.fdopen


class _LockFileFailingToClose:
    """The publication lock file, whose close() closes it and then fails, as close() can on NFS."""

    def __init__(self, lock_file):
        self._file = lock_file

    def fileno(self):
        return self._file.fileno()

    def close(self):
        self._file.close()
        raise OSError(errno.EIO, "close failed")

    def __enter__(self):
        return self

    def __exit__(self, *exc_info):
        self.close()


def _fdopen_failing_to_close_the_lock(fd, mode="r", *args, **kwargs):
    # The store opens only the publication lock in this mode; the release reference is written with "wb".
    if mode == "r+b":
        return _LockFileFailingToClose(_real_fdopen(fd, mode))
    return _real_fdopen(fd, mode, *args, **kwargs)


@mock.patch.object(
    filesystem_artifact_store.os, "fdopen", autospec=True, side_effect=_fdopen_failing_to_close_the_lock
)
def test_publish_reports_committed_release_when_closing_the_lock_fails(
    mock_fdopen, parser, capsys, source, published_root
):
    args = parser.parse_args(["dag-bundles", "publish", "manifest-local", str(source), "--output", "json"])
    lock_path = published_root / "_locks" / "manifest-local.lock"

    status, out, err = _publish_until_exit(args, capsys)

    committed_version = json.loads((published_root / "refs" / "manifest-local" / "latest.json").read_text())[
        "version"
    ]
    assert (status, json.loads(out)["version"]) == (
        dag_bundle_command.EXIT_PUBLISH_CLEANUP_FAILED,
        committed_version,
    )
    assert err.endswith(f"Cannot close publication lock {lock_path}: [Errno {errno.EIO}] close failed\n")


@conf_vars({("dag_processor", "dag_bundle_config_list"): "[{"})
def test_publish_reports_invalid_bundle_config(parser, capsys, source):
    args = parser.parse_args(["dag-bundles", "publish", "manifest-local", str(source)])

    status, _, err = _publish_until_exit(args, capsys)

    assert status == dag_bundle_command.EXIT_PUBLISH_FAILED
    assert err.startswith("Cannot load Dag bundle 'manifest-local': Unable to parse")


@pytest.mark.parametrize("expected_current_version", ["", "latest", STALE_VERSION.upper()])
def test_publish_rejects_malformed_expected_version_before_writing(
    parser, capsys, source, published_root, expected_current_version
):
    args = parser.parse_args(
        [
            "dag-bundles",
            "publish",
            "manifest-local",
            str(source),
            "--expected-current-version",
            expected_current_version,
        ]
    )

    status, _, err = _publish_until_exit(args, capsys)

    assert status == dag_bundle_command.EXIT_PUBLISH_FAILED
    assert err.startswith(
        "Failed to publish Dag bundle 'manifest-local': Bundle expected current version is not a valid"
    )
    assert list(published_root.iterdir()) == []


def test_publish_keeps_traceback_and_status_when_verbose(parser, capsys, source):
    args = parser.parse_args(["dag-bundles", "publish", "missing", str(source), "--verbose"])

    status, _, err = _publish_until_exit(args, capsys)

    assert status == dag_bundle_command.EXIT_PUBLISH_FAILED
    assert err.startswith("Traceback")
    assert err.endswith("Cannot load Dag bundle 'missing': Requested bundle 'missing' is not configured.\n")


@mock.patch.object(filesystem_artifact_store, "fsync_directory", autospec=True)
@pytest.mark.parametrize("verbose", [False, True])
def test_publish_reports_uncertain_durability_after_reference_replacement(
    mock_fsync_directory, parser, capsys, source, published_root, verbose
):
    first = _publish(parser, capsys, "manifest-local", source)
    manifest_ref_path = published_root / "refs" / "manifest-local" / "latest.json"
    (source / "dag.py").write_text("print('new release')")
    sync_error = OSError(errno.EIO, "directory sync failed")

    def fail_after_reference_replacement(path):
        if path == manifest_ref_path.parent:
            current_version = json.loads(manifest_ref_path.read_text())["version"]
            if current_version != first["version"]:
                raise sync_error

    mock_fsync_directory.side_effect = fail_after_reference_replacement
    args = parser.parse_args(
        [
            "dag-bundles",
            "publish",
            "manifest-local",
            str(source),
            "--expected-current-version",
            first["version"],
            "--output",
            "json",
        ]
    )
    args.verbose = verbose

    status, out, err = _publish_until_exit(args, capsys)

    current_version = json.loads(manifest_ref_path.read_text())["version"]
    assert current_version != first["version"]
    assert (published_root / "versions" / "manifest-local" / current_version / "dag.py").read_text() == (
        "print('new release')"
    )
    assert status == dag_bundle_command.EXIT_PUBLISH_UNCONFIRMED
    assert out == ""
    message = (
        f"Cannot confirm publication of Dag bundle 'manifest-local': Release reference at {manifest_ref_path} "
        "may have been replaced, but durability could not be confirmed. Check the current reference before "
        "retrying publication.\n"
    )
    if verbose:
        assert err.startswith("Traceback")
        assert "directory sync failed" in err
        assert err.endswith(message)
    else:
        assert err == message

    mock_fsync_directory.side_effect = None
    args.verbose = False
    status, _, err = _publish_until_exit(args, capsys)
    assert status == dag_bundle_command.EXIT_PUBLISH_FAILED
    assert "manifest reference changed: expected" in err


def test_publish_outputs_pure_json_without_metadata_db(tmp_path, source, published_root):
    """Run the real CLI, as a deployment pipeline would, against a database that must stay unused."""
    db_path = tmp_path / "unused.db"
    # Unit test mode logs while Airflow is imported, before any command can suppress logs.
    env = {
        **{key: value for key, value in os.environ.items() if key != "AIRFLOW__CORE__UNIT_TEST_MODE"},
        "AIRFLOW_HOME": str(tmp_path / "home"),
        "AIRFLOW__CORE__LOAD_EXAMPLES": "False",
        "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN": f"sqlite:///{db_path}",
        "AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_STORAGE_PATH": str(tmp_path / "cache"),
        "AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST": json.dumps(
            [
                {
                    "name": "manifest-local",
                    "classpath": MANIFEST_LOCAL_CLASSPATH,
                    "kwargs": {"published_root": str(published_root)},
                }
            ]
        ),
        # CI systems commonly force colour, which must not reach JSON output.
        "FORCE_COLOR": "1",
        "TTY_COMPATIBLE": "1",
    }

    process = subprocess.run(
        [sys.executable, "-m", "airflow", "dag-bundles", "publish", "manifest-local", str(source)]
        + ["--output", "json"],
        env=env,
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    )

    assert process.returncode == 0, process.stderr
    result = json.loads(process.stdout)
    assert (published_root / "versions" / "manifest-local" / result["version"] / "dag.py").exists()
    # SQLite creates the database file on first connection.
    assert not db_path.exists()
