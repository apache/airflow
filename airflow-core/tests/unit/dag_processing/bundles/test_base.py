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

import fcntl
import json
import logging
import tempfile
import threading
from datetime import timedelta
from pathlib import Path
from typing import Any
from unittest.mock import call, patch

import pytest
import structlog
import time_machine

from airflow._shared.timezones import timezone as tz
from airflow.dag_processing.bundles.base import (
    BaseDagBundle,
    BundleUsageTrackingManager,
    BundleVersion,
    BundleVersionLock,
    get_bundle_storage_root_path,
)
from airflow.dag_processing.bundles.local import LocalDagBundle

from tests_common.test_utils.config import conf_vars

pytestmark = pytest.mark.db_test

log = logging.getLogger(__name__)


@pytest.fixture(autouse=True)
def bundle_temp_dir(tmp_path):
    with conf_vars({("dag_processor", "dag_bundle_storage_path"): str(tmp_path)}):
        yield tmp_path


@pytest.mark.parametrize(
    ("val", "expected"),
    [
        ("/blah", Path("/blah")),
        ("", Path(tempfile.gettempdir(), "airflow", "dag_bundles")),
    ],
)
def test_default_dag_storage_path(val, expected):
    with conf_vars({("dag_processor", "dag_bundle_storage_path"): val}):
        assert get_bundle_storage_root_path() == expected


class BasicBundle(BaseDagBundle):
    def refresh(self):
        pass

    def get_current_version(self):
        pass

    def path(self):
        pass


def test_refresh_may_change_source_by_default():
    assert BasicBundle.refresh_changes_source is True


def test_dag_bundle_root_storage_path():
    with conf_vars({("dag_processor", "dag_bundle_storage_path"): None}):
        assert get_bundle_storage_root_path() == Path(tempfile.gettempdir(), "airflow", "dag_bundles")


def test_lock_acquisition():
    """Test that the lock context manager sets _locked and locks a lock file."""
    bundle = BasicBundle(name="locktest")
    lock_dir = get_bundle_storage_root_path() / "_locks"
    lock_file = lock_dir / f"{bundle.name}.lock"

    assert not bundle._locked

    with bundle.lock():
        assert bundle._locked
        assert lock_file.exists()

        # Check lock file is now locked
        with open(lock_file, "w") as f:
            try:
                # Try to acquire an exclusive lock in non-blocking mode.
                fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
                locked = False
            except OSError:
                locked = True
            assert locked

    # After, _locked is False and file unlock has been called.
    assert bundle._locked is False
    with open(lock_file, "w") as f:
        try:
            fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
            unlocked = True
            fcntl.flock(f, fcntl.LOCK_UN)  # Release the lock immediately.
        except OSError:
            unlocked = False
        assert unlocked


def test_lock_exception_handling():
    """Test that exceptions within the lock context manager still release the lock."""
    bundle = BasicBundle(name="locktest")
    lock_dir = get_bundle_storage_root_path() / "_locks"
    lock_file = lock_dir / f"{bundle.name}.lock"

    try:
        with bundle.lock():
            assert bundle._locked
            raise Exception("...")
    except Exception:
        pass

    # lock file should be unlocked
    assert not bundle._locked
    with open(lock_file, "w") as f:
        try:
            fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
            acquired = True
            fcntl.flock(f, fcntl.LOCK_UN)
        except OSError:
            acquired = False
        assert acquired


LOCK_WAIT_TIMEOUT = 10


class LockTestHelper:
    def __init__(self, num, **kwargs):
        super().__init__(**kwargs)
        self.num = num
        self.stop = threading.Event()
        self.did_lock = threading.Event()
        self.locker = BundleVersionLock(
            bundle_name="abc",
            bundle_version="this",
        )

    def lock_the_file(self):
        with self.locker:
            self.did_lock.set()
            idx = 0
            while not self.stop.wait(0.2):
                idx += 1
                log.info("sleeping: idx=%s num=%s", idx, self.num)
        log.info("exit")

    def start(self):
        thread = threading.Thread(target=self.lock_the_file)
        thread.start()
        return thread

    def wait_until_locked(self):
        assert self.did_lock.wait(LOCK_WAIT_TIMEOUT), f"helper {self.num} never acquired the lock"


class TestBundleVersionLock:
    def test_that_shared_lock_doesnt_block_shared_lock(self):
        """Verify that two things can lock file at same time."""
        lth1 = LockTestHelper(1)
        lth2 = LockTestHelper(2)
        t1 = lth1.start()
        t2 = None
        try:
            lth1.wait_until_locked()
            t2 = lth2.start()
            lth2.wait_until_locked()
        finally:
            lth1.stop.set()
            lth2.stop.set()
            t1.join(LOCK_WAIT_TIMEOUT)
            if t2:
                t2.join(LOCK_WAIT_TIMEOUT)
        assert not t1.is_alive()
        assert not t2.is_alive()

    def test_that_shared_lock_blocks_ex_lock(self):
        """Test that exclusive lock is impossible when in bundle lock context."""
        lth1 = LockTestHelper(1)
        t1 = lth1.start()
        try:
            lth1.wait_until_locked()
            with open(lth1.locker.lock_file_path, "a") as f:
                fcntl.flock(f, fcntl.LOCK_SH)
                fcntl.flock(f, fcntl.LOCK_UN)
                with pytest.raises(BlockingIOError):  # <-- this is the important part
                    fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
        finally:
            lth1.stop.set()
            t1.join(LOCK_WAIT_TIMEOUT)
        assert not t1.is_alive()

    def test_that_no_version_is_noop(self):
        with BundleVersionLock(
            bundle_name="Yer face",
            bundle_version=None,
        ) as b:
            log.info("this is fine")
        assert b.lock_file_path is None
        assert b.lock_file is None

    def test_log_exc_formats_message_correctly(self):
        """Test that _log_exc correctly formats the log message with all parameters."""
        from airflow.dag_processing.bundles.base import log as bundle_log

        bundle_name = "test_bundle"
        bundle_version = "v1.0.0"
        lock = BundleVersionLock(
            bundle_name=bundle_name,
            bundle_version=bundle_version,
        )

        test_msg = "error when attempting to acquire lock"

        with patch.object(bundle_log, "exception") as mock_exception:
            lock._log_exc(test_msg)

            assert mock_exception.mock_calls == [
                call(
                    "%s name=%s version=%s lock_file=%s",
                    test_msg,
                    bundle_name,
                    bundle_version,
                    lock.lock_file_path,
                )
            ]


class FakeBundle(BaseDagBundle):
    @property
    def path(self) -> Path:
        assert self.version
        return self.versions_dir / self.version

    def get_current_version(self) -> str | None: ...
    def refresh(self) -> None: ...


class TestBundleUsageTrackingManager:
    @pytest.mark.parametrize(
        ("threshold_hours", "min_versions", "when_hours", "expected_remaining"),
        [
            (3, 0, 3, 5),
            (3, 0, 6, 2),
            (10, 0, 3, 5),
            (10, 0, 6, 5),
            (0, 0, 3, 2),  # two of them are in future
            (0, 0, 6, 0),  # all of them are in past
            (0, 5, 3, 5),  # keep all no matter what
            (0, 5, 6, 5),  # keep all no matter what
            (0, 4, 3, 4),  # keep 4 no matter what
            (0, 4, 6, 4),  # keep 4 no matter what
        ],
    )
    @patch("airflow.dag_processing.bundles.base.get_bundle_tracking_dir")
    def test_that_stale_bundles_are_removed(
        self, mock_get_dir, threshold_hours, min_versions, when_hours, expected_remaining
    ):
        age_threshold = threshold_hours * 60 * 60
        with (
            conf_vars(
                {
                    ("dag_processor", "stale_bundle_cleanup_age_threshold"): str(age_threshold),
                    ("dag_processor", "stale_bundle_cleanup_min_versions"): str(min_versions),
                }
            ),
            tempfile.TemporaryDirectory() as td,
        ):
            bundle_tracking_dir = Path(td)
            mock_get_dir.return_value = bundle_tracking_dir
            h0 = tz.datetime(2025, 1, 1, 0)
            bundle_name = "abc"
            for num in range(5):
                with time_machine.travel(h0 + timedelta(hours=num), tick=False):
                    version = f"hour-{num}"
                    b = FakeBundle(version=version, name=bundle_name)
                    b.path.mkdir(exist_ok=True, parents=True)
                    with BundleVersionLock(
                        bundle_name=bundle_name,
                        bundle_version=version,
                    ):
                        print(version)
            lock_files = list(bundle_tracking_dir.iterdir())
            assert len(lock_files) == 5
            bundle_folders = list(b.versions_dir.iterdir())
            assert len(bundle_folders) == 5
            num += 1
            with time_machine.travel(h0 + timedelta(hours=when_hours), tick=False):
                BundleUsageTrackingManager().remove_stale_bundle_versions_for_bundle(bundle_name=bundle_name)
                lock_files = list(bundle_tracking_dir.iterdir())
                assert len(lock_files) == expected_remaining
                bundle_folders = list(b.versions_dir.iterdir())
                assert len(bundle_folders) == expected_remaining

    @patch.object(LocalDagBundle, "supports_versioning", True)
    @patch.object(BundleUsageTrackingManager, "remove_stale_bundle_versions_for_bundle", autospec=True)
    def test_repeated_cleanup_includes_reloaded_bundles(self, mock_remove, tmp_path):
        config_file = tmp_path / "bundles.json"

        def write_bundles(*names):
            config_file.write_text(
                json.dumps(
                    [
                        {
                            "name": name,
                            "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
                            "kwargs": {"path": str(tmp_path)},
                        }
                        for name in names
                    ]
                )
            )

        write_bundles("a")
        with conf_vars(
            {
                ("core", "load_examples"): "False",
                ("dag_processor", "dag_bundle_config_list"): None,
                ("dag_processor", "dag_bundle_config_list_cmd"): f"cat {config_file}",
                ("dag_processor", "bundle_refresh_check_interval"): "0",
            }
        ):
            manager = BundleUsageTrackingManager()
            manager.remove_stale_bundle_versions()
            write_bundles("a", "b")
            manager.remove_stale_bundle_versions()

        assert [c.kwargs["bundle_name"] for c in mock_remove.call_args_list] == ["a", "a", "b"]


class TestBundleVersion:
    def test_bundle_version_with_version_only(self):
        bv = BundleVersion(version="abc123")
        assert bv.version == "abc123"
        assert bv.data is None

    def test_bundle_version_with_data(self):
        data = {"schema_version": 1, "files": {"dag.py": "v1"}}
        bv = BundleVersion(version="sha256hex", data=data)
        assert bv.version == "sha256hex"
        assert bv.data == data

    def test_bundle_version_is_frozen(self):
        bv = BundleVersion(version="abc")
        with pytest.raises(AttributeError):
            bv.version = "xyz"

    def test_bundle_version_equality(self):
        bv1 = BundleVersion(version="abc", data={"key": "val"})
        bv2 = BundleVersion(version="abc", data={"key": "val"})
        assert bv1 == bv2

    def test_bundle_version_inequality(self):
        bv1 = BundleVersion(version="abc", data={"key": "val"})
        bv2 = BundleVersion(version="abc", data={"key": "other"})
        assert bv1 != bv2


def test_version_data_stored_on_bundle():
    """Test that version_data passed to a bundle constructor is stored on the instance."""
    manifest = {"schema_version": 1, "files": {"dags/my_dag.py": "S3VersionId123"}}
    bundle = BasicBundle(name="test", version="abc", version_data=manifest)
    assert bundle.version_data == manifest


def test_version_data_defaults_to_none():
    """Test that version_data defaults to None when not provided."""
    bundle = BasicBundle(name="test")
    assert bundle.version_data is None


class BundleWithContext(BaseDagBundle):
    @property
    def path(self) -> Path:
        return Path("/tmp")

    def get_current_version(self) -> str | None: ...

    def refresh(self) -> None: ...

    def _get_log_context(self) -> dict[str, Any]:
        return {"custom_key": "custom_value"}


def test_log_is_lazy_and_cached():
    """_log is only created on first access and the same object is returned on repeated access."""
    with patch("airflow.dag_processing.bundles.base.structlog.get_logger", autospec=True) as get_logger:
        bundle = BasicBundle(name="lazy-test")
        get_logger.assert_not_called()
        first = bundle._log
        assert bundle._log is first
    get_logger.assert_called_once_with(BasicBundle.__module__)


def test_log_includes_bundle_name_and_version():
    """_log is bound with bundle_name and version."""
    bundle = BasicBundle(name="ctx-bundle", version="v1.2.3")
    with structlog.testing.capture_logs() as cap:
        bundle._log.info("test event")
    assert cap[0]["bundle_name"] == "ctx-bundle"
    assert cap[0]["version"] == "v1.2.3"


def test_log_includes_subclass_context():
    """Keys returned by _get_log_context() are merged into the bound logger."""
    bundle = BundleWithContext(name="ctx-bundle", version="v2")
    with structlog.testing.capture_logs() as cap:
        bundle._log.info("test event")
    assert cap[0]["custom_key"] == "custom_value"


def test_log_setter_allows_direct_assignment():
    """Assigning self._log directly (as legacy providers do) must not raise AttributeError."""
    bundle = BasicBundle(name="setter-test")
    custom_logger = structlog.get_logger("custom").bind(bundle_name="setter-test")
    bundle._log = custom_logger
    assert bundle._log is custom_logger


def test_log_assigned_before_base_constructor_is_kept():
    """A logger a subclass assigns before calling the base constructor is not replaced by the lazy one."""

    class EarlyLogBundle(BasicBundle):
        def __init__(self, **kwargs) -> None:
            self._log = structlog.get_logger("custom").bind(custom_key="custom_value")
            super().__init__(**kwargs)

    bundle = EarlyLogBundle(name="early-log")
    with structlog.testing.capture_logs() as cap:
        bundle._log.info("test event")
    assert cap[0]["custom_key"] == "custom_value"


class TestUninitializedBundleDetection:
    """Tests for detecting bundle methods called before initialize()."""

    def _make_bundle_cls(self, tmp_path: Path):
        class TrackedBundle(BaseDagBundle):
            @property
            def path(self) -> Path:
                return tmp_path

            def get_current_version(self) -> str | None:
                return "v1"

            def refresh(self) -> None:
                self.refreshed = True

        return TrackedBundle

    def test_get_current_version_before_initialize_warns(self, tmp_path):
        bundle_cls = self._make_bundle_cls(tmp_path)
        bundle = bundle_cls(name="uninit-bundle")

        with pytest.warns(
            RuntimeWarning,
            match=r"TrackedBundle\.get_current_version\(\) was called on bundle 'uninit-bundle' before initialize\(\)",
        ):
            assert bundle.get_current_version() == "v1"

    def test_refresh_before_initialize_warns(self, tmp_path):
        bundle_cls = self._make_bundle_cls(tmp_path)
        bundle = bundle_cls(name="uninit-bundle")

        with pytest.warns(
            RuntimeWarning,
            match=r"TrackedBundle\.refresh\(\) was called on bundle 'uninit-bundle' before initialize\(\)",
        ):
            bundle.refresh()
        assert bundle.refreshed is True

    def test_methods_after_initialize_do_not_warn(self, tmp_path, recwarn):
        bundle_cls = self._make_bundle_cls(tmp_path)
        bundle = bundle_cls(name="init-bundle")
        bundle.initialize()

        assert bundle.get_current_version() == "v1"
        bundle.refresh()
        assert not [w for w in recwarn if issubclass(w.category, RuntimeWarning)]

    def test_refresh_and_version_called_inside_initialize_do_not_warn(self, tmp_path, recwarn):
        class InitCallsRefreshBundle(BaseDagBundle):
            @property
            def path(self) -> Path:
                return tmp_path

            def initialize(self) -> None:
                self.refresh()
                self._initial_version = self.get_current_version()
                super().initialize()

            def get_current_version(self) -> str | None:
                return "v1"

            def refresh(self) -> None:
                self.refreshed = True

        bundle = InitCallsRefreshBundle(name="git-like")
        bundle.initialize()

        assert bundle.is_initialized is True
        assert bundle.refreshed is True
        assert bundle._initial_version == "v1"
        assert not [w for w in recwarn if issubclass(w.category, RuntimeWarning)]

    def test_view_url_template_and_path_before_initialize_do_not_warn(self, tmp_path, recwarn):
        bundle_cls = self._make_bundle_cls(tmp_path)
        bundle = bundle_cls(name="uninit-bundle", view_url_template="https://example.com/{version}")

        assert bundle.view_url_template() == "https://example.com/{version}"
        assert bundle.path == tmp_path
        assert not [w for w in recwarn if issubclass(w.category, RuntimeWarning)]

    def test_initialize_missing_super_call_warns(self, tmp_path):
        class MissingSuperBundle(BaseDagBundle):
            @property
            def path(self) -> Path:
                return tmp_path

            def initialize(self) -> None:
                self.did_work = True

            def get_current_version(self) -> str | None:
                return None

            def refresh(self) -> None:
                pass

        bundle = MissingSuperBundle(name="forgot-super")
        with pytest.warns(
            RuntimeWarning,
            match=r"MissingSuperBundle\.initialize\(\) completed on bundle 'forgot-super' without calling super\(\)\.initialize\(\)",
        ):
            bundle.initialize()
        assert bundle.is_initialized is False

    def test_failed_initialize_does_not_warn_about_super_and_keeps_uninitialized(self, tmp_path, recwarn):
        class FailingInitBundle(BaseDagBundle):
            @property
            def path(self) -> Path:
                return tmp_path

            def initialize(self) -> None:
                self.refresh()
                raise ValueError("clone failed")

            def get_current_version(self) -> str | None:
                return "v1"

            def refresh(self) -> None:
                pass

        bundle = FailingInitBundle(name="failing")
        with pytest.raises(ValueError, match="clone failed"):
            bundle.initialize()

        assert not [w for w in recwarn if issubclass(w.category, RuntimeWarning)]
        assert bundle.is_initialized is False
        assert bundle._initializing_depth == 0

        with pytest.warns(RuntimeWarning, match=r"FailingInitBundle\.get_current_version\(\)"):
            bundle.get_current_version()

    def test_multilevel_inheritance_warns_only_once(self, tmp_path, recwarn):
        class ParentBundle(BaseDagBundle):
            @property
            def path(self) -> Path:
                return tmp_path

            def initialize(self) -> None:
                pass

            def get_current_version(self) -> str | None:
                return "v1"

            def refresh(self) -> None:
                self.parent_refreshed = True

        class ChildBundle(ParentBundle):
            def initialize(self) -> None:
                super().initialize()

            def refresh(self) -> None:
                super().refresh()
                self.child_refreshed = True

        bundle = ChildBundle(name="nested")
        bundle.refresh()
        refresh_warnings = [w for w in recwarn if issubclass(w.category, RuntimeWarning)]
        assert len(refresh_warnings) == 1
        assert "ChildBundle.refresh()" in str(refresh_warnings[0].message)
        assert bundle.parent_refreshed is True
        assert bundle.child_refreshed is True

        recwarn.clear()
        bundle.initialize()
        init_warnings = [w for w in recwarn if issubclass(w.category, RuntimeWarning)]
        assert len(init_warnings) == 1
        assert "ChildBundle.initialize()" in str(init_warnings[0].message)

    def test_mixin_method_wrapped_without_mutating_mixin(self, tmp_path):
        class RefreshMixin:
            def refresh(self) -> None:
                self.refreshed = True

        original_mixin_refresh = RefreshMixin.refresh

        class MixedBundle(RefreshMixin, BaseDagBundle):
            @property
            def path(self) -> Path:
                return tmp_path

            def get_current_version(self) -> str | None:
                return None

        assert RefreshMixin.refresh is original_mixin_refresh
        bundle = MixedBundle(name="mixed")
        with pytest.warns(RuntimeWarning, match=r"MixedBundle\.refresh\(\)"):
            bundle.refresh()
        assert bundle.refreshed is True

    def test_abstract_intermediate_subclass_remains_abstract(self, tmp_path):
        from abc import ABC

        class AbstractMiddleBundle(BaseDagBundle, ABC):
            @property
            def path(self) -> Path:
                return tmp_path

        with pytest.raises(TypeError, match="abstract"):
            AbstractMiddleBundle(name="abstract")  # type: ignore[abstract]

    def test_subclass_skipping_super_init_still_warns_cleanly(self, tmp_path):
        class MinimalBundle(BaseDagBundle):
            def __init__(self) -> None:
                pass

            @property
            def path(self) -> Path:
                return tmp_path

            def get_current_version(self) -> str | None:
                return None

            def refresh(self) -> None:
                pass

        bundle = MinimalBundle()
        with pytest.warns(RuntimeWarning, match=r"MinimalBundle\.get_current_version\(\)"):
            bundle.get_current_version()

    def test_autospec_patching_preserved(self, tmp_path):
        bundle_cls = self._make_bundle_cls(tmp_path)
        bundle = bundle_cls(name="patched")
        bundle.initialize()

        with patch.object(bundle_cls, "refresh", autospec=True) as mock_refresh:
            bundle.refresh()
            mock_refresh.assert_called_once_with(bundle)
