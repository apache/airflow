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
import functools
import inspect
import logging
import os
import shutil
import tempfile
import warnings
from abc import ABC, abstractmethod
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import timedelta
from fcntl import LOCK_SH, LOCK_UN, flock
from operator import attrgetter
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pendulum
import structlog
from pendulum.parsing import ParserError
from pydantic import BaseModel, JsonValue

from airflow.configuration import conf

if TYPE_CHECKING:
    from pendulum import DateTime

    from airflow.typing_compat import Self

log = logging.getLogger(__name__)


def get_bundle_storage_root_path():
    if configured_location := conf.get("dag_processor", "dag_bundle_storage_path", fallback=None):
        return Path(configured_location)
    return Path(tempfile.gettempdir(), "airflow", "dag_bundles")


STALE_BUNDLE_TRACKING_FOLDER = get_bundle_storage_root_path() / "_tracking"


def get_bundle_tracking_dir(bundle_name: str) -> Path:
    return STALE_BUNDLE_TRACKING_FOLDER / bundle_name


def get_bundle_tracking_file(bundle_name: str, version: str) -> Path:
    tracking_dir = get_bundle_tracking_dir(bundle_name=bundle_name)
    return Path(tracking_dir, version)


def get_bundle_base_folder(bundle_name: str) -> Path:
    return get_bundle_storage_root_path() / bundle_name


def get_bundle_versions_base_folder(bundle_name: str) -> Path:
    return get_bundle_base_folder(bundle_name=bundle_name) / "versions"


def get_bundle_version_path(bundle_name: str, version: str) -> Path:
    base_folder = get_bundle_versions_base_folder(bundle_name=bundle_name)
    return base_folder / version


@dataclass(frozen=True)
class TrackedBundleVersionInfo:
    """
    Internal info class for stale bundle cleanup.

    :meta private:
    """

    lock_file_path: Path
    version: str = field(compare=False)
    dt: DateTime = field(compare=False)


class BundleUsageTrackingManager:
    """
    Utility helper for removing stale bundles.

    :meta private:
    """

    def _parse_dt(self, val) -> DateTime | None:
        try:
            dt = pendulum.parse(val)
            return dt if isinstance(dt, pendulum.DateTime) else None
        except ParserError:
            return None

    @staticmethod
    def _filter_for_min_versions(val: list[TrackedBundleVersionInfo]) -> list[TrackedBundleVersionInfo]:
        min_versions_to_keep = conf.getint(
            section="dag_processor",
            key="stale_bundle_cleanup_min_versions",
        )
        return sorted(val, key=attrgetter("dt"), reverse=True)[min_versions_to_keep:]

    @staticmethod
    def _filter_for_recency(val: list[TrackedBundleVersionInfo]) -> list[TrackedBundleVersionInfo]:
        age_threshold = conf.getint(
            section="dag_processor",
            key="stale_bundle_cleanup_age_threshold",
        )
        ret = []
        now = pendulum.now(tz=pendulum.UTC)
        cutoff = now - timedelta(seconds=age_threshold)
        for item in val:
            if item.dt < cutoff:
                ret.append(item)
        return ret

    def _find_all_tracking_files(self, bundle_name) -> list[TrackedBundleVersionInfo] | None:
        tracking_dir = get_bundle_tracking_dir(bundle_name=bundle_name)
        found: list[TrackedBundleVersionInfo] = []
        if not tracking_dir.exists():
            log.debug("bundle usage tracking directory does not exist. tracking_dir=%s", tracking_dir)
            return None
        for file in tracking_dir.iterdir():
            log.debug("found bundle tracking file, path=%s", file)
            version = file.name
            dt_str = file.read_text()
            dt = self._parse_dt(val=dt_str)
            if not dt:
                log.error(
                    "could not parse val as datetime bundle_name=%s val=%s version=%s",
                    bundle_name,
                    dt_str,
                    version,
                )
                continue
            found.append(TrackedBundleVersionInfo(lock_file_path=file, version=version, dt=dt))
        return found

    @staticmethod
    def _remove_stale_bundle(bundle_name: str, info: TrackedBundleVersionInfo) -> None:
        bundle_version_path = get_bundle_version_path(
            bundle_name=bundle_name,
            version=info.version,
        )

        def log_info(msg):
            log.info(
                "%s bundle_name=%s bundle_version=%s bundle_path=%s lock_file=%s",
                msg,
                bundle_name,
                info.version,
                bundle_version_path,
                info.lock_file_path,
            )

        try:
            log_info("removing stale bundle.")
            with open(info.lock_file_path, "a") as f:
                flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)  # exclusive lock, do not wait
                # remove the actual bundle copy
                shutil.rmtree(bundle_version_path)
                # remove the lock file
                os.remove(info.lock_file_path)
        except BlockingIOError:
            log_info("could not obtain lock. stale bundle will not be removed.")
            return

    def _find_candidates(self, found):
        """Remove the recently used bundles."""
        candidates = self._filter_for_min_versions(found)
        candidates = self._filter_for_recency(candidates)
        if log.isEnabledFor(level=logging.DEBUG):
            self._debug_candidates(candidates, found)
        return candidates

    @staticmethod
    def _debug_candidates(candidates, found):
        recently_used = list(set(found).difference(candidates))
        if candidates:
            log.debug(
                "found removal candidates. candidates=%s recently_used=%s",
                candidates,
                recently_used,
            )
        else:
            log.debug(
                "no removal candidates found. candidates=%s recently_used=%s",
                candidates,
                recently_used,
            )

    def remove_stale_bundle_versions_for_bundle(self, bundle_name: str):
        """Remove one bundle's stale versions without constructing the bundle."""
        log.info("checking bundle for stale versions. bundle_name=%s", bundle_name)
        found = self._find_all_tracking_files(bundle_name=bundle_name)
        if not found:
            return
        candidates = self._find_candidates(found)
        for info in candidates:
            self._remove_stale_bundle(bundle_name=bundle_name, info=info)

    def remove_stale_bundle_versions(self):
        """
        Remove bundles that are not in use and have not been used for some time.

        We will keep last N used bundles, and bundles last used with in X time.

        This isn't really necessary on worker types that don't share storage
        with other processes.
        """
        from airflow.dag_processing.bundles.manager import DagBundlesManager

        log.info("checking for stale bundle versions locally")

        manager = DagBundlesManager()
        manager.refresh()
        bundles = list(manager.get_all_dag_bundles())
        for bundle in bundles:
            if not bundle.supports_versioning:
                continue
            self.remove_stale_bundle_versions_for_bundle(bundle_name=bundle.name)


@dataclass(frozen=True)
class BundleVersion:
    """
    Version information returned by a DAG bundle.

    Bundles return this from ``get_current_version()`` to provide both a version
    identifier and optional structured data (e.g., a manifest) atomically.

    :param version: A string identifier for this bundle version (e.g., git SHA, content hash).
    :param data: Optional structured data associated with this version (e.g., S3 manifest).
        Mutating ``data`` after construction is undefined behavior.
    """

    version: str
    data: dict[str, Any] | None = None


def unpack_bundle_version(
    result: str | BundleVersion | None, bundle: BaseDagBundle
) -> tuple[str | None, dict[str, Any] | None]:
    """
    Unpack the return value of get_current_version().

    Handles both the new BundleVersion dataclass and legacy str | None returns.
    Emits a deprecation warning for bare string returns from versioned bundles.

    :return: Tuple of (version_string, version_data)
    """
    if result is None:
        return None, None
    if isinstance(result, BundleVersion):
        return result.version, result.data
    # Legacy path: bare string return
    if bundle.supports_versioning:
        warnings.warn(
            f"Bundle '{bundle.name}' returned a plain string from get_current_version(). "
            f"Return a BundleVersion instance instead. "
            f"Plain string returns are deprecated and will be removed in a future version.",
            DeprecationWarning,
            stacklevel=2,
        )
    return result, None


class BundleParseContext(BaseModel):
    """The accepted settings that the files of a Dag bundle are parsed with."""

    importers: JsonValue = None
    """The bundle's ``importers`` entry, checked when the importer registry is built so that a
    malformed entry fails only the parsing of this bundle."""

    team_name: str | None = None


class DagBundleRefreshError(RuntimeError):
    """A refresh failure with an explicit guarantee about the previous source files."""

    def __init__(self, message: str, *, source_unchanged: bool = False) -> None:
        super().__init__(message)
        self.source_unchanged = source_unchanged


class BaseDagBundle(ABC):
    """
    Base class for DAG bundles.

    DAG bundles are used both by the DAG processor and by a worker when running a task. These usage
    patterns are different, however.

    When running a task, we know what version of the bundle we need (assuming the bundle supports versioning).
    And we likely only need to keep this specific bundle version around for as long as we have tasks running using
    that bundle version. This also means, that on a single worker, it's possible that multiple versions of the same
    bundle are used at the same time.

    In contrast, the DAG processor uses a bundle to keep the DAGs from that bundle up to date. There will not be
    multiple versions of the same bundle in use at the same time. The DAG processor will always use the latest version.

    :param name: String identifier for the DAG bundle
    :param refresh_interval: How often the bundle should be refreshed from the source in seconds
        (Optional - defaults to [dag_processor] refresh_interval)
    :param version: Version of the DAG bundle (Optional)
    :param version_data: Structured metadata for this bundle version, e.g. an S3 manifest.
        Only populated for pinned runs (where dag_run.bundle_version is not None). (Optional)
    """

    supports_versioning: bool = False

    refresh_changes_source: bool = True
    """Whether ``refresh()`` may change files being imported by a Dag processor."""

    is_initialized: bool = False
    """Set by ``super().initialize()``; overrides must call it last."""

    _locked: bool = False
    _initializing_depth: int = 0
    _uninitialized_warning_depth: int = 0

    _LIFECYCLE_WRAPPED_ATTR = "_airflow_bundle_lifecycle_wrapped"
    _METHODS_REQUIRING_INITIALIZE: tuple[str, ...] = ("get_current_version", "refresh")

    __log: Any = None

    def __init_subclass__(cls, **kwargs: Any) -> None:
        super().__init_subclass__(**kwargs)
        cls._wrap_lifecycle_methods()

    @classmethod
    def _wrap_lifecycle_methods(cls) -> None:
        """Wrap subclass lifecycle methods to detect use before ``initialize()``."""
        raw_initialize = inspect.getattr_static(cls, "initialize", None)
        if (
            inspect.isfunction(raw_initialize)
            and raw_initialize is not BaseDagBundle.initialize
            and not getattr(raw_initialize, "__isabstractmethod__", False)
            and not getattr(raw_initialize, cls._LIFECYCLE_WRAPPED_ATTR, False)
        ):
            setattr(cls, "initialize", cls._make_initialize_wrapper(raw_initialize))

        for method_name in cls._METHODS_REQUIRING_INITIALIZE:
            raw_method = inspect.getattr_static(cls, method_name, None)
            if (
                inspect.isfunction(raw_method)
                and not getattr(raw_method, "__isabstractmethod__", False)
                and not getattr(raw_method, cls._LIFECYCLE_WRAPPED_ATTR, False)
            ):
                setattr(cls, method_name, cls._make_require_initialized_wrapper(method_name, raw_method))

    @classmethod
    def _make_initialize_wrapper(cls, raw_initialize: Any) -> Any:
        @functools.wraps(raw_initialize)
        def _initialize_wrapper(self: BaseDagBundle, *args: Any, **kwargs: Any) -> Any:
            is_outermost = self._initializing_depth == 0
            self._initializing_depth += 1
            completed = False
            try:
                result = raw_initialize(self, *args, **kwargs)
                completed = True
                return result
            finally:
                self._initializing_depth -= 1
                if completed and is_outermost and not self.is_initialized:
                    bundle_name = getattr(self, "name", "<unknown>")
                    warnings.warn(
                        f"{type(self).__name__}.initialize() completed on bundle {bundle_name!r} "
                        "without calling super().initialize(). Overrides of initialize() must call "
                        "super().initialize() at the end of the method.",
                        RuntimeWarning,
                        stacklevel=2,
                    )

        setattr(_initialize_wrapper, cls._LIFECYCLE_WRAPPED_ATTR, True)
        return _initialize_wrapper

    @classmethod
    def _make_require_initialized_wrapper(cls, method_name: str, raw_method: Any) -> Any:
        @functools.wraps(raw_method)
        def _require_initialized_wrapper(self: BaseDagBundle, *args: Any, **kwargs: Any) -> Any:
            warned = False
            if (
                not self.is_initialized
                and self._initializing_depth == 0
                and self._uninitialized_warning_depth == 0
            ):
                bundle_name = getattr(self, "name", "<unknown>")
                warnings.warn(
                    f"{type(self).__name__}.{method_name}() was called on bundle {bundle_name!r} "
                    "before initialize() was called. Call initialize() before using this method.",
                    RuntimeWarning,
                    stacklevel=2,
                )
                warned = True
            if warned:
                self._uninitialized_warning_depth += 1
            try:
                return raw_method(self, *args, **kwargs)
            finally:
                if warned:
                    self._uninitialized_warning_depth -= 1

        setattr(_require_initialized_wrapper, cls._LIFECYCLE_WRAPPED_ATTR, True)
        return _require_initialized_wrapper

    def __init__(
        self,
        *,
        name: str,
        refresh_interval: int = conf.getint("dag_processor", "refresh_interval"),
        version: str | None = None,
        version_data: dict[str, Any] | None = None,
        view_url_template: str | None = None,
    ) -> None:
        self.name = name
        self.version = version
        self.version_data = version_data
        self.refresh_interval = refresh_interval

        self.base_dir = get_bundle_base_folder(bundle_name=self.name)
        """Base directory for all bundle files for this bundle."""

        self.versions_dir = get_bundle_versions_base_folder(bundle_name=self.name)
        """Where bundle versions are stored locally for this bundle."""

        self._view_url_template = view_url_template

    def initialize(self) -> None:
        """
        Initialize the bundle.

        This method is called by the DAG processor and worker before the bundle is used,
        and allows for deferring expensive operations until that point in time. This will
        only be called when Airflow needs the bundle files on disk - some uses only need
        to call the `view_url` method, which can run without initializing the bundle.

        This method must ultimately be safe to call concurrently from different threads or processes.
        If it isn't naturally safe, you'll need to make it so with some form of locking.
        There is a `lock` context manager on this class available for this purpose.

        If you override this method, ensure you call `super().initialize()`
        at the end of your method, after the bundle is initialized, not the beginning.
        """
        self.is_initialized = True

        # Check if the bundle path exists after initialization
        bundle_path = self.path
        if not bundle_path.exists():
            log.warning(
                "Bundle '%s' path does not exist: %s. This may cause DAG loading issues.",
                self.name,
                bundle_path,
            )

    def _get_log_context(self) -> dict[str, Any]:
        """Return extra structlog context fields for this bundle. Override in subclasses."""
        return {}

    @property
    def _log(self) -> Any:
        """Lazy structlog logger bound with common bundle context plus subclass-specific fields."""
        if self.__log is None:
            self.__log = structlog.get_logger(type(self).__module__).bind(
                bundle_name=self.name, version=self.version, **self._get_log_context()
            )
        return self.__log

    @_log.setter
    def _log(self, value) -> None:
        """Allow subclasses to bind their own logger (kept for bundles released before the lazy property)."""
        self.__log = value

    @property
    @abstractmethod
    def path(self) -> Path:
        """
        Path for this bundle.

        Airflow will use this path to find/load/execute the DAGs from the bundle.
        After `initialize` has been called, all dag files in the bundle should be accessible from this path.
        """

    @abstractmethod
    def get_current_version(self) -> str | BundleVersion | None:
        """
        Retrieve the version of the DAG bundle.

        Airflow can use this value to retrieve this same bundle version later.

        May return:

        - A ``BundleVersion`` instance (preferred) containing both a version string and
          optional structured data (e.g., a manifest).
        - A plain string (deprecated; will emit a warning in a future release).
        - None if the bundle does not support versioning.
        """

    @abstractmethod
    def refresh(self) -> None:
        """
        Retrieve the latest version of the files in the bundle.

        This method must ultimately be safe to call concurrently from different threads or processes.
        If it isn't naturally safe, you'll need to make it so with some form of locking.
        There is a `lock` context manager on this class available for this purpose.

        Set ``refresh_changes_source`` to False only if this method never changes the source files.
        A failed refresh may raise ``DagBundleRefreshError`` with ``source_unchanged=True`` only
        when the previous source files are guaranteed to be intact; an unchanged version is
        insufficient if an operation may have partially modified the working tree.
        """

    def view_url(self, version: str | None = None) -> str | None:
        """
        URL to view the bundle on an external website. This is shown to users in the Airflow UI, allowing them to navigate to this url for more details about that version of the bundle.

        This needs to function without `initialize` being called.
        :param version: Version to view
        :return: URL to view the bundle
        """
        warnings.warn(
            "The 'view_url' method is deprecated and will be removed in a future version. "
            "Use 'view_url_template' instead.",
            DeprecationWarning,
            stacklevel=2,
        )
        return None

    def view_url_template(self) -> str | None:
        """
        URL template to view the bundle on an external website.

        This is shown to users in the Airflow UI, allowing them to navigate to
        this url for more details about that version of the bundle.

        The template should use format string placeholders like {version}, {subdir}, etc.
        Common placeholders:
        - {version}: The version identifier
        - {subdir}: The subdirectory within the bundle (if applicable)

        This needs to function without `initialize` being called.

        :return: URL template string or None if not applicable
        """
        return self._view_url_template

    @contextmanager
    def lock(self):
        """
        Ensure only a single bundle can enter this context at a time, by taking an exclusive lock on a lockfile.

        This is useful when a bundle needs to perform operations that are not safe to run concurrently.
        """
        if self._locked:
            yield
            return

        lock_dir_path = get_bundle_storage_root_path() / "_locks"
        lock_dir_path.mkdir(parents=True, exist_ok=True)
        lock_file_path = lock_dir_path / f"{self.name}.lock"

        with open(lock_file_path, "w") as lock_file:
            # Exclusive lock - blocks until it is available
            fcntl.flock(lock_file, fcntl.LOCK_EX)
            try:
                self._locked = True
                yield
            finally:
                fcntl.flock(lock_file, LOCK_UN)
                self._locked = False

    def __repr__(self):
        return f"{self.__class__.__name__}(name={self.name})"


class BundleVersionLock:
    """
    Lock version of bundle when in use to prevent deletion.

    :meta private:
    """

    def __init__(self, bundle_name, bundle_version, **kwargs):
        super().__init__(**kwargs)
        self.lock_file = None
        self.bundle_name = bundle_name
        self.version = bundle_version
        self.lock_file_path: Path | None = None
        if self.version:
            self.lock_file_path = get_bundle_tracking_file(
                bundle_name=self.bundle_name,
                version=self.version,
            )

    def _log_exc(self, msg):
        log.exception(
            "%s name=%s version=%s lock_file=%s",
            msg,
            self.bundle_name,
            self.version,
            self.lock_file_path,
        )

    def _update_version_file(self):
        """Create a version file containing last-used timestamp."""
        if TYPE_CHECKING:
            assert self.lock_file_path
        self.lock_file_path.parent.mkdir(parents=True, exist_ok=True)

        with tempfile.TemporaryDirectory() as td:
            temp_file = Path(td, self.lock_file_path)
            now = pendulum.now(tz=pendulum.UTC)
            temp_file.write_text(now.isoformat())
            os.replace(temp_file, self.lock_file_path)

    def acquire(self):
        if not self.version:
            return
        if self.lock_file:
            return
        self._update_version_file()
        if TYPE_CHECKING:
            assert self.lock_file_path
        self.lock_file = open(self.lock_file_path)
        flock(self.lock_file, LOCK_SH)

    def release(self):
        if self.lock_file:
            flock(self.lock_file, LOCK_UN)
            self.lock_file.close()
            self.lock_file = None

    def __enter__(self) -> Self:
        # wrapping in try except here is just extra cautious since this is in task execution path
        try:
            self.acquire()
        except Exception:
            self._log_exc("error when attempting to acquire lock")
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        # wrapping in try except here is just extra cautious since this is in task execution path
        try:
            self.release()
        except Exception:
            self._log_exc("error when attempting to release lock")
