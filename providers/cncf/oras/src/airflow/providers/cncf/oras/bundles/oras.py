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

"""Versioned Airflow Dag bundle backed by the ORAS CLI."""

from __future__ import annotations

import os
import shutil
import stat
import tempfile
from pathlib import Path
from typing import TYPE_CHECKING, Any

import structlog

from airflow.dag_processing.bundles import base as bundle_base
from airflow.dag_processing.bundles.base import BaseDagBundle
from airflow.providers.cncf.oras.credentials.base import build_credential_provider
from airflow.providers.cncf.oras.hooks.oras import DEFAULT_OPERATION_TIMEOUT, OrasHook
from airflow.providers.cncf.oras.validators import is_digest, validate_reference, validate_repository
from airflow.providers.common.compat.version_compat import AIRFLOW_V_3_1_PLUS, AIRFLOW_V_3_3_PLUS

if TYPE_CHECKING:
    from collections.abc import Mapping

    from airflow.providers.cncf.oras.credentials.base import RegistryCredentialProvider

if AIRFLOW_V_3_3_PLUS:
    from airflow.dag_processing.bundles.base import BundleVersion

log = structlog.get_logger(__name__)

_DIGEST_FILENAME = "manifest-digest"
_TRACKING_REVISION_PREFIX = "tracking-revision-"
_STALE_TRACKING_STAGING_PREFIX = ".tracking."
_STALE_VERSION_STAGING_PREFIXES = (".sha256:", ".sha512:")


class OrasDagBundle(BaseDagBundle):
    """
    Expose a versioned OCI artifact as an Airflow Dag bundle.

    :param repository: Tagless OCI repository including its registry hostname.
    :param tracking_ref: OCI tag, digest, or pinned ``tag@digest`` reference followed by the Dag
        processor.
    :param oras_conn_id: Optional ORAS Connection containing credentials. Pass ``None`` for
        anonymous access.
    :param plain_http: Use plain HTTP for registry communication.
    :param insecure: Skip TLS certificate verification.
    :param ca_file: Path to a custom certificate authority bundle.
    :param cert_file: Path to a client certificate. Must be used with ``key_file``.
    :param key_file: Path to a client key. Must be used with ``cert_file``.
    :param operation_timeout: Maximum seconds allowed for each registry command.
    :param view_url_template: Optional registry-specific URL template containing ``{version}``.
    :param credential_provider: Registry credential provider used instead of ``oras_conn_id``: a
        :class:`~airflow.providers.cncf.oras.credentials.base.RegistryCredentialProvider`, or a
        mapping with its ``classpath`` and optional ``kwargs`` in bundle configuration. Cannot be
        combined with ``oras_conn_id``.
    """

    supports_versioning = True

    def __init__(
        self,
        *,
        repository: str,
        tracking_ref: str,
        oras_conn_id: str | None = None,
        plain_http: bool = False,
        insecure: bool = False,
        ca_file: str | None = None,
        cert_file: str | None = None,
        key_file: str | None = None,
        operation_timeout: float = DEFAULT_OPERATION_TIMEOUT,
        view_url_template: str | None = None,
        credential_provider: RegistryCredentialProvider | Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> None:
        if AIRFLOW_V_3_1_PLUS:
            super().__init__(view_url_template=view_url_template, **kwargs)
        else:
            super().__init__(**kwargs)
            self._view_url_template = view_url_template
        self.repository, _ = validate_repository(repository)
        self.tracking_ref = validate_reference(tracking_ref)
        if self.version is not None and not is_digest(self.version):
            raise ValueError("version must be a sha256 or sha512 OCI manifest digest")

        self.oras_conn_id = oras_conn_id
        self.credential_provider = build_credential_provider(credential_provider)
        if self.oras_conn_id is not None and self.credential_provider is not None:
            raise ValueError("oras_conn_id and credential_provider are mutually exclusive")
        self.plain_http = plain_http
        self.insecure = insecure
        self.ca_file = ca_file
        self.cert_file = cert_file
        self.key_file = key_file
        self.operation_timeout = operation_timeout
        self.tracking_path = self.base_dir / "tracking.current"
        self._log = log.bind(
            bundle_name=self.name,
            repository=self.repository,
            tracking_ref=self.tracking_ref,
            version=self.version,
            tracking_path=self.tracking_path,
            versions_path=self.versions_dir,
            oras_conn_id=self.oras_conn_id,
        )
        self._log.debug("bundle configured")

    def __repr__(self) -> str:
        return (
            f"<OrasDagBundle("
            f"name={self.name!r}, "
            f"repository={self.repository!r}, "
            f"tracking_ref={self.tracking_ref!r}, "
            f"oras_conn_id={self.oras_conn_id!r}, "
            f"version={self.version!r}"
            f")>"
        )

    def view_url(self, version: str | None = None) -> str | None:
        """Return a registry URL rendered from the user-provided template."""
        if not version:
            return None
        template = self.view_url_template()
        if not template:
            return None
        return template.format(version=version)

    def view_url_template(self) -> str | None:
        """Return the user-provided registry URL template without modification."""
        return self._view_url_template

    @property
    def path(self) -> Path:
        """Return the stable processor path or an immutable worker version path."""
        root = self.versions_dir / self.version if self.version is not None else self.tracking_path
        return root / "content"

    def initialize(self) -> None:
        """Materialize the requested artifact version before Airflow uses it."""
        if self.version is not None and self._can_reuse_materialization(
            self.versions_dir / self.version,
            self.version,
            warn=False,
        ):
            self._log.debug("bundle initialized", resolved_version=self.version)
            super().initialize()
            return

        with self.lock():
            if self.version is not None:
                self._remove_stale_staging_dirs(self.versions_dir, prefixes=_STALE_VERSION_STAGING_PREFIXES)
                digest = self.version
                self._materialize(digest, storage_dir=self.versions_dir)
            else:
                self._remove_stale_staging_dirs(self.base_dir, prefixes=(_STALE_TRACKING_STAGING_PREFIX,))
                current = self._get_tracking_revision()
                hook = self._get_hook()
                digest = hook.resolve(self.tracking_ref)
                self._materialize_tracking(digest, current=current, hook=hook)
            self._log.debug("bundle initialized", resolved_version=digest)
        super().initialize()

    def get_current_version(self) -> str | BundleVersion:
        """Return the immutable manifest digest represented by this bundle."""
        version = self.version
        if version is None and not self.is_initialized:
            raise RuntimeError("ORAS Dag bundle must be initialized before reading its version")
        if version is None:
            version = self._read_tracking_digest()
        if AIRFLOW_V_3_3_PLUS:
            return BundleVersion(version=version)
        return version

    def refresh(self) -> None:
        """Resolve and atomically expose the latest tracking-reference digest."""
        if self.version is not None:
            raise RuntimeError("Refreshing a specific ORAS Dag bundle version is not supported")
        current = None
        source_changed = False
        try:
            with self.lock():
                self._remove_stale_staging_dirs(self.base_dir, prefixes=(_STALE_TRACKING_STAGING_PREFIX,))
                current = self._get_tracking_revision()
                hook = self._get_hook()
                digest = hook.resolve(self.tracking_ref)
                changed = self._materialize_tracking(digest, current=current, hook=hook)
                if not changed:
                    self._log.debug("bundle already current", resolved_version=digest)
                    return
                source_changed = True
                self._log.debug("bundle refreshed", resolved_version=digest)
        except Exception as error:
            message = f"Could not refresh ORAS Dag bundle: {error}"
            refresh_error = getattr(bundle_base, "DagBundleRefreshError", None)
            # Staging and validation occur before tracking.current is atomically replaced.
            if (
                refresh_error is not None
                and self.is_initialized
                and current is not None
                and not source_changed
            ):
                raise refresh_error(message, source_unchanged=True) from error
            raise

    def _get_hook(self) -> OrasHook:
        return OrasHook(
            repository=self.repository,
            oras_conn_id=self.oras_conn_id,
            plain_http=self.plain_http,
            insecure=self.insecure,
            ca_file=self.ca_file,
            cert_file=self.cert_file,
            key_file=self.key_file,
            operation_timeout=self.operation_timeout,
            credential_provider=self.credential_provider,
        )

    def _can_reuse_materialization(self, destination: Path, digest: str, *, warn: bool = True) -> bool:
        try:
            mode = destination.lstat().st_mode
        except FileNotFoundError:
            return False
        if stat.S_ISLNK(mode):
            raise ValueError("bundle version path must not be a symbolic link")
        if not stat.S_ISDIR(mode):
            raise NotADirectoryError("bundle version path is not a directory")
        try:
            self._validate_materialization(destination)
            if self._read_materialization_digest(destination) != digest:
                raise ValueError("bundle digest marker does not match the requested version")
        except (OSError, ValueError) as error:
            if warn:
                self._log.warning(
                    "existing immutable materialization cannot be reused; replacing it",
                    exc=error,
                )
            return False
        return True

    def _materialize(
        self,
        digest: str,
        *,
        storage_dir: Path,
        hook: OrasHook | None = None,
    ) -> None:
        if not is_digest(digest):
            raise ValueError("resolved bundle version is not a valid OCI digest")
        destination = storage_dir / digest
        if self._can_reuse_materialization(destination, digest):
            return

        storage_dir.mkdir(mode=0o755, parents=True, exist_ok=True)
        work_path = Path(tempfile.mkdtemp(prefix=f".{digest}.", dir=storage_dir))
        materialized_path = work_path / "materialized"
        content_path = materialized_path / "content"
        try:
            if hook is None:
                hook = self._get_hook()
            materialized_path.mkdir(mode=0o755)
            content_path.mkdir(mode=0o755)
            hook.pull(digest, content_path)
            self._validate_materialization(materialized_path)
            self._write_materialization_digest(materialized_path, digest)
            if destination.exists():
                shutil.rmtree(destination)
            os.replace(materialized_path, destination)
        finally:
            shutil.rmtree(work_path, ignore_errors=True)

    def _materialize_tracking(self, digest: str, *, current: Path | None, hook: OrasHook) -> bool:
        if current is not None and self._is_tracking_materialization_current(current, digest):
            return False

        self.base_dir.mkdir(mode=0o755, parents=True, exist_ok=True)
        staging_root = Path(tempfile.mkdtemp(prefix=_STALE_TRACKING_STAGING_PREFIX, dir=self.base_dir))
        try:
            self._materialize(digest, storage_dir=staging_root, hook=hook)
            revision = Path(tempfile.mkdtemp(prefix=_TRACKING_REVISION_PREFIX, dir=self.base_dir))
            try:
                os.replace(staging_root / digest, revision)
                link = staging_root / "current"
                link.symlink_to(revision.name, target_is_directory=True)
                os.replace(link, self.tracking_path)
            except OSError:
                self._remove_tracking_revision(revision)
                raise
        finally:
            shutil.rmtree(staging_root, ignore_errors=True)

        # A reader may still be resolving the link to the previous revision.
        try:
            candidates = list(self.base_dir.glob(f"{_TRACKING_REVISION_PREFIX}*"))
        except OSError as error:
            self._log.warning("could not list inactive bundle revisions", exc=error)
            return True
        for candidate in candidates:
            if candidate not in (revision, current):
                self._remove_tracking_revision(candidate)
        return True

    def _get_tracking_revision(self) -> Path | None:
        if not self.tracking_path.is_symlink():
            if self.tracking_path.exists():
                raise ValueError("bundle tracking pointer must be a symbolic link")
            return None
        target = self.tracking_path.readlink()
        if target.parent != Path(".") or not target.name.startswith(_TRACKING_REVISION_PREFIX):
            raise ValueError("bundle tracking symbolic link must point to a local tracking revision")
        revision = self.base_dir / target
        try:
            mode = revision.lstat().st_mode
        except FileNotFoundError:
            return None
        if stat.S_ISLNK(mode):
            raise ValueError("bundle tracking revision must not be a symbolic link")
        if not stat.S_ISDIR(mode):
            raise NotADirectoryError("bundle tracking revision is not a directory")
        return revision

    def _is_tracking_materialization_current(self, current: Path, digest: str) -> bool:
        try:
            self._validate_materialization(current)
            current_digest = self._read_materialization_digest(current)
        except (OSError, ValueError) as error:
            self._log.warning(
                "existing tracking materialization cannot be reused; replacing it",
                exc=error,
            )
            return False
        return current_digest == digest

    def _read_tracking_digest(self) -> str:
        revision = self._get_tracking_revision()
        if revision is None:
            raise FileNotFoundError("bundle tracking revision is missing")
        return self._read_materialization_digest(revision)

    @staticmethod
    def _read_materialization_digest(root: Path) -> str:
        marker = root / _DIGEST_FILENAME
        if marker.is_symlink():
            raise ValueError("bundle digest marker must not be a symbolic link")
        if not marker.exists():
            raise FileNotFoundError("bundle digest marker is missing")
        if not marker.is_file():
            raise ValueError("bundle digest marker is not a regular file")
        try:
            digest = marker.read_text(encoding="ascii")
        except UnicodeError as error:
            raise ValueError("bundle digest marker is not ASCII") from error
        except OSError as error:
            raise OSError("could not read bundle digest marker") from error
        if not is_digest(digest):
            raise ValueError("bundle digest marker is not a valid OCI digest")
        return digest

    @staticmethod
    def _write_materialization_digest(root: Path, digest: str) -> None:
        if not is_digest(digest):
            raise ValueError("bundle digest marker is not a valid OCI digest")
        marker = root / _DIGEST_FILENAME
        descriptor = os.open(marker, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)
        with os.fdopen(descriptor, "w", encoding="ascii") as marker_file:
            marker_file.write(digest)

    def _remove_stale_staging_dirs(self, directory: Path, *, prefixes: tuple[str, ...]) -> None:
        try:
            if not directory.is_dir():
                return
            entries = list(directory.iterdir())
        except OSError as error:
            self._log.warning(
                "could not inspect stale bundle staging directories",
                directory=directory,
                exc=error,
            )
            return
        for entry in entries:
            if not entry.is_symlink() and entry.is_dir() and entry.name.startswith(prefixes):
                shutil.rmtree(entry, ignore_errors=True)

    def _remove_tracking_revision(self, revision: Path) -> None:
        try:
            shutil.rmtree(revision)
        except FileNotFoundError:
            pass
        except OSError as error:
            self._log.warning("could not remove inactive bundle revision", revision=revision, exc=error)

    @staticmethod
    def _validate_materialization(root: Path) -> None:
        content_path = root / "content"
        if content_path.is_symlink():
            raise ValueError("materialized bundle content/ path must not be a symbolic link")
        if not content_path.exists():
            raise FileNotFoundError("materialized bundle does not contain a content/ directory")
        if not content_path.is_dir():
            raise NotADirectoryError("materialized bundle content/ path is not a directory")
