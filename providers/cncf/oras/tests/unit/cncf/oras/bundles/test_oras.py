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
import os
import shutil
import subprocess
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from pathlib import Path
from threading import Event
from typing import TYPE_CHECKING, Any, cast
from unittest import mock

import pytest
import time_machine

import airflow.providers.cncf.oras.bundles.oras as bundle_module
from airflow.dag_processing.bundles.base import BaseDagBundle, BundleUsageTrackingManager, BundleVersionLock
from airflow.providers.cncf.oras.bundles.oras import OrasDagBundle
from airflow.providers.cncf.oras.credentials import (
    RegistryCredentialProvider,
    RegistryCredentialRequest,
    RegistryCredentials,
)
from airflow.providers.cncf.oras.exceptions import OrasTimeoutError

from tests_common.test_utils.config import conf_vars

if TYPE_CHECKING:
    from airflow.providers.cncf.oras.hooks.oras import OrasHook

DIGEST_A = "sha256:" + "a" * 64
DIGEST_B = "sha256:" + "b" * 64
SHA512_DIGEST = "sha512:" + "c" * 128


class FakeOrasHook:
    def __init__(
        self,
        current: str,
        artifacts: dict[str, dict[str, bytes]],
        *,
        expected_reference: str = "latest",
    ) -> None:
        self.current = current
        self.artifacts = artifacts
        self.expected_reference = expected_reference
        self.resolve_calls = 0
        self.resolve_error: Exception | None = None
        self.pull_calls: list[str] = []
        self.fail_pull_for: str | None = None
        self.pull_error: Exception = RuntimeError("simulated pull failure")

    def resolve(self, reference: str) -> str:
        assert reference == self.expected_reference
        self.resolve_calls += 1
        if self.resolve_error is not None:
            raise self.resolve_error
        return self.current

    def pull(self, reference: str, destination: Path) -> None:
        self.pull_calls.append(reference)
        assert destination.is_dir()
        if self.fail_pull_for == reference:
            (destination / "partial").write_text("partial")
            raise self.pull_error
        for relative_path, content in self.artifacts[reference].items():
            target = destination / relative_path
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(content)


def build_artifact(version: str) -> dict[str, bytes]:
    return {"project/dag.py": f"VERSION = {version!r}\n".encode()}


def build_configured_bundle(
    bundle_storage: Path,
    *,
    name: str = "oras-dags",
    version: str | None = None,
    oras_conn_id: str | None = None,
    tracking_ref: str = "latest",
    plain_http: bool = False,
    insecure: bool = False,
    ca_file: str | None = None,
    cert_file: str | None = None,
    key_file: str | None = None,
    operation_timeout: float = 60,
    view_url_template: str | None = None,
) -> OrasDagBundle:
    del bundle_storage
    return OrasDagBundle(
        name=name,
        repository="registry.test/example/dags",
        tracking_ref=tracking_ref,
        oras_conn_id=oras_conn_id,
        plain_http=plain_http,
        insecure=insecure,
        ca_file=ca_file,
        cert_file=cert_file,
        key_file=key_file,
        operation_timeout=operation_timeout,
        view_url_template=view_url_template,
        version=version,
    )


def attach_hook(monkeypatch: pytest.MonkeyPatch, hook: FakeOrasHook) -> None:
    monkeypatch.setattr(bundle_module, "OrasHook", lambda **_: cast("OrasHook", hook))


def get_current_version(bundle: OrasDagBundle) -> str:
    result = bundle.get_current_version()
    if isinstance(result, str):
        return result
    return result.version


def get_tracking_digest_path(bundle: OrasDagBundle) -> Path:
    return bundle.tracking_path / "manifest-digest"


def test_supports_versioning_and_uses_bundle_storage_root(bundle_storage: Path) -> None:
    bundle = build_configured_bundle(bundle_storage)

    assert bundle.supports_versioning is True
    assert bundle.path.is_relative_to(bundle_storage)


def test_repr_contains_bundle_configuration(bundle_storage: Path) -> None:
    bundle = build_configured_bundle(bundle_storage, oras_conn_id="registry")

    representation = repr(bundle)
    assert "OrasDagBundle" in representation
    assert "registry.test/example/dags" in representation
    assert "tracking_ref='latest'" in representation
    assert "oras_conn_id='registry'" in representation


def test_view_url_is_only_available_from_a_user_template(bundle_storage: Path) -> None:
    bundle = build_configured_bundle(bundle_storage)
    template = "https://registry.test/example/dags/manifests/{version}"
    configured = build_configured_bundle(bundle_storage, view_url_template=template)

    assert bundle.view_url_template() is None
    assert bundle.view_url() is None
    assert bundle.view_url(DIGEST_A) is None
    assert configured.view_url_template() == template
    assert configured.view_url(DIGEST_A) == f"https://registry.test/example/dags/manifests/{DIGEST_A}"


def test_airflow_3_0_compatibility_without_3_1_or_3_3_base_apis(
    bundle_storage: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    real_init = BaseDagBundle.__init__

    def init_v3_0(
        self: BaseDagBundle,
        *,
        name: str,
        refresh_interval: int = 300,
        version: str | None = None,
    ) -> None:
        # Strict Airflow 3.0 BaseDagBundle.__init__ rejects view_url_template and version_data
        # and does not initialize those attributes.
        real_init(self, name=name, refresh_interval=refresh_interval, version=version)
        for attr in ("_view_url_template", "version_data"):
            if hasattr(self, attr):
                delattr(self, attr)

    monkeypatch.setattr(BaseDagBundle, "__init__", init_v3_0)
    monkeypatch.setattr(bundle_module, "AIRFLOW_V_3_1_PLUS", False)
    monkeypatch.setattr(bundle_module, "AIRFLOW_V_3_3_PLUS", False)
    monkeypatch.delattr(bundle_module.bundle_base, "DagBundleRefreshError", raising=False)

    default_bundle = build_configured_bundle(bundle_storage, name="oras-dags-default")
    assert default_bundle.view_url_template() is None
    assert default_bundle.view_url(DIGEST_A) is None

    template = "https://registry.test/example/dags/manifests/{version}"
    hook = FakeOrasHook(DIGEST_A, {DIGEST_A: build_artifact("a")})
    attach_hook(monkeypatch, hook)
    bundle = build_configured_bundle(bundle_storage, view_url_template=template)

    assert bundle.view_url_template() == template
    assert bundle.view_url(DIGEST_A) == f"https://registry.test/example/dags/manifests/{DIGEST_A}"

    bundle.initialize()
    assert bundle.get_current_version() == DIGEST_A

    failure = RuntimeError("registry unavailable")
    hook.resolve_error = failure
    with pytest.raises(RuntimeError, match="registry unavailable") as raised:
        bundle.refresh()
    assert raised.value is failure
    assert (bundle.path / "project" / "dag.py").read_text() == "VERSION = 'a'\n"


def test_initializes_tracking_bundle_and_returns_digest(
    bundle_storage: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    hook = FakeOrasHook(DIGEST_A, {DIGEST_A: build_artifact("a")})
    bundle = build_configured_bundle(bundle_storage)
    attach_hook(monkeypatch, hook)

    bundle.initialize()

    assert bundle.is_initialized
    assert bundle.path == bundle.tracking_path / "content"
    assert (bundle.path / "project" / "dag.py").read_text() == "VERSION = 'a'\n"
    assert get_tracking_digest_path(bundle).read_text() == DIGEST_A
    assert get_current_version(bundle) == DIGEST_A
    assert hook.resolve_calls == 1
    assert hook.pull_calls == [DIGEST_A]


def test_empty_tracking_bundle_materialization_is_reused(
    bundle_storage: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    hook = FakeOrasHook(DIGEST_A, {DIGEST_A: {}})
    bundle = build_configured_bundle(bundle_storage)
    attach_hook(monkeypatch, hook)

    bundle.initialize()
    bundle.refresh()

    assert bundle.path.is_dir()
    assert list(bundle.path.iterdir()) == []
    assert hook.pull_calls == [DIGEST_A]


def test_tracking_version_requires_initialization(bundle_storage: Path) -> None:
    bundle = build_configured_bundle(bundle_storage)

    with pytest.raises(RuntimeError, match="initialized"):
        bundle.get_current_version()


@pytest.mark.parametrize("digest", [DIGEST_A, SHA512_DIGEST])
def test_fixed_version_is_reported_before_initialization(
    bundle_storage: Path,
    digest: str,
) -> None:
    bundle = build_configured_bundle(bundle_storage, version=digest)

    assert get_current_version(bundle) == digest


def test_fixed_version_materializes_without_resolving(
    bundle_storage: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    hook = FakeOrasHook(DIGEST_B, {DIGEST_A: build_artifact("a")})
    bundle = build_configured_bundle(bundle_storage, version=DIGEST_A)
    attach_hook(monkeypatch, hook)

    bundle.initialize()

    assert get_current_version(bundle) == DIGEST_A
    assert hook.resolve_calls == 0
    assert hook.pull_calls == [DIGEST_A]
    assert (bundle.path / "project" / "dag.py").read_text() == "VERSION = 'a'\n"
    assert (bundle.path.parent / "manifest-digest").read_text() == DIGEST_A


def test_tracking_bundle_persists_sha512_digest(
    bundle_storage: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    hook = FakeOrasHook(SHA512_DIGEST, {SHA512_DIGEST: build_artifact("sha512")})
    bundle = build_configured_bundle(bundle_storage)
    attach_hook(monkeypatch, hook)

    bundle.initialize()

    assert get_tracking_digest_path(bundle).read_text() == SHA512_DIGEST
    assert get_current_version(bundle) == SHA512_DIGEST


@pytest.mark.parametrize("digest", [DIGEST_A, SHA512_DIGEST])
def test_tracking_bundle_accepts_tagged_digest_reference(
    bundle_storage: Path,
    monkeypatch: pytest.MonkeyPatch,
    digest: str,
) -> None:
    tracking_ref = f"release@{digest}"
    hook = FakeOrasHook(
        digest,
        {digest: build_artifact("pinned")},
        expected_reference=tracking_ref,
    )
    bundle = build_configured_bundle(bundle_storage, tracking_ref=tracking_ref)
    attach_hook(monkeypatch, hook)

    bundle.initialize()

    assert bundle.tracking_ref == tracking_ref
    assert get_current_version(bundle) == digest
    assert get_tracking_digest_path(bundle).read_text() == digest


def test_valid_cached_fixed_version_does_not_construct_hook(
    bundle_storage: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    bundle = build_configured_bundle(bundle_storage, version=DIGEST_A)
    hook = FakeOrasHook(DIGEST_A, {DIGEST_A: build_artifact("cached")})
    attach_hook(monkeypatch, hook)
    bundle.initialize()
    assert (bundle.path.parent / "manifest-digest").read_text() == DIGEST_A
    monkeypatch.setattr(
        bundle_module,
        "OrasHook",
        lambda **_: pytest.fail("hook should not be constructed"),
    )

    restarted = build_configured_bundle(bundle_storage, version=DIGEST_A)
    monkeypatch.setattr(restarted, "lock", lambda: pytest.fail("lock should not be acquired"))
    restarted.initialize()

    assert restarted.is_initialized
    assert (restarted.path / "project" / "dag.py").read_text() == "VERSION = 'cached'\n"


def test_cached_fixed_version_does_not_wait_for_other_pull_lock(
    bundle_storage: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    hook = FakeOrasHook(DIGEST_A, {DIGEST_A: build_artifact("cached")})
    attach_hook(monkeypatch, hook)
    build_configured_bundle(bundle_storage, version=DIGEST_A).initialize()

    puller = build_configured_bundle(bundle_storage, version=DIGEST_B)
    active_staging = puller.versions_dir / f".{DIGEST_B}.active"
    active_staging.mkdir(parents=True)
    lock_acquired = Event()
    release_lock = Event()

    def hold_lock() -> None:
        with puller.lock():
            lock_acquired.set()
            assert release_lock.wait(timeout=5)

    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(hold_lock)
        assert lock_acquired.wait(timeout=5)
        try:
            cached = build_configured_bundle(bundle_storage, version=DIGEST_A)
            cached.initialize()
            assert not release_lock.is_set()
        finally:
            release_lock.set()
        future.result(timeout=5)

    assert cached.is_initialized
    assert active_staging.is_dir()
    assert (cached.path / "project" / "dag.py").read_text() == "VERSION = 'cached'\n"


@pytest.mark.parametrize("marker", [None, "invalid", DIGEST_B])
def test_worker_cache_with_missing_or_invalid_digest_marker_is_rebuilt(
    bundle_storage: Path,
    monkeypatch: pytest.MonkeyPatch,
    marker: str | None,
) -> None:
    hook = FakeOrasHook(DIGEST_A, {DIGEST_A: build_artifact("repaired")})
    attach_hook(monkeypatch, hook)
    bundle = build_configured_bundle(bundle_storage, version=DIGEST_A)
    bundle.path.mkdir(parents=True)
    if marker is not None:
        (bundle.path.parent / "manifest-digest").write_text(marker)

    bundle.initialize()

    assert hook.pull_calls == [DIGEST_A]
    assert (bundle.path.parent / "manifest-digest").read_text() == DIGEST_A
    assert (bundle.path / "project" / "dag.py").read_text() == "VERSION = 'repaired'\n"


def test_invalid_resolved_digest_is_rejected(
    bundle_storage: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    hook = FakeOrasHook("latest", {})
    bundle = build_configured_bundle(bundle_storage)
    attach_hook(monkeypatch, hook)

    with pytest.raises(ValueError, match="resolved bundle version"):
        bundle.initialize()

    assert hook.pull_calls == []
    assert not bundle.tracking_path.exists()


def test_cached_version_file_is_rejected(bundle_storage: Path) -> None:
    bundle = build_configured_bundle(bundle_storage, version=DIGEST_A)
    bundle.versions_dir.mkdir(parents=True)
    (bundle.versions_dir / DIGEST_A).write_text("not a directory")

    with pytest.raises(NotADirectoryError, match="not a directory"):
        bundle.initialize()


def test_refresh_moves_tag_and_preserves_historical_version(
    bundle_storage: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    hook = FakeOrasHook(
        DIGEST_A,
        {DIGEST_A: build_artifact("a"), DIGEST_B: build_artifact("b")},
    )
    tracking = build_configured_bundle(bundle_storage)
    attach_hook(monkeypatch, hook)
    tracking.initialize()

    hook.current = DIGEST_B
    tracking.refresh()

    assert get_current_version(tracking) == DIGEST_B
    assert (tracking.path / "project" / "dag.py").read_text() == "VERSION = 'b'\n"

    historical = build_configured_bundle(bundle_storage, version=DIGEST_A)
    historical.initialize()
    assert get_current_version(historical) == DIGEST_A
    assert (historical.path / "project" / "dag.py").read_text() == "VERSION = 'a'\n"


def test_unchanged_refresh_does_not_pull_again(
    bundle_storage: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    hook = FakeOrasHook(DIGEST_A, {DIGEST_A: build_artifact("a")})
    bundle = build_configured_bundle(bundle_storage)
    attach_hook(monkeypatch, hook)
    bundle.initialize()

    bundle.refresh()

    assert hook.resolve_calls == 2
    assert hook.pull_calls == [DIGEST_A]


def test_new_bundle_instance_reuses_persisted_tracking_version(
    bundle_storage: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    first_hook = FakeOrasHook(DIGEST_A, {DIGEST_A: build_artifact("a")})
    first = build_configured_bundle(bundle_storage)
    attach_hook(monkeypatch, first_hook)
    first.initialize()

    restarted_hook = FakeOrasHook(DIGEST_A, {DIGEST_A: build_artifact("a")})
    restarted = build_configured_bundle(bundle_storage)
    attach_hook(monkeypatch, restarted_hook)
    restarted.initialize()

    assert restarted_hook.resolve_calls == 1
    assert restarted_hook.pull_calls == []
    assert get_current_version(restarted) == DIGEST_A
    assert (restarted.path / "project" / "dag.py").read_text() == "VERSION = 'a'\n"


def test_initialized_bundle_reads_version_refreshed_by_another_instance(
    bundle_storage: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    updater_hook = FakeOrasHook(
        DIGEST_A,
        {DIGEST_A: build_artifact("a"), DIGEST_B: build_artifact("b")},
    )
    updater = build_configured_bundle(bundle_storage)
    attach_hook(monkeypatch, updater_hook)
    updater.initialize()

    observer_hook = FakeOrasHook(DIGEST_A, {DIGEST_A: build_artifact("a")})
    observer = build_configured_bundle(bundle_storage)
    attach_hook(monkeypatch, observer_hook)
    observer.initialize()

    updater_hook.current = DIGEST_B
    attach_hook(monkeypatch, updater_hook)
    updater.refresh()

    assert get_current_version(observer) == DIGEST_B
    assert (observer.path / "project" / "dag.py").read_text() == "VERSION = 'b'\n"


def test_stale_version_cleanup_through_bundle_usage_tracking_manager(
    bundle_storage: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    bundle_name = "oras-stale-cleanup"
    hook = FakeOrasHook(
        DIGEST_B,
        {
            DIGEST_A: build_artifact("a"),
            DIGEST_B: build_artifact("b"),
            SHA512_DIGEST: build_artifact("c"),
        },
    )
    attach_hook(monkeypatch, hook)

    tracking = build_configured_bundle(bundle_storage, name=bundle_name)
    tracking.initialize()

    start = datetime(2026, 1, 1, tzinfo=UTC)
    with time_machine.travel(start, tick=False):
        build_configured_bundle(bundle_storage, name=bundle_name, version=DIGEST_A).initialize()
        with BundleVersionLock(bundle_name=bundle_name, bundle_version=DIGEST_A):
            pass

        build_configured_bundle(bundle_storage, name=bundle_name, version=SHA512_DIGEST).initialize()
        active_lock = BundleVersionLock(bundle_name=bundle_name, bundle_version=SHA512_DIGEST)
        active_lock.acquire()

    config = [
        {
            "name": bundle_name,
            "classpath": "airflow.providers.cncf.oras.bundles.oras.OrasDagBundle",
            "kwargs": {
                "repository": "registry.test/example/dags",
                "tracking_ref": "latest",
            },
        }
    ]
    try:
        with (
            conf_vars(
                {
                    ("dag_processor", "dag_bundle_config_list"): json.dumps(config),
                    ("dag_processor", "stale_bundle_cleanup_min_versions"): "1",
                    ("dag_processor", "stale_bundle_cleanup_age_threshold"): "3600",
                    ("core", "load_examples"): "False",
                }
            ),
            time_machine.travel(start + timedelta(hours=2), tick=False),
        ):
            build_configured_bundle(bundle_storage, name=bundle_name, version=DIGEST_B).initialize()
            with BundleVersionLock(bundle_name=bundle_name, bundle_version=DIGEST_B):
                pass

            BundleUsageTrackingManager().remove_stale_bundle_versions()

            assert not (tracking.versions_dir / DIGEST_A).exists()
            assert (tracking.versions_dir / SHA512_DIGEST / "content" / "project" / "dag.py").is_file()
            assert (tracking.versions_dir / DIGEST_B / "content" / "project" / "dag.py").is_file()
            assert (tracking.path / "project" / "dag.py").read_text() == "VERSION = 'b'\n"

            active_lock.release()
            BundleUsageTrackingManager().remove_stale_bundle_versions()

            assert not (tracking.versions_dir / SHA512_DIGEST).exists()
            assert (tracking.versions_dir / DIGEST_B / "content" / "project" / "dag.py").is_file()

            restored = build_configured_bundle(bundle_storage, name=bundle_name, version=DIGEST_A)
            restored.initialize()
            assert (restored.path / "project" / "dag.py").read_text() == "VERSION = 'a'\n"
    finally:
        active_lock.release()


@mock.patch.object(shutil, "which", autospec=True, return_value="/usr/bin/oras")
@mock.patch.object(subprocess, "run", autospec=True)
def test_bundle_forwards_transport_and_timeout_options_to_oras_cli(
    run: mock.Mock,
    which: mock.Mock,
    bundle_storage: Path,
) -> None:
    run.side_effect = [
        subprocess.CompletedProcess([], 0, "Version: 1.4.0\n", ""),
        subprocess.CompletedProcess([], 0, json.dumps({"digest": DIGEST_A}), ""),
        subprocess.CompletedProcess([], 0, "", ""),
    ]
    bundle = build_configured_bundle(
        bundle_storage,
        insecure=True,
        ca_file="/ca.pem",
        cert_file="/cert.pem",
        key_file="/key.pem",
        operation_timeout=12.5,
    )

    bundle.initialize()

    which.assert_called_once_with("oras")
    assert [call.args[0][:2] for call in run.call_args_list] == [
        ["/usr/bin/oras", "version"],
        ["/usr/bin/oras", "manifest"],
        ["/usr/bin/oras", "pull"],
    ]
    for call in run.call_args_list[1:]:
        command = call.args[0]
        assert "--insecure" in command
        assert command[command.index("--ca-file") + 1] == "/ca.pem"
        assert command[command.index("--cert-file") + 1] == "/cert.pem"
        assert command[command.index("--key-file") + 1] == "/key.pem"
        assert call.kwargs["timeout"] == 12.5


@mock.patch.object(shutil, "which", autospec=True, return_value="/usr/bin/oras")
@mock.patch.object(subprocess, "run", autospec=True)
def test_refresh_reuses_verified_executable_and_loads_fresh_credentials(
    run: mock.Mock, which: mock.Mock, bundle_storage: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    connection = {"conn_type": "oras", "host": "registry.test", "login": "airflow", "password": "initial"}
    monkeypatch.setenv("AIRFLOW_CONN_ORAS_TEST", json.dumps(connection))
    descriptor = subprocess.CompletedProcess([], 0, json.dumps({"digest": DIGEST_A}), "")
    run.side_effect = [
        subprocess.CompletedProcess([], 0, "Version: 1.4.0\n", ""),
        descriptor,
        subprocess.CompletedProcess([], 0, "", ""),
        descriptor,
    ]
    bundle = build_configured_bundle(bundle_storage, oras_conn_id="oras_test")

    bundle.initialize()
    connection["password"] = "rotated"
    monkeypatch.setenv("AIRFLOW_CONN_ORAS_TEST", json.dumps(connection))
    bundle.refresh()

    which.assert_called_once_with("oras")
    assert [call.args[0][:2] for call in run.call_args_list] == [
        ["/usr/bin/oras", "version"],
        ["/usr/bin/oras", "manifest"],
        ["/usr/bin/oras", "pull"],
        ["/usr/bin/oras", "manifest"],
    ]
    assert [call.kwargs["input"] for call in run.call_args_list[1:]] == [
        "initial\n",
        "initial\n",
        "rotated\n",
    ]


def test_failed_cli_operation_is_not_retried(
    bundle_storage: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    hook = FakeOrasHook(DIGEST_A, {DIGEST_A: build_artifact("a")})
    hook.resolve_error = RuntimeError("unauthorized")
    factory_calls = 0
    bundle = build_configured_bundle(bundle_storage)

    def build_hook(**_: Any) -> OrasHook:
        nonlocal factory_calls
        factory_calls += 1
        return cast("OrasHook", hook)

    monkeypatch.setattr(bundle_module, "OrasHook", build_hook)

    with pytest.raises(RuntimeError, match="unauthorized"):
        bundle.initialize()

    assert factory_calls == 1
    assert hook.resolve_calls == 1


@pytest.mark.parametrize(
    ("stage", "failure_factory", "supports_refresh_error"),
    [
        ("hook", lambda: RuntimeError("missing connection"), True),
        ("hook", lambda: ValueError("invalid connection"), True),
        ("resolve", lambda: RuntimeError("401 unauthorized"), True),
        ("resolve", lambda: OrasTimeoutError("simulated resolve timeout"), True),
        ("pull", lambda: RuntimeError("simulated pull failure"), True),
        ("pull", lambda: RuntimeError("simulated pull failure"), False),
        ("pull", lambda: OrasTimeoutError("simulated pull timeout"), True),
        ("pull", lambda: OrasTimeoutError("simulated pull timeout"), False),
    ],
)
def test_refresh_failure_preserves_previous_bundle_and_allows_retry(
    bundle_storage: Path,
    monkeypatch: pytest.MonkeyPatch,
    stage: str,
    failure_factory: Any,
    supports_refresh_error: bool,
) -> None:
    refresh_error = getattr(bundle_module.bundle_base, "DagBundleRefreshError", None)
    if supports_refresh_error and refresh_error is None:
        pytest.skip("Airflow does not support preserving a bundle parse source after a refresh error")
    if not supports_refresh_error:
        monkeypatch.delattr(bundle_module.bundle_base, "DagBundleRefreshError", raising=False)

    hook = FakeOrasHook(DIGEST_A, {DIGEST_A: build_artifact("a"), DIGEST_B: build_artifact("b")})
    bundle = build_configured_bundle(bundle_storage)
    attach_hook(monkeypatch, hook)
    bundle.initialize()
    hook.current = DIGEST_B

    failure = failure_factory()
    if stage == "hook":

        def failing_hook(**_: Any) -> OrasHook:
            raise failure

        monkeypatch.setattr(bundle_module, "OrasHook", failing_hook)
    elif stage == "resolve":
        hook.resolve_error = failure
    else:
        hook.fail_pull_for = DIGEST_B
        hook.pull_error = failure

    expected_type: type[Exception] = (
        refresh_error if supports_refresh_error and refresh_error is not None else type(failure)
    )
    with pytest.raises(expected_type, match=str(failure)) as exc:
        bundle.refresh()

    if supports_refresh_error:
        assert exc.value.__cause__ is failure
        assert exc.value.source_unchanged is True
    else:
        assert exc.value is failure
    assert get_current_version(bundle) == DIGEST_A
    assert get_tracking_digest_path(bundle).read_text() == DIGEST_A
    assert (bundle.path / "project" / "dag.py").read_bytes() == hook.artifacts[DIGEST_A]["project/dag.py"]
    assert not list(bundle.base_dir.glob(".tracking.*"))

    attach_hook(monkeypatch, hook)
    hook.resolve_error = None
    hook.fail_pull_for = None
    bundle.refresh()

    assert get_current_version(bundle) == DIGEST_B
    assert get_tracking_digest_path(bundle).read_text() == DIGEST_B
    assert (bundle.path / "project" / "dag.py").read_bytes() == hook.artifacts[DIGEST_B]["project/dag.py"]


@pytest.mark.parametrize(
    "failure_factory",
    [lambda: OrasTimeoutError("simulated resolve timeout"), lambda: RuntimeError("401 unauthorized")],
)
def test_uninitialized_bundle_refresh_failure_does_not_report_previous_source(
    bundle_storage: Path,
    monkeypatch: pytest.MonkeyPatch,
    failure_factory: Any,
) -> None:
    failure = failure_factory()
    hook = FakeOrasHook(DIGEST_A, {})
    hook.resolve_error = failure
    bundle = build_configured_bundle(bundle_storage)
    attach_hook(monkeypatch, hook)

    with pytest.raises(type(failure), match=str(failure)) as exc:
        bundle.refresh()

    assert exc.value is failure


@pytest.mark.parametrize("fail_promotion", [False, True])
def test_tracking_pointer_keeps_previous_content_visible_until_promotion(
    bundle_storage: Path,
    monkeypatch: pytest.MonkeyPatch,
    fail_promotion: bool,
) -> None:
    hook = FakeOrasHook(
        DIGEST_A,
        {DIGEST_A: build_artifact("a"), DIGEST_B: build_artifact("b")},
    )
    bundle = build_configured_bundle(bundle_storage)
    attach_hook(monkeypatch, hook)
    bundle.initialize()
    hook.current = DIGEST_B
    real_replace = os.replace
    promotion_error = OSError("simulated atomic replacement failure")

    def replace(source: Path, destination: Path) -> None:
        if destination == bundle.tracking_path:
            assert get_current_version(bundle) == DIGEST_A
            assert (bundle.path / "project" / "dag.py").read_text() == "VERSION = 'a'\n"
            if fail_promotion:
                raise promotion_error
        real_replace(source, destination)

    monkeypatch.setattr(bundle_module.os, "replace", replace)

    if fail_promotion:
        refresh_error = getattr(bundle_module.bundle_base, "DagBundleRefreshError", None)
        expected_type = refresh_error if refresh_error is not None else OSError
        with pytest.raises(expected_type, match=str(promotion_error)) as exc:
            bundle.refresh()
        if refresh_error is not None:
            assert exc.value.__cause__ is promotion_error
            assert exc.value.source_unchanged is True
        else:
            assert exc.value is promotion_error
        assert get_current_version(bundle) == DIGEST_A
        assert (bundle.path / "project" / "dag.py").read_text() == "VERSION = 'a'\n"
    else:
        bundle.refresh()
        assert get_current_version(bundle) == DIGEST_B
        assert (bundle.path / "project" / "dag.py").read_text() == "VERSION = 'b'\n"


def test_post_promotion_cleanup_error_does_not_fail_or_report_unchanged(
    bundle_storage: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    hook = FakeOrasHook(
        DIGEST_A,
        {DIGEST_A: build_artifact("a"), DIGEST_B: build_artifact("b")},
    )
    bundle = build_configured_bundle(bundle_storage)
    attach_hook(monkeypatch, hook)
    bundle.initialize()
    hook.current = DIGEST_B

    real_glob = Path.glob

    def fail_glob(self: Path, pattern: str) -> Any:
        if self == bundle.base_dir and pattern.startswith("tracking-revision-"):
            raise PermissionError("simulated glob error")
        return real_glob(self, pattern)

    monkeypatch.setattr(Path, "glob", fail_glob)

    bundle.refresh()

    assert get_current_version(bundle) == DIGEST_B
    assert (bundle.path / "project" / "dag.py").read_text() == "VERSION = 'b'\n"


def test_post_promotion_error_does_not_report_source_unchanged(
    bundle_storage: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    hook = FakeOrasHook(
        DIGEST_A,
        {DIGEST_A: build_artifact("a"), DIGEST_B: build_artifact("b")},
    )
    bundle = build_configured_bundle(bundle_storage)
    attach_hook(monkeypatch, hook)
    bundle.initialize()
    hook.current = DIGEST_B

    real_flock = fcntl.flock
    unlock_error = OSError("simulated unlock failure")

    def fail_unlock(lock_file: Any, operation: int) -> None:
        if operation == fcntl.LOCK_UN:
            raise unlock_error
        real_flock(lock_file, operation)

    monkeypatch.setattr(fcntl, "flock", fail_unlock)

    with pytest.raises(OSError, match="simulated unlock failure") as raised:
        bundle.refresh()

    assert raised.value is unlock_error
    assert get_current_version(bundle) == DIGEST_B
    assert (bundle.path / "project" / "dag.py").read_text() == "VERSION = 'b'\n"


def test_refresh_prunes_revisions_older_than_the_previous_one(
    bundle_storage: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    hook = FakeOrasHook(DIGEST_A, {DIGEST_A: build_artifact("a"), DIGEST_B: build_artifact("b")})
    bundle = build_configured_bundle(bundle_storage)
    attach_hook(monkeypatch, hook)
    bundle.initialize()
    first = bundle.tracking_path.resolve()
    hook.current = DIGEST_B
    bundle.refresh()
    previous = bundle.tracking_path.resolve()
    assert first.is_dir()

    hook.current = DIGEST_A
    bundle.refresh()

    assert not first.exists()
    assert previous.is_dir()
    assert get_current_version(bundle) == DIGEST_A


@pytest.mark.parametrize("operation", ["initialize", "refresh"])
def test_tracking_sweeps_stale_staging_dirs_without_touching_revisions_or_symlinks(
    bundle_storage: Path,
    monkeypatch: pytest.MonkeyPatch,
    operation: str,
) -> None:
    hook = FakeOrasHook(DIGEST_A, {DIGEST_A: build_artifact("a")})
    bundle = build_configured_bundle(bundle_storage)
    attach_hook(monkeypatch, hook)
    if operation == "refresh":
        bundle.initialize()

    bundle.base_dir.mkdir(parents=True, exist_ok=True)
    stale_dir = bundle.base_dir / ".tracking.crashed"
    (stale_dir / "partial").mkdir(parents=True)
    (stale_dir / "partial" / "file").write_text("partial")
    symlink_target = bundle_storage / "symlink-target"
    symlink_target.mkdir()
    symlinked_staging = bundle.base_dir / ".tracking.symlink"
    symlinked_staging.symlink_to(symlink_target, target_is_directory=True)
    unrelated_dir = bundle.base_dir / "keep-me"
    unrelated_dir.mkdir()

    if operation == "initialize":
        bundle.initialize()
    else:
        bundle.refresh()

    assert not stale_dir.exists()
    assert symlinked_staging.is_symlink()
    assert symlink_target.is_dir()
    assert unrelated_dir.is_dir()
    assert get_current_version(bundle) == DIGEST_A
    assert (bundle.path / "project" / "dag.py").read_text() == "VERSION = 'a'\n"


@pytest.mark.parametrize("corrupt_cache", [False, True])
def test_versioned_initialize_sweeps_stale_staging_dirs(
    bundle_storage: Path,
    monkeypatch: pytest.MonkeyPatch,
    corrupt_cache: bool,
) -> None:
    hook = FakeOrasHook(DIGEST_A, {DIGEST_A: build_artifact("a")})
    attach_hook(monkeypatch, hook)
    bundle = build_configured_bundle(bundle_storage, version=DIGEST_A)
    if corrupt_cache:
        bundle.path.mkdir(parents=True, exist_ok=True)
        (bundle.path.parent / "manifest-digest").write_text("invalid")
    else:
        bundle.versions_dir.mkdir(parents=True, exist_ok=True)
    stale_sha256 = bundle.versions_dir / f".{DIGEST_B}.crashed"
    stale_sha256.mkdir(parents=True)
    (stale_sha256 / "partial").write_text("partial")
    stale_sha512 = bundle.versions_dir / f".{SHA512_DIGEST}.crashed"
    stale_sha512.mkdir(parents=True)
    unrelated_dotfile = bundle.versions_dir / ".unrelated"
    unrelated_dotfile.mkdir()
    symlink_target = bundle_storage / "version-symlink-target"
    symlink_target.mkdir()
    symlinked_staging = bundle.versions_dir / f".{DIGEST_A}.symlink"
    symlinked_staging.symlink_to(symlink_target, target_is_directory=True)

    bundle.initialize()

    assert not stale_sha256.exists()
    assert not stale_sha512.exists()
    assert unrelated_dotfile.is_dir()
    assert symlinked_staging.is_symlink()
    assert symlink_target.is_dir()
    assert get_current_version(bundle) == DIGEST_A
    assert (bundle.path / "project" / "dag.py").read_text() == "VERSION = 'a'\n"


def test_stale_staging_cleanup_error_logs_warning_and_continues(
    bundle_storage: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    hook = FakeOrasHook(DIGEST_A, {DIGEST_A: build_artifact("a"), DIGEST_B: build_artifact("b")})
    bundle = build_configured_bundle(bundle_storage)
    attach_hook(monkeypatch, hook)
    bundle.initialize()
    hook.current = DIGEST_B

    warnings: list[str] = []
    real_warning = bundle._log.warning

    def record_warning(event: str, **kwargs: Any) -> Any:
        warnings.append(event)
        return real_warning(event, **kwargs)

    real_iterdir = Path.iterdir

    def fail_iterdir(self: Path) -> Any:
        if self == bundle.base_dir:
            raise PermissionError("simulated iterdir error")
        return real_iterdir(self)

    monkeypatch.setattr(bundle._log, "warning", record_warning)
    monkeypatch.setattr(Path, "iterdir", fail_iterdir)

    bundle.refresh()

    assert get_current_version(bundle) == DIGEST_B
    assert "could not inspect stale bundle staging directories" in warnings


def test_specific_version_cannot_be_refreshed(bundle_storage: Path) -> None:
    bundle = build_configured_bundle(bundle_storage, version=DIGEST_A)

    with pytest.raises(RuntimeError, match="specific"):
        bundle.refresh()


@pytest.mark.parametrize(
    ("kwargs", "message"),
    [
        ({"repository": "registry.test/example/dags:latest"}, "must not include a tag"),
        ({"tracking_ref": "bad:tag"}, "reference"),
        ({"version": "latest"}, "version must be"),
    ],
)
def test_validates_configuration(
    bundle_storage: Path,
    kwargs: dict[str, object],
    message: str,
) -> None:
    del bundle_storage
    arguments: dict[str, Any] = {
        "name": "invalid",
        "repository": "registry.test/example/dags",
        "tracking_ref": "latest",
    }
    arguments.update(kwargs)

    with pytest.raises(ValueError, match=message):
        OrasDagBundle(**arguments)


def test_concurrent_fixed_version_initializers_share_materialization(
    bundle_storage: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    hook = FakeOrasHook(DIGEST_A, {DIGEST_A: build_artifact("a")})
    first = build_configured_bundle(bundle_storage, name="concurrent", version=DIGEST_A)
    second = build_configured_bundle(bundle_storage, name="concurrent", version=DIGEST_A)
    attach_hook(monkeypatch, hook)
    lock_contended = Event()
    flock = fcntl.flock
    pull = hook.pull

    def observe_lock(lock_file: Any, operation: int) -> None:
        if operation == fcntl.LOCK_EX:
            try:
                flock(lock_file, operation | fcntl.LOCK_NB)
                return
            except BlockingIOError:
                lock_contended.set()
        flock(lock_file, operation)

    def pull_after_contention(reference: str, destination: Path) -> None:
        assert lock_contended.wait(timeout=10), "second initializer did not contend for the lock"
        pull(reference, destination)

    monkeypatch.setattr(fcntl, "flock", observe_lock)
    monkeypatch.setattr(hook, "pull", pull_after_contention)

    with ThreadPoolExecutor(max_workers=2) as executor:
        futures = [executor.submit(bundle.initialize) for bundle in (first, second)]
        for future in futures:
            future.result(timeout=10)

    assert hook.pull_calls == [DIGEST_A]
    assert (first.path / "project" / "dag.py").is_file()


def test_tracking_path_outside_symlink_is_rejected(
    bundle_storage: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    hook = FakeOrasHook(DIGEST_A, {DIGEST_A: build_artifact("a")})
    bundle = build_configured_bundle(bundle_storage)
    attach_hook(monkeypatch, hook)
    outside = bundle_storage / "outside-tracking"
    outside.mkdir(parents=True)
    bundle.base_dir.mkdir(parents=True)
    bundle.tracking_path.symlink_to(outside, target_is_directory=True)

    with pytest.raises(ValueError, match="symbolic link"):
        bundle.initialize()


def test_initialize_repairs_dangling_tracking_pointer(
    bundle_storage: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    hook = FakeOrasHook(DIGEST_A, {DIGEST_A: build_artifact("a")})
    attach_hook(monkeypatch, hook)
    bundle = build_configured_bundle(bundle_storage)
    bundle.base_dir.mkdir(parents=True)
    bundle.tracking_path.symlink_to("tracking-revision-missing")

    bundle.initialize()

    assert hook.pull_calls == [DIGEST_A]
    assert get_current_version(bundle) == DIGEST_A
    assert (bundle.path / "project" / "dag.py").read_text() == "VERSION = 'a'\n"


def test_refresh_rebuilds_missing_revision_after_registry_timeout(
    bundle_storage: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    hook = FakeOrasHook(DIGEST_A, {DIGEST_A: build_artifact("a")})
    attach_hook(monkeypatch, hook)
    bundle = build_configured_bundle(bundle_storage)
    bundle.initialize()
    previous_target = bundle.tracking_path.readlink()
    shutil.rmtree(bundle.base_dir / previous_target)
    hook.resolve_error = OrasTimeoutError("simulated resolve timeout")

    with pytest.raises(FileNotFoundError, match="tracking revision is missing"):
        bundle.get_current_version()
    with pytest.raises(OrasTimeoutError, match="simulated resolve timeout"):
        bundle.refresh()

    assert bundle.tracking_path.readlink() == previous_target
    hook.resolve_error = None
    bundle.refresh()

    assert hook.pull_calls == [DIGEST_A, DIGEST_A]
    assert get_current_version(bundle) == DIGEST_A
    assert (bundle.path / "project" / "dag.py").read_text() == "VERSION = 'a'\n"


@pytest.mark.parametrize("marker_value", [None, "latest", "sha256:not-a-digest"])
def test_invalid_tracking_digest_marker_is_repaired(
    bundle_storage: Path,
    marker_value: str | None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    first_hook = FakeOrasHook(DIGEST_A, {DIGEST_A: build_artifact("a")})
    first = build_configured_bundle(bundle_storage)
    attach_hook(monkeypatch, first_hook)
    first.initialize()
    marker = get_tracking_digest_path(first)
    if marker_value is None:
        marker.unlink()
    else:
        marker.write_text(marker_value)

    repair_hook = FakeOrasHook(DIGEST_A, {DIGEST_A: build_artifact("repaired")})
    repaired = build_configured_bundle(bundle_storage)
    attach_hook(monkeypatch, repair_hook)
    repaired.initialize()

    assert repair_hook.pull_calls == [DIGEST_A]
    assert marker.read_text() == DIGEST_A
    assert (repaired.path / "project" / "dag.py").read_text() == "VERSION = 'repaired'\n"


def test_unreadable_tracking_digest_marker_is_repaired(
    bundle_storage: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    first_hook = FakeOrasHook(DIGEST_A, {DIGEST_A: build_artifact("a")})
    first = build_configured_bundle(bundle_storage)
    attach_hook(monkeypatch, first_hook)
    first.initialize()
    marker = get_tracking_digest_path(first).resolve()
    real_read_text = Path.read_text

    def read_text(path: Path, *args: Any, **kwargs: Any) -> str:
        if path == marker:
            raise OSError("simulated unreadable marker")
        return real_read_text(path, *args, **kwargs)

    monkeypatch.setattr(Path, "read_text", read_text)
    repair_hook = FakeOrasHook(DIGEST_A, {DIGEST_A: build_artifact("repaired")})
    repaired = build_configured_bundle(bundle_storage)
    attach_hook(monkeypatch, repair_hook)

    repaired.initialize()

    assert repair_hook.pull_calls == [DIGEST_A]
    assert real_read_text(get_tracking_digest_path(repaired)) == DIGEST_A


def test_tracking_digest_marker_symlink_is_repaired_without_changing_target(
    bundle_storage: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    first_hook = FakeOrasHook(DIGEST_A, {DIGEST_A: build_artifact("a")})
    first = build_configured_bundle(bundle_storage)
    attach_hook(monkeypatch, first_hook)
    first.initialize()
    marker = get_tracking_digest_path(first)
    outside = bundle_storage / "outside-digest"
    outside.write_text(DIGEST_A)
    marker.unlink()
    marker.symlink_to(outside)

    repair_hook = FakeOrasHook(DIGEST_A, {DIGEST_A: build_artifact("repaired")})
    repaired = build_configured_bundle(bundle_storage)
    attach_hook(monkeypatch, repair_hook)
    repaired.initialize()

    assert repair_hook.pull_calls == [DIGEST_A]
    assert not get_tracking_digest_path(repaired).is_symlink()
    assert get_tracking_digest_path(repaired).read_text() == DIGEST_A
    assert outside.read_text() == DIGEST_A


def test_get_current_version_rejects_corrupted_marker_after_initialization(
    bundle_storage: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    hook = FakeOrasHook(DIGEST_A, {DIGEST_A: build_artifact("a")})
    bundle = build_configured_bundle(bundle_storage)
    attach_hook(monkeypatch, hook)
    bundle.initialize()
    get_tracking_digest_path(bundle).write_text("invalid")

    with pytest.raises(ValueError, match="not a valid OCI digest"):
        bundle.get_current_version()


def test_partial_work_directory_is_cleaned_after_failure(
    bundle_storage: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    hook = FakeOrasHook(DIGEST_A, {DIGEST_A: build_artifact("a")})
    hook.fail_pull_for = DIGEST_A
    bundle = build_configured_bundle(bundle_storage)
    attach_hook(monkeypatch, hook)

    with pytest.raises(RuntimeError, match="simulated pull failure"):
        bundle.initialize()

    assert not list(bundle.base_dir.glob(".tracking.*"))
    assert not bundle.tracking_path.exists()


def test_tracking_revision_cleanup_failure_does_not_fail_bundle(
    bundle_storage: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    hook = FakeOrasHook(
        DIGEST_A,
        {DIGEST_A: build_artifact("a"), DIGEST_B: build_artifact("b")},
    )
    bundle = build_configured_bundle(bundle_storage)
    attach_hook(monkeypatch, hook)
    bundle.initialize()
    first_revision = bundle.tracking_path.resolve()
    hook.current = DIGEST_B
    bundle.refresh()

    failed_paths: list[Path] = []
    real_rmtree = shutil.rmtree

    def fail_cleanup(path: Path, *args: Any, **kwargs: Any) -> None:
        if Path(path) == first_revision:
            failed_paths.append(Path(path))
            raise OSError("simulated cleanup failure")
        real_rmtree(path, *args, **kwargs)

    monkeypatch.setattr(shutil, "rmtree", fail_cleanup)
    hook.current = DIGEST_A
    bundle.refresh()

    assert failed_paths == [first_revision]
    assert first_revision.is_dir()
    assert get_current_version(bundle) == DIGEST_A
    assert (bundle.path / "project" / "dag.py").read_text() == "VERSION = 'a'\n"


class StaticCredentialProvider(RegistryCredentialProvider):
    def __init__(self, token: str) -> None:
        self.token = token

    def get_credentials(self, request: RegistryCredentialRequest) -> RegistryCredentials:
        return RegistryCredentials(identity_token=f"{self.token}:{request.repository}")


@mock.patch.object(shutil, "which", autospec=True, return_value="/usr/bin/oras")
@mock.patch.object(subprocess, "run", autospec=True)
def test_bundle_uses_configured_credential_provider_for_oras_cli(
    run: mock.Mock,
    which: mock.Mock,
    bundle_storage: Path,
) -> None:
    run.side_effect = [
        subprocess.CompletedProcess([], 0, "Version: 1.4.0\n", ""),
        subprocess.CompletedProcess([], 0, json.dumps({"digest": DIGEST_A}), ""),
        subprocess.CompletedProcess([], 0, "", ""),
    ]
    bundle = OrasDagBundle(
        name="credential-provider",
        repository="registry.test/example/dags",
        tracking_ref="latest",
        credential_provider={
            "classpath": f"{__name__}.StaticCredentialProvider",
            "kwargs": {"token": "bundle-token"},
        },
    )

    bundle.initialize()

    which.assert_called_once_with("oras")
    assert [call.args[0][:2] for call in run.call_args_list] == [
        ["/usr/bin/oras", "version"],
        ["/usr/bin/oras", "manifest"],
        ["/usr/bin/oras", "pull"],
    ]
    for call in run.call_args_list[1:]:
        assert "--identity-token-stdin" in call.args[0]
        assert call.kwargs["input"] == "bundle-token:registry.test/example/dags\n"
    assert get_current_version(bundle) == DIGEST_A


@pytest.mark.usefixtures("bundle_storage")
def test_bundle_rejects_invalid_credential_provider_configuration() -> None:
    with pytest.raises(ValueError, match="dotted path"):
        OrasDagBundle(
            name="credential-provider",
            repository="registry.test/example/dags",
            tracking_ref="latest",
            credential_provider={"classpath": "invalid"},
        )


@pytest.mark.usefixtures("bundle_storage")
def test_bundle_rejects_combining_connection_and_credential_provider() -> None:
    with pytest.raises(ValueError, match="mutually exclusive"):
        OrasDagBundle(
            name="credential-provider",
            repository="registry.test/example/dags",
            tracking_ref="latest",
            oras_conn_id="oras_default",
            credential_provider=StaticCredentialProvider("bundle-token"),
        )
