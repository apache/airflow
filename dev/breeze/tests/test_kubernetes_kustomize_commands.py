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

from subprocess import CompletedProcess
from unittest import mock

import pytest

from airflow_breeze.commands import kubernetes_kustomize_commands
from airflow_breeze.commands.kubernetes_kustomize_commands import (
    ALLOWED_OVERLAY_IMAGES,
    _discover_overlay_images,
    _find_disallowed_overlay_images,
)


class TestDiscoverOverlayImages:
    def test_collects_images_across_nested_pod_specs(self):
        manifest = """
apiVersion: apps/v1
kind: Deployment
spec:
  template:
    spec:
      initContainers:
        - name: init
          image: alpine/k8s:1.31.0
      containers:
        - name: kdc
          image: gcavalcante8808/krb5-server:latest
---
apiVersion: batch/v1
kind: Job
spec:
  template:
    spec:
      containers:
        - name: bootstrap
          image: alpine/k8s:1.31.0
"""
        assert _discover_overlay_images(manifest) == [
            "alpine/k8s:1.31.0",
            "gcavalcante8808/krb5-server:latest",
        ]

    def test_returns_empty_list_when_no_images(self):
        assert _discover_overlay_images("kind: ConfigMap\ndata:\n  key: value\n") == []


class TestFindDisallowedOverlayImages:
    def test_allowed_images_yield_no_findings(self):
        assert _find_disallowed_overlay_images(sorted(ALLOWED_OVERLAY_IMAGES)) == []

    @pytest.mark.parametrize(
        ("images", "expected"),
        [
            (["evil/backdoor:latest"], ["evil/backdoor:latest"]),
            (
                ["alpine/k8s:1.31.0", "evil/backdoor:latest"],
                ["evil/backdoor:latest"],
            ),
            # A different tag of an allow-listed repo is still not allowed (pinned exact ref).
            (["alpine/k8s:9.9.9"], ["alpine/k8s:9.9.9"]),
        ],
    )
    def test_flags_images_not_on_allow_list(self, images, expected):
        assert _find_disallowed_overlay_images(images) == expected


@mock.patch.object(
    kubernetes_kustomize_commands, "get_kind_cluster_name", autospec=True, return_value="test-cluster"
)
@mock.patch.object(
    kubernetes_kustomize_commands, "_docker_pull_with_429_retry", autospec=True, return_value=0
)
@mock.patch.object(kubernetes_kustomize_commands, "run_command", autospec=True)
@mock.patch.object(kubernetes_kustomize_commands, "run_command_with_k8s_env", autospec=True)
def test_preload_overlay_images_saves_only_host_platform(
    run_kind_command, run_docker_command, pull_image, get_cluster_name
):
    run_docker_command.return_value = CompletedProcess([], 0)
    run_kind_command.return_value = CompletedProcess([], 0)

    assert (
        kubernetes_kustomize_commands._preload_overlay_images(
            "kind: Pod\nspec:\n  containers:\n    - image: alpine/k8s:1.31.0\n",
            python="3.11",
            kubernetes_version="v1.31.12",
        )
        == 0
    )

    pull_image.assert_called_once_with("alpine/k8s:1.31.0", output=None)
    get_cluster_name.assert_called_once_with(python="3.11", kubernetes_version="v1.31.12")
    docker_save_command = run_docker_command.call_args.args[0]
    assert docker_save_command[:4] == [
        "docker",
        "image",
        "save",
        f"--platform={kubernetes_kustomize_commands.DOCKER_DEFAULT_PLATFORM}",
    ]
    assert docker_save_command[-1] == "alpine/k8s:1.31.0"
    image_archive = docker_save_command[-2]
    run_kind_command.assert_called_once_with(
        ["kind", "load", "image-archive", "--name", "test-cluster", image_archive],
        python="3.11",
        kubernetes_version="v1.31.12",
        check=False,
    )


@mock.patch.object(
    kubernetes_kustomize_commands, "get_kind_cluster_name", autospec=True, return_value="test-cluster"
)
@mock.patch.object(
    kubernetes_kustomize_commands, "_docker_pull_with_429_retry", autospec=True, return_value=0
)
@mock.patch.object(kubernetes_kustomize_commands, "run_command", autospec=True)
@mock.patch.object(kubernetes_kustomize_commands, "run_command_with_k8s_env", autospec=True)
@mock.patch.object(kubernetes_kustomize_commands, "console_print", autospec=True)
def test_preload_overlay_images_stops_when_platform_archive_save_fails(
    console_print, run_kind_command, run_docker_command, pull_image, get_cluster_name
):
    error = f"{'platform unavailable ' * 30}end of error"
    run_docker_command.return_value = CompletedProcess([], 17, stderr=error)

    assert (
        kubernetes_kustomize_commands._preload_overlay_images(
            "kind: Pod\nspec:\n  containers:\n    - image: alpine/k8s:1.31.0\n",
            python="3.11",
            kubernetes_version="v1.31.12",
        )
        == 17
    )

    run_kind_command.assert_not_called()
    run_docker_command.assert_called_once()
    assert error in console_print.call_args.args[0]


@mock.patch.object(kubernetes_kustomize_commands, "run_command", autospec=True)
@mock.patch.object(kubernetes_kustomize_commands, "get_k8s_env", autospec=True, return_value={})
def test_run_overlay_pytest_does_not_relock(mock_get_k8s_env, mock_run_command):
    mock_run_command.return_value = mock.Mock(returncode=0)

    kubernetes_kustomize_commands._run_overlay_pytest(
        overlay_name="kerberos",
        namespace="airflow",
        release_name="airflow",
        python="3.11",
        kubernetes_version="v1.31.12",
        executor="LocalExecutor",
    )

    assert mock_run_command.call_args.args[0][:4] == ["uv", "run", "--frozen", "pytest"]
