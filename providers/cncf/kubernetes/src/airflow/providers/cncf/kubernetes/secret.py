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
"""Classes for interacting with Kubernetes API."""

from __future__ import annotations

import copy
import uuid
from typing import cast

from kubernetes.client import models as k8s

from airflow.exceptions import AirflowConfigException
from airflow.providers.cncf.kubernetes.k8s_model import K8SModel


class Secret(K8SModel):
    """Defines Kubernetes Secret Volume."""

    def __init__(self, deploy_type, deploy_target, secret, key=None, items=None):
        """
        Initialize a Kubernetes Secret Object.

        Used to track requested secrets from the user.

        :param deploy_type: The type of secret deploy in Kubernetes, either `env` or
            `volume`
        :param deploy_target: (Optional) The environment variable when
            `deploy_type` `env` or file path when `deploy_type` `volume` where
            expose secret. If `key` is not provided deploy target should be None.
        :param secret: Name of the secrets object in Kubernetes
        :param key: (Optional) Key of the secret within the Kubernetes Secret
            if not provided in `deploy_type` `env` it will mount all secrets in object
        :param items: (Optional) items that can be added to a volume secret for specifying projects of
        secret keys to paths
        https://kubernetes.io/docs/concepts/configuration/secret/#projection-of-secret-keys-to-specific-paths
        """
        if deploy_type not in ("env", "volume"):
            raise AirflowConfigException("deploy_type must be env or volume")

        self.deploy_type = deploy_type
        self.deploy_target = deploy_target
        self.items = items or []

        if deploy_target is not None and deploy_type == "env":
            # if deploying to env, capitalize the deploy target
            self.deploy_target = deploy_target.upper()

        if key is not None and deploy_target is None:
            raise AirflowConfigException("If `key` is set, `deploy_target` should not be None")

        self.secret = secret
        self.key = key

    def to_env_secret(self) -> k8s.V1EnvVar:
        """Store es environment secret."""
        return k8s.V1EnvVar(
            name=self.deploy_target,
            value_from=k8s.V1EnvVarSource(
                secret_key_ref=k8s.V1SecretKeySelector(name=self.secret, key=self.key)
            ),
        )

    def to_env_from_secret(self) -> k8s.V1EnvFromSource:
        """Read from environment to secret."""
        return k8s.V1EnvFromSource(secret_ref=k8s.V1SecretEnvSource(name=self.secret))

    def to_volume_secret(self) -> tuple[k8s.V1Volume, k8s.V1VolumeMount]:
        """Convert to volume secret."""
        vol_id = f"secretvol{uuid.uuid4()}"
        secret = k8s.V1SecretVolumeSource(secret_name=self.secret)
        volume = k8s.V1Volume(name=vol_id, secret=secret)
        if self.items:
            secret.items = self.items
        return (volume, k8s.V1VolumeMount(mount_path=self.deploy_target, name=vol_id, read_only=True))

    def attach_to_pod(self, pod: k8s.V1Pod) -> k8s.V1Pod:
        """Attach to pod."""
        cp_pod = copy.deepcopy(pod)
        pod_spec = cast("k8s.V1PodSpec", cp_pod.spec)

        if self.deploy_type == "volume":
            volume, volume_mount = self.to_volume_secret()
            if pod_spec.volumes is None:
                pod_spec.volumes = []
            pod_spec.volumes.append(volume)
            if pod_spec.containers[0].volume_mounts is None:
                pod_spec.containers[0].volume_mounts = []
            pod_spec.containers[0].volume_mounts.append(volume_mount)

        if self.deploy_type == "env" and self.key is not None:
            env = self.to_env_secret()
            if pod_spec.containers[0].env is None:
                pod_spec.containers[0].env = []
            pod_spec.containers[0].env.append(env)

        if self.deploy_type == "env" and self.key is None:
            env_from = self.to_env_from_secret()
            if pod_spec.containers[0].env_from is None:
                pod_spec.containers[0].env_from = []
            pod_spec.containers[0].env_from.append(env_from)

        return cp_pod

    def __eq__(self, other):
        return (
            self.deploy_type == other.deploy_type
            and self.deploy_target == other.deploy_target
            and self.secret == other.secret
            and self.key == other.key
        )

    def __hash__(self):
        return hash((self.deploy_type, self.deploy_target, self.secret, self.key))

    def __repr__(self):
        return f"Secret({self.deploy_type}, {self.deploy_target}, {self.secret}, {self.key})"


class KubernetesConnectionSecret(Secret):
    """
    Defines a Kubernetes Secret populated from an Airflow connection.

    Unlike :class:`Secret`, which references a Kubernetes secret that already exists,
    ``KubernetesConnectionSecret`` describes a secret that
    :class:`~airflow.providers.cncf.kubernetes.operators.pod.KubernetesPodOperator` creates for
    the task's pod, using the connection's serialized URI as the secret value. The generated
    Kubernetes secret is given a unique, per-task name and is deleted when the pod's lifecycle
    ends, so the connection's credentials never outlive the task that used them.

    :param deploy_type: The type of secret deploy in Kubernetes, either ``env`` or ``volume``.
    :param deploy_target: The environment variable when ``deploy_type`` is ``env``, or file path
        when ``deploy_type`` is ``volume``, where the connection URI is exposed.
    :param conn_id: ID of the Airflow connection whose URI is exposed to the pod.
    :param key: Key under which the connection's URI is stored in the generated Kubernetes
        secret. Defaults to ``"conn_uri"``.
    """

    def __init__(self, deploy_type: str, deploy_target: str, conn_id: str, key: str = "conn_uri"):
        super().__init__(deploy_type=deploy_type, deploy_target=deploy_target, secret=None, key=key)
        self.conn_id = conn_id

    def __eq__(self, other):
        return (
            isinstance(other, KubernetesConnectionSecret)
            and super().__eq__(other)
            and self.conn_id == other.conn_id
        )

    def __hash__(self):
        return hash((super().__hash__(), self.conn_id))

    def __repr__(self):
        return (
            f"KubernetesConnectionSecret({self.deploy_type}, {self.deploy_target}, "
            f"{self.conn_id}, {self.key})"
        )
