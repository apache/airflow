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
"""
Example Dag: change the pod of a single task with ``pod_override`` on the KubernetesExecutor.

The KubernetesExecutor runs every task in its own pod, built from the ``pod_template_file``. A task can
change its own pod by passing a ``V1Pod`` as ``executor_config={"pod_override": ...}``: Airflow merges it
into the template. Each task below changes one part of the pod: an annotation, a volume, a sidecar
container, a label, the image, and the resources and scheduling rules.

This is a documentation example: the provider's ``kubernetes_executor.rst`` includes the volume and the
sidecar tasks. It is also run by ``kubernetes-tests``, which waits for ``start_task`` and the Dag run to
succeed, so keep the ``dag_id`` and ``start_task`` when changing it.

Prerequisites: the KubernetesExecutor, and the ``kubernetes`` package, which the ``cncf.kubernetes``
provider installs. The sidecar task pulls the ``ubuntu:24.04`` image.
"""

from __future__ import annotations

import time
from pathlib import Path

import pendulum
from kubernetes.client import models as k8s

from airflow.providers.common.compat.sdk import conf
from airflow.sdk import DAG, task

DAG_DOC_MD = """
### Change the pod of a task with pod_override

Each task runs in its own pod on the KubernetesExecutor and changes one part of that pod:

- `start_task` adds an annotation.
- `task_with_volume` mounts a volume into the `base` container.
- `task_with_sidecar` adds a sidecar container that shares a volume with `base`.
- `task_with_labels` adds a label.
- `task_with_image` runs in a different image.
- `task_with_resource_limits` sets memory requests and limits, pod anti-affinity and a toleration.

`base` is the name of the container that runs the task, so a container named `base` in the override is
merged into it, and any other container is added to the pod. See
[pod_override](https://airflow.apache.org/docs/apache-airflow-providers-cncf-kubernetes/stable/kubernetes_executor.html#pod-override).
"""

with DAG(
    dag_id="example_kubernetes_executor",
    schedule=None,
    start_date=pendulum.datetime(2021, 1, 1, tz="UTC"),
    catchup=False,
    tags=["example", "kubernetes"],
    doc_md=DAG_DOC_MD,
) as dag:
    start_task_executor_config = {
        "pod_override": k8s.V1Pod(metadata=k8s.V1ObjectMeta(annotations={"test": "annotation"}))
    }

    @task(executor_config=start_task_executor_config)
    def start_task():
        """Run in a pod with the annotation ``test: annotation``."""
        print("This pod has the annotation test: annotation.")

    # [START task_with_volume]
    executor_config_volume_mount = {
        "pod_override": k8s.V1Pod(
            spec=k8s.V1PodSpec(
                containers=[
                    k8s.V1Container(
                        name="base",
                        volume_mounts=[
                            k8s.V1VolumeMount(mount_path="/foo/", name="example-kubernetes-test-volume")
                        ],
                    )
                ],
                volumes=[
                    k8s.V1Volume(
                        name="example-kubernetes-test-volume",
                        empty_dir=k8s.V1EmptyDirVolumeSource(),
                    )
                ],
            )
        ),
    }

    @task(executor_config=executor_config_volume_mount)
    def task_with_volume():
        """Write to the mounted volume and read the file back."""
        test_file = Path("/foo/volume_mount_test.txt")
        test_file.write_text("Hello")
        print(test_file.read_text())

    volume_task = task_with_volume()
    # [END task_with_volume]

    # [START task_with_sidecar]
    executor_config_sidecar = {
        "pod_override": k8s.V1Pod(
            spec=k8s.V1PodSpec(
                containers=[
                    k8s.V1Container(
                        name="base",
                        volume_mounts=[k8s.V1VolumeMount(mount_path="/shared/", name="shared-empty-dir")],
                    ),
                    k8s.V1Container(
                        name="sidecar",
                        image="ubuntu:24.04",
                        args=['echo "retrieved from mount" > /shared/test.txt'],
                        command=["bash", "-cx"],
                        volume_mounts=[k8s.V1VolumeMount(mount_path="/shared/", name="shared-empty-dir")],
                    ),
                ],
                volumes=[
                    k8s.V1Volume(name="shared-empty-dir", empty_dir=k8s.V1EmptyDirVolumeSource()),
                ],
            )
        ),
    }

    @task(executor_config=executor_config_sidecar)
    def task_with_sidecar():
        """Read the file that the sidecar container writes to the shared volume."""
        shared_file = Path("/shared/test.txt")
        # The containers of a pod start in no fixed order, so the sidecar may not have written the file yet.
        deadline = time.monotonic() + 60
        while not shared_file.exists():
            if time.monotonic() > deadline:
                raise FileNotFoundError(f"The sidecar did not write {shared_file} within 60 seconds")
            time.sleep(1)
        print(shared_file.read_text())

    sidecar_task = task_with_sidecar()
    # [END task_with_sidecar]

    executor_config_labels = {
        "pod_override": k8s.V1Pod(metadata=k8s.V1ObjectMeta(labels={"release": "stable"}))
    }

    @task(executor_config=executor_config_labels)
    def task_with_labels():
        """Run in a pod with the label ``release: stable``, which selectors can match."""
        print("This pod has the label release: stable.")

    labels_task = task_with_labels()

    worker_container_repository = conf.get("kubernetes_executor", "worker_container_repository")
    worker_container_tag = conf.get("kubernetes_executor", "worker_container_tag")

    # The image must be able to run Airflow tasks, so build it on top of the worker image, for example
    # to add a library that only this task needs. The worker image itself is used here.
    kube_exec_config_special = {
        "pod_override": k8s.V1Pod(
            spec=k8s.V1PodSpec(
                containers=[
                    k8s.V1Container(
                        name="base", image=f"{worker_container_repository}:{worker_container_tag}"
                    ),
                ]
            )
        )
    }

    @task(executor_config=kube_exec_config_special)
    def task_with_image():
        """Run in the image set in ``executor_config`` instead of the default worker image."""
        print(f"This pod runs {worker_container_repository}:{worker_container_tag}.")

    base_image_task = task_with_image()

    # Pod anti-affinity: don't schedule the pod on a node that already runs a pod labeled app=airflow.
    k8s_affinity = k8s.V1Affinity(
        pod_anti_affinity=k8s.V1PodAntiAffinity(
            required_during_scheduling_ignored_during_execution=[
                k8s.V1PodAffinityTerm(
                    label_selector=k8s.V1LabelSelector(
                        match_expressions=[
                            k8s.V1LabelSelectorRequirement(key="app", operator="In", values=["airflow"])
                        ]
                    ),
                    topology_key="kubernetes.io/hostname",
                )
            ]
        )
    )

    # Allow the pod on nodes tainted dedicated=airflow. It doesn't force the pod onto them.
    k8s_tolerations = [k8s.V1Toleration(key="dedicated", operator="Equal", value="airflow")]

    k8s_resource_requirements = k8s.V1ResourceRequirements(
        requests={"memory": "512Mi"}, limits={"memory": "512Mi"}
    )

    kube_exec_config_resource_limits = {
        "pod_override": k8s.V1Pod(
            spec=k8s.V1PodSpec(
                containers=[
                    k8s.V1Container(
                        name="base",
                        resources=k8s_resource_requirements,
                    )
                ],
                affinity=k8s_affinity,
                tolerations=k8s_tolerations,
            )
        )
    }

    @task(executor_config=kube_exec_config_resource_limits)
    def task_with_resource_limits():
        """Run with 512Mi of memory, pod anti-affinity and a toleration."""
        print("This pod requests and is limited to 512Mi of memory.")

    resource_limits_task = task_with_resource_limits()

    (start_task() >> [volume_task, sidecar_task] >> labels_task >> [base_image_task, resource_limits_task])
