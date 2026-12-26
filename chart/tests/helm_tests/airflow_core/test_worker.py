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

import jmespath
import pytest
import yaml
from chart_utils.helm_template_generator import HelmFailedError, render_chart
from chart_utils.log_groomer import LogGroomerTestBase


class TestWorker:
    """Tests worker."""

    @pytest.mark.parametrize(
        ("workers_values", "kind"),
        [
            ({"celery": {"persistence": {"enabled": False}}}, "Deployment"),
            ({"celery": {"persistence": {"enabled": True}}}, "StatefulSet"),
        ],
    )
    def test_worker_kind(self, workers_values, kind):
        """Test worker kind is StatefulSet when worker persistence is enabled."""
        docs = render_chart(
            values={
                "executor": "CeleryExecutor",
                "workers": workers_values,
            },
            show_only=["templates/workers/worker-deployment.yaml"],
        )

        assert kind == jmespath.search("kind", docs[0])

    def test_revision_history_limit_default(self):
        docs = render_chart(
            show_only=["templates/workers/worker-deployment.yaml"],
        )

        assert jmespath.search("spec.revisionHistoryLimit", docs[0]) is None

    def test_revision_history_limit_global_unset(self):
        docs = render_chart(
            values={"revisionHistoryLimit": None},
            show_only=["templates/workers/worker-deployment.yaml"],
        )

        assert jmespath.search("spec.revisionHistoryLimit", docs[0]) is None

    def test_revision_history_limit_global(self):
        docs = render_chart(
            values={"revisionHistoryLimit": 8},
            show_only=["templates/workers/worker-deployment.yaml"],
        )

        assert jmespath.search("spec.revisionHistoryLimit", docs[0]) == 8

    def test_revision_history_limit(self):
        docs = render_chart(
            values={"workers": {"celery": {"revisionHistoryLimit": 8}}},
            show_only=["templates/workers/worker-deployment.yaml"],
        )

        assert jmespath.search("spec.revisionHistoryLimit", docs[0]) == 8

    @pytest.mark.parametrize(
        ("worker_values", "global_limit", "expected"),
        [
            ({}, 0, 0),
            ({"celery": {"revisionHistoryLimit": 0}}, None, 0),
            ({"celery": {"revisionHistoryLimit": 0}}, 10, 0),
        ],
    )
    def test_revision_history_limit_zero(self, worker_values, global_limit, expected):
        """Test that revisionHistoryLimit can be set to 0."""
        values = {"workers": worker_values}
        if global_limit is not None:
            values["revisionHistoryLimit"] = global_limit
        docs = render_chart(
            values=values,
            show_only=["templates/workers/worker-deployment.yaml"],
        )

        assert jmespath.search("spec.revisionHistoryLimit", docs[0]) == expected

    def test_should_add_extra_containers_with_template(self):
        docs = render_chart(
            values={
                "executor": "CeleryExecutor",
                "workers": {
                    "celery": {
                        "extraContainers": [
                            {
                                "name": "{{ .Chart.Name }}-test-container",
                                "image": "test-registry/test-repo:test-tag",
                            }
                        ]
                    }
                },
            },
            show_only=["templates/workers/worker-deployment.yaml"],
        )

        # [2:] -> Skipping worker and worker-log-groomer containers
        assert jmespath.search("spec.template.spec.containers[2:]", docs[0]) == [
            {
                "name": "airflow-test-container",
                "image": "test-registry/test-repo:test-tag",
            }
        ]

    def test_persistent_volume_claim_retention_policy(self):
        docs = render_chart(
            values={
                "executor": "CeleryExecutor",
                "workers": {
                    "celery": {
                        "persistence": {"persistentVolumeClaimRetentionPolicy": {"whenDeleted": "Delete"}},
                    }
                },
            },
            show_only=["templates/workers/worker-deployment.yaml"],
        )

        assert jmespath.search("spec.persistentVolumeClaimRetentionPolicy", docs[0]) == {
            "whenDeleted": "Delete",
        }

    @pytest.mark.parametrize(
        ("worker_image", "expected"),
        [
            (None, ["global-repo@sha256:global", "IfNotPresent"]),
            ({"repository": "worker-repo"}, ["worker-repo:global-tag", "IfNotPresent"]),
            ({"tag": "worker-tag"}, ["global-repo:worker-tag", "IfNotPresent"]),
            ({"digest": "sha256:worker"}, ["global-repo@sha256:worker", "IfNotPresent"]),
            ({"pullPolicy": "Always"}, ["global-repo@sha256:global", "Always"]),
        ],
    )
    def test_worker_image(self, worker_image, expected):
        docs = render_chart(
            values={
                "images": {
                    "airflow": {"repository": "global-repo", "tag": "global-tag", "digest": "sha256:global"}
                },
                "workers": {"celery": {"image": worker_image}},
            },
            show_only=["templates/workers/worker-deployment.yaml"],
        )

        assert (
            jmespath.search(
                "spec.template.spec.containers[?name=='worker'] | [0].[image, imagePullPolicy]", docs[0]
            )
            == expected
        )

    @pytest.mark.parametrize(
        ("worker_image", "expected"),
        [
            ({"repository": "worker-repo"}, "worker-repo:default-tag"),
            ({"tag": "worker-tag"}, "default-repo:worker-tag"),
        ],
    )
    def test_worker_image_falls_back_to_chart_defaults(self, worker_image, expected):
        docs = render_chart(
            values={
                "defaultAirflowRepository": "default-repo",
                "defaultAirflowTag": "default-tag",
                "defaultAirflowDigest": "sha256:default",
                "workers": {"celery": {"image": worker_image}},
            },
            show_only=["templates/workers/worker-deployment.yaml"],
        )

        assert (
            jmespath.search("spec.template.spec.containers[?name=='worker'] | [0].image", docs[0]) == expected
        )

    def test_worker_image_only_applies_to_worker_container(self):
        docs = render_chart(
            values={
                "images": {"airflow": {"repository": "global-repo", "tag": "global-tag"}},
                "workers": {
                    "celery": {
                        "image": {"repository": "worker-repo", "pullPolicy": "Always"},
                        "kerberosSidecar": {"enabled": True},
                    }
                },
            },
            show_only=["templates/workers/worker-deployment.yaml"],
        )

        containers = jmespath.search("spec.template.spec.[initContainers, containers][]", docs[0])
        images = {
            container["name"]: (container["image"], container["imagePullPolicy"]) for container in containers
        }
        assert images.pop("worker") == ("worker-repo:global-tag", "Always")
        assert set(images.values()) == {("global-repo:global-tag", "IfNotPresent")}

    def test_disable_wait_for_migration(self):
        docs = render_chart(
            values={"workers": {"celery": {"waitForMigrations": {"enabled": False}}}},
            show_only=["templates/workers/worker-deployment.yaml"],
        )
        actual = jmespath.search(
            "spec.template.spec.initContainers[?name=='wait-for-airflow-migrations']", docs[0]
        )
        assert actual is None

    def test_wait_for_migration_default(self):
        docs = render_chart(
            show_only=["templates/workers/worker-deployment.yaml"],
        )

        assert (
            jmespath.search(
                "spec.template.spec.initContainers[?name=='wait-for-airflow-migrations']", docs[0]
            )
            is not None
        )

    @pytest.mark.parametrize(
        ("logs_values", "expect_sub_path"),
        [
            ({"persistence": {"enabled": False}}, None),
            ({"persistence": {"enabled": True, "subPath": "test/logs"}}, "test/logs"),
        ],
    )
    @pytest.mark.parametrize(
        ("airflow_home", "expected_logs_mount_path"),
        [
            (None, "/opt/airflow/logs"),
            ("/usr/local/airflow", "/usr/local/airflow/logs"),
        ],
    )
    def test_logs_mount_on_wait_for_migrations_initcontainer(
        self, logs_values, expect_sub_path, airflow_home, expected_logs_mount_path
    ):
        values = {
            "executor": "CeleryExecutor",
            "logs": logs_values,
        }
        if airflow_home is not None:
            values["airflowHome"] = airflow_home
        docs = render_chart(
            values=values,
            show_only=["templates/workers/worker-deployment.yaml"],
        )

        mounts = jmespath.search(
            "spec.template.spec.initContainers[?name=='wait-for-airflow-migrations'] | [0].volumeMounts",
            docs[0],
        )
        assert mounts is not None, (
            "wait-for-airflow-migrations initContainer not found or has no volumeMounts"
        )
        main_container_logs_mount_path = jmespath.search(
            "spec.template.spec.containers[?name=='worker'] | [0].volumeMounts[?name=='logs'] | [0].mountPath",
            docs[0],
        )
        assert main_container_logs_mount_path == expected_logs_mount_path
        assert any(m.get("name") == "logs" and m.get("mountPath") == expected_logs_mount_path for m in mounts)
        if expect_sub_path is not None:
            assert any(
                m.get("name") == "logs"
                and m.get("mountPath") == expected_logs_mount_path
                and m.get("subPath") == expect_sub_path
                for m in mounts
            )

    def test_should_add_extra_init_containers(self):
        docs = render_chart(
            values={
                "workers": {
                    "celery": {
                        "extraInitContainers": [
                            {"name": "test-init-container", "image": "test-registry/test-repo:test-tag"}
                        ]
                    }
                }
            },
            show_only=["templates/workers/worker-deployment.yaml"],
        )

        # [1:] -> Skipping wait-for-airflow-migrations init container
        assert jmespath.search("spec.template.spec.initContainers[1:]", docs[0]) == [
            {
                "name": "test-init-container",
                "image": "test-registry/test-repo:test-tag",
            }
        ]

    def test_should_template_extra_init_containers(self):
        docs = render_chart(
            values={
                "workers": {
                    "celery": {"extraInitContainers": [{"name": "{{ .Release.Name }}-test-init-container"}]}
                }
            },
            show_only=["templates/workers/worker-deployment.yaml"],
        )

        # [1:] -> Skipping wait-for-airflow-migrations init container
        assert jmespath.search("spec.template.spec.initContainers[1:]", docs[0]) == [
            {"name": "release-name-test-init-container"}
        ]

    def test_should_add_extra_volume(self):
        docs = render_chart(
            values={
                "executor": "CeleryExecutor",
                "workers": {
                    "celery": {"extraVolumes": [{"name": "test-volume-{{ .Chart.Name }}", "emptyDir": {}}]}
                },
            },
            show_only=["templates/workers/worker-deployment.yaml"],
        )

        # [:-1] -> Skipping config volume
        assert jmespath.search("spec.template.spec.volumes[:-1].name", docs[0]) == ["test-volume-airflow"]

    def test_should_add_extra_volume_mount(self):
        docs = render_chart(
            values={
                "executor": "CeleryExecutor",
                "workers": {
                    "celery": {
                        "extraVolumeMounts": [
                            {"name": "test-volume-{{ .Chart.Name }}", "mountPath": "/opt/test"}
                        ],
                    }
                },
            },
            show_only=["templates/workers/worker-deployment.yaml"],
        )

        volume_mounts = jmespath.search("spec.template.spec.containers[0].volumeMounts", docs[0])
        init_volume_mounts = jmespath.search("spec.template.spec.initContainers[0].volumeMounts", docs[0])

        assert {"name": "test-volume-airflow", "mountPath": "/opt/test"} in init_volume_mounts
        assert {"name": "test", "mountPath": "/opt"} not in init_volume_mounts

        assert {"name": "test-volume-airflow", "mountPath": "/opt/test"} in volume_mounts
        assert {"name": "test", "mountPath": "/opt"} not in volume_mounts

    def test_should_add_global_volume_and_global_volume_mount(self):
        docs = render_chart(
            values={
                "volumes": [{"name": "test-volume", "emptyDir": {}}],
                "volumeMounts": [{"name": "test-volume", "mountPath": "/opt/test"}],
            },
            show_only=["templates/workers/worker-deployment.yaml"],
        )

        assert jmespath.search("spec.template.spec.volumes[0].name", docs[0]) == "test-volume"
        assert (
            jmespath.search("spec.template.spec.containers[0].volumeMounts[0].name", docs[0]) == "test-volume"
        )

    def test_should_add_extraEnvs(self):
        docs = render_chart(
            values={
                "workers": {
                    "celery": {
                        "env": [
                            {"name": "TEST_ENV_1", "value": "test_env_1"},
                            {
                                "name": "TEST_ENV_2",
                                "valueFrom": {"secretKeyRef": {"name": "my-secret", "key": "my-key"}},
                            },
                            {
                                "name": "TEST_ENV_3",
                                "valueFrom": {"configMapKeyRef": {"name": "my-config-map", "key": "my-key"}},
                            },
                        ],
                    }
                }
            },
            show_only=["templates/workers/worker-deployment.yaml"],
        )

        assert {"name": "TEST_ENV_1", "value": "test_env_1"} in jmespath.search(
            "spec.template.spec.containers[0].env", docs[0]
        )
        assert {"name": "TEST", "value": "test"} not in jmespath.search(
            "spec.template.spec.containers[0].env", docs[0]
        )
        assert {
            "name": "TEST_ENV_2",
            "valueFrom": {"secretKeyRef": {"name": "my-secret", "key": "my-key"}},
        } in jmespath.search("spec.template.spec.containers[0].env", docs[0])
        assert {
            "name": "TEST_ENV_3",
            "valueFrom": {"configMapKeyRef": {"name": "my-config-map", "key": "my-key"}},
        } in jmespath.search("spec.template.spec.containers[0].env", docs[0])

    def test_should_add_worker_pod_field_refs(self):
        env = [
            {"name": "POD_NAME", "valueFrom": {"fieldRef": {"fieldPath": "metadata.name"}}},
            {"name": "POD_NAMESPACE", "valueFrom": {"fieldRef": {"fieldPath": "metadata.namespace"}}},
        ]

        docs = render_chart(
            values={"executor": "CeleryExecutor", "workers": {"celery": {"env": env}}},
            show_only=["templates/workers/worker-deployment.yaml"],
        )

        assert (
            jmespath.search(
                "spec.template.spec.containers[0].env[?name == 'POD_NAME' || name == 'POD_NAMESPACE']",
                docs[0],
            )
            == env
        )

    def test_should_add_worker_pod_field_refs_with_api_version(self):
        env = [
            {
                "name": "POD_NAME",
                "valueFrom": {"fieldRef": {"fieldPath": "metadata.name", "apiVersion": "v1"}},
            },
            {
                "name": "POD_NAMESPACE",
                "valueFrom": {"fieldRef": {"fieldPath": "metadata.namespace", "apiVersion": "v1"}},
            },
        ]

        docs = render_chart(
            values={"executor": "CeleryExecutor", "workers": {"celery": {"env": env}}},
            show_only=["templates/workers/worker-deployment.yaml"],
        )

        assert (
            jmespath.search(
                "spec.template.spec.containers[0].env[?name == 'POD_NAME' || name == 'POD_NAMESPACE']",
                docs[0],
            )
            == env
        )

    def test_should_add_extraEnvs_to_wait_for_migration_container(self):
        docs = render_chart(
            values={
                "workers": {
                    "celery": {"waitForMigrations": {"env": [{"name": "TEST_ENV_1", "value": "test_env_1"}]}}
                }
            },
            show_only=["templates/workers/worker-deployment.yaml"],
        )

        assert {"name": "TEST_ENV_1", "value": "test_env_1"} in jmespath.search(
            "spec.template.spec.initContainers[0].env", docs[0]
        )

    def test_should_add_component_specific_labels(self):
        docs = render_chart(
            values={
                "executor": "CeleryExecutor",
                "workers": {
                    "celery": {
                        "labels": {"test_label": "test_label_value"},
                    }
                },
            },
            show_only=["templates/workers/worker-deployment.yaml"],
        )

        labels = jmespath.search("spec.template.metadata.labels", docs[0])
        assert labels["test_label"] == "test_label_value"
        assert "key" not in labels

    def test_workers_host_aliases(self):
        docs = render_chart(
            values={
                "executor": "CeleryExecutor",
                "workers": {"celery": {"hostAliases": [{"ip": "127.0.0.2", "hostnames": ["test.hostname"]}]}},
            },
            show_only=["templates/workers/worker-deployment.yaml"],
        )

        assert jmespath.search("spec.template.spec.hostAliases", docs[0]) == [
            {"ip": "127.0.0.2", "hostnames": ["test.hostname"]}
        ]

    @pytest.mark.parametrize(
        ("workers_values", "expected_update_strategy"),
        [
            ({"celery": {"persistence": {"enabled": False}}}, None),
            ({"celery": {"updateStrategy": None, "persistence": {"enabled": False}}}, None),
            (
                {
                    "celery": {
                        "updateStrategy": {"rollingUpdate": {"partition": 0}},
                        "persistence": {"enabled": True},
                    }
                },
                {"rollingUpdate": {"partition": 0}},
            ),
            ({"celery": {"updateStrategy": None, "persistence": {"enabled": True}}}, None),
        ],
    )
    def test_workers_update_strategy(self, workers_values, expected_update_strategy):
        docs = render_chart(
            values={
                "executor": "CeleryExecutor",
                "workers": workers_values,
            },
            show_only=["templates/workers/worker-deployment.yaml"],
        )

        assert expected_update_strategy == jmespath.search("spec.updateStrategy", docs[0])

    @pytest.mark.parametrize(
        ("workers_values", "expected_strategy"),
        [
            ({"celery": {"persistence": {"enabled": True}}}, None),
            (
                {
                    "celery": {
                        "strategy": {"rollingUpdate": {"maxSurge": "50%", "maxUnavailable": "100%"}},
                        "persistence": {"enabled": False},
                    }
                },
                {"rollingUpdate": {"maxSurge": "50%", "maxUnavailable": "100%"}},
            ),
        ],
    )
    def test_workers_strategy(self, workers_values, expected_strategy):
        docs = render_chart(
            values={
                "executor": "CeleryExecutor",
                "workers": workers_values,
            },
            show_only=["templates/workers/worker-deployment.yaml"],
        )

        assert expected_strategy == jmespath.search("spec.strategy", docs[0])

    def test_affinity(self):
        docs = render_chart(
            values={
                "executor": "CeleryExecutor",
                "workers": {
                    "celery": {
                        "affinity": {
                            "nodeAffinity": {
                                "requiredDuringSchedulingIgnoredDuringExecution": {
                                    "nodeSelectorTerms": [
                                        {
                                            "matchExpressions": [
                                                {"key": "foo", "operator": "In", "values": ["true"]},
                                            ]
                                        }
                                    ]
                                }
                            }
                        },
                    }
                },
            },
            show_only=["templates/workers/worker-deployment.yaml"],
        )

        assert jmespath.search("kind", docs[0]) == "StatefulSet"
        assert jmespath.search("spec.template.spec.affinity", docs[0]) == {
            "nodeAffinity": {
                "requiredDuringSchedulingIgnoredDuringExecution": {
                    "nodeSelectorTerms": [
                        {
                            "matchExpressions": [
                                {"key": "foo", "operator": "In", "values": ["true"]},
                            ]
                        }
                    ]
                }
            }
        }

    def test_tolerations(self):
        docs = render_chart(
            values={
                "executor": "CeleryExecutor",
                "workers": {
                    "celery": {
                        "tolerations": [
                            {
                                "key": "dynamic-pods",
                                "operator": "Equal",
                                "value": "true",
                                "effect": "NoSchedule",
                            }
                        ]
                    },
                },
            },
            show_only=["templates/workers/worker-deployment.yaml"],
        )

        assert jmespath.search("kind", docs[0]) == "StatefulSet"
        assert jmespath.search("spec.template.spec.tolerations", docs[0]) == [
            {"key": "dynamic-pods", "operator": "Equal", "value": "true", "effect": "NoSchedule"}
        ]

    def test_topology_spread_constraints(self):
        docs = render_chart(
            values={
                "workers": {
                    "celery": {
                        "topologySpreadConstraints": [
                            {
                                "maxSkew": 1,
                                "topologyKey": "foo",
                                "whenUnsatisfiable": "ScheduleAnyway",
                                "labelSelector": {"matchLabels": {"tier": "airflow"}},
                            }
                        ]
                    }
                }
            },
            show_only=["templates/workers/worker-deployment.yaml"],
        )

        assert jmespath.search("spec.template.spec.topologySpreadConstraints", docs[0]) == [
            {
                "maxSkew": 1,
                "topologyKey": "foo",
                "whenUnsatisfiable": "ScheduleAnyway",
                "labelSelector": {"matchLabels": {"tier": "airflow"}},
            }
        ]

    def test_node_selector(self):
        docs = render_chart(
            values={
                "executor": "CeleryExecutor",
                "workers": {"celery": {"nodeSelector": {"diskType": "ssd"}}},
            },
            show_only=["templates/workers/worker-deployment.yaml"],
        )

        assert jmespath.search("kind", docs[0]) == "StatefulSet"
        assert jmespath.search("spec.template.spec.nodeSelector", docs[0]) == {"diskType": "ssd"}

    def test_affinity_overwrite(self):
        expected_affinity = {
            "nodeAffinity": {
                "requiredDuringSchedulingIgnoredDuringExecution": {
                    "nodeSelectorTerms": [
                        {
                            "matchExpressions": [
                                {"key": "foo", "operator": "In", "values": ["true"]},
                            ]
                        }
                    ]
                }
            }
        }
        docs = render_chart(
            values={
                "workers": {"celery": {"affinity": expected_affinity}},
                "affinity": {
                    "nodeAffinity": {
                        "preferredDuringSchedulingIgnoredDuringExecution": [
                            {
                                "weight": 1,
                                "preference": {
                                    "matchExpressions": [
                                        {"key": "not-me", "operator": "In", "values": ["true"]},
                                    ]
                                },
                            }
                        ]
                    }
                },
            },
            show_only=["templates/workers/worker-deployment.yaml"],
        )

        assert expected_affinity == jmespath.search("spec.template.spec.affinity", docs[0])

    def test_tolerations_overwrite(self):
        docs = render_chart(
            values={
                "workers": {
                    "celery": {
                        "tolerations": [
                            {
                                "key": "dynamic-pods",
                                "operator": "Equal",
                                "value": "true",
                                "effect": "NoSchedule",
                            }
                        ]
                    },
                },
                "tolerations": [
                    {"key": "not-me", "operator": "Equal", "value": "true", "effect": "NoSchedule"}
                ],
            },
            show_only=["templates/workers/worker-deployment.yaml"],
        )

        assert jmespath.search("spec.template.spec.tolerations", docs[0]) == [
            {"key": "dynamic-pods", "operator": "Equal", "value": "true", "effect": "NoSchedule"}
        ]

    def test_topology_spread_constraints_overwrite(self):
        expected_topology_spread_constraints = {
            "maxSkew": 1,
            "topologyKey": "foo",
            "whenUnsatisfiable": "ScheduleAnyway",
            "labelSelector": {"matchLabels": {"tier": "airflow"}},
        }
        docs = render_chart(
            values={
                "workers": {"celery": {"topologySpreadConstraints": [expected_topology_spread_constraints]}},
                "topologySpreadConstraints": [
                    {
                        "maxSkew": 1,
                        "topologyKey": "not-me",
                        "whenUnsatisfiable": "ScheduleAnyway",
                        "labelSelector": {"matchLabels": {"tier": "airflow"}},
                    }
                ],
            },
            show_only=["templates/workers/worker-deployment.yaml"],
        )

        assert [expected_topology_spread_constraints] == jmespath.search(
            "spec.template.spec.topologySpreadConstraints", docs[0]
        )

    def test_node_selector_overwrite(self):
        docs = render_chart(
            values={
                "workers": {"celery": {"nodeSelector": {"diskType": "ssd"}}},
                "nodeSelector": {"type": "not-me"},
            },
            show_only=["templates/workers/worker-deployment.yaml"],
        )

        assert jmespath.search("spec.template.spec.nodeSelector", docs[0]) == {"diskType": "ssd"}

    @pytest.mark.parametrize(
        ("base_scheduler_name", "worker_values", "expected"),
        [
            ("default-scheduler", {"celery": {"schedulerName": "most-allocated"}}, "most-allocated"),
            ("default-scheduler", {"celery": {"schedulerName": None}}, "default-scheduler"),
            (None, {"celery": {"schedulerName": None}}, None),
        ],
    )
    def test_scheduler_name(self, base_scheduler_name, worker_values, expected):
        docs = render_chart(
            values={
                "schedulerName": base_scheduler_name,
                "workers": worker_values,
            },
            show_only=["templates/workers/worker-deployment.yaml"],
        )

        scheduler_name = jmespath.search("spec.template.spec.schedulerName", docs[0])

        if expected is not None:
            assert scheduler_name == expected
        else:
            assert scheduler_name is None

    def test_should_create_default_affinity(self):
        docs = render_chart(show_only=["templates/workers/worker-deployment.yaml"])

        assert jmespath.search(
            "spec.template.spec.affinity.podAntiAffinity."
            "preferredDuringSchedulingIgnoredDuringExecution[0]."
            "podAffinityTerm.labelSelector.matchLabels",
            docs[0],
        ) == {"component": "worker"}

    def test_runtime_class_name_values_are_configurable(self):
        docs = render_chart(
            values={"workers": {"celery": {"runtimeClassName": "nvidia"}}},
            show_only=["templates/workers/worker-deployment.yaml"],
        )

        assert jmespath.search("spec.template.spec.runtimeClassName", docs[0]) == "nvidia"

    def test_livenessprobe_default_command(self):
        docs = render_chart(
            show_only=["templates/workers/worker-deployment.yaml"],
        )

        livenessprobe_cmd = jmespath.search(
            "spec.template.spec.containers[0].livenessProbe.exec.command", docs[0]
        )
        assert "airflow.providers.celery.executors.celery_executor.app" in livenessprobe_cmd[-1]
        assert "socket.gethostname()" in livenessprobe_cmd[-1]

    def test_livenessprobe_values_overwrite(self):
        docs = render_chart(
            values={
                "workers": {
                    "celery": {
                        "livenessProbe": {
                            "initialDelaySeconds": 111,
                            "timeoutSeconds": 222,
                            "failureThreshold": 333,
                            "periodSeconds": 444,
                            "command": ["sh", "-c", "echo", "wow such test"],
                        }
                    }
                }
            },
            show_only=["templates/workers/worker-deployment.yaml"],
        )

        livenessprobe = jmespath.search("spec.template.spec.containers[0].livenessProbe", docs[0])
        assert livenessprobe == {
            "initialDelaySeconds": 111,
            "timeoutSeconds": 222,
            "failureThreshold": 333,
            "periodSeconds": 444,
            "exec": {
                "command": ["sh", "-c", "echo", "wow such test"],
            },
        }

    def test_disable_livenessprobe(self):
        docs = render_chart(
            values={"workers": {"celery": {"livenessProbe": {"enabled": False}}}},
            show_only=["templates/workers/worker-deployment.yaml"],
        )

        livenessprobe = jmespath.search("spec.template.spec.containers[0].livenessProbe", docs[0])
        assert livenessprobe is None

    def test_livenessprobe_termination_grace_period_unset_by_default(self):
        docs = render_chart(show_only=["templates/workers/worker-deployment.yaml"])

        assert (
            jmespath.search(
                "spec.template.spec.containers[0].livenessProbe.terminationGracePeriodSeconds", docs[0]
            )
            is None
        )

    def test_livenessprobe_termination_grace_period(self):
        docs = render_chart(
            values={"workers": {"celery": {"livenessProbe": {"terminationGracePeriodSeconds": 120}}}},
            show_only=["templates/workers/worker-deployment.yaml"],
        )

        assert (
            jmespath.search(
                "spec.template.spec.containers[0].livenessProbe.terminationGracePeriodSeconds", docs[0]
            )
            == 120
        )

    def test_livenessprobe_termination_grace_period_rejects_zero(self):
        with pytest.raises(HelmFailedError):
            render_chart(
                values={"workers": {"celery": {"livenessProbe": {"terminationGracePeriodSeconds": 0}}}},
                show_only=["templates/workers/worker-deployment.yaml"],
            )

    def test_extra_init_container_restart_policy_is_configurable(self):
        docs = render_chart(
            values={
                "workers": {
                    "celery": {
                        "extraInitContainers": [
                            {
                                "name": "test-init-container",
                                "image": "test-registry/test-repo:test-tag",
                                "restartPolicy": "Always",
                            }
                        ]
                    }
                },
            },
            show_only=["templates/workers/worker-deployment.yaml"],
        )

        # [1:] -> Skipping wait-for-airflow-migrations init container
        assert jmespath.search("spec.template.spec.initContainers[1:] | [*].restartPolicy", docs[0]) == [
            "Always"
        ]

    @pytest.mark.parametrize(
        ("log_values", "expected_volume"),
        [
            ({"persistence": {"enabled": False}}, {"emptyDir": {}}),
            (
                {"persistence": {"enabled": False}, "emptyDirConfig": {"sizeLimit": "10Gi"}},
                {"emptyDir": {"sizeLimit": "10Gi"}},
            ),
            (
                {"persistence": {"enabled": True}},
                {"persistentVolumeClaim": {"claimName": "release-name-logs"}},
            ),
            (
                {"persistence": {"enabled": True, "existingClaim": "test-claim"}},
                {"persistentVolumeClaim": {"claimName": "test-claim"}},
            ),
        ],
    )
    def test_logs_persistence_changes_volume(self, log_values, expected_volume):
        docs = render_chart(
            values={
                "executor": "CeleryExecutor",
                "workers": {"celery": {"persistence": {"enabled": False}}},
                "logs": log_values,
            },
            show_only=["templates/workers/worker-deployment.yaml"],
        )

        assert {"name": "logs", **expected_volume} in jmespath.search("spec.template.spec.volumes", docs[0])

    def test_worker_resources_are_configurable(self):
        docs = render_chart(
            values={"workers": {"celery": {"resources": {"requests": {"cpu": "300m", "memory": "169Mi"}}}}},
            show_only=["templates/workers/worker-deployment.yaml"],
        )
        # main container
        assert jmespath.search("spec.template.spec.containers[0].resources", docs[0]) == {
            "requests": {"cpu": "300m", "memory": "169Mi"}
        }

        # initContainer wait-for-airflow-configurations
        assert jmespath.search("spec.template.spec.initContainers[0].resources", docs[0]) == {
            "requests": {"cpu": "300m", "memory": "169Mi"}
        }

    def test_worker_resources_are_not_added_by_default(self):
        docs = render_chart(
            show_only=["templates/workers/worker-deployment.yaml"],
        )
        assert jmespath.search("spec.template.spec.containers[0].resources", docs[0]) == {}

    def test_no_airflow_local_settings(self):
        docs = render_chart(
            values={"airflowLocalSettings": None}, show_only=["templates/workers/worker-deployment.yaml"]
        )
        volume_mounts = jmespath.search("spec.template.spec.containers[0].volumeMounts", docs[0])
        assert "airflow_local_settings.py" not in str(volume_mounts)
        volume_mounts_init = jmespath.search("spec.template.spec.containers[0].volumeMounts", docs[0])
        assert "airflow_local_settings.py" not in str(volume_mounts_init)

    def test_airflow_local_settings(self):
        docs = render_chart(
            values={"airflowLocalSettings": "# Well hello!"},
            show_only=["templates/workers/worker-deployment.yaml"],
        )
        volume_mount = {
            "name": "config",
            "mountPath": "/opt/airflow/config/airflow_local_settings.py",
            "subPath": "airflow_local_settings.py",
            "readOnly": True,
        }
        assert volume_mount in jmespath.search("spec.template.spec.containers[0].volumeMounts", docs[0])
        assert volume_mount in jmespath.search("spec.template.spec.initContainers[0].volumeMounts", docs[0])

    def test_airflow_local_settings_kerberos_sidecar(self):
        docs = render_chart(
            values={
                "airflowLocalSettings": "# Well hello!",
                "workers": {"celery": {"kerberosSidecar": {"enabled": True}}},
            },
            show_only=["templates/workers/worker-deployment.yaml"],
        )
        assert {
            "name": "config",
            "mountPath": "/opt/airflow/config/airflow_local_settings.py",
            "subPath": "airflow_local_settings.py",
            "readOnly": True,
        } in jmespath.search(
            "spec.template.spec.initContainers[?name=='worker-kerberos'] | [0].volumeMounts", docs[0]
        )

    @pytest.mark.parametrize("readonly_cache", [False, True])
    def test_kerberos_readonly_cache(self, readonly_cache: bool):
        docs = render_chart(
            name="test-release",
            values={
                "workers": {"celery": {"readonlyKerberosCache": readonly_cache}},
                "kerberos": {"enabled": True},
            },
            show_only=["templates/workers/worker-deployment.yaml"],
        )

        assert (
            jmespath.search(
                "spec.template.spec.containers[?name=='worker'] | [0].volumeMounts[?name=='kerberos-ccache'] | [0].readOnly",
                docs[0],
            )
            == readonly_cache
        )

    def test_default_command_and_args_airflow_version(self):
        docs = render_chart(
            show_only=["templates/workers/worker-deployment.yaml"],
        )

        assert jmespath.search("spec.template.spec.containers[0].command", docs[0]) is None
        assert jmespath.search("spec.template.spec.containers[0].args", docs[0]) == [
            "bash",
            "-c",
            "exec \\\nairflow celery worker",
        ]

    @pytest.mark.parametrize(
        ("workers_values", "expected"),
        [
            ({"celery": {"command": ["custom", "command"]}}, ["custom", "command"]),
            ({"celery": {"command": ["custom", "{{ .Release.Name }}"]}}, ["custom", "release-name"]),
        ],
    )
    def test_should_add_command(self, workers_values, expected):
        docs = render_chart(
            values={"workers": workers_values},
            show_only=["templates/workers/worker-deployment.yaml"],
        )

        assert expected == jmespath.search("spec.template.spec.containers[0].command", docs[0])

    @pytest.mark.parametrize(
        "workers_values",
        [
            {"celery": {"command": None}},
            {"celery": {"command": []}},
        ],
    )
    def test_should_not_add_command(self, workers_values):
        docs = render_chart(
            values={"workers": workers_values},
            show_only=["templates/workers/worker-deployment.yaml"],
        )

        assert jmespath.search("spec.template.spec.containers[0].command", docs[0]) is None

    @pytest.mark.parametrize(
        ("workers_values", "expected"),
        [
            ({"celery": {"args": None}}, None),
            ({"celery": {"args": []}}, None),
            ({"celery": {"args": ["custom", "args", "{{ .Release.Service }}"]}}, ["custom", "args", "Helm"]),
        ],
    )
    def test_should_add_args(self, workers_values, expected):
        docs = render_chart(
            values={"workers": workers_values},
            show_only=["templates/workers/worker-deployment.yaml"],
        )

        assert expected == jmespath.search("spec.template.spec.containers[0].args", docs[0])

    def test_dags_gitsync_sidecar_and_init_container(self):
        docs = render_chart(
            values={"dags": {"gitSync": {"enabled": True}}},
            show_only=["templates/workers/worker-deployment.yaml"],
        )

        assert "git-sync" in [c["name"] for c in jmespath.search("spec.template.spec.containers", docs[0])]
        assert "git-sync-init" in [
            c["name"] for c in jmespath.search("spec.template.spec.initContainers", docs[0])
        ]

    def test_dags_gitsync_with_persistence_no_sidecar_or_init_container(self):
        docs = render_chart(
            values={"dags": {"gitSync": {"enabled": True}, "persistence": {"enabled": True}}},
            show_only=["templates/workers/worker-deployment.yaml"],
        )

        # No gitsync sidecar or init container
        assert "git-sync" not in [
            c["name"] for c in jmespath.search("spec.template.spec.containers", docs[0])
        ]
        assert "git-sync-init" not in [
            c["name"] for c in jmespath.search("spec.template.spec.initContainers", docs[0])
        ]

    def test_persistence_volume_annotations(self):
        docs = render_chart(
            values={"workers": {"celery": {"persistence": {"annotations": {"foo": "bar"}}}}},
            show_only=["templates/workers/worker-deployment.yaml"],
        )
        assert jmespath.search("spec.volumeClaimTemplates[0].metadata.annotations", docs[0]) == {"foo": "bar"}

    def test_should_add_component_specific_annotations(self):
        docs = render_chart(
            values={
                "workers": {
                    "celery": {
                        "annotations": {"test_annotation": "test_annotation_value"},
                    }
                }
            },
            show_only=["templates/workers/worker-deployment.yaml"],
        )

        assert jmespath.search("metadata.annotations", docs[0]) == {
            "test_annotation": "test_annotation_value"
        }

    @pytest.mark.parametrize(
        ("globalScope", "localScope", "precedence"),
        [
            ({}, {}, "false"),
            ({}, {"celery": {"safeToEvict": True}}, "true"),
            ({}, {"celery": {"safeToEvict": False}}, "false"),
            (
                {},
                {
                    "celery": {
                        "safeToEvict": True,
                        "podAnnotations": {"cluster-autoscaler.kubernetes.io/safe-to-evict": "true"},
                    },
                },
                "true",
            ),
            (
                {},
                {
                    "celery": {
                        "safeToEvict": False,
                        "podAnnotations": {"cluster-autoscaler.kubernetes.io/safe-to-evict": "true"},
                    },
                },
                "true",
            ),
            (
                {},
                {
                    "celery": {
                        "safeToEvict": True,
                        "podAnnotations": {"cluster-autoscaler.kubernetes.io/safe-to-evict": "false"},
                    },
                },
                "false",
            ),
            (
                {},
                {
                    "celery": {
                        "safeToEvict": False,
                        "podAnnotations": {"cluster-autoscaler.kubernetes.io/safe-to-evict": "false"},
                    },
                },
                "false",
            ),
            (
                {"cluster-autoscaler.kubernetes.io/safe-to-evict": "true"},
                {"celery": {"safeToEvict": True}},
                "true",
            ),
            (
                {"cluster-autoscaler.kubernetes.io/safe-to-evict": "true"},
                {"celery": {"safeToEvict": False}},
                "false",
            ),
            (
                {"cluster-autoscaler.kubernetes.io/safe-to-evict": "false"},
                {"celery": {"safeToEvict": True}},
                "true",
            ),
            (
                {"cluster-autoscaler.kubernetes.io/safe-to-evict": "false"},
                {"celery": {"safeToEvict": False}},
                "false",
            ),
            (
                {"cluster-autoscaler.kubernetes.io/safe-to-evict": "true"},
                {
                    "celery": {
                        "safeToEvict": False,
                        "podAnnotations": {"cluster-autoscaler.kubernetes.io/safe-to-evict": "true"},
                    },
                },
                "true",
            ),
            (
                {"cluster-autoscaler.kubernetes.io/safe-to-evict": "true"},
                {
                    "celery": {
                        "safeToEvict": False,
                        "podAnnotations": {"cluster-autoscaler.kubernetes.io/safe-to-evict": "false"},
                    },
                },
                "false",
            ),
            (
                {"cluster-autoscaler.kubernetes.io/safe-to-evict": "false"},
                {
                    "celery": {
                        "safeToEvict": False,
                        "podAnnotations": {"cluster-autoscaler.kubernetes.io/safe-to-evict": "true"},
                    },
                },
                "true",
            ),
            (
                {"cluster-autoscaler.kubernetes.io/safe-to-evict": "false"},
                {
                    "celery": {
                        "safeToEvict": False,
                        "podAnnotations": {"cluster-autoscaler.kubernetes.io/safe-to-evict": "false"},
                    },
                },
                "false",
            ),
            (
                {"cluster-autoscaler.kubernetes.io/safe-to-evict": "true"},
                {
                    "celery": {
                        "safeToEvict": True,
                        "podAnnotations": {"cluster-autoscaler.kubernetes.io/safe-to-evict": "true"},
                    },
                },
                "true",
            ),
            (
                {"cluster-autoscaler.kubernetes.io/safe-to-evict": "true"},
                {
                    "celery": {
                        "safeToEvict": True,
                        "podAnnotations": {"cluster-autoscaler.kubernetes.io/safe-to-evict": "false"},
                    },
                },
                "false",
            ),
            (
                {"cluster-autoscaler.kubernetes.io/safe-to-evict": "false"},
                {
                    "celery": {
                        "safeToEvict": True,
                        "podAnnotations": {"cluster-autoscaler.kubernetes.io/safe-to-evict": "true"},
                    },
                },
                "true",
            ),
            (
                {"cluster-autoscaler.kubernetes.io/safe-to-evict": "false"},
                {
                    "celery": {
                        "safeToEvict": True,
                        "podAnnotations": {"cluster-autoscaler.kubernetes.io/safe-to-evict": "false"},
                    },
                },
                "false",
            ),
        ],
    )
    def test_safetoevict_annotations(self, globalScope, localScope, precedence):
        docs = render_chart(
            values={"airflowPodAnnotations": globalScope, "workers": localScope},
            show_only=["templates/workers/worker-deployment.yaml"],
        )
        assert (
            jmespath.search("spec.template.metadata.annotations", docs[0])[
                "cluster-autoscaler.kubernetes.io/safe-to-evict"
            ]
            == precedence
        )

    def test_should_add_extra_volume_claim_templates(self):
        docs = render_chart(
            values={
                "executor": "CeleryExecutor",
                "workers": {
                    "celery": {
                        "volumeClaimTemplates": [
                            {
                                "metadata": {"name": "test-volume-airflow-1"},
                                "spec": {
                                    "storageClassName": "storage-class-1",
                                    "accessModes": ["ReadWriteOnce"],
                                    "resources": {"requests": {"storage": "10Gi"}},
                                },
                            },
                            {
                                "metadata": {"name": "test-volume-airflow-2"},
                                "spec": {
                                    "storageClassName": "storage-class-2",
                                    "accessModes": ["ReadWriteOnce"],
                                    "resources": {"requests": {"storage": "20Gi"}},
                                },
                            },
                        ]
                    }
                },
            },
            show_only=["templates/workers/worker-deployment.yaml"],
        )

        # Skipping the first object as it is logs volume claim
        assert jmespath.search("spec.volumeClaimTemplates[1:]", docs[0]) == [
            {
                "metadata": {"name": "test-volume-airflow-1"},
                "spec": {
                    "storageClassName": "storage-class-1",
                    "accessModes": ["ReadWriteOnce"],
                    "resources": {"requests": {"storage": "10Gi"}},
                },
            },
            {
                "metadata": {"name": "test-volume-airflow-2"},
                "spec": {
                    "storageClassName": "storage-class-2",
                    "accessModes": ["ReadWriteOnce"],
                    "resources": {"requests": {"storage": "20Gi"}},
                },
            },
        ]

    def test_should_add_extra_volume_claim_templates_with_logs_persistence_enabled(self):
        """
        Test that custom volumeClaimTemplates are created even when logs.persistence.enabled is true.

        This test verifies the fix for the bug where custom volumeClaimTemplates were ignored
        when logs.persistence.enabled was true, because the volumeClaimTemplates section
        was only rendered in the else block that executed when logs.persistence.enabled was false.
        """
        docs = render_chart(
            values={
                "executor": "CeleryExecutor",
                "workers": {
                    "celery": {
                        "persistence": {"enabled": True},
                        "volumeClaimTemplates": [
                            {
                                "metadata": {"name": "data"},
                                "spec": {
                                    "storageClassName": "longhorn",
                                    "accessModes": ["ReadWriteOnce"],
                                    "resources": {"requests": {"storage": "10Gi"}},
                                },
                            },
                        ],
                    },
                },
                "logs": {
                    "persistence": {"enabled": True},  # This is the key: logs persistence enabled
                },
            },
            show_only=["templates/workers/worker-deployment.yaml"],
        )

        # Verify StatefulSet is created
        assert jmespath.search("kind", docs[0]) == "StatefulSet"

        # Verify logs volume is created as regular PVC (not as volumeClaimTemplate)
        volumes = jmespath.search("spec.template.spec.volumes", docs[0])
        logs_volume = next((v for v in volumes if v.get("name") == "logs"), None)
        assert logs_volume is not None
        assert "persistentVolumeClaim" in logs_volume
        assert logs_volume["persistentVolumeClaim"]["claimName"] == "release-name-logs"

        # Verify volumeClaimTemplates section exists (this was the bug - it was missing before)
        volume_claim_templates = jmespath.search("spec.volumeClaimTemplates", docs[0])
        assert volume_claim_templates is not None
        assert len(volume_claim_templates) > 0

        # Verify custom volumeClaimTemplate is present
        data_template = next(
            (t for t in volume_claim_templates if t.get("metadata", {}).get("name") == "data"),
            None,
        )
        assert data_template is not None
        assert data_template["spec"]["storageClassName"] == "longhorn"
        assert data_template["spec"]["accessModes"] == ["ReadWriteOnce"]
        assert data_template["spec"]["resources"]["requests"]["storage"] == "10Gi"

        # Verify logs is NOT in volumeClaimTemplates (it should be a regular PVC)
        logs_template = next(
            (t for t in volume_claim_templates if t.get("metadata", {}).get("name") == "logs"),
            None,
        )
        assert logs_template is None, (
            "Logs should not be in volumeClaimTemplates when logs.persistence.enabled is true"
        )

    @pytest.mark.parametrize(
        (
            "logs_persistence_enabled",
            "workers_persistence_enabled",
            "custom_templates",
            "should_have_volume_claim_templates",
        ),
        [
            # Test case 1: logs.persistence=false, workers.persistence=true, no custom templates
            # Should have volumeClaimTemplates with logs template
            (False, True, [], True),
            # Test case 2: logs.persistence=true, workers.persistence=true, custom templates provided
            # Should have volumeClaimTemplates with custom templates (this is the fix!)
            (
                True,
                True,
                [
                    {
                        "metadata": {"name": "data"},
                        "spec": {
                            "accessModes": ["ReadWriteOnce"],
                            "resources": {"requests": {"storage": "10Gi"}},
                        },
                    }
                ],
                True,
            ),
            # Test case 3: logs.persistence=true, workers.persistence=true, no custom templates
            # Should NOT have volumeClaimTemplates
            (True, True, [], False),
            # Test case 4: logs.persistence=false, workers.persistence=false (Deployment)
            # Should NOT have volumeClaimTemplates (Deployments don't support it)
            (
                False,
                False,
                [
                    {
                        "metadata": {"name": "data"},
                        "spec": {
                            "accessModes": ["ReadWriteOnce"],
                            "resources": {"requests": {"storage": "10Gi"}},
                        },
                    }
                ],
                False,
            ),
        ],
    )
    def test_volume_claim_templates_conditional_logic(
        self,
        logs_persistence_enabled,
        workers_persistence_enabled,
        custom_templates,
        should_have_volume_claim_templates,
    ):
        """
        Test the conditional logic for volumeClaimTemplates creation.

        This test verifies that volumeClaimTemplates are created correctly based on:
        - workers.celery.persistence.enabled (must be true for StatefulSet)
        - logs.persistence.enabled (affects whether logs is a template or regular PVC)
        - Custom volumeClaimTemplates provided (should always create section if provided)
        """
        docs = render_chart(
            values={
                "executor": "CeleryExecutor",
                "workers": {
                    "celery": {
                        "persistence": {"enabled": workers_persistence_enabled},
                        "volumeClaimTemplates": custom_templates,
                    },
                },
                "logs": {
                    "persistence": {"enabled": logs_persistence_enabled},
                },
            },
            show_only=["templates/workers/worker-deployment.yaml"],
        )

        volume_claim_templates = jmespath.search("spec.volumeClaimTemplates", docs[0])

        if should_have_volume_claim_templates:
            assert volume_claim_templates is not None
            assert len(volume_claim_templates) > 0

            # If logs.persistence is false, logs should be in volumeClaimTemplates
            if not logs_persistence_enabled:
                logs_template = next(
                    (t for t in volume_claim_templates if t.get("metadata", {}).get("name") == "logs"),
                    None,
                )
                assert logs_template is not None, (
                    "Logs should be in volumeClaimTemplates when logs.persistence.enabled is false"
                )

            # If custom templates provided, they should be in volumeClaimTemplates
            if custom_templates:
                for template in custom_templates:
                    template_name = template["metadata"]["name"]
                    found_template = next(
                        (
                            t
                            for t in volume_claim_templates
                            if t.get("metadata", {}).get("name") == template_name
                        ),
                        None,
                    )
                    assert found_template is not None, (
                        f"Custom template '{template_name}' should be in volumeClaimTemplates"
                    )
        else:
            assert volume_claim_templates is None or len(volume_claim_templates) == 0

    @pytest.mark.parametrize(
        ("globalScope", "localScope", "precedence"),
        [
            ({"scope": "global"}, {"celery": {"podAnnotations": {}}}, "global"),
            ({}, {"celery": {"podAnnotations": {"scope": "local"}}}, "local"),
            ({"scope": "global"}, {"celery": {"podAnnotations": {"scope": "local"}}}, "local"),
            ({}, {"celery": {}}, None),
        ],
    )
    def test_podannotations_precedence(self, globalScope, localScope, precedence):
        docs = render_chart(
            values={"airflowPodAnnotations": globalScope, "workers": localScope},
            show_only=["templates/workers/worker-deployment.yaml"],
        )
        if precedence:
            assert jmespath.search("spec.template.metadata.annotations", docs[0])["scope"] == precedence
        else:
            assert jmespath.search("spec.template.metadata.annotations.scope", docs[0]) is None

    def test_worker_template_storage_class_name(self):
        docs = render_chart(
            values={
                "workers": {
                    "celery": {"persistence": {"storageClassName": "{{ .Release.Name }}-storage-class"}}
                }
            },
            show_only=["templates/workers/worker-deployment.yaml"],
        )
        assert (
            jmespath.search("spec.volumeClaimTemplates[0].spec.storageClassName", docs[0])
            == "release-name-storage-class"
        )

    @pytest.mark.parametrize(
        ("workers_values", "expected"),
        [
            ({"celery": {"replicas": 2}}, 2),
            ({"celery": {"replicas": None}}, None),
        ],
    )
    def test_workers_replicas(self, workers_values, expected):
        docs = render_chart(
            values={"workers": workers_values},
            show_only=["templates/workers/worker-deployment.yaml"],
        )

        assert expected == jmespath.search("spec.replicas", docs[0])

    def test_template_storage_size(self):
        docs = render_chart(
            values={
                "workers": {"celery": {"persistence": {"size": "50Gi"}}},
                "logs": {"persistence": {"enabled": False}},
            },
            show_only=["templates/workers/worker-deployment.yaml"],
        )

        assert (
            jmespath.search("spec.volumeClaimTemplates[0].spec.resources.requests.storage", docs[0]) == "50Gi"
        )

    def test_init_container_volume_permissions_exist(self):
        docs = render_chart(
            values={
                "workers": {"celery": {"persistence": {"fixPermissions": True}}},
            },
            show_only=["templates/workers/worker-deployment.yaml"],
        )

        assert (
            len(jmespath.search("spec.template.spec.initContainers[?name=='volume-permissions']", docs[0]))
            == 1
        )

    def test_init_container_volume_permissions_not_exist(self):
        docs = render_chart(
            values={
                "workers": {"celery": {"persistence": {"fixPermissions": False}}},
            },
            show_only=["templates/workers/worker-deployment.yaml"],
        )

        assert (
            len(jmespath.search("spec.template.spec.initContainers[?name=='volume-permissions']", docs[0]))
            == 0
        )

    def test_pod_management_policy_default(self):
        docs = render_chart(show_only=["templates/workers/worker-deployment.yaml"])
        assert jmespath.search("spec.podManagementPolicy", docs[0]) is None

    @pytest.mark.parametrize(
        ("workers_values", "expected"),
        [
            ({"celery": {"podManagementPolicy": "Parallel"}}, "Parallel"),
            ({"celery": {"podManagementPolicy": "OrderedReady"}}, "OrderedReady"),
        ],
    )
    def test_pod_management_policy(self, workers_values, expected):
        docs = render_chart(
            values={"workers": workers_values}, show_only=["templates/workers/worker-deployment.yaml"]
        )

        assert jmespath.search("spec.podManagementPolicy", docs[0]) == expected

    def test_pod_management_policy_not_valid_value(self):
        with pytest.raises(HelmFailedError):
            render_chart(
                values={"workers": {"celery": {"podManagementPolicy": "Test"}}},
                show_only=["templates/workers/worker-deployment.yaml"],
            )

    def test_termination_grace_period(self):
        docs = render_chart(
            values={"workers": {"celery": {"terminationGracePeriodSeconds": 5}}},
            show_only=["templates/workers/worker-deployment.yaml"],
        )

        assert jmespath.search("spec.template.spec.terminationGracePeriodSeconds", docs[0]) == 5

    def test_overwrite_extra_ports(self):
        docs = render_chart(
            values={
                "workers": {"celery": {"extraPorts": [{"name": "test-extra-port", "containerPort": 10}]}}
            },
            show_only=["templates/workers/worker-deployment.yaml"],
        )

        assert jmespath.search("spec.template.spec.containers[0].ports[:-1]", docs[0]) == [
            {"name": "test-extra-port", "containerPort": 10}
        ]

    def test_worker_service_name_matches_service(self):
        docs = render_chart(
            values={"executor": "CeleryExecutor", "workers": {"celery": {"persistence": {"enabled": True}}}},
            show_only=["templates/workers/worker-deployment.yaml", "templates/workers/worker-service.yaml"],
        )

        assert jmespath.search("spec.serviceName", docs[0]) == jmespath.search("metadata.name", docs[1])

    def test_worker_subdomain_matches_service(self):
        docs = render_chart(
            values={"executor": "CeleryExecutor", "workers": {"celery": {"persistence": {"enabled": False}}}},
            show_only=["templates/workers/worker-deployment.yaml", "templates/workers/worker-service.yaml"],
        )

        assert jmespath.search("spec.template.spec.subdomain", docs[0]) == jmespath.search(
            "metadata.name", docs[1]
        )


class TestWorkerCeleryLogGroomer(LogGroomerTestBase):
    """Worker Celery groomer."""

    obj_name = "workers-celery"
    folder = "workers"

    @pytest.mark.parametrize(
        ("persistence_enabled", "log_groomer_enabled", "expect_log_groomer"),
        [
            # persistence default (true) + logGroomer default (true) -> renders
            (None, None, True),
            # persistence default (true) + logGroomer false -> no render
            (None, False, False),
            # persistence true + logGroomer default (true) -> renders
            (True, None, True),
            # persistence true + logGroomer true -> renders
            (True, True, True),
            # persistence true + logGroomer false -> no render
            (True, False, False),
            # persistence false + logGroomer default (true) -> renders
            (False, None, True),
            # persistence false + logGroomer true -> renders
            (False, True, True),
            # persistence false + logGroomer false -> no render
            (False, False, False),
        ],
    )
    def test_log_groomer_with_persistence_combinations(
        self, persistence_enabled, log_groomer_enabled, expect_log_groomer
    ):
        """Test log groomer sidecar rendering with various persistence and enabled combinations."""
        celery_values = {}
        if persistence_enabled is not None:
            celery_values["persistence"] = {"enabled": persistence_enabled}
        if log_groomer_enabled is not None:
            celery_values["logGroomerSidecar"] = {"enabled": log_groomer_enabled}

        docs = render_chart(
            values={
                "executor": "CeleryExecutor",
                "workers": {"celery": celery_values} if celery_values else {},
            },
            show_only=["templates/workers/worker-deployment.yaml"],
        )

        # Verify resource kind based on persistence
        expected_kind = "StatefulSet" if persistence_enabled is not False else "Deployment"
        assert jmespath.search("kind", docs[0]) == expected_kind

        # Verify log groomer presence
        containers = jmespath.search("spec.template.spec.containers", docs[0])
        container_names = [c["name"] for c in containers]

        if expect_log_groomer:
            assert "worker-log-groomer" in container_names
            assert len(containers) == 2
        else:
            assert "worker-log-groomer" not in container_names
            assert len(containers) == 1


class TestWorkerKedaAutoScaler:
    """Tests worker keda auto scaler."""

    def test_should_add_component_specific_labels(self):
        docs = render_chart(
            values={
                "executor": "CeleryExecutor",
                "workers": {
                    "celery": {
                        "keda": {"enabled": True},
                        "labels": {"test_label": "test_label_value"},
                    }
                },
            },
            show_only=["templates/workers/worker-kedaautoscaler.yaml"],
        )

        labels = jmespath.search("metadata.labels", docs[0])
        assert labels["test_label"] == "test_label_value"
        assert "key" not in labels

    def test_should_remove_replicas_field(self):
        docs = render_chart(
            values={
                "executor": "CeleryExecutor",
                "workers": {
                    "celery": {"keda": {"enabled": True}},
                },
            },
            show_only=["templates/workers/worker-deployment.yaml"],
        )

        assert "replicas" not in jmespath.search("spec", docs[0])

    def test_keda_query_default(self):
        docs = render_chart(
            values={
                "executor": "CeleryExecutor",
                "workers": {
                    "celery": {"keda": {"enabled": True}},
                },
            },
            show_only=["templates/workers/worker-kedaautoscaler.yaml"],
        )
        assert (
            jmespath.search("spec.triggers[0].metadata.query", docs[0])
            == "SELECT ceil(COUNT(*)::decimal / 16) FROM task_instance WHERE (state='running' OR state='queued') AND queue IN ('default')"
        )

    @pytest.mark.parametrize(
        "workers_values",
        [
            # workers.celery - custom static query
            {
                "celery": {
                    "keda": {
                        "enabled": True,
                        "query": "SELECT ceil(COUNT(*)::decimal / 32) FROM task_instance",
                    }
                }
            },
            # workers.celery - custom template query
            {
                "celery": {
                    "keda": {
                        "enabled": True,
                        "query": "SELECT ceil(COUNT(*)::decimal / {{ mul .Values.config.celery.worker_concurrency 2 }}) FROM task_instance",
                    }
                }
            },
        ],
    )
    def test_keda_query_overwrite(self, workers_values):
        docs = render_chart(
            values={
                "executor": "CeleryExecutor",
                "workers": workers_values,
            },
            show_only=["templates/workers/worker-kedaautoscaler.yaml"],
        )
        assert (
            jmespath.search("spec.triggers[0].metadata.query", docs[0])
            == "SELECT ceil(COUNT(*)::decimal / 32) FROM task_instance"
        )

    def test_mysql_db_backend_keda_worker(self):
        docs = render_chart(
            values={
                "data": {"metadataConnection": {"protocol": "mysql"}},
                "workers": {"celery": {"keda": {"enabled": True}}},
            },
            show_only=["templates/workers/worker-kedaautoscaler.yaml"],
        )
        assert jmespath.search("spec.triggers[0].metadata.queryValue", docs[0]) == "1"
        assert jmespath.search("spec.triggers[0].metadata.targetQueryValue", docs[0]) is None

        assert jmespath.search("spec.triggers[0].metadata.connectionStringFromEnv", docs[0]) == "KEDA_DB_CONN"
        assert jmespath.search("spec.triggers[0].metadata.connectionFromEnv", docs[0]) is None


class TestWorkerHPAAutoScaler:
    """Tests worker HPA auto scaler."""

    def test_should_be_disabled_on_keda_enabled(self):
        docs = render_chart(
            values={
                "executor": "CeleryExecutor",
                "workers": {"celery": {"keda": {"enabled": True}, "hpa": {"enabled": True}}},
            },
            show_only=[
                "templates/workers/worker-kedaautoscaler.yaml",
                "templates/workers/worker-hpa.yaml",
            ],
        )

        assert len(docs) == 1

    def test_should_add_component_specific_labels(self):
        docs = render_chart(
            values={
                "executor": "CeleryExecutor",
                "workers": {
                    "celery": {
                        "hpa": {"enabled": True},
                        "labels": {"test_label": "test_label_value"},
                    }
                },
            },
            show_only=["templates/workers/worker-hpa.yaml"],
        )

        labels = jmespath.search("metadata.labels", docs[0])
        assert labels["test_label"] == "test_label_value"
        assert "key" not in labels

    def test_should_remove_replicas_field(self):
        docs = render_chart(
            values={
                "executor": "CeleryExecutor",
                "workers": {
                    "celery": {"hpa": {"enabled": True}},
                },
            },
            show_only=["templates/workers/worker-deployment.yaml"],
        )
        assert "replicas" not in jmespath.search("spec", docs[0])

    def test_hpa_metrics_default(self):
        docs = render_chart(
            values={
                "executor": "CeleryExecutor",
                "workers": {"celery": {"hpa": {"enabled": True}}},
            },
            show_only=["templates/workers/worker-hpa.yaml"],
        )

        assert jmespath.search("spec.metrics", docs[0]) == [
            {
                "type": "Resource",
                "resource": {"name": "cpu", "target": {"type": "Utilization", "averageUtilization": 80}},
            }
        ]

    def test_hpa_metrics_override(self):
        docs = render_chart(
            values={
                "executor": "CeleryExecutor",
                "workers": {
                    "celery": {
                        "hpa": {
                            "enabled": True,
                            "metrics": [
                                {
                                    "type": "Pods",
                                    "pods": {
                                        "metric": {"name": "custom"},
                                        "target": {"type": "Utilization", "averageUtilization": 80},
                                    },
                                }
                            ],
                        }
                    }
                },
            },
            show_only=["templates/workers/worker-hpa.yaml"],
        )

        assert jmespath.search("spec.metrics", docs[0]) == [
            {
                "type": "Pods",
                "pods": {
                    "metric": {"name": "custom"},
                    "target": {"type": "Utilization", "averageUtilization": 80},
                },
            }
        ]


class TestWorkerNetworkPolicy:
    """Tests worker network policy."""

    def test_should_add_component_specific_labels(self):
        docs = render_chart(
            values={
                "networkPolicies": {"enabled": True},
                "executor": "CeleryExecutor",
                "workers": {
                    "celery": {"labels": {"test_label": "test_label_value"}},
                },
            },
            show_only=["templates/workers/worker-networkpolicy.yaml"],
        )

        labels = jmespath.search("metadata.labels", docs[0])
        assert labels["test_label"] == "test_label_value"
        assert "key" not in labels

    @pytest.mark.parametrize("executor", ["CeleryExecutor", "CeleryExecutor,KubernetesExecutor"])
    def test_should_allow_api_server_to_read_worker_logs(self, executor):
        docs = render_chart(
            values={
                "networkPolicies": {"enabled": True},
                "executor": executor,
            },
            show_only=["templates/workers/worker-networkpolicy.yaml"],
        )

        assert (
            jmespath.search("spec.ingress[0].from[0].podSelector.matchLabels.component", docs[0])
            == "api-server"
        )


class TestWorkerService:
    """Tests worker service."""

    def test_should_add_component_specific_labels(self):
        docs = render_chart(
            values={
                "executor": "CeleryExecutor",
                "workers": {
                    "celery": {"labels": {"test_label": "test_label_value"}},
                },
            },
            show_only=["templates/workers/worker-service.yaml"],
        )

        labels = jmespath.search("metadata.labels", docs[0])
        assert labels["test_label"] == "test_label_value"
        assert "key" not in labels

    def test_ip_family_policy(self):
        docs = render_chart(
            values={
                "executor": "CeleryExecutor",
                "ipFamilyPolicy": "PreferDualStack",
                "ipFamilies": ["IPv4", "IPv6"],
            },
            show_only=["templates/workers/worker-service.yaml"],
        )

        assert jmespath.search("spec.ipFamilyPolicy", docs[0]) == "PreferDualStack"
        assert jmespath.search("spec.ipFamilies", docs[0]) == ["IPv4", "IPv6"]

    def test_ip_family_policy_not_set_by_default(self):
        docs = render_chart(
            values={"executor": "CeleryExecutor"},
            show_only=["templates/workers/worker-service.yaml"],
        )

        assert jmespath.search("spec.ipFamilyPolicy", docs[0]) is None
        assert jmespath.search("spec.ipFamilies", docs[0]) is None

    def test_selector_excludes_kubernetes_executor_pods(self):
        docs = render_chart(
            values={"executor": "KubernetesExecutor,CeleryExecutor"},
            show_only=[
                "templates/configmaps/configmap.yaml",
                "templates/workers/worker-deployment.yaml",
                "templates/workers/worker-service.yaml",
            ],
        )

        configmap, worker, service = docs
        selector = jmespath.search("spec.selector", service).items()
        celery_pod_labels = jmespath.search("spec.template.metadata.labels", worker).items()
        pod_template = yaml.safe_load(jmespath.search('data."pod_template_file.yaml"', configmap))
        kubernetes_pod_labels = jmespath.search("metadata.labels", pod_template).items()

        assert selector <= celery_pod_labels
        assert not selector <= kubernetes_pod_labels


class TestWorkerCeleryServiceAccount:
    def test_should_not_create_service_account_when_disabled(self):
        docs = render_chart(
            values={"workers": {"celery": {"serviceAccount": {"create": False}}}},
            show_only=["templates/workers/worker-serviceaccount.yaml"],
        )

        assert len(docs) == 0

    def test_should_create_service_account_by_default(self):
        docs = render_chart(
            show_only=["templates/workers/worker-serviceaccount.yaml"],
        )

        assert len(docs) == 1

    def test_should_not_create_service_account_for_local_executor(self):
        docs = render_chart(
            values={
                "executor": "LocalExecutor",
                "workers": {"celery": {"serviceAccount": {"create": True}}},
            },
            show_only=["templates/workers/worker-serviceaccount.yaml"],
        )

        assert len(docs) == 0

    @pytest.mark.parametrize(
        "executor",
        [
            "CeleryExecutor",
            "CeleryExecutor,KubernetesExecutor",
        ],
    )
    def test_should_create_service_account_for_specific_executors(self, executor):
        docs = render_chart(
            values={
                "executor": executor,
                "workers": {"celery": {"serviceAccount": {"create": True}}},
            },
            show_only=["templates/workers/worker-serviceaccount.yaml"],
        )

        assert len(docs) == 1
        assert jmespath.search("kind", docs[0]) == "ServiceAccount"

    def test_automount_service_account_token_true(self):
        docs = render_chart(
            values={"workers": {"celery": {"serviceAccount": {"create": True}}}},
            show_only=["templates/workers/worker-serviceaccount.yaml"],
        )
        assert jmespath.search("automountServiceAccountToken", docs[0]) is True

    def test_automount_service_account_token_false(self):
        docs = render_chart(
            values={
                "workers": {
                    "celery": {"serviceAccount": {"create": True, "automountServiceAccountToken": False}}
                }
            },
            show_only=["templates/workers/worker-serviceaccount.yaml"],
        )

        assert jmespath.search("automountServiceAccountToken", docs[0]) is False

    def test_overwrite_name(self):
        docs = render_chart(
            values={"workers": {"celery": {"serviceAccount": {"create": True, "name": "test"}}}},
            show_only=["templates/workers/worker-serviceaccount.yaml"],
        )

        assert jmespath.search("metadata.name", docs[0]) == "test"

    def test_should_add_component_specific_labels(self):
        docs = render_chart(
            values={
                "executor": "CeleryExecutor",
                "workers": {
                    "celery": {
                        "serviceAccount": {"create": True},
                        "labels": {"test_label": "test_label_value"},
                    },
                },
            },
            show_only=["templates/workers/worker-serviceaccount.yaml"],
        )

        labels = jmespath.search("metadata.labels", docs[0])
        assert labels["test_label"] == "test_label_value"
        assert "key" not in labels


class TestWorkerKubernetesServiceAccount:
    def test_should_not_create_service_account_by_default(self):
        docs = render_chart(
            show_only=["templates/workers/worker-kubernetes-serviceaccount.yaml"],
        )

        assert len(docs) == 0

    def test_should_not_create_service_account_when_disabled(self):
        docs = render_chart(
            values={"workers": {"kubernetes": {"serviceAccount": {"create": False}}}},
            show_only=["templates/workers/worker-kubernetes-serviceaccount.yaml"],
        )

        assert len(docs) == 0

    def test_should_create_service_account_when_enabled(self):
        docs = render_chart(
            values={
                "executor": "KubernetesExecutor",
                "workers": {"kubernetes": {"serviceAccount": {"create": True}}},
            },
            show_only=["templates/workers/worker-kubernetes-serviceaccount.yaml"],
        )

        assert len(docs) == 1

    def test_should_not_create_legacy_service_account_when_k8s_service_account_disabled(self):
        docs = render_chart(
            values={
                "executor": "KubernetesExecutor",
                "workers": {
                    "kubernetes": {
                        "serviceAccount": {
                            "create": False,
                            "name": "airflow",
                        }
                    }
                },
            },
            show_only=["templates/workers/worker-serviceaccount.yaml"],
        )

        assert len(docs) == 0

    @pytest.mark.parametrize(
        "executor",
        [
            "CeleryExecutor",
            "LocalExecutor",
            "LocalExecutor,CeleryExecutor",
        ],
    )
    def test_should_not_create_service_account_non_k8s_executors(self, executor):
        docs = render_chart(
            values={"executor": executor, "workers": {"kubernetes": {"serviceAccount": {"create": True}}}},
            show_only=["templates/workers/worker-kubernetes-serviceaccount.yaml"],
        )

        assert len(docs) == 0

    @pytest.mark.parametrize(
        "executor",
        [
            "CeleryExecutor,KubernetesExecutor",
            "KubernetesExecutor",
        ],
    )
    def test_should_create_service_account_when_k8s_executors(self, executor):
        docs = render_chart(
            values={"executor": executor, "workers": {"kubernetes": {"serviceAccount": {"create": True}}}},
            show_only=["templates/workers/worker-kubernetes-serviceaccount.yaml"],
        )

        assert len(docs) == 1

    @pytest.mark.parametrize(
        "workers_values",
        [
            {"kubernetes": {"serviceAccount": {"create": True}}},
            {"kubernetes": {"serviceAccount": {"create": True, "automountServiceAccountToken": True}}},
        ],
    )
    def test_automount_service_account_token_true(self, workers_values):
        docs = render_chart(
            values={"executor": "KubernetesExecutor", "workers": workers_values},
            show_only=["templates/workers/worker-kubernetes-serviceaccount.yaml"],
        )
        assert jmespath.search("automountServiceAccountToken", docs[0]) is True

    def test_automount_service_account_token_false(self):
        docs = render_chart(
            values={
                "executor": "KubernetesExecutor",
                "workers": {
                    "kubernetes": {"serviceAccount": {"create": True, "automountServiceAccountToken": False}}
                },
            },
            show_only=["templates/workers/worker-kubernetes-serviceaccount.yaml"],
        )

        assert jmespath.search("automountServiceAccountToken", docs[0]) is False

    def test_default_name(self):
        docs = render_chart(
            name="test",
            values={
                "executor": "KubernetesExecutor",
                "workers": {"kubernetes": {"serviceAccount": {"create": True}}},
            },
            show_only=["templates/workers/worker-kubernetes-serviceaccount.yaml"],
        )

        assert jmespath.search("metadata.name", docs[0]) == "test-airflow-worker-kubernetes"

    def test_overwrite_name(self):
        docs = render_chart(
            values={
                "executor": "KubernetesExecutor",
                "workers": {"kubernetes": {"serviceAccount": {"create": True, "name": "test"}}},
            },
            show_only=["templates/workers/worker-kubernetes-serviceaccount.yaml"],
        )

        assert jmespath.search("metadata.name", docs[0]) == "test"

    def test_should_add_component_specific_labels(self):
        docs = render_chart(
            values={
                "executor": "KubernetesExecutor",
                "workers": {
                    "kubernetes": {
                        "serviceAccount": {"create": True},
                        "labels": {"test_label": "test_label_value"},
                    },
                },
            },
            show_only=["templates/workers/worker-kubernetes-serviceaccount.yaml"],
        )

        labels = jmespath.search("metadata.labels", docs[0])
        assert labels["test_label"] == "test_label_value"
        assert "key" not in labels
