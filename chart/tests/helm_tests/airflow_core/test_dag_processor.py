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

import subprocess
from tempfile import NamedTemporaryFile

import jmespath
import pytest
import yaml
from chart_utils.helm_template_generator import CHART_DIR, HelmFailedError, render_chart
from chart_utils.log_groomer import LogGroomerTestBase

BUNDLE_CONFIG_ENV = "AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST"


def render_notes(values: dict) -> str:
    """Render NOTES.txt, which ``helm template`` skips, through a client-side dry-run install."""
    with NamedTemporaryFile(mode="w", suffix=".yaml") as values_file:
        yaml.dump(values, values_file)
        values_file.flush()
        result = subprocess.run(
            [
                "helm",
                "install",
                "release-name",
                str(CHART_DIR),
                "--dry-run=client",
                "--values",
                values_file.name,
            ],
            check=True,
            capture_output=True,
            text=True,
            cwd=CHART_DIR,
        )
    return result.stdout.split("\nNOTES:\n", 1)[1]


class TestDagProcessor:
    """Tests DAG processor."""

    @pytest.mark.parametrize("mount_config_as_dir", [False, True])
    def test_api_processor_provisions_one_rotating_session_per_pod(self, mount_config_as_dir):
        [deployment] = render_chart(
            values={
                "airflowVersion": "3.5.0",
                "mountConfigAsDir": mount_config_as_dir,
                "dagProcessor": {"replicas": 2, "tokenProvisioner": {"validForSeconds": 90}},
                "jwtSecretName": "api-signing-key",
                "secret": [{"envName": "GLOBAL_DB_PASSWORD", "secretName": "database"}],
                "extraEnv": '- name: AIRFLOW__CORE__LOAD_EXAMPLES\n  value: "True"',
                "extraEnvFrom": "- secretRef: {name: global-creds}",
            },
            show_only=["templates/dag-processor/dag-processor-deployment.yaml"],
        )
        spec = deployment["spec"]
        pod = spec["template"]["spec"]
        assert "checksum/jwt-secret" not in spec["template"]["metadata"]["annotations"]
        assert spec["replicas"] == 2
        assert "rollingUpdate" in spec["strategy"]
        [signer] = pod["initContainers"]
        assert signer["name"] == "provision-dag-processor-token"
        assert signer["restartPolicy"] == "Always"
        assert signer["args"][-3:] == ["--valid-for", "90", "--rotate"]
        assert signer["startupProbe"]["exec"]["command"] == ["test", "-s", signer["args"][2]]
        signer_env = {var["name"]: var for var in signer["env"]}
        assert (
            signer_env["AIRFLOW__API_AUTH__JWT_SECRET"]["valueFrom"]["secretKeyRef"]["name"]
            == "api-signing-key"
        )
        assert {"AIRFLOW__DATABASE__SQL_ALCHEMY_CONN", "GLOBAL_DB_PASSWORD"}.isdisjoint(signer_env)
        assert "envFrom" not in signer
        assert signer_env["AIRFLOW__CORE__LOAD_EXAMPLES"]["value"] == "True"
        assert {"name": "processor-session", "emptyDir": {"medium": "Memory"}} in pod["volumes"]
        processor = next(container for container in pod["containers"] if container["name"] == "dag-processor")
        env = {var["name"]: var for var in processor["env"]}
        assert env["AIRFLOW__CORE__LOAD_EXAMPLES"]["value"] == "True"
        assert env["AIRFLOW__DAG_PROCESSOR__EXECUTION_API_TOKEN_FILE"]["value"] == signer["args"][2]
        assert env["CONNECTION_CHECK_MAX_COUNT"]["value"] == "0"
        assert {
            "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN",
            "AIRFLOW_CONN_AIRFLOW_DB",
            "AIRFLOW__API_AUTH__JWT_SECRET",
            "AIRFLOW__CORE__FERNET_KEY",
            "AIRFLOW__API__SECRET_KEY",
            "GLOBAL_DB_PASSWORD",
        }.isdisjoint(env)
        assert "envFrom" not in processor
        assert {
            "name": "processor-session",
            "mountPath": "/var/run/airflow/dag-processor",
            "readOnly": True,
        } in processor["volumeMounts"]
        assert processor["readinessProbe"]["exec"]["command"][-1] == "--check-ready"
        assert "dag-processor --check-health" in processor["livenessProbe"]["exec"]["command"][-1]

    def test_external_per_pod_token(self):
        [deployment] = render_chart(
            values={
                "airflowVersion": "3.5.0",
                "dagProcessor": {"tokenProvisioner": {"enabled": False}},
                "config": {"dag_processor": {"execution_api_token_file": "/identity/processor.jwt"}},
            },
            show_only=["templates/dag-processor/dag-processor-deployment.yaml"],
        )
        pod = deployment["spec"]["template"]["spec"]
        assert not pod.get("initContainers")
        assert not any(volume["name"] == "processor-session" for volume in pod["volumes"])
        assert "checksum/jwt-secret" not in deployment["spec"]["template"]["metadata"]["annotations"]

    def test_rolls_provisioner_with_api_server_on_jwt_key_change(self):
        checksums = []
        for secret in ("first-signing-key", "next-signing-key"):
            deployments = render_chart(
                values={"airflowVersion": "3.5.0", "jwtSecret": secret},
                show_only=[
                    "templates/api-server/api-server-deployment.yaml",
                    "templates/dag-processor/dag-processor-deployment.yaml",
                ],
            )
            api_checksum, processor_checksum = (
                deployment["spec"]["template"]["metadata"]["annotations"]["checksum/jwt-secret"]
                for deployment in deployments
            )
            assert processor_checksum == api_checksum
            checksums.append(processor_checksum)
        assert checksums[0] != checksums[1]

    @pytest.mark.parametrize("image", [None, "custom-signer:3.5.0"])
    def test_provisioner_uses_trusted_image(self, image):
        [deployment] = render_chart(
            values={
                "airflowVersion": "3.5.0",
                "defaultAirflowTag": "3.5.0",
                "images": {"useDefaultImageForMigration": True, "airflow": {"repository": "custom-runtime"}},
                "dagProcessor": {"tokenProvisioner": {"image": image}},
            },
            show_only=["templates/dag-processor/dag-processor-deployment.yaml"],
        )
        pod = deployment["spec"]["template"]["spec"]
        assert pod["initContainers"][0]["image"] == (image or "apache/airflow:3.5.0")
        assert pod["containers"][0]["image"] == "custom-runtime:3.5.0"

    def test_external_issuer_requires_token_path(self):
        with pytest.raises(HelmFailedError, match="Set config.dag_processor.execution_api_token_file"):
            render_chart(
                values={"airflowVersion": "3.5.0", "dagProcessor": {"tokenProvisioner": {"enabled": False}}},
                show_only=["templates/dag-processor/dag-processor-deployment.yaml"],
            )

    def test_processor_only_release_requires_jwt_secret_name(self):
        values = {"airflowVersion": "3.5.0", "apiServer": {"enabled": False}}
        with pytest.raises(HelmFailedError, match="Set jwtSecretName"):
            render_chart(values=values, show_only=["templates/dag-processor/dag-processor-deployment.yaml"])

        docs = render_chart(
            values={**values, "jwtSecretName": "trusted-jwt"},
            show_only=["templates/dag-processor/dag-processor-deployment.yaml"],
        )
        [signer] = jmespath.search("spec.template.spec.initContainers", docs[0])
        assert {
            "name": "AIRFLOW__API_AUTH__JWT_SECRET",
            "valueFrom": {"secretKeyRef": {"name": "trusted-jwt", "key": "jwt-secret"}},
        } in signer["env"]

    def test_processor_only_release_uses_private_key(self):
        private_key_mount = {"name": "signing-key", "mountPath": "/run/signing", "readOnly": True}
        [deployment] = render_chart(
            values={
                "airflowVersion": "3.5.0",
                "apiServer": {"enabled": False},
                "enableBuiltInSecretEnvVars": {"AIRFLOW__API_AUTH__JWT_SECRET": False},
                "config": {"api_auth": {"jwt_private_key_path": "/run/signing/key.pem"}},
                "dagProcessor": {
                    "extraVolumes": [{"name": "signing-key", "secret": {"secretName": "issuer-key"}}],
                    "tokenProvisioner": {"volumeMounts": [private_key_mount]},
                },
            },
            show_only=["templates/dag-processor/dag-processor-deployment.yaml"],
        )
        pod = deployment["spec"]["template"]["spec"]
        [signer] = pod["initContainers"]
        assert private_key_mount in signer["volumeMounts"]
        assert all(private_key_mount not in container["volumeMounts"] for container in pod["containers"])
        assert "AIRFLOW__API_AUTH__JWT_SECRET" not in {var["name"] for var in signer["env"]}
        assert "checksum/jwt-secret" not in deployment["spec"]["template"]["metadata"]["annotations"]

    @pytest.mark.parametrize(
        "global_values",
        [
            {"env": [{"name": BUNDLE_CONFIG_ENV, "value": "[]"}]},
            {"secret": [{"envName": BUNDLE_CONFIG_ENV, "secretName": "bundles"}]},
            {"extraEnv": f"- name: {BUNDLE_CONFIG_ENV}\n  value: '[]'"},
        ],
        ids=["env", "secret", "extraEnv"],
    )
    @pytest.mark.parametrize(
        ("processor_env", "signer_env", "signer_enabled", "fails"),
        [
            pytest.param(False, False, True, True, id="not_mirrored"),
            pytest.param(True, False, True, True, id="only_processor"),
            pytest.param(True, True, True, False, id="processor_and_signer"),
            pytest.param(True, False, False, False, id="processor_with_external_issuer"),
        ],
    )
    def test_global_bundle_config_must_reach_processor_and_provisioner(
        self, global_values, processor_env, signer_env, signer_enabled, fails
    ):
        mirrored = [{"name": BUNDLE_CONFIG_ENV, "value": "[]"}]
        values = {
            "airflowVersion": "3.5.0",
            "jwtSecretName": "issuer-key",
            "config": {"dag_processor": {"execution_api_token_file": "/identity/processor.jwt"}},
            "dagProcessor": {
                "env": mirrored if processor_env else [],
                "tokenProvisioner": {"enabled": signer_enabled, "env": mirrored if signer_env else []},
            },
            **global_values,
        }
        show_only = ["templates/dag-processor/dag-processor-deployment.yaml"]
        if fails:
            with pytest.raises(
                HelmFailedError, match=f"{BUNDLE_CONFIG_ENV} is set in env, secret or extraEnv"
            ):
                render_chart(values=values, show_only=show_only)
        else:
            assert render_chart(values=values, show_only=show_only)

    @pytest.mark.parametrize(
        ("signer_values", "fails"),
        [
            pytest.param({}, True, id="not_mirrored"),
            pytest.param(
                {"env": [{"name": "AIRFLOW__API_AUTH__JWT_ISSUER", "value": "me"}]}, False, id="mirrored"
            ),
            pytest.param({"enabled": False}, False, id="external_issuer"),
        ],
    )
    def test_global_signing_settings_must_reach_provisioner(self, signer_values, fails):
        values = {
            "airflowVersion": "3.5.0",
            "jwtSecretName": "issuer-key",
            "config": {"dag_processor": {"execution_api_token_file": "/identity/processor.jwt"}},
            "extraEnv": "- name: AIRFLOW__API_AUTH__JWT_ISSUER\n  value: me",
            "dagProcessor": {"tokenProvisioner": signer_values},
        }
        show_only = ["templates/dag-processor/dag-processor-deployment.yaml"]
        if fails:
            with pytest.raises(HelmFailedError, match="AIRFLOW__API_AUTH__JWT_ISSUER is set in env"):
                render_chart(values=values, show_only=show_only)
        else:
            assert render_chart(values=values, show_only=show_only)

    @pytest.mark.parametrize(
        ("airflow_version", "warned"), [("3.5.0", True), ("3.4.0", False)], ids=["api", "database"]
    )
    def test_notes_list_global_settings_the_processor_does_not_receive(self, airflow_version, warned):
        notes = render_notes(
            {
                "airflowVersion": airflow_version,
                "jwtSecretName": "issuer-key",
                "env": [
                    {"name": "AIRFLOW__CORE__PARALLELISM", "value": "64"},
                    {"name": "AIRFLOW__DATABASE__SQL_ALCHEMY_POOL_SIZE", "value": "5"},
                    {"name": "AIRFLOW__LOGGING__REMOTE_LOGGING", "value": "True"},
                    {"name": "AIRFLOW__CORE__LOAD_EXAMPLES", "value": "False"},
                ],
                "secret": [{"envName": "AIRFLOW__SECRETS__BACKEND_KWARGS", "secretName": "backend"}],
                "dagProcessor": {"env": [{"name": "AIRFLOW__LOGGING__REMOTE_LOGGING", "value": "True"}]},
            }
        )
        expected = (
            "Settings it does not receive: AIRFLOW__CORE__PARALLELISM, AIRFLOW__SECRETS__BACKEND_KWARGS\n"
        )
        assert (expected in notes) == warned
        assert ("the Dag processor does not receive the global env" in notes) == warned

    @pytest.mark.parametrize(
        "global_values",
        [
            {"extraEnvFrom": "- secretRef: {name: global-creds}"},
            {"volumeMounts": [{"name": "x", "mountPath": "/x"}]},
        ],
        ids=["extraEnvFrom", "volumeMounts"],
    )
    def test_notes_warn_about_global_sources_without_names(self, global_values):
        notes = render_notes({"airflowVersion": "3.5.0", "jwtSecretName": "issuer-key", **global_values})
        assert "the Dag processor does not receive the global env" in notes
        assert "Settings it does not receive" not in notes

    def test_enabled_by_airflow_version(self):
        """Tests that Dag Processor is enabled by default with Airflow 3"""
        docs = render_chart(
            show_only=["templates/dag-processor/dag-processor-deployment.yaml"],
        )

        assert len(docs) == 1

    @pytest.mark.parametrize("enabled", [False, True])
    def test_enabled_explicit(self, enabled):
        """Tests that Dag Processor can be enabled/disabled regardless of version"""
        docs = render_chart(
            values={"dagProcessor": {"enabled": enabled}},
            show_only=["templates/dag-processor/dag-processor-deployment.yaml"],
        )

        if enabled:
            assert len(docs) == 1
        else:
            assert len(docs) == 0

    def test_can_be_disabled(self):
        """Standalone Dag Processor is disabled by default."""
        docs = render_chart(
            values={"dagProcessor": {"enabled": False}},
            show_only=["templates/dag-processor/dag-processor-deployment.yaml"],
        )

        assert len(docs) == 0

    def test_disable_wait_for_migration(self):
        docs = render_chart(
            values={"dagProcessor": {"waitForMigrations": {"enabled": False}}},
            show_only=["templates/dag-processor/dag-processor-deployment.yaml"],
        )
        actual = jmespath.search(
            "spec.template.spec.initContainers[?name=='wait-for-airflow-migrations']", docs[0]
        )
        assert actual is None

    def test_wait_for_migration_security_contexts_are_configurable(self):
        docs = render_chart(
            values={
                "dagProcessor": {
                    "waitForMigrations": {
                        "enabled": True,
                        "securityContexts": {
                            "container": {
                                "allowPrivilegeEscalation": False,
                                "readOnlyRootFilesystem": True,
                            },
                        },
                    },
                },
            },
            show_only=["templates/dag-processor/dag-processor-deployment.yaml"],
        )

        assert jmespath.search("spec.template.spec.initContainers[0].securityContext", docs[0]) == {
            "allowPrivilegeEscalation": False,
            "readOnlyRootFilesystem": True,
        }

    def test_should_add_extra_containers(self):
        docs = render_chart(
            values={
                "dagProcessor": {
                    "extraContainers": [
                        {"name": "{{ .Chart.Name }}", "image": "test-registry/test-repo:test-tag"}
                    ],
                },
            },
            show_only=["templates/dag-processor/dag-processor-deployment.yaml"],
        )

        assert jmespath.search("spec.template.spec.containers[-1]", docs[0]) == {
            "name": "airflow",
            "image": "test-registry/test-repo:test-tag",
        }

    def test_should_template_extra_containers(self):
        docs = render_chart(
            values={
                "dagProcessor": {
                    "extraContainers": [{"name": "{{ .Release.Name }}-test-container"}],
                },
            },
            show_only=["templates/dag-processor/dag-processor-deployment.yaml"],
        )

        assert jmespath.search("spec.template.spec.containers[-1]", docs[0]) == {
            "name": "release-name-test-container"
        }

    def test_should_add_extra_init_containers(self):
        docs = render_chart(
            values={
                "dagProcessor": {
                    "extraInitContainers": [
                        {"name": "test-init-container", "image": "test-registry/test-repo:test-tag"}
                    ],
                },
            },
            show_only=["templates/dag-processor/dag-processor-deployment.yaml"],
        )

        assert jmespath.search("spec.template.spec.initContainers[-1]", docs[0]) == {
            "name": "test-init-container",
            "image": "test-registry/test-repo:test-tag",
        }

    def test_should_template_extra_init_containers(self):
        docs = render_chart(
            values={
                "dagProcessor": {
                    "extraInitContainers": [{"name": "{{ .Release.Name }}-test-init-container"}],
                },
            },
            show_only=["templates/dag-processor/dag-processor-deployment.yaml"],
        )

        assert jmespath.search("spec.template.spec.initContainers[-1]", docs[0]) == {
            "name": "release-name-test-init-container"
        }

    def test_should_add_extra_volume_and_extra_volume_mount(self):
        docs = render_chart(
            values={
                "dagProcessor": {
                    "extraVolumes": [{"name": "test-volume-{{ .Chart.Name }}", "emptyDir": {}}],
                    "extraVolumeMounts": [
                        {"name": "test-volume-{{ .Chart.Name }}", "mountPath": "/opt/test"}
                    ],
                },
            },
            show_only=["templates/dag-processor/dag-processor-deployment.yaml"],
        )

        assert jmespath.search("spec.template.spec.volumes[1].name", docs[0]) == "test-volume-airflow"
        assert (
            jmespath.search("spec.template.spec.containers[0].volumeMounts[0].name", docs[0])
            == "test-volume-airflow"
        )
        assert (
            jmespath.search("spec.template.spec.initContainers[0].volumeMounts[0].name", docs[0])
            == "test-volume-airflow"
        )

    def test_should_add_global_volume_and_global_volume_mount(self):
        docs = render_chart(
            values={
                "volumes": [{"name": "test-volume", "emptyDir": {}}],
                "volumeMounts": [{"name": "test-volume", "mountPath": "/opt/test"}],
            },
            show_only=["templates/dag-processor/dag-processor-deployment.yaml"],
        )

        assert jmespath.search("spec.template.spec.volumes[1].name", docs[0]) == "test-volume"
        assert (
            jmespath.search("spec.template.spec.containers[0].volumeMounts[0].name", docs[0]) == "test-volume"
        )
        assert (
            jmespath.search("spec.template.spec.initContainers[0].volumeMounts[0].name", docs[0])
            == "test-volume"
        )

    def test_should_add_extraEnvs(self):
        docs = render_chart(
            values={
                "dagProcessor": {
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
                },
            },
            show_only=["templates/dag-processor/dag-processor-deployment.yaml"],
        )

        assert {"name": "TEST_ENV_1", "value": "test_env_1"} in jmespath.search(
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

    def test_should_add_extraEnvs_to_wait_for_migration_container(self):
        docs = render_chart(
            values={
                "dagProcessor": {
                    "waitForMigrations": {
                        "env": [{"name": "TEST_ENV_1", "value": "test_env_1"}],
                    },
                }
            },
            show_only=["templates/dag-processor/dag-processor-deployment.yaml"],
        )

        assert {"name": "TEST_ENV_1", "value": "test_env_1"} in jmespath.search(
            "spec.template.spec.initContainers[0].env", docs[0]
        )

    def test_scheduler_name(self):
        docs = render_chart(
            values={"schedulerName": "airflow-scheduler"},
            show_only=["templates/dag-processor/dag-processor-deployment.yaml"],
        )

        assert (
            jmespath.search(
                "spec.template.spec.schedulerName",
                docs[0],
            )
            == "airflow-scheduler"
        )

    def test_should_create_valid_affinity_tolerations_and_node_selector(self):
        docs = render_chart(
            values={
                "dagProcessor": {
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
                    "tolerations": [
                        {"key": "dynamic-pods", "operator": "Equal", "value": "true", "effect": "NoSchedule"}
                    ],
                    "nodeSelector": {"diskType": "ssd"},
                },
            },
            show_only=["templates/dag-processor/dag-processor-deployment.yaml"],
        )

        assert jmespath.search("kind", docs[0]) == "Deployment"
        assert (
            jmespath.search(
                "spec.template.spec.affinity.nodeAffinity."
                "requiredDuringSchedulingIgnoredDuringExecution."
                "nodeSelectorTerms[0]."
                "matchExpressions[0]."
                "key",
                docs[0],
            )
            == "foo"
        )
        assert (
            jmespath.search(
                "spec.template.spec.nodeSelector.diskType",
                docs[0],
            )
            == "ssd"
        )
        assert (
            jmespath.search(
                "spec.template.spec.tolerations[0].key",
                docs[0],
            )
            == "dynamic-pods"
        )

    def test_affinity_tolerations_topology_spread_constraints_and_node_selector_precedence(self):
        """When given both global and triggerer affinity etc, triggerer affinity etc is used."""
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
        expected_topology_spread_constraints = {
            "maxSkew": 1,
            "topologyKey": "foo",
            "whenUnsatisfiable": "ScheduleAnyway",
            "labelSelector": {"matchLabels": {"tier": "airflow"}},
        }
        docs = render_chart(
            values={
                "dagProcessor": {
                    "affinity": expected_affinity,
                    "tolerations": [
                        {"key": "dynamic-pods", "operator": "Equal", "value": "true", "effect": "NoSchedule"}
                    ],
                    "topologySpreadConstraints": [expected_topology_spread_constraints],
                    "nodeSelector": {"type": "ssd"},
                },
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
                "tolerations": [
                    {"key": "not-me", "operator": "Equal", "value": "true", "effect": "NoSchedule"}
                ],
                "topologySpreadConstraints": [
                    {
                        "maxSkew": 1,
                        "topologyKey": "not-me",
                        "whenUnsatisfiable": "ScheduleAnyway",
                        "labelSelector": {"matchLabels": {"tier": "airflow"}},
                    }
                ],
                "nodeSelector": {"type": "not-me"},
            },
            show_only=["templates/dag-processor/dag-processor-deployment.yaml"],
        )

        assert expected_affinity == jmespath.search("spec.template.spec.affinity", docs[0])
        assert (
            jmespath.search(
                "spec.template.spec.nodeSelector.type",
                docs[0],
            )
            == "ssd"
        )
        tolerations = jmespath.search("spec.template.spec.tolerations", docs[0])
        assert len(tolerations) == 1
        assert tolerations[0]["key"] == "dynamic-pods"
        assert expected_topology_spread_constraints == jmespath.search(
            "spec.template.spec.topologySpreadConstraints[0]", docs[0]
        )

    def test_should_create_default_affinity(self):
        docs = render_chart(show_only=["templates/scheduler/scheduler-deployment.yaml"])

        assert jmespath.search(
            "spec.template.spec.affinity.podAntiAffinity."
            "preferredDuringSchedulingIgnoredDuringExecution[0]."
            "podAffinityTerm.labelSelector.matchLabels",
            docs[0],
        ) == {"component": "scheduler"}

    def test_livenessprobe_values_are_configurable(self):
        docs = render_chart(
            values={
                "dagProcessor": {
                    "livenessProbe": {
                        "initialDelaySeconds": 111,
                        "timeoutSeconds": 222,
                        "failureThreshold": 333,
                        "periodSeconds": 444,
                        "command": ["sh", "-c", "echo", "wow such test"],
                    },
                },
            },
            show_only=["templates/dag-processor/dag-processor-deployment.yaml"],
        )

        assert (
            jmespath.search("spec.template.spec.containers[0].livenessProbe.initialDelaySeconds", docs[0])
            == 111
        )
        assert (
            jmespath.search("spec.template.spec.containers[0].livenessProbe.timeoutSeconds", docs[0]) == 222
        )
        assert (
            jmespath.search("spec.template.spec.containers[0].livenessProbe.failureThreshold", docs[0]) == 333
        )
        assert jmespath.search("spec.template.spec.containers[0].livenessProbe.periodSeconds", docs[0]) == 444

        assert jmespath.search("spec.template.spec.containers[0].livenessProbe.exec.command", docs[0]) == [
            "sh",
            "-c",
            "echo",
            "wow such test",
        ]

    def test_livenessprobe_command(self):
        docs = render_chart(show_only=["templates/dag-processor/dag-processor-deployment.yaml"])
        assert (
            "airflow jobs check --local --job-type DagProcessorJob"
            in jmespath.search("spec.template.spec.containers[0].livenessProbe.exec.command", docs[0])[-1]
        )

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
            values={"logs": log_values},
            show_only=["templates/dag-processor/dag-processor-deployment.yaml"],
        )

        assert jmespath.search("spec.template.spec.volumes[1]", docs[0]) == {
            "name": "logs",
            **expected_volume,
        }

    def test_resources_are_configurable(self):
        docs = render_chart(
            values={
                "dagProcessor": {
                    "resources": {
                        "limits": {"cpu": "200m", "memory": "128Mi"},
                        "requests": {"cpu": "300m", "memory": "169Mi"},
                    },
                },
            },
            show_only=["templates/dag-processor/dag-processor-deployment.yaml"],
        )
        assert jmespath.search("spec.template.spec.containers[0].resources.limits.memory", docs[0]) == "128Mi"
        assert jmespath.search("spec.template.spec.containers[0].resources.limits.cpu", docs[0]) == "200m"
        assert (
            jmespath.search("spec.template.spec.containers[0].resources.requests.memory", docs[0]) == "169Mi"
        )
        assert jmespath.search("spec.template.spec.containers[0].resources.requests.cpu", docs[0]) == "300m"

        assert (
            jmespath.search("spec.template.spec.initContainers[0].resources.limits.memory", docs[0])
            == "128Mi"
        )
        assert jmespath.search("spec.template.spec.initContainers[0].resources.limits.cpu", docs[0]) == "200m"
        assert (
            jmespath.search("spec.template.spec.initContainers[0].resources.requests.memory", docs[0])
            == "169Mi"
        )
        assert (
            jmespath.search("spec.template.spec.initContainers[0].resources.requests.cpu", docs[0]) == "300m"
        )

    def test_resources_are_not_added_by_default(self):
        docs = render_chart(show_only=["templates/dag-processor/dag-processor-deployment.yaml"])
        assert jmespath.search("spec.template.spec.containers[0].resources", docs[0]) == {}

    @pytest.mark.parametrize(
        ("strategy", "expected_strategy"),
        [
            (None, None),
            (
                {"rollingUpdate": {"maxSurge": "100%", "maxUnavailable": "50%"}},
                {"rollingUpdate": {"maxSurge": "100%", "maxUnavailable": "50%"}},
            ),
        ],
    )
    def test_strategy(self, strategy, expected_strategy):
        """Strategy should be used when we aren't using both LocalExecutor and workers.persistence."""
        docs = render_chart(
            values={"dagProcessor": {"strategy": strategy}},
            show_only=["templates/dag-processor/dag-processor-deployment.yaml"],
        )

        assert expected_strategy == jmespath.search("spec.strategy", docs[0])

    def test_default_command_and_args(self):
        docs = render_chart(show_only=["templates/dag-processor/dag-processor-deployment.yaml"])

        assert jmespath.search("spec.template.spec.containers[0].command", docs[0]) is None
        assert jmespath.search("spec.template.spec.containers[0].args", docs[0]) == [
            "bash",
            "-c",
            "exec airflow dag-processor",
        ]

    @pytest.mark.parametrize(
        ("revision_history_limit", "global_revision_history_limit"),
        [(8, 10), (10, 8), (8, None), (None, 10), (None, None)],
    )
    def test_revision_history_limit(self, revision_history_limit, global_revision_history_limit):
        values = {"dagProcessor": {}}
        if revision_history_limit:
            values["dagProcessor"]["revisionHistoryLimit"] = revision_history_limit
        if global_revision_history_limit:
            values["revisionHistoryLimit"] = global_revision_history_limit
        docs = render_chart(
            values=values,
            show_only=["templates/dag-processor/dag-processor-deployment.yaml"],
        )
        expected_result = revision_history_limit or global_revision_history_limit
        assert jmespath.search("spec.revisionHistoryLimit", docs[0]) == expected_result

    @pytest.mark.parametrize(
        ("revision_history_limit", "global_revision_history_limit", "expected"),
        [(0, None, 0), (None, 0, 0), (0, 10, 0)],
    )
    def test_revision_history_limit_zero(
        self, revision_history_limit, global_revision_history_limit, expected
    ):
        """Test that revisionHistoryLimit can be set to 0."""
        values = {"dagProcessor": {}}
        if revision_history_limit is not None:
            values["dagProcessor"]["revisionHistoryLimit"] = revision_history_limit
        if global_revision_history_limit is not None:
            values["revisionHistoryLimit"] = global_revision_history_limit
        docs = render_chart(
            values=values,
            show_only=["templates/dag-processor/dag-processor-deployment.yaml"],
        )
        assert jmespath.search("spec.revisionHistoryLimit", docs[0]) == expected

    @pytest.mark.parametrize("command", [None, ["custom", "command"]])
    @pytest.mark.parametrize("args", [None, ["custom", "args"]])
    def test_command_and_args_overrides(self, command, args):
        docs = render_chart(
            values={"dagProcessor": {"command": command, "args": args}},
            show_only=["templates/dag-processor/dag-processor-deployment.yaml"],
        )

        assert command == jmespath.search("spec.template.spec.containers[0].command", docs[0])
        assert args == jmespath.search("spec.template.spec.containers[0].args", docs[0])

    def test_command_and_args_overrides_are_templated(self):
        docs = render_chart(
            values={"dagProcessor": {"command": ["{{ .Release.Name }}"], "args": ["{{ .Release.Service }}"]}},
            show_only=["templates/dag-processor/dag-processor-deployment.yaml"],
        )

        assert jmespath.search("spec.template.spec.containers[0].command", docs[0]) == ["release-name"]
        assert jmespath.search("spec.template.spec.containers[0].args", docs[0]) == ["Helm"]

    def test_dags_volume_mount_with_persistence_true(self):
        docs = render_chart(
            values={"dags": {"gitSync": {"enabled": True}}},
            show_only=["templates/dag-processor/dag-processor-deployment.yaml"],
        )

        assert "dags" in [
            vm["name"] for vm in jmespath.search("spec.template.spec.containers[0].volumeMounts", docs[0])
        ]
        assert "dags" in [vm["name"] for vm in jmespath.search("spec.template.spec.volumes", docs[0])]

    def test_dags_gitsync_sidecar_and_init_container(self):
        docs = render_chart(
            values={"dags": {"gitSync": {"enabled": True}}},
            show_only=["templates/dag-processor/dag-processor-deployment.yaml"],
        )

        assert "git-sync" in [c["name"] for c in jmespath.search("spec.template.spec.containers", docs[0])]
        assert "git-sync-init" in [
            c["name"] for c in jmespath.search("spec.template.spec.initContainers", docs[0])
        ]

    def test_dags_gitsync_with_persistence(self):
        docs = render_chart(
            values={"dags": {"gitSync": {"enabled": True}, "persistence": {"enabled": True}}},
            show_only=["templates/dag-processor/dag-processor-deployment.yaml"],
        )

        # The git-sync container should be present when persistence is enabled
        # (it's the part that runs the sync for everything else), but the
        # git-sync-init container should not be present
        assert "git-sync" in [c["name"] for c in jmespath.search("spec.template.spec.containers", docs[0])]
        assert "git-sync-init" not in [
            c["name"] for c in jmespath.search("spec.template.spec.initContainers", docs[0])
        ]

    def test_no_airflow_local_settings(self):
        docs = render_chart(
            values={"airflowLocalSettings": None},
            show_only=["templates/dag-processor/dag-processor-deployment.yaml"],
        )
        volume_mounts = jmespath.search("spec.template.spec.containers[0].volumeMounts", docs[0])
        assert "airflow_local_settings.py" not in str(volume_mounts)
        volume_mounts_init = jmespath.search("spec.template.spec.containers[0].volumeMounts", docs[0])
        assert "airflow_local_settings.py" not in str(volume_mounts_init)

    def test_airflow_local_settings(self):
        docs = render_chart(
            values={"airflowLocalSettings": "# Well hello!"},
            show_only=["templates/dag-processor/dag-processor-deployment.yaml"],
        )
        volume_mount = {
            "name": "config",
            "mountPath": "/opt/airflow/config/airflow_local_settings.py",
            "subPath": "airflow_local_settings.py",
            "readOnly": True,
        }
        assert volume_mount in jmespath.search("spec.template.spec.containers[0].volumeMounts", docs[0])
        assert volume_mount in jmespath.search("spec.template.spec.initContainers[0].volumeMounts", docs[0])

    def test_should_add_component_specific_annotations(self):
        docs = render_chart(
            values={"dagProcessor": {"annotations": {"test_annotation": "test_annotation_value"}}},
            show_only=["templates/dag-processor/dag-processor-deployment.yaml"],
        )
        assert "annotations" in jmespath.search("metadata", docs[0])
        assert jmespath.search("metadata.annotations", docs[0])["test_annotation"] == "test_annotation_value"

    def test_dag_processor_pod_hostaliases(self):
        docs = render_chart(
            values={
                "dagProcessor": {
                    "hostAliases": [{"ip": "127.0.0.1", "hostnames": ["foo.local"]}],
                },
            },
            show_only=["templates/dag-processor/dag-processor-deployment.yaml"],
        )
        assert jmespath.search("spec.template.spec.hostAliases[0].ip", docs[0]) == "127.0.0.1"
        assert jmespath.search("spec.template.spec.hostAliases[0].hostnames[0]", docs[0]) == "foo.local"

    def test_validate_if_ssh_params_are_added_with_git_ssh_key(self):
        docs = render_chart(
            values={
                "dags": {
                    "gitSync": {
                        "enabled": True,
                        "sshKey": "my-ssh-key",
                    },
                    "persistence": {"enabled": False},
                },
            },
            show_only=["templates/dag-processor/dag-processor-deployment.yaml"],
        )

        assert {"name": "GIT_SSH_KEY_FILE", "value": "/etc/git-secret/ssh"} in jmespath.search(
            "spec.template.spec.containers[1].env", docs[0]
        )
        assert {"name": "GITSYNC_SSH_KEY_FILE", "value": "/etc/git-secret/ssh"} in jmespath.search(
            "spec.template.spec.containers[1].env", docs[0]
        )
        assert {"name": "GIT_SYNC_SSH", "value": "true"} in jmespath.search(
            "spec.template.spec.containers[1].env", docs[0]
        )
        assert {"name": "GITSYNC_SSH", "value": "true"} in jmespath.search(
            "spec.template.spec.containers[1].env", docs[0]
        )
        assert {"name": "GIT_KNOWN_HOSTS", "value": "false"} in jmespath.search(
            "spec.template.spec.containers[1].env", docs[0]
        )
        assert {"name": "GITSYNC_SSH_KNOWN_HOSTS", "value": "false"} in jmespath.search(
            "spec.template.spec.containers[1].env", docs[0]
        )
        assert {
            "name": "git-sync-ssh-key",
            "secret": {"secretName": "release-name-ssh-secret", "defaultMode": 288},
        } in jmespath.search("spec.template.spec.volumes", docs[0])


class TestDagProcessorLogGroomer(LogGroomerTestBase):
    """DAG processor log groomer."""

    obj_name = "dag-processor"
    folder = "dag-processor"


class TestDagProcessorServiceAccount:
    """Tests DAG processor service account."""

    def test_default_automount_service_account_token(self):
        docs = render_chart(
            values={"dagProcessor": {"serviceAccount": {"create": True}}},
            show_only=["templates/dag-processor/dag-processor-serviceaccount.yaml"],
        )
        assert jmespath.search("automountServiceAccountToken", docs[0]) is True

    def test_overridden_automount_service_account_token(self):
        docs = render_chart(
            values={
                "dagProcessor": {"serviceAccount": {"create": True, "automountServiceAccountToken": False}}
            },
            show_only=["templates/dag-processor/dag-processor-serviceaccount.yaml"],
        )
        assert jmespath.search("automountServiceAccountToken", docs[0]) is False
