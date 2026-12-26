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
from chart_utils.helm_template_generator import render_chart

METADATA_DB_VARS = {"AIRFLOW__DATABASE__SQL_ALCHEMY_CONN", "AIRFLOW_CONN_AIRFLOW_DB"}


class TestAirflowCommon:
    """
    Tests that apply to more than 1 Airflow component so we don't have to repeat tests everywhere.

    The one general exception will be the KubernetesExecutor PodTemplateFile, as it requires extra test setup.
    """

    @pytest.mark.parametrize(
        ("logs_values", "expected_mount"),
        [
            (
                {"persistence": {"enabled": True, "subPath": "test/logs"}},
                {"subPath": "test/logs", "mountPath": "/opt/airflow/logs", "name": "logs"},
            ),
        ],
    )
    def test_logs_mount(self, logs_values, expected_mount):
        docs = render_chart(
            values={
                "logs": logs_values,
            },
            show_only=[
                "templates/api-server/api-server-deployment.yaml",
                "templates/dag-processor/dag-processor-deployment.yaml",
                "templates/scheduler/scheduler-deployment.yaml",
                "templates/triggerer/triggerer-deployment.yaml",
                "templates/workers/worker-deployment.yaml",
            ],
        )

        assert len(docs) == 5
        for doc in docs:
            assert expected_mount in jmespath.search("spec.template.spec.containers[0].volumeMounts", doc)

    @pytest.mark.parametrize(
        ("dag_values", "expected_mount"),
        [
            (
                {"gitSync": {"enabled": True}},
                {
                    "mountPath": "/opt/airflow/dags",
                    "name": "dags",
                    "readOnly": True,
                },
            ),
            (
                {"persistence": {"enabled": True}},
                {
                    "mountPath": "/opt/airflow/dags",
                    "name": "dags",
                    "readOnly": False,
                },
            ),
            (
                {
                    "gitSync": {"enabled": True},
                    "persistence": {"enabled": True},
                },
                {
                    "mountPath": "/opt/airflow/dags",
                    "name": "dags",
                    "readOnly": True,
                },
            ),
            (
                {"persistence": {"enabled": True, "subPath": "test/dags"}},
                {
                    "subPath": "test/dags",
                    "mountPath": "/opt/airflow/dags",
                    "name": "dags",
                    "readOnly": False,
                },
            ),
            (
                {"mountPath": "/opt/airflow/dags/custom", "gitSync": {"enabled": True}},
                {
                    "mountPath": "/opt/airflow/dags/custom",
                    "name": "dags",
                    "readOnly": True,
                },
            ),
            (
                {"mountPath": "/opt/airflow/dags/custom", "persistence": {"enabled": True}},
                {
                    "mountPath": "/opt/airflow/dags/custom",
                    "name": "dags",
                    "readOnly": False,
                },
            ),
        ],
    )
    def test_dags_mount(self, dag_values, expected_mount):
        docs = render_chart(
            values={
                "dags": dag_values,
            },
            show_only=[
                "templates/dag-processor/dag-processor-deployment.yaml",
                "templates/workers/worker-deployment.yaml",
            ],
        )

        assert len(docs) == 2
        for doc in docs:
            assert expected_mount in jmespath.search("spec.template.spec.containers[0].volumeMounts", doc)

    def test_git_sync_http_port(self):
        docs = render_chart(
            values={
                "dags": {"gitSync": {"enabled": True, "httpPort": 10}},
            },
            show_only=[
                "templates/dag-processor/dag-processor-deployment.yaml",
                "templates/triggerer/triggerer-deployment.yaml",
                "templates/workers/worker-deployment.yaml",
            ],
        )

        assert len(docs) == 3
        for doc in docs:
            envs = jmespath.search("spec.template.spec.containers[?name=='git-sync'] | [0].env", doc)
            assert {"name": "GIT_SYNC_HTTP_BIND", "value": ":10"} in envs
            assert {"name": "GITSYNC_HTTP_BIND", "value": ":10"} in envs

    def test_annotations(self):
        """
        Test Annotations are correctly applied.

        Verifies all pods created Scheduler, Webserver & Worker deployments.
        """
        release_name = "test-basic"
        k8s_objects = render_chart(
            name=release_name,
            values={
                "airflowPodAnnotations": {"test-annotation/safe-to-evict": "true"},
                "executor": "CeleryExecutor,KubernetesExecutor",
                "cleanup": {"enabled": True},
                "databaseCleanup": {"enabled": True},
                "flower": {"enabled": True},
            },
            show_only=[
                "templates/scheduler/scheduler-deployment.yaml",
                "templates/workers/worker-deployment.yaml",
                "templates/api-server/api-server-deployment.yaml",
                "templates/flower/flower-deployment.yaml",
                "templates/triggerer/triggerer-deployment.yaml",
                "templates/dag-processor/dag-processor-deployment.yaml",
                "templates/cleanup/cleanup-cronjob.yaml",
                "templates/database-cleanup/database-cleanup-cronjob.yaml",
            ],
        )

        # Objects in show_only are 9 but only one of Webserver or API server is created so we have 8 objects
        assert len(k8s_objects) == 8

        for k8s_object in k8s_objects:
            if k8s_object["kind"] == "CronJob":
                annotations = k8s_object["spec"]["jobTemplate"]["spec"]["template"]["metadata"]["annotations"]
            else:
                annotations = k8s_object["spec"]["template"]["metadata"]["annotations"]

            assert "test-annotation/safe-to-evict" in annotations
            assert "true" in annotations["test-annotation/safe-to-evict"]

    def test_global_affinity_tolerations_topology_spread_constraints_and_node_selector(self):
        """Test affinity, tolerations, etc are correctly applied on all pods created."""
        k8s_objects = render_chart(
            values={
                "executor": "CeleryExecutor,KubernetesExecutor",
                "cleanup": {"enabled": True},
                "databaseCleanup": {"enabled": True},
                "flower": {"enabled": True},
                "pgbouncer": {"enabled": True},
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
                    {"key": "static-pods", "operator": "Equal", "value": "true", "effect": "NoSchedule"}
                ],
                "topologySpreadConstraints": [
                    {
                        "maxSkew": 1,
                        "topologyKey": "foo",
                        "whenUnsatisfiable": "ScheduleAnyway",
                        "labelSelector": {"matchLabels": {"tier": "airflow"}},
                    }
                ],
                "nodeSelector": {"type": "user-node"},
                "createUserJob": {"enabled": True, "defaultUser": {"username": "admin", "password": "admin"}},
            },
            show_only=[
                "templates/cleanup/cleanup-cronjob.yaml",
                "templates/database-cleanup/database-cleanup-cronjob.yaml",
                "templates/flower/flower-deployment.yaml",
                "templates/jobs/create-user-job.yaml",
                "templates/jobs/migrate-database-job.yaml",
                "templates/pgbouncer/pgbouncer-deployment.yaml",
                "templates/redis/redis-statefulset.yaml",
                "templates/scheduler/scheduler-deployment.yaml",
                "templates/statsd/statsd-deployment.yaml",
                "templates/triggerer/triggerer-deployment.yaml",
                "templates/dag-processor/dag-processor-deployment.yaml",
                "templates/api-server/api-server-deployment.yaml",
                "templates/workers/worker-deployment.yaml",
            ],
        )

        # Objects in show_only are 14 but only one of Webserver or API server is created so we have 13 objects
        assert len(k8s_objects) == 13

        for k8s_object in k8s_objects:
            if k8s_object["kind"] == "CronJob":
                podSpec = jmespath.search("spec.jobTemplate.spec.template.spec", k8s_object)
            else:
                podSpec = jmespath.search("spec.template.spec", k8s_object)

            assert (
                jmespath.search(
                    "affinity.nodeAffinity."
                    "requiredDuringSchedulingIgnoredDuringExecution."
                    "nodeSelectorTerms[0]."
                    "matchExpressions[0]."
                    "key",
                    podSpec,
                )
                == "foo"
            )
            assert jmespath.search("nodeSelector.type", podSpec) == "user-node"
            assert jmespath.search("tolerations[0].key", podSpec) == "static-pods"
            assert jmespath.search("topologySpreadConstraints[0].topologyKey", podSpec) == "foo"

    @pytest.mark.parametrize(
        ("expected_image", "tag", "digest"),
        [
            ("apache/airflow:user-tag", "user-tag", None),
            ("apache/airflow@user-digest", None, "user-digest"),
            ("apache/airflow@user-digest", "user-tag", "user-digest"),
        ],
    )
    def test_should_use_correct_image(self, expected_image, tag, digest):
        docs = render_chart(
            values={
                "images": {
                    "airflow": {
                        "repository": "apache/airflow",
                        "tag": tag,
                        "digest": digest,
                    },
                },
            },
            show_only=[
                "templates/scheduler/scheduler-deployment.yaml",
                "templates/workers/worker-deployment.yaml",
                "templates/triggerer/triggerer-deployment.yaml",
                "templates/dag-processor/dag-processor-deployment.yaml",
            ],
        )

        for doc in docs:
            assert expected_image == jmespath.search("spec.template.spec.initContainers[0].image", doc)

    @pytest.mark.parametrize(
        ("expected_image", "tag", "digest"),
        [
            ("apache/airflow:user-tag", "user-tag", None),
            ("apache/airflow@user-digest", None, "user-digest"),
            ("apache/airflow@user-digest", "user-tag", "user-digest"),
        ],
    )
    def test_should_use_correct_default_image(self, expected_image, tag, digest):
        docs = render_chart(
            values={
                "defaultAirflowRepository": "apache/airflow",
                "defaultAirflowTag": tag,
                "defaultAirflowDigest": digest,
                "images": {"useDefaultImageForMigration": True},
            },
            show_only=[
                "templates/scheduler/scheduler-deployment.yaml",
                "templates/workers/worker-deployment.yaml",
                "templates/triggerer/triggerer-deployment.yaml",
                "templates/dag-processor/dag-processor-deployment.yaml",
            ],
        )

        for doc in docs:
            assert expected_image == jmespath.search("spec.template.spec.initContainers[0].image", doc)

    def test_should_set_correct_helm_hooks_weight(self):
        docs = render_chart(
            show_only=["templates/secrets/fernetkey-secret.yaml"],
        )
        annotations = jmespath.search("metadata.annotations", docs[0])
        assert annotations["helm.sh/hook-weight"] == "0"

    def test_should_disable_some_variables(self):
        docs = render_chart(
            values={
                "enableBuiltInSecretEnvVars": {
                    "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN": False,
                    "AIRFLOW__API__SECRET_KEY": False,
                    "AIRFLOW__API_AUTH__JWT_SECRET": False,
                    # the following vars only appear if remote logging is set, so disabling them in this test is kind of a no-op
                    "AIRFLOW__ELASTICSEARCH__HOST": False,
                    "AIRFLOW__OPENSEARCH__HOST": False,
                },
            },
            show_only=[
                "templates/scheduler/scheduler-deployment.yaml",
                "templates/workers/worker-deployment.yaml",
                "templates/triggerer/triggerer-deployment.yaml",
                "templates/dag-processor/dag-processor-deployment.yaml",
            ],
        )
        expected_vars = [
            "AIRFLOW_HOME",
            "AIRFLOW__CORE__FERNET_KEY",
            "AIRFLOW__CELERY__BROKER_URL",
            "AIRFLOW_CONN_AIRFLOW_DB",
        ]
        # Workers only keep sql_alchemy_conn, disabled here, for the default Celery result backend.
        expected_vars_in_worker = ["DUMB_INIT_SETSID"] + [
            var for var in expected_vars if var not in METADATA_DB_VARS
        ]
        for doc in docs:
            component = doc["metadata"]["labels"]["app.kubernetes.io/component"]
            variables = expected_vars_in_worker if component == "worker" else expected_vars
            assert variables == jmespath.search("spec.template.spec.containers[0].env[*].name", doc), (
                f"Wrong vars in {component}"
            )

    def test_have_all_variables(self):
        docs = render_chart(
            show_only=[
                "templates/scheduler/scheduler-deployment.yaml",
                "templates/workers/worker-deployment.yaml",
                "templates/triggerer/triggerer-deployment.yaml",
                "templates/dag-processor/dag-processor-deployment.yaml",
            ],
        )
        # JWT secret is only injected into scheduler (and api-server); not into workers,
        # webserver, triggerer, dag-processor (security: no JWT where not needed).
        expected_vars_with_jwt = [
            "AIRFLOW_HOME",
            "AIRFLOW__CORE__FERNET_KEY",
            "AIRFLOW__API__SECRET_KEY",
            "AIRFLOW__CELERY__BROKER_URL",
            "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN",
            "AIRFLOW_CONN_AIRFLOW_DB",
            "AIRFLOW__API_AUTH__JWT_SECRET",
        ]
        expected_vars_no_jwt = [
            "AIRFLOW_HOME",
            "AIRFLOW__CORE__FERNET_KEY",
            "AIRFLOW__API__SECRET_KEY",
            "AIRFLOW__CELERY__BROKER_URL",
            "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN",
            "AIRFLOW_CONN_AIRFLOW_DB",
        ]
        for doc in docs:
            component = doc["metadata"]["labels"]["app.kubernetes.io/component"]
            expected = expected_vars_with_jwt if component == "scheduler" else expected_vars_no_jwt
            expected_in_worker = ["DUMB_INIT_SETSID"] + [
                var for var in expected if var != "AIRFLOW_CONN_AIRFLOW_DB"
            ]
            variables = expected_in_worker if component == "worker" else expected
            assert variables == jmespath.search("spec.template.spec.containers[0].env[*].name", doc), (
                f"Wrong vars in {component}"
            )

    def test_jwt_secret_injected_into_api_server_and_scheduler(self):
        docs = render_chart(
            show_only=[
                "templates/api-server/api-server-deployment.yaml",
                "templates/scheduler/scheduler-deployment.yaml",
            ],
        )

        for doc in docs:
            component = doc["metadata"]["labels"]["app.kubernetes.io/component"]
            env_names = jmespath.search(
                f"spec.template.spec.containers[?name=='{component}'].env[].name", doc
            )
            assert env_names.count("AIRFLOW__API_AUTH__JWT_SECRET") == 1, (
                f"JWT secret missing from {component}"
            )

            # it must not leak into the sidecars or init containers of those same pods
            other_env_names = jmespath.search(
                f"[spec.template.spec.containers[?name!='{component}'], "
                "spec.template.spec.initContainers][][].env[].name",
                doc,
            )
            assert "AIRFLOW__API_AUTH__JWT_SECRET" not in other_env_names, (
                f"JWT secret leaked into a non-main container of {component}"
            )

    def test_jwt_secret_not_injected_into_other_components(self):
        docs = render_chart(
            show_only=[
                "templates/workers/worker-deployment.yaml",
                "templates/triggerer/triggerer-deployment.yaml",
                "templates/dag-processor/dag-processor-deployment.yaml",
            ],
        )

        for doc in docs:
            component = doc["metadata"]["labels"]["app.kubernetes.io/component"]
            env_names = jmespath.search(
                "[spec.template.spec.containers, spec.template.spec.initContainers][][].env[].name", doc
            )
            assert "AIRFLOW__API_AUTH__JWT_SECRET" not in env_names, f"JWT secret leaked into {component}"

    def test_jwt_secret_can_be_disabled(self):
        docs = render_chart(
            values={"enableBuiltInSecretEnvVars": {"AIRFLOW__API_AUTH__JWT_SECRET": False}},
            show_only=[
                "templates/api-server/api-server-deployment.yaml",
                "templates/scheduler/scheduler-deployment.yaml",
            ],
        )

        for doc in docs:
            component = doc["metadata"]["labels"]["app.kubernetes.io/component"]
            env_names = jmespath.search(
                f"spec.template.spec.containers[?name=='{component}'].env[].name", doc
            )
            assert "AIRFLOW__API_AUTH__JWT_SECRET" not in env_names, f"Wrong vars in {component}"

    def test_worker_keeps_sql_alchemy_conn_for_the_default_result_backend(self):
        """Celery derives its result backend from sql_alchemy_conn when none is configured."""
        docs = render_chart(show_only=["templates/workers/worker-deployment.yaml"])
        names = set(jmespath.search("spec.template.spec.containers[].env[].name", docs[0]) or [])
        assert names & METADATA_DB_VARS == {"AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"}

    @pytest.mark.parametrize(
        "values",
        [
            pytest.param({"data": {"resultBackendSecretName": "result-backend"}}, id="secret-name"),
            pytest.param(
                {
                    "data": {
                        "resultBackendConnection": {
                            "protocol": "postgresql",
                            "host": "results",
                            "port": 5432,
                            "user": "celery",
                            "pass": "x",
                            "db": "results",
                            "sslmode": "disable",
                        }
                    }
                },
                id="connection",
            ),
            pytest.param({"config": {"celery": {"result_backend": "redis://r:6379/1"}}}, id="config"),
            pytest.param({"config": {"celery": {"result_backend_cmd": "cat /backend"}}}, id="config-cmd"),
            pytest.param({"config": {"celery": {"result_backend_secret": "backend"}}}, id="config-secret"),
        ],
    )
    def test_metadata_db_env_absent_in_workers_with_a_result_backend(self, values):
        docs = render_chart(values=values, show_only=["templates/workers/worker-deployment.yaml"])
        names = set(jmespath.search("spec.template.spec.containers[].env[].name", docs[0]) or [])
        assert not (names & METADATA_DB_VARS)

    def test_worker_keeps_sql_alchemy_conn_when_the_result_backend_secret_is_not_exposed(self):
        docs = render_chart(
            values={
                "data": {"resultBackendSecretName": "result-backend"},
                "enableBuiltInSecretEnvVars": {"AIRFLOW__CELERY__RESULT_BACKEND": False},
            },
            show_only=["templates/workers/worker-deployment.yaml"],
        )
        names = jmespath.search("spec.template.spec.containers[?name=='worker'].env[].name", docs[0])
        assert "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN" in names

    def test_worker_kerberos_sidecar_has_no_metadata_db_env_with_keda(self):
        """KEDA reads the worker container's environment only."""
        docs = render_chart(
            values={
                "airflowVersion": "3.4.0",
                "workers": {"celery": {"keda": {"enabled": True}, "kerberosSidecar": {"enabled": True}}},
            },
            show_only=["templates/workers/worker-deployment.yaml"],
        )
        names = jmespath.search(
            "spec.template.spec.initContainers[?name=='worker-kerberos'].env[].name", docs[0]
        )
        assert names
        assert not (set(names) & METADATA_DB_VARS)

    @pytest.mark.parametrize(
        ("values", "containers"),
        [
            pytest.param(
                {"workers": {"celery": {"kerberosSidecar": {"enabled": True}}}},
                {"worker-kerberos"},
                id="default-result-backend",
            ),
            pytest.param(
                {
                    "data": {"resultBackendSecretName": "result-backend"},
                    "workers": {"celery": {"kerberosSidecar": {"enabled": True}}},
                },
                {"worker", "worker-kerberos"},
                id="separate-result-backend",
            ),
        ],
    )
    def test_engine_args_cleared_in_worker_containers_without_the_connection(self, values, containers):
        """Those containers fall back to SQLite, which rejects engine args meant for the real database."""
        docs = render_chart(
            values={
                **values,
                "airflowVersion": "3.4.0",
                "config": {"database": {"sql_alchemy_engine_args": '{"executemany_mode": "values"}'}},
            },
            show_only=["templates/workers/worker-deployment.yaml"],
        )
        pod_spec = docs[0]["spec"]["template"]["spec"]
        cleared = {
            container["name"]
            for container in pod_spec["containers"] + pod_spec["initContainers"]
            if {"name": "AIRFLOW__DATABASE__SQL_ALCHEMY_ENGINE_ARGS", "value": "{}"}
            in container.get("env", [])
        }
        assert cleared == containers

    @pytest.mark.parametrize(
        ("values", "containers"),
        [
            pytest.param({}, {"worker-kerberos"}, id="default-result-backend"),
            pytest.param(
                {"data": {"resultBackendSecretName": "result-backend"}},
                {"worker", "worker-kerberos"},
                id="separate-result-backend",
            ),
        ],
    )
    def test_migration_check_disabled_in_worker_containers_without_the_connection(self, values, containers):
        """CLI commands exit on the empty SQLite fallback when they check migrations."""
        docs = render_chart(
            values={
                **values,
                "airflowVersion": "3.4.0",
                "workers": {"celery": {"kerberosSidecar": {"enabled": True}}},
            },
            show_only=["templates/workers/worker-deployment.yaml"],
        )
        pod_spec = docs[0]["spec"]["template"]["spec"]
        disabled = {
            container["name"]
            for container in pod_spec["containers"] + pod_spec["initContainers"]
            if {"name": "AIRFLOW__DATABASE__CHECK_MIGRATIONS", "value": "False"} in container.get("env", [])
        }
        assert disabled == containers

    def test_worker_kerberos_sidecar_keeps_sql_alchemy_conn_before_airflow_3_4(self):
        """`airflow kerberos` opens the metadata DB at startup there."""
        docs = render_chart(
            values={"airflowVersion": "3.3.2", "workers": {"celery": {"kerberosSidecar": {"enabled": True}}}},
            show_only=["templates/workers/worker-deployment.yaml"],
        )
        names = jmespath.search(
            "spec.template.spec.initContainers[?name=='worker-kerberos'].env[].name", docs[0]
        )
        assert set(names) & METADATA_DB_VARS == {"AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"}
        assert "AIRFLOW__DATABASE__CHECK_MIGRATIONS" not in names

    def test_api_server_does_not_expose_the_airflow_db_connection(self):
        """The Execution API answers task connection lookups from the API server's environment."""
        docs = render_chart(show_only=["templates/api-server/api-server-deployment.yaml"])
        names = jmespath.search("spec.template.spec.[containers, initContainers][][].env[].name", docs[0])
        assert "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN" in names
        assert "AIRFLOW_CONN_AIRFLOW_DB" not in names

    def test_worker_migration_init_container_has_metadata_db_env(self):
        """The wait-for-migration init container queries the DB."""
        docs = render_chart(show_only=["templates/workers/worker-deployment.yaml"])
        assert "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN" in jmespath.search(
            "spec.template.spec.initContainers[?name=='wait-for-airflow-migrations'].env[].name",
            docs[0],
        )

    def test_metadata_db_env_in_all_required_components(self):
        docs = render_chart(
            show_only=[
                "templates/scheduler/scheduler-deployment.yaml",
                "templates/api-server/api-server-deployment.yaml",
                "templates/dag-processor/dag-processor-deployment.yaml",
                "templates/triggerer/triggerer-deployment.yaml",
            ],
        )
        assert docs
        for doc in docs:
            component = doc["metadata"]["labels"]["app.kubernetes.io/component"]
            names = jmespath.search("spec.template.spec.containers[0].env[*].name", doc)
            assert "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN" in names, f"{component} lost its DB connection"

    def test_have_all_config_mounts_on_init_containers(self):
        docs = render_chart(
            show_only=[
                "templates/scheduler/scheduler-deployment.yaml",
                "templates/workers/worker-deployment.yaml",
                "templates/api-server/api-server-deployment.yaml",
                "templates/triggerer/triggerer-deployment.yaml",
                "templates/dag-processor/dag-processor-deployment.yaml",
            ],
        )
        assert len(docs) == 5
        expected_mount = {
            "subPath": "airflow.cfg",
            "name": "config",
            "readOnly": True,
            "mountPath": "/opt/airflow/airflow.cfg",
        }
        for doc in docs:
            assert expected_mount in jmespath.search("spec.template.spec.initContainers[0].volumeMounts", doc)

    def test_mount_config_as_dir(self):
        components = [
            "templates/scheduler/scheduler-deployment.yaml",
            "templates/workers/worker-deployment.yaml",
            "templates/api-server/api-server-deployment.yaml",
            "templates/triggerer/triggerer-deployment.yaml",
            "templates/dag-processor/dag-processor-deployment.yaml",
            "templates/flower/flower-deployment.yaml",
            "templates/cleanup/cleanup-cronjob.yaml",
            "templates/database-cleanup/database-cleanup-cronjob.yaml",
            "templates/jobs/migrate-database-job.yaml",
            "templates/jobs/create-user-job.yaml",
        ]
        docs = render_chart(
            values={
                "mountConfigAsDir": True,
                "airflowLocalSettings": "# local settings",
                "executor": "CeleryExecutor,KubernetesExecutor",
                "flower": {"enabled": True},
                "cleanup": {"enabled": True},
                "databaseCleanup": {"enabled": True},
            },
            show_only=components,
        )
        dir_mount = {"name": "config", "mountPath": "/opt/airflow/config", "readOnly": True}
        for doc in docs:
            pod = "spec.jobTemplate.spec.template.spec" if doc["kind"] == "CronJob" else "spec.template.spec"
            assert jmespath.search(f"{pod}.containers[0].volumeMounts[?name=='config' && !subPath]", doc) == [
                dir_mount
            ]
            assert (
                jmespath.search(
                    f"{pod}.containers[0].volumeMounts[?subPath=='airflow.cfg' || subPath=='airflow_local_settings.py']",
                    doc,
                )
                == []
            )
            assert jmespath.search(f"{pod}.containers[0].env[?name=='AIRFLOW_CONFIG'].value", doc) == [
                "/opt/airflow/config/airflow.cfg"
            ]

    def test_config_mounted_via_subpath_by_default(self):
        docs = render_chart(show_only=["templates/scheduler/scheduler-deployment.yaml"])
        mounts = "spec.template.spec.containers[0].volumeMounts"
        assert jmespath.search(f"{mounts}[?subPath=='airflow.cfg']", docs[0]) == [
            {
                "name": "config",
                "mountPath": "/opt/airflow/airflow.cfg",
                "subPath": "airflow.cfg",
                "readOnly": True,
            }
        ]
        assert jmespath.search(f"{mounts}[?subPath=='airflow_local_settings.py']", docs[0]) == []
        assert jmespath.search(f"{mounts}[?name=='config' && !subPath]", docs[0]) == []
        assert jmespath.search("spec.template.spec.containers[0].env[?name=='AIRFLOW_CONFIG']", docs[0]) == []

    def test_local_settings_mounted_via_subpath_when_set(self):
        docs = render_chart(
            values={"airflowLocalSettings": "# local settings"},
            show_only=["templates/scheduler/scheduler-deployment.yaml"],
        )
        mounts = "spec.template.spec.containers[0].volumeMounts"
        assert jmespath.search(f"{mounts}[?subPath=='airflow.cfg']", docs[0]) == [
            {
                "name": "config",
                "mountPath": "/opt/airflow/airflow.cfg",
                "subPath": "airflow.cfg",
                "readOnly": True,
            }
        ]
        assert jmespath.search(f"{mounts}[?subPath=='airflow_local_settings.py']", docs[0]) == [
            {
                "name": "config",
                "mountPath": "/opt/airflow/config/airflow_local_settings.py",
                "subPath": "airflow_local_settings.py",
                "readOnly": True,
            }
        ]

    def test_priority_class_name(self):
        docs = render_chart(
            values={
                "executor": "CeleryExecutor,KubernetesExecutor",
                "flower": {"enabled": True, "priorityClassName": "low-priority-flower"},
                "pgbouncer": {"enabled": True, "priorityClassName": "low-priority-pgbouncer"},
                "scheduler": {"priorityClassName": "low-priority-scheduler"},
                "statsd": {"priorityClassName": "low-priority-statsd"},
                "triggerer": {"priorityClassName": "low-priority-triggerer"},
                "dagProcessor": {"priorityClassName": "low-priority-dag-processor"},
                "workers": {"celery": {"priorityClassName": "low-priority-worker"}},
                "cleanup": {"enabled": True, "priorityClassName": "low-priority-airflow-cleanup-pods"},
                "databaseCleanup": {"enabled": True, "priorityClassName": "low-priority-database-cleanup"},
                "migrateDatabaseJob": {"priorityClassName": "low-priority-run-airflow-migrations"},
                "createUserJob": {
                    "enabled": True,
                    "defaultUser": {"username": "admin", "password": "admin"},
                    "priorityClassName": "low-priority-create-user-job",
                },
            },
            show_only=[
                "templates/flower/flower-deployment.yaml",
                "templates/pgbouncer/pgbouncer-deployment.yaml",
                "templates/scheduler/scheduler-deployment.yaml",
                "templates/statsd/statsd-deployment.yaml",
                "templates/triggerer/triggerer-deployment.yaml",
                "templates/dag-processor/dag-processor-deployment.yaml",
                "templates/workers/worker-deployment.yaml",
                "templates/cleanup/cleanup-cronjob.yaml",
                "templates/database-cleanup/database-cleanup-cronjob.yaml",
                "templates/jobs/migrate-database-job.yaml",
                "templates/jobs/create-user-job.yaml",
            ],
        )

        assert len(docs) == 11
        for doc in docs:
            component = doc["metadata"]["labels"]["app.kubernetes.io/component"]
            if component in ["airflow-cleanup-pods", "database-cleanup"]:
                priority = doc["spec"]["jobTemplate"]["spec"]["template"]["spec"]["priorityClassName"]
            else:
                priority = doc["spec"]["template"]["spec"]["priorityClassName"]

            assert priority == f"low-priority-{component}"

    @pytest.mark.parametrize(
        ("image_pull_secrets", "registry_secret_name", "registry_connection", "expected_image_pull_secrets"),
        [
            ([], None, {}, []),
            (
                [],
                None,
                {"host": "example.com", "user": "user", "pass": "pass", "email": "user@example.com"},
                ["test-basic-registry"],
            ),
            ([], "regcred", {}, ["regcred"]),
            (["regcred2"], "regcred", {}, ["regcred2"]),
            (
                ["regcred2"],
                None,
                {"host": "example.com", "user": "user", "pass": "pass", "email": "user@example.com"},
                ["regcred2"],
            ),
            (["regcred", {"name": "regcred2"}, ""], None, {}, ["regcred", "regcred2"]),
        ],
    )
    def test_image_pull_secrets(
        self, image_pull_secrets, registry_secret_name, registry_connection, expected_image_pull_secrets
    ):
        release_name = "test-basic"
        docs = render_chart(
            name=release_name,
            values={
                "imagePullSecrets": image_pull_secrets,
                "registry": {"secretName": registry_secret_name, "connection": registry_connection},
                "flower": {"enabled": True},
                "pgbouncer": {"enabled": True},
                "cleanup": {"enabled": True},
                "databaseCleanup": {"enabled": True},
            },
            show_only=[
                "templates/flower/flower-deployment.yaml",
                "templates/pgbouncer/pgbouncer-deployment.yaml",
                "templates/scheduler/scheduler-deployment.yaml",
                "templates/statsd/statsd-deployment.yaml",
                "templates/triggerer/triggerer-deployment.yaml",
                "templates/dag-processor/dag-processor-deployment.yaml",
                "templates/workers/worker-deployment.yaml",
                "templates/cleanup/cleanup-cronjob.yaml",
                "templates/database-cleanup/database-cleanup-cronjob.yaml",
                "templates/jobs/migrate-database-job.yaml",
                "templates/jobs/create-user-job.yaml",
            ],
        )

        expected_image_pull_secrets = [{"name": name} for name in expected_image_pull_secrets]

        for doc in docs:
            got_image_pull_secrets = (
                doc["spec"]["jobTemplate"]["spec"]["template"]["spec"]["imagePullSecrets"]
                if doc["kind"] == "CronJob"
                else doc["spec"]["template"]["spec"]["imagePullSecrets"]
            )
            assert got_image_pull_secrets == expected_image_pull_secrets

    @pytest.mark.parametrize(
        "enable_service_links",
        [True, False],
    )
    def test_service_links(
        self,
        enable_service_links,
    ):
        release_name = "test-basic"
        docs = render_chart(
            name=release_name,
            values={
                "enableServiceLinks": enable_service_links,
                "executor": "CeleryExecutor,KubernetesExecutor",
            },
            show_only=[
                "templates/flower/flower-deployment.yaml",
                "templates/pgbouncer/pgbouncer-deployment.yaml",
                "templates/scheduler/scheduler-deployment.yaml",
                "templates/statsd/statsd-deployment.yaml",
                "templates/triggerer/triggerer-deployment.yaml",
                "templates/dag-processor/dag-processor-deployment.yaml",
                "templates/workers/worker-deployment.yaml",
                "templates/cleanup/cleanup-cronjob.yaml",
                "templates/database-cleanup/database-cleanup-cronjob.yaml",
                "templates/jobs/migrate-database-job.yaml",
                "templates/jobs/create-user-job.yaml",
                "templates/configmaps/configmap.yaml",
            ],
        )

        def matcher(doc):
            match doc["kind"]:
                case "Pod":
                    return doc["spec"].get("enableServiceLinks")
                case "CronJob":
                    return doc["spec"]["jobTemplate"]["spec"]["template"]["spec"].get("enableServiceLinks")
                case "Deployment" | "StatefulSet" | "Job":
                    return doc["spec"]["template"]["spec"].get("enableServiceLinks")
                case "ConfigMap":
                    pod_template_raw = doc["data"]["pod_template_file.yaml"]
                    k8s_objects = yaml.full_load_all(pod_template_raw)
                    v = [matcher(doc) for doc in k8s_objects]
                    assert len(v) == 1
                    return v[0]
                case _:
                    raise ValueError(f"Unhandled document type {doc}")

        for doc in docs:
            assert matcher(doc) == enable_service_links


class TestDatabaseSecretKeys:
    """Tests for configurable key names in database credential secrets."""

    @staticmethod
    def _secret_refs(doc):
        env = jmespath.search("spec.template.spec.containers[0].env", doc)
        return {
            e["name"]: e["valueFrom"]["secretKeyRef"]
            for e in env
            if e.get("valueFrom", {}).get("secretKeyRef")
        }

    def test_metadata_secret_key_defaults_to_connection(self):
        docs = render_chart(
            values={"data": {"metadataSecretName": "my-metadata-secret"}},
            show_only=["templates/scheduler/scheduler-deployment.yaml"],
        )
        refs = self._secret_refs(docs[0])
        assert refs["AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"]["key"] == "connection"
        assert refs["AIRFLOW_CONN_AIRFLOW_DB"]["key"] == "connection"

    def test_metadata_secret_key_custom(self):
        docs = render_chart(
            values={"data": {"metadataSecretName": "cnpg-cluster-app", "metadataSecretKey": "uri"}},
            show_only=["templates/scheduler/scheduler-deployment.yaml"],
        )
        refs = self._secret_refs(docs[0])
        for var in ("AIRFLOW__DATABASE__SQL_ALCHEMY_CONN", "AIRFLOW_CONN_AIRFLOW_DB"):
            assert refs[var]["name"] == "cnpg-cluster-app"
            assert refs[var]["key"] == "uri"

    def test_metadata_secret_key_ignored_for_chart_created_secret(self):
        docs = render_chart(
            values={"data": {"metadataSecretKey": "uri"}},
            show_only=["templates/scheduler/scheduler-deployment.yaml"],
        )
        refs = self._secret_refs(docs[0])
        assert refs["AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"]["key"] == "connection"
        assert refs["AIRFLOW_CONN_AIRFLOW_DB"]["key"] == "connection"

    def test_result_backend_secret_key_custom(self):
        docs = render_chart(
            values={
                "executor": "CeleryExecutor",
                "data": {"resultBackendSecretName": "my-rb-secret", "resultBackendSecretKey": "uri"},
            },
            show_only=["templates/workers/worker-deployment.yaml"],
        )
        refs = self._secret_refs(docs[0])
        assert refs["AIRFLOW__CELERY__RESULT_BACKEND"]["name"] == "my-rb-secret"
        assert refs["AIRFLOW__CELERY__RESULT_BACKEND"]["key"] == "uri"

    def test_result_backend_secret_key_ignored_for_chart_created_secret(self):
        docs = render_chart(
            values={
                "executor": "CeleryExecutor",
                "data": {
                    "resultBackendConnection": {
                        "user": "postgres",
                        "pass": "postgres",
                        "protocol": "postgresql",
                        "host": "example",
                        "port": 5432,
                        "db": "postgres",
                        "sslmode": "disable",
                    },
                    "resultBackendSecretKey": "uri",
                },
            },
            show_only=["templates/workers/worker-deployment.yaml"],
        )
        refs = self._secret_refs(docs[0])
        assert refs["AIRFLOW__CELERY__RESULT_BACKEND"]["key"] == "connection"

    def test_broker_url_secret_key_custom(self):
        docs = render_chart(
            values={
                "executor": "CeleryExecutor",
                "data": {"brokerUrlSecretName": "my-broker-secret", "brokerUrlSecretKey": "url"},
            },
            show_only=["templates/workers/worker-deployment.yaml"],
        )
        refs = self._secret_refs(docs[0])
        assert refs["AIRFLOW__CELERY__BROKER_URL"]["name"] == "my-broker-secret"
        assert refs["AIRFLOW__CELERY__BROKER_URL"]["key"] == "url"

    def test_broker_url_secret_key_ignored_for_chart_created_secret(self):
        docs = render_chart(
            values={"executor": "CeleryExecutor", "data": {"brokerUrlSecretKey": "url"}},
            show_only=["templates/workers/worker-deployment.yaml"],
        )
        refs = self._secret_refs(docs[0])
        assert refs["AIRFLOW__CELERY__BROKER_URL"]["key"] == "connection"
