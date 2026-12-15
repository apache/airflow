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

from base64 import b64decode

import jmespath
import pytest
from chart_utils.helm_template_generator import prepare_k8s_lookup_dict, render_chart


class TestKeda:
    """Tests keda."""

    def test_keda_disabled_by_default(self):
        """Disabled by default."""
        docs = render_chart(show_only=["templates/workers/worker-kedaautoscaler.yaml"])
        assert docs == []

    @pytest.mark.parametrize(
        "executor",
        [
            "CeleryExecutor",
            "CeleryExecutor,KubernetesExecutor",
        ],
    )
    def test_keda_enabled(self, executor):
        """ScaledObject should only be created when enabled and executor is Celery or CeleryKubernetes."""
        docs = render_chart(
            values={
                "workers": {"celery": {"keda": {"enabled": True}, "persistence": {"enabled": False}}},
                "executor": executor,
            },
            show_only=["templates/workers/worker-kedaautoscaler.yaml"],
        )

        assert jmespath.search("metadata.name", docs[0]) == "release-name-worker"

    @pytest.mark.parametrize("executor", ["CeleryExecutor", "CeleryExecutor,KubernetesExecutor"])
    def test_include_event_source_container_name_in_scaled_object(self, executor):
        docs = render_chart(
            values={
                "workers": {"celery": {"keda": {"enabled": True}, "persistence": {"enabled": False}}},
                "executor": executor,
            },
            show_only=["templates/workers/worker-kedaautoscaler.yaml"],
        )
        assert jmespath.search("spec.scaleTargetRef.envSourceContainerName", docs[0]) == "worker"

    @pytest.mark.parametrize("executor", ["CeleryExecutor", "CeleryExecutor,KubernetesExecutor"])
    def test_keda_advanced(self, executor):
        """Verify keda advanced config."""
        docs = render_chart(
            values={
                "workers": {
                    "celery": {
                        "keda": {
                            "enabled": True,
                            "advanced": {
                                "horizontalPodAutoscalerConfig": {
                                    "behavior": {
                                        "scaleDown": {
                                            "stabilizationWindowSeconds": 300,
                                            "policies": [
                                                {"type": "Percent", "value": 100, "periodSeconds": 15}
                                            ],
                                        }
                                    }
                                }
                            },
                        }
                    }
                },
                "executor": executor,
            },
            show_only=["templates/workers/worker-kedaautoscaler.yaml"],
        )
        assert jmespath.search("spec.advanced", docs[0]) == {
            "horizontalPodAutoscalerConfig": {
                "behavior": {
                    "scaleDown": {
                        "stabilizationWindowSeconds": 300,
                        "policies": [{"type": "Percent", "value": 100, "periodSeconds": 15}],
                    }
                }
            }
        }

    @staticmethod
    def build_query(executor, concurrency=16, kubernetes_queue=None, worker_queues="default"):
        """Build the query used by KEDA autoscaler to determine how many workers there should be."""
        query = (
            f"SELECT ceil(COUNT(*)::decimal / {concurrency}) "
            "FROM task_instance WHERE (state='running' OR state='queued')"
        )

        # Handle worker queues (comma separated string)
        queues = [q.strip() for q in worker_queues.split(",")]
        queues_str = ",".join(f"'{q}'" for q in queues)
        query += f" AND queue IN ({queues_str})"

        if "KubernetesExecutor" in executor:
            query += " AND executor IS DISTINCT FROM 'KubernetesExecutor'"
        elif "airflow.providers.edge3.executors.EdgeExecutor" in executor:
            query += " AND executor IS DISTINCT FROM 'EdgeExecutor'"
        return query

    @pytest.mark.parametrize(
        ("executor", "concurrency"),
        [
            ("CeleryExecutor", 8),
            ("CeleryExecutor", 16),
            ("CeleryExecutor,KubernetesExecutor", 8),
            ("CeleryExecutor,KubernetesExecutor", 16),
            ("CeleryExecutor,airflow.providers.edge3.executors.EdgeExecutor", 8),
            ("CeleryExecutor,airflow.providers.edge3.executors.EdgeExecutor", 16),
        ],
    )
    def test_keda_concurrency(self, executor, concurrency):
        """Verify keda sql query uses configured concurrency."""
        docs = render_chart(
            values={
                "workers": {"celery": {"keda": {"enabled": True}, "persistence": {"enabled": False}}},
                "executor": executor,
                "config": {"celery": {"worker_concurrency": concurrency}},
            },
            show_only=["templates/workers/worker-kedaautoscaler.yaml"],
        )
        expected_query = self.build_query(executor=executor, concurrency=concurrency)
        assert jmespath.search("spec.triggers[0].metadata.query", docs[0]) == expected_query

    @pytest.mark.parametrize(
        ("executor", "queue"),
        [
            ("CeleryExecutor", None),
            ("CeleryExecutor", "my_queue"),
            ("CeleryExecutor,KubernetesExecutor", "None"),
            ("CeleryExecutor,KubernetesExecutor", "my_queue"),
        ],
    )
    def test_keda_query_kubernetes_queue(self, executor, queue):
        """
        Verify keda sql query ignores kubernetes queue when CKE is used.

        Sometimes a user might want to use a different queue name for k8s executor tasks,
        and we also verify here that we use the configured queue name in that case.
        """
        values = {
            "workers": {"celery": {"keda": {"enabled": True}, "persistence": {"enabled": False}}},
            "executor": executor,
        }
        if queue:
            values.update({"config": {"celery_kubernetes_executor": {"kubernetes_queue": queue}}})

        docs = render_chart(
            values=values,
            show_only=["templates/workers/worker-kedaautoscaler.yaml"],
        )
        expected_query = self.build_query(executor=executor, kubernetes_queue=queue)
        assert jmespath.search("spec.triggers[0].metadata.query", docs[0]) == expected_query

    @pytest.mark.parametrize(
        ("workers_values", "kind"),
        [
            ({"celery": {"keda": {"enabled": True}, "persistence": {"enabled": True}}}, "StatefulSet"),
            ({"celery": {"keda": {"enabled": True}, "persistence": {"enabled": False}}}, "Deployment"),
        ],
    )
    def test_persistence(self, workers_values, kind):
        """If worker persistence is enabled, scaleTargetRef should be StatefulSet else Deployment."""
        docs = render_chart(
            values={
                "workers": workers_values,
                "executor": "CeleryExecutor",
            },
            show_only=["templates/workers/worker-kedaautoscaler.yaml"],
        )

        assert jmespath.search("spec.scaleTargetRef.kind", docs[0]) == kind

    def test_default_keda_db_connection(self):
        """Verify default keda db connection."""
        import base64

        docs = render_chart(
            values={
                "workers": {"celery": {"keda": {"enabled": True}}},
                "executor": "CeleryExecutor",
            },
            show_only=[
                "templates/workers/worker-deployment.yaml",
                "templates/workers/worker-kedaautoscaler.yaml",
                "templates/secrets/metadata-connection-secret.yaml",
            ],
        )
        worker_deployment = docs[0]
        keda_autoscaler = docs[1]
        metadata_connection_secret = docs[2]

        worker_container_env_vars = jmespath.search(
            "spec.template.spec.containers[?name=='worker'].env[].name", worker_deployment
        )
        assert "AIRFLOW_CONN_AIRFLOW_DB" in worker_container_env_vars
        assert "KEDA_DB_CONN" not in worker_container_env_vars

        secret_data = jmespath.search("data", metadata_connection_secret)
        assert "connection" in secret_data.keys()
        assert "@release-name-postgresql" in base64.b64decode(secret_data["connection"]).decode()
        assert "kedaConnection" not in secret_data.keys()

        autoscaler_connection_env_var = jmespath.search(
            "spec.triggers[0].metadata.connectionFromEnv", keda_autoscaler
        )
        assert autoscaler_connection_env_var == "AIRFLOW_CONN_AIRFLOW_DB"

    def test_default_keda_db_connection_pgbouncer_enabled(self):
        """Verify keda db connection when pgbouncer is enabled."""
        import base64

        docs = render_chart(
            values={
                "workers": {"celery": {"keda": {"enabled": True}}},
                "executor": "CeleryExecutor",
                "pgbouncer": {"enabled": True},
            },
            show_only=[
                "templates/workers/worker-deployment.yaml",
                "templates/workers/worker-kedaautoscaler.yaml",
                "templates/secrets/metadata-connection-secret.yaml",
            ],
        )
        worker_deployment = docs[0]
        keda_autoscaler = docs[1]
        metadata_connection_secret = docs[2]

        worker_container_env_vars = jmespath.search(
            "spec.template.spec.containers[?name=='worker'].env[].name", worker_deployment
        )
        assert "AIRFLOW_CONN_AIRFLOW_DB" in worker_container_env_vars
        assert "KEDA_DB_CONN" not in worker_container_env_vars

        secret_data = jmespath.search("data", metadata_connection_secret)
        assert "connection" in secret_data.keys()
        assert "@release-name-pgbouncer" in base64.b64decode(secret_data["connection"]).decode()
        assert "kedaConnection" not in secret_data.keys()

        autoscaler_connection_env_var = jmespath.search(
            "spec.triggers[0].metadata.connectionFromEnv", keda_autoscaler
        )
        assert autoscaler_connection_env_var == "AIRFLOW_CONN_AIRFLOW_DB"

    def test_default_keda_db_connection_pgbouncer_enabled_usePgbouncer_false(self):
        """Verify keda db connection when pgbouncer is enabled and usePgbouncer is false."""
        import base64

        docs = render_chart(
            values={
                "workers": {"celery": {"keda": {"enabled": True, "usePgbouncer": False}}},
                "executor": "CeleryExecutor",
                "pgbouncer": {"enabled": True},
            },
            show_only=[
                "templates/workers/worker-deployment.yaml",
                "templates/workers/worker-kedaautoscaler.yaml",
                "templates/secrets/metadata-connection-secret.yaml",
            ],
        )
        worker_deployment = docs[0]
        keda_autoscaler = docs[1]
        metadata_connection_secret = docs[2]

        worker_container_env_vars = jmespath.search(
            "spec.template.spec.containers[?name=='worker'].env[].name", worker_deployment
        )
        assert "AIRFLOW_CONN_AIRFLOW_DB" in worker_container_env_vars
        assert "KEDA_DB_CONN" in worker_container_env_vars

        secret_data = jmespath.search("data", metadata_connection_secret)
        connection_secret = base64.b64decode(secret_data["connection"]).decode()
        keda_connection_secret = base64.b64decode(secret_data["kedaConnection"]).decode()
        assert "connection" in secret_data.keys()
        assert "@release-name-pgbouncer" in connection_secret
        assert ":6543" in connection_secret
        assert "/release-name-metadata" in connection_secret
        assert "kedaConnection" in secret_data.keys()
        assert "@release-name-postgresql" in keda_connection_secret
        assert ":5432" in keda_connection_secret
        assert "/postgres" in keda_connection_secret

        autoscaler_connection_env_var = jmespath.search(
            "spec.triggers[0].metadata.connectionFromEnv", keda_autoscaler
        )
        assert autoscaler_connection_env_var == "KEDA_DB_CONN"

    def test_mysql_keda_db_connection(self):
        """Verify keda db connection when pgbouncer is enabled."""
        import base64

        docs = render_chart(
            values={
                "data": {"metadataConnection": {"protocol": "mysql", "port": 3306}},
                "workers": {"celery": {"keda": {"enabled": True}}},
                "executor": "CeleryExecutor",
            },
            show_only=[
                "templates/workers/worker-deployment.yaml",
                "templates/workers/worker-kedaautoscaler.yaml",
                "templates/secrets/metadata-connection-secret.yaml",
            ],
        )
        worker_deployment = docs[0]
        keda_autoscaler = docs[1]
        metadata_connection_secret = docs[2]

        worker_container_env_vars = jmespath.search(
            "spec.template.spec.containers[?name=='worker'].env[].name", worker_deployment
        )
        assert "AIRFLOW_CONN_AIRFLOW_DB" in worker_container_env_vars
        assert "KEDA_DB_CONN" in worker_container_env_vars

        keda_autoscaler_metadata = jmespath.search("spec.triggers[0].metadata", keda_autoscaler)
        assert "queryValue" in keda_autoscaler_metadata

        secret_data = jmespath.search("data", metadata_connection_secret)
        keda_connection_secret = base64.b64decode(secret_data["kedaConnection"]).decode()
        assert "connection" in secret_data.keys()
        assert "kedaConnection" in secret_data.keys()
        assert not keda_connection_secret.startswith("//")

        autoscaler_connection_env_var = jmespath.search(
            "spec.triggers[0].metadata.connectionStringFromEnv", keda_autoscaler
        )
        assert autoscaler_connection_env_var == "KEDA_DB_CONN"

    def test_named_worker_keda_db_connection_bypasses_pgbouncer(self):
        docs = render_chart(
            values={
                "executor": "CeleryExecutor",
                "pgbouncer": {"enabled": True},
                "data": {"metadataConnection": {"host": "db"}},
                "workers": {
                    "celery": {
                        "enableDefault": False,
                        "sets": [{"name": "fast", "keda": {"enabled": True, "usePgbouncer": False}}],
                    },
                },
            },
            show_only=[
                "templates/workers/worker-deployment.yaml",
                "templates/workers/worker-kedaautoscaler.yaml",
                "templates/secrets/metadata-connection-secret.yaml",
            ],
        )
        worker_deployment = docs[0]
        keda_autoscaler = docs[1]
        metadata_connection_secret = docs[2]

        autoscaler_connection_env_var = jmespath.search(
            "spec.triggers[0].metadata.connectionFromEnv", keda_autoscaler
        )
        assert autoscaler_connection_env_var == "KEDA_DB_CONN"
        assert self._get_worker_keda_secret_ref(worker_deployment) == {
            "name": jmespath.search("metadata.name", metadata_connection_secret),
            "key": "kedaConnection",
        }
        secret_data = jmespath.search("data", metadata_connection_secret)
        assert b64decode(secret_data["kedaConnection"]).decode() == (
            "postgresql://postgres:postgres@db:5432/postgres?sslmode=disable"
        )
        assert b64decode(secret_data["connection"]).decode() == (
            "postgresql://postgres:postgres@release-name-pgbouncer.default:6543/release-name-metadata"
            "?sslmode=disable"
        )

    def test_named_worker_keda_db_connection_mysql(self):
        docs = render_chart(
            values={
                "executor": "CeleryExecutor",
                "data": {"metadataConnection": {"protocol": "mysql", "host": "db", "port": 3306}},
                "workers": {
                    "celery": {
                        "enableDefault": False,
                        "sets": [{"name": "fast", "keda": {"enabled": True}}],
                    },
                },
            },
            show_only=[
                "templates/workers/worker-deployment.yaml",
                "templates/workers/worker-kedaautoscaler.yaml",
                "templates/secrets/metadata-connection-secret.yaml",
            ],
        )
        worker_deployment = docs[0]
        keda_autoscaler = docs[1]
        metadata_connection_secret = docs[2]

        autoscaler_connection_env_var = jmespath.search(
            "spec.triggers[0].metadata.connectionStringFromEnv", keda_autoscaler
        )
        assert autoscaler_connection_env_var == "KEDA_DB_CONN"
        assert self._get_worker_keda_secret_ref(worker_deployment) == {
            "name": jmespath.search("metadata.name", metadata_connection_secret),
            "key": "kedaConnection",
        }
        secret_data = jmespath.search("data", metadata_connection_secret)
        assert b64decode(secret_data["kedaConnection"]).decode() == "postgres:postgres@tcp(db:3306)/postgres"

    def test_keda_authentication_ref_not_set_by_default(self):
        docs = render_chart(
            values={"workers": {"celery": {"keda": {"enabled": True}}}},
            show_only=["templates/workers/worker-kedaautoscaler.yaml"],
        )

        assert jmespath.search("spec.triggers[0].authenticationRef", docs[0]) is None

    @pytest.mark.parametrize(
        ("authentication_ref", "pgbouncer_enabled", "use_pgbouncer"),
        [
            ({"name": "airflow-keda-db"}, False, True),
            ({"name": "airflow-keda-db"}, True, False),
            ({"name": "airflow-keda-db", "kind": "ClusterTriggerAuthentication"}, False, True),
        ],
    )
    def test_keda_authentication_ref_postgresql(self, authentication_ref, pgbouncer_enabled, use_pgbouncer):
        docs = render_chart(
            values={
                "pgbouncer": {"enabled": pgbouncer_enabled},
                "workers": {
                    "celery": {
                        "keda": {
                            "enabled": True,
                            "usePgbouncer": use_pgbouncer,
                            "authenticationRef": authentication_ref,
                        }
                    }
                },
            },
            show_only=["templates/workers/worker-kedaautoscaler.yaml"],
        )

        trigger = jmespath.search("spec.triggers[0]", docs[0])
        assert trigger["type"] == "postgresql"
        assert trigger["authenticationRef"] == authentication_ref
        assert "connectionFromEnv" not in trigger["metadata"]
        assert trigger["metadata"]["targetQueryValue"] == "1"

    def test_keda_authentication_ref_mysql(self):
        docs = render_chart(
            values={
                "data": {"metadataConnection": {"protocol": "mysql", "port": 3306}},
                "workers": {
                    "celery": {"keda": {"enabled": True, "authenticationRef": {"name": "airflow-keda-db"}}}
                },
            },
            show_only=["templates/workers/worker-kedaautoscaler.yaml"],
        )

        trigger = jmespath.search("spec.triggers[0]", docs[0])
        assert trigger["type"] == "mysql"
        assert trigger["authenticationRef"] == {"name": "airflow-keda-db"}
        assert "connectionStringFromEnv" not in trigger["metadata"]
        assert trigger["metadata"]["queryValue"] == "1"

    @pytest.mark.parametrize(
        "queue",
        [
            # Case 1: Single queue
            "default",
            # Case 2: Multiple queues
            "highcpu,highmem",
            # Case 3: Queues with spaces (testing trim)
            " a , b ",
            # Case 4: Multiple queues with mixed spacing
            "queue1, queue2, queue3",
        ],
    )
    def test_keda_query_queue_list(self, queue):
        """Test that the KEDA query correctly formats the queue list using IN clause."""
        docs = render_chart(
            values={
                "workers": {
                    "celery": {"keda": {"enabled": True}, "queue": queue},
                },
            },
            show_only=["templates/workers/worker-kedaautoscaler.yaml"],
        )

        # Extract the query from the ScaledObject
        # Path: spec.triggers[0].metadata.query
        query = jmespath.search("spec.triggers[0].metadata.query", docs[0])

        expected_query = self.build_query(executor="CeleryExecutor", worker_queues=queue)
        assert query == expected_query

    def test_overwrite_keda_pooling_interval(self):
        docs = render_chart(
            values={"workers": {"celery": {"keda": {"enabled": True, "pollingInterval": 10}}}},
            show_only=["templates/workers/worker-kedaautoscaler.yaml"],
        )

        assert jmespath.search("spec.pollingInterval", docs[0]) == 10

    def test_overwrite_keda_cooldown_period(self):
        docs = render_chart(
            values={"workers": {"celery": {"keda": {"enabled": True, "cooldownPeriod": 10}}}},
            show_only=["templates/workers/worker-kedaautoscaler.yaml"],
        )

        assert jmespath.search("spec.cooldownPeriod", docs[0]) == 10

    def test_overwrite_keda_min_replica_count(self):
        docs = render_chart(
            values={"workers": {"celery": {"keda": {"enabled": True, "minReplicaCount": 10}}}},
            show_only=["templates/workers/worker-kedaautoscaler.yaml"],
        )

        assert jmespath.search("spec.minReplicaCount", docs[0]) == 10

    def test_overwrite_keda_max_replica_count(self):
        docs = render_chart(
            values={"workers": {"celery": {"keda": {"enabled": True, "maxReplicaCount": 5}}}},
            show_only=["templates/workers/worker-kedaautoscaler.yaml"],
        )

        assert jmespath.search("spec.maxReplicaCount", docs[0]) == 5

    @staticmethod
    def _get_env_names(doc):
        return jmespath.search("spec.template.spec.containers[].env[].name", doc) or []

    @staticmethod
    def _get_worker_env_names(doc):
        return jmespath.search("spec.template.spec.containers[?name=='worker'].env[].name", doc) or []

    @staticmethod
    def _get_worker_keda_secret_ref(doc):
        return jmespath.search(
            "spec.template.spec.containers[?name=='worker'].env[] | "
            "[?name=='KEDA_DB_CONN'].valueFrom.secretKeyRef | [0]",
            doc,
        )

    @pytest.mark.parametrize("enable_default", [False, True], ids=["named-only", "with-default"])
    def test_named_workers_share_metadata_secret_with_bypass_set_first(self, enable_default):
        sets = [
            {"name": "direct", "keda": {"usePgbouncer": False}},
            {"name": "pooled", "keda": {"enabled": True}},
        ]
        self._assert_named_workers_share_metadata_secret(sets, enable_default)

    @pytest.mark.parametrize("enable_default", [False, True], ids=["named-only", "with-default"])
    def test_named_workers_share_metadata_secret_with_bypass_set_last(self, enable_default):
        sets = [
            {"name": "pooled", "keda": {"enabled": True}},
            {"name": "direct", "keda": {"usePgbouncer": False}},
        ]
        self._assert_named_workers_share_metadata_secret(sets, enable_default)

    def _assert_named_workers_share_metadata_secret(self, sets, enable_default):
        docs = prepare_k8s_lookup_dict(
            render_chart(
                values={
                    "executor": "CeleryExecutor",
                    "pgbouncer": {"enabled": True},
                    "workers": {
                        "celery": {"enableDefault": enable_default, "keda": {"enabled": True}, "sets": sets}
                    },
                },
                show_only=[
                    "templates/workers/worker-deployment.yaml",
                    "templates/scheduler/scheduler-deployment.yaml",
                    "templates/secrets/metadata-connection-secret.yaml",
                ],
            )
        )
        direct_worker = docs["StatefulSet", "release-name-worker-direct"]
        pooled_worker = docs["StatefulSet", "release-name-worker-pooled"]
        assert "KEDA_DB_CONN" in self._get_worker_env_names(direct_worker)
        assert "KEDA_DB_CONN" not in self._get_worker_env_names(pooled_worker)
        assert "kedaConnection" in docs["Secret", "release-name-metadata"]["data"]
        scheduler = docs["Deployment", "release-name-scheduler"]
        checksum = 'spec.template.metadata.annotations."checksum/metadata-secret"'
        shared_checksum = jmespath.search(checksum, scheduler)
        assert shared_checksum
        assert jmespath.search(checksum, direct_worker) == shared_checksum
        assert jmespath.search(checksum, pooled_worker) == shared_checksum
        if enable_default:
            assert jmespath.search(checksum, docs["StatefulSet", "release-name-worker"]) == shared_checksum

    @pytest.mark.parametrize(
        ("pgbouncer_enabled", "keda"),
        [
            (True, {"enabled": False, "usePgbouncer": False}),
            (True, {"enabled": True, "usePgbouncer": True}),
            (True, {"enabled": True, "usePgbouncer": False, "authenticationRef": {"name": "db-auth"}}),
            (False, {"enabled": True, "usePgbouncer": False}),
        ],
        ids=["disabled", "pgbouncer", "external-auth", "no-pgbouncer"],
    )
    def test_named_worker_without_keda_db_env_does_not_add_secret_key(self, pgbouncer_enabled, keda):
        docs = prepare_k8s_lookup_dict(
            render_chart(
                values={
                    "executor": "CeleryExecutor",
                    "pgbouncer": {"enabled": pgbouncer_enabled},
                    "workers": {
                        "celery": {"keda": {"enabled": True}, "sets": [{"name": "fast", "keda": keda}]}
                    },
                },
                show_only=[
                    "templates/workers/worker-deployment.yaml",
                    "templates/secrets/metadata-connection-secret.yaml",
                ],
            )
        )
        worker = docs["StatefulSet", "release-name-worker-fast"]
        assert "KEDA_DB_CONN" not in self._get_worker_env_names(worker)
        assert "kedaConnection" not in docs["Secret", "release-name-metadata"]["data"]

    def test_worker_keda_db_conn_not_leaked_to_other_components(self):
        docs = render_chart(
            values={
                "workers": {"celery": {"keda": {"enabled": True, "usePgbouncer": False}}},
                "executor": "CeleryExecutor",
                "pgbouncer": {"enabled": True},
            },
            show_only=[
                "templates/workers/worker-deployment.yaml",
                "templates/scheduler/scheduler-deployment.yaml",
                "templates/api-server/api-server-deployment.yaml",
                "templates/dag-processor/dag-processor-deployment.yaml",
                "templates/triggerer/triggerer-deployment.yaml",
            ],
        )
        worker, scheduler, api_server, dag_processor, triggerer = docs
        assert "KEDA_DB_CONN" in self._get_worker_env_names(worker)
        assert "KEDA_DB_CONN" not in self._get_env_names(scheduler)
        assert "KEDA_DB_CONN" not in self._get_env_names(api_server)
        assert "KEDA_DB_CONN" not in self._get_env_names(dag_processor)
        assert "KEDA_DB_CONN" not in self._get_env_names(triggerer)

    def test_triggerer_keda_db_conn_not_leaked_to_other_components(self):
        docs = render_chart(
            values={
                "triggerer": {"keda": {"enabled": True, "usePgbouncer": False}},
                "executor": "CeleryExecutor",
                "pgbouncer": {"enabled": True},
            },
            show_only=[
                "templates/triggerer/triggerer-deployment.yaml",
                "templates/workers/worker-deployment.yaml",
                "templates/scheduler/scheduler-deployment.yaml",
            ],
        )
        triggerer, worker, scheduler = docs
        assert "KEDA_DB_CONN" in self._get_env_names(triggerer)
        assert "KEDA_DB_CONN" not in self._get_env_names(worker)
        assert "KEDA_DB_CONN" not in self._get_env_names(scheduler)

    @pytest.mark.parametrize(
        "values",
        [
            {"data": {"metadataConnection": {"protocol": "mysql", "port": 3306}}},
            {"pgbouncer": {"enabled": True}},
        ],
    )
    def test_worker_keda_db_conn_not_set_with_authentication_ref(self, values):
        docs = render_chart(
            values={
                **values,
                "executor": "CeleryExecutor",
                "workers": {
                    "celery": {
                        "keda": {
                            "enabled": True,
                            "usePgbouncer": False,
                            "authenticationRef": {"name": "airflow-keda-db"},
                        }
                    }
                },
                "triggerer": {"keda": {"enabled": True, "usePgbouncer": False}},
            },
            show_only=[
                "templates/workers/worker-deployment.yaml",
                "templates/triggerer/triggerer-deployment.yaml",
            ],
        )
        worker, triggerer = docs
        assert "KEDA_DB_CONN" not in self._get_worker_env_names(worker)
        assert "KEDA_DB_CONN" in self._get_env_names(triggerer)
