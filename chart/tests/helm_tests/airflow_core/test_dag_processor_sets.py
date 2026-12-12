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

import json
import re
import shlex
from pathlib import Path
from shutil import copytree
from subprocess import CalledProcessError

import jmespath
import pytest
from chart_utils.helm_template_generator import render_chart

DEPLOYMENT = "templates/dag-processor/dag-processor-deployment.yaml"
PDB = "templates/dag-processor/dag-processor-poddisruptionbudget.yaml"
SERVICE_ACCOUNT = "templates/dag-processor/dag-processor-serviceaccount.yaml"
BUNDLES = [
    {"name": "bundle1", "classpath": "a.B", "kwargs": {}},
    {"name": "bundle2", "classpath": "a.B", "kwargs": {}},
]
CONFIG_BUNDLES = [
    {"name": "team-a", "classpath": "a.B", "kwargs": {}},
    {"name": "team-b", "classpath": "a.B", "kwargs": {}},
]
BUNDLE_LIST_ENV = "AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST"
SIMILAR_BUNDLES = [
    {"name": "b1", "classpath": "a.B", "kwargs": {}},
    {"name": "b10", "classpath": "a.B", "kwargs": {}},
]


def _selects(selector, labels):
    for key, value in selector.get("matchLabels", {}).items():
        if labels.get(key) != value:
            return False
    for expression in selector.get("matchExpressions", []):
        key, operator, values = expression["key"], expression["operator"], expression.get("values", [])
        if operator == "In" and labels.get(key) not in values:
            return False
        if operator == "NotIn" and labels.get(key) in values:
            return False
        if operator == "Exists" and key not in labels:
            return False
        if operator == "DoesNotExist" and key in labels:
            return False
    return True


def _render_pdb_selection(dag_processor):
    docs = render_chart(name="test", values={"dagProcessor": dag_processor}, show_only=[DEPLOYMENT, PDB])
    pods = {
        doc["metadata"]["name"]: doc["spec"]["template"]["metadata"]["labels"]
        for doc in docs
        if doc["kind"] == "Deployment"
    }
    selectors = {
        doc["metadata"]["name"]: doc["spec"]["selector"]
        for doc in docs
        if doc["kind"] == "PodDisruptionBudget"
    }
    return {
        pod: [name for name, selector in selectors.items() if _selects(selector, labels)]
        for pod, labels in pods.items()
    }


class TestDagProcessorSets:
    """Tests Dag processor sets."""

    def test_default_renders_only_default_dag_processor(self):
        docs = render_chart(name="test", show_only=[DEPLOYMENT])

        assert jmespath.search("[*].metadata.name", docs) == ["test-dag-processor"]
        assert jmespath.search("spec.selector.matchLabels", docs[0]) == {
            "tier": "airflow",
            "component": "dag-processor",
            "release": "test",
        }

    @pytest.mark.parametrize(
        ("enable_default", "expected"),
        [
            (True, ["test-dag-processor", "test-dag-processor-set1", "test-dag-processor-set2"]),
            (False, ["test-dag-processor-set1", "test-dag-processor-set2"]),
        ],
    )
    def test_create_multiple_dag_processor_sets(self, enable_default, expected):
        docs = render_chart(
            name="test",
            values={
                "dagProcessor": {
                    "enableDefault": enable_default,
                    "sets": [{"name": "set1"}, {"name": "set2"}],
                }
            },
            show_only=[DEPLOYMENT],
        )

        assert jmespath.search("[*].metadata.name", docs) == expected

    @pytest.mark.parametrize(
        ("dag_processor", "expected"),
        [
            ({"sets": [{"name": "set1"}]}, ["test-dag-processor-set1"]),
            ({"sets": [{"name": "set1"}], "enableDefault": None}, ["test-dag-processor-set1"]),
            (
                {"sets": [{"name": "set1"}], "enableDefault": True},
                ["test-dag-processor", "test-dag-processor-set1"],
            ),
            ({"sets": [], "enableDefault": None}, ["test-dag-processor"]),
        ],
    )
    def test_enable_default_is_derived_from_sets(self, dag_processor, expected):
        docs = render_chart(name="test", values={"dagProcessor": dag_processor}, show_only=[DEPLOYMENT])

        assert jmespath.search("[*].metadata.name", docs) == expected

    def test_set_labels_and_selector(self):
        docs = render_chart(
            values={"dagProcessor": {"enableDefault": False, "sets": [{"name": "set1"}]}},
            show_only=[DEPLOYMENT],
        )

        assert jmespath.search('spec.selector.matchLabels."dag-processor-set"', docs[0]) == "set1"
        assert jmespath.search('spec.template.metadata.labels."dag-processor-set"', docs[0]) == "set1"

    def test_set_overwrites_parent_values(self):
        docs = render_chart(
            name="test",
            values={
                "dagProcessor": {
                    "enableDefault": True,
                    "replicas": 1,
                    "resources": {"limits": {"cpu": "1"}},
                    "sets": [
                        {"name": "big", "replicas": 3, "resources": {"limits": {"memory": "4Gi"}}},
                        {"name": "small"},
                    ],
                }
            },
            show_only=[DEPLOYMENT],
        )

        assert jmespath.search("[*].spec.replicas", docs) == [1, 3, 1]
        assert jmespath.search("[*].spec.template.spec.containers[0].resources", docs) == [
            {"limits": {"cpu": "1"}},
            {"limits": {"memory": "4Gi"}},
            {"limits": {"cpu": "1"}},
        ]

    def test_bundle_names_are_appended_to_args(self):
        docs = render_chart(
            name="test",
            values={
                "dagProcessor": {
                    "enableDefault": False,
                    "dagBundleConfigList": BUNDLES,
                    "sets": [
                        {"name": "one", "bundleNames": ["bundle1"]},
                        {"name": "both", "bundleNames": ["bundle1", "bundle2"]},
                    ],
                }
            },
            show_only=[DEPLOYMENT],
        )

        assert jmespath.search("[*].spec.template.spec.containers[0].args", docs) == [
            ["bash", "-c", "exec airflow dag-processor --bundle-name 'bundle1'"],
            ["bash", "-c", "exec airflow dag-processor --bundle-name 'bundle1' --bundle-name 'bundle2'"],
        ]

    def test_bundle_names_on_default_dag_processor(self):
        docs = render_chart(
            values={"dagProcessor": {"dagBundleConfigList": BUNDLES, "bundleNames": ["bundle2"]}},
            show_only=[DEPLOYMENT],
        )

        assert jmespath.search("spec.template.spec.containers[0].args[-1]", docs[0]) == (
            "exec airflow dag-processor --bundle-name 'bundle2'"
        )

    def test_args_untouched_without_bundle_names(self):
        docs = render_chart(
            values={"dagProcessor": {"enableDefault": False, "sets": [{"name": "set1"}]}},
            show_only=[DEPLOYMENT],
        )

        assert jmespath.search("spec.template.spec.containers[0].args", docs[0]) == [
            "bash",
            "-c",
            "exec airflow dag-processor",
        ]

    def test_all_bundles_stay_in_shared_config(self):
        docs = render_chart(
            values={
                "dagProcessor": {
                    "enableDefault": False,
                    "dagBundleConfigList": BUNDLES,
                    "sets": [{"name": "one", "bundleNames": ["bundle1"]}],
                }
            },
            show_only=["templates/configmaps/configmap.yaml"],
        )

        assert "bundle1" in docs[0]["data"]["airflow.cfg"]
        assert "bundle2" in docs[0]["data"]["airflow.cfg"]

    @pytest.mark.parametrize(
        ("dag_processor", "message"),
        [
            (
                {"dagBundleConfigList": BUNDLES, "sets": [{"name": "one", "bundleNames": ["unknown"]}]},
                'Bundle "unknown" is not defined',
            ),
            ({"sets": [{"replicas": 2}]}, "missing property 'name'|name is required"),
            (
                {"sets": [{"name": "one", "dagBundleConfigList": BUNDLES}]},
                "cannot define `dagBundleConfigList`",
            ),
            ({"sets": [{"name": "one", "enabled": False}]}, "cannot define `enabled`"),
            ({"sets": [{"name": "one"}, {"name": "one"}]}, 'the name "one" more than once'),
            ({"sets": [{"name": "default"}]}, "cannot be named `default`"),
            ({"enableDefault": False, "sets": [{"name": "default"}]}, "cannot be named `default`"),
            ({"sets": [{"name": "team_a"}]}, "not a valid DNS-1123 label"),
            ({"sets": [{"name": "Team"}]}, "not a valid DNS-1123 label"),
            ({"sets": [{"name": "-team"}]}, "not a valid DNS-1123 label"),
            ({"sets": [{"name": "team-"}]}, "not a valid DNS-1123 label"),
            ({"sets": [{"name": "a" * 64}]}, "not a valid DNS-1123 label"),
            ({"sets": [], "enableDefault": False}, "no Dag processor would run"),
            (
                {"dagBundleConfigList": BUNDLES, "bundleNames": ["unknown"], "sets": [{"name": "one"}]},
                'Bundle "unknown" is not defined',
            ),
        ],
    )
    def test_invalid_sets_fail(self, dag_processor, message):
        with pytest.raises(CalledProcessError) as ex_ctx:
            render_chart(values={"dagProcessor": dag_processor}, show_only=[DEPLOYMENT])

        assert re.search(message, ex_ctx.value.stderr.decode())

    def test_bundle_names_are_checked_against_bundles_set_in_config(self):
        docs = render_chart(
            values={
                "config": {"dag_processor": {"dag_bundle_config_list": json.dumps(CONFIG_BUNDLES)}},
                "dagProcessor": {
                    "enableDefault": False,
                    "sets": [
                        {"name": "team-a", "bundleNames": ["team-a"]},
                        {"name": "team-b", "bundleNames": ["team-b"]},
                    ],
                },
            },
            show_only=[DEPLOYMENT],
        )

        assert [jmespath.search("spec.template.spec.containers[0].args[2]", doc) for doc in docs] == [
            "exec airflow dag-processor --bundle-name 'team-a'",
            "exec airflow dag-processor --bundle-name 'team-b'",
        ]

    def test_bundle_missing_from_bundles_set_in_config_fails(self):
        with pytest.raises(CalledProcessError) as ex_ctx:
            render_chart(
                values={
                    "config": {"dag_processor": {"dag_bundle_config_list": json.dumps(CONFIG_BUNDLES)}},
                    "dagProcessor": {"sets": [{"name": "one", "bundleNames": ["dags-folder"]}]},
                },
                show_only=[DEPLOYMENT],
            )

        assert 'Bundle "dags-folder" is not defined' in ex_ctx.value.stderr.decode()

    @pytest.mark.parametrize(
        "values",
        [
            pytest.param(
                {"config": {"dag_processor": {"dag_bundle_config_list": "not json"}}}, id="not-json"
            ),
            pytest.param(
                {"config": {"dag_processor": {"dag_bundle_config_list": '[{"classpath": "a.B"}]'}}},
                id="bundle-without-name",
            ),
            pytest.param({"env": [{"name": BUNDLE_LIST_ENV, "value": "[]"}]}, id="env"),
            pytest.param(
                {"secret": [{"envName": BUNDLE_LIST_ENV, "secretName": "bundles", "secretKey": "list"}]},
                id="secret",
            ),
            pytest.param(
                {"dagProcessor": {"env": [{"name": BUNDLE_LIST_ENV, "value": "[]"}]}}, id="dag-processor-env"
            ),
            pytest.param(
                {
                    "dagProcessor": {
                        "sets": [{"name": "one", "env": [{"name": BUNDLE_LIST_ENV, "value": "[]"}]}]
                    }
                },
                id="set-env",
            ),
        ],
    )
    def test_bundle_names_are_not_checked_when_bundles_are_unknown(self, values):
        dag_processor = values.get("dagProcessor", {})
        sets = dag_processor.get("sets", [{"name": "one"}])
        docs = render_chart(
            values={
                **values,
                "dagProcessor": {
                    **dag_processor,
                    "sets": [{**sets[0], "bundleNames": ["unknown"]}],
                },
            },
            show_only=[DEPLOYMENT],
        )

        assert jmespath.search("spec.template.spec.containers[0].args[2]", docs[0]) == (
            "exec airflow dag-processor --bundle-name 'unknown'"
        )

    def test_pdb_per_set(self):
        docs = render_chart(
            name="test",
            values={
                "dagProcessor": {
                    "enableDefault": True,
                    "podDisruptionBudget": {"enabled": True},
                    "sets": [
                        {"name": "one", "podDisruptionBudget": {"config": {"maxUnavailable": 2}}},
                        {"name": "two", "podDisruptionBudget": {"enabled": False}},
                    ],
                }
            },
            show_only=[PDB],
        )

        assert jmespath.search("[*].metadata.name", docs) == [
            "test-dag-processor-pdb",
            "test-dag-processor-pdb-one",
        ]
        assert jmespath.search('[1].spec.selector.matchLabels."dag-processor-set"', docs) == "one"
        assert jmespath.search("[1].spec.maxUnavailable", docs) == 2

    def test_dag_processor_disabled_renders_nothing(self):
        docs = render_chart(
            values={"dagProcessor": {"enabled": False, "sets": [{"name": "one"}]}},
            show_only=[DEPLOYMENT],
        )

        assert docs == []

    @pytest.mark.parametrize(
        ("sets", "expected"),
        [
            (
                [{"name": "one"}, {"name": "two"}],
                {
                    "test-dag-processor": ["test-dag-processor-pdb"],
                    "test-dag-processor-one": ["test-dag-processor-pdb-one"],
                    "test-dag-processor-two": ["test-dag-processor-pdb-two"],
                },
            ),
            (
                [{"name": "one"}, {"name": "two", "podDisruptionBudget": {"enabled": False}}],
                {
                    "test-dag-processor": ["test-dag-processor-pdb"],
                    "test-dag-processor-one": ["test-dag-processor-pdb-one"],
                    "test-dag-processor-two": [],
                },
            ),
            ([], {"test-dag-processor": ["test-dag-processor-pdb"]}),
        ],
    )
    def test_each_pod_is_selected_by_at_most_its_own_pdb(self, sets, expected):
        selection = _render_pdb_selection(
            {"enableDefault": True, "podDisruptionBudget": {"enabled": True}, "sets": sets}
        )

        assert selection == expected

    def test_default_pdb_selector_is_unchanged_without_sets(self):
        docs = render_chart(
            name="test",
            values={"dagProcessor": {"podDisruptionBudget": {"enabled": True}}},
            show_only=[PDB],
        )

        assert docs[0]["spec"]["selector"] == {
            "matchLabels": {"tier": "airflow", "component": "dag-processor", "release": "test"}
        }

    def test_set_service_account_override_is_created(self):
        docs = render_chart(
            name="test",
            values={
                "dagProcessor": {
                    "enableDefault": True,
                    "sets": [
                        {"name": "one", "serviceAccount": {"create": True, "name": "team-a"}},
                        {"name": "two"},
                    ],
                }
            },
            show_only=[SERVICE_ACCOUNT, DEPLOYMENT],
        )

        accounts = [doc["metadata"]["name"] for doc in docs if doc["kind"] == "ServiceAccount"]
        referenced = {
            doc["spec"]["template"]["spec"]["serviceAccountName"]
            for doc in docs
            if doc["kind"] == "Deployment"
        }
        assert sorted(accounts) == ["team-a", "test-airflow-dag-processor"]
        assert referenced == set(accounts)

    @pytest.mark.parametrize(
        ("sets", "expected"),
        [
            ([{"name": "one"}, {"name": "two"}], ["test-airflow-dag-processor"]),
            (
                [
                    {"name": "one", "serviceAccount": {"name": "shared"}},
                    {"name": "two", "serviceAccount": {"name": "shared"}},
                ],
                ["shared"],
            ),
        ],
    )
    def test_shared_service_account_is_rendered_once(self, sets, expected):
        docs = render_chart(
            name="test",
            values={"dagProcessor": {"enableDefault": False, "sets": sets}},
            show_only=[SERVICE_ACCOUNT],
        )

        assert jmespath.search("[*].metadata.name", docs) == expected

    @pytest.mark.parametrize(
        ("annotations", "sets"),
        [
            (
                {},
                [
                    {"name": "one", "serviceAccount": {"name": "shared", "annotations": {"owner": "one"}}},
                    {"name": "two", "serviceAccount": {"name": "shared", "annotations": {"owner": "two"}}},
                ],
            ),
            (
                {"owner": "{{ .Values.dagProcessor.name }}"},
                [
                    {"name": "one", "serviceAccount": {"name": "shared"}},
                    {"name": "two", "serviceAccount": {"name": "shared"}},
                ],
            ),
        ],
    )
    def test_conflicting_service_account_config_fails(self, annotations, sets):
        with pytest.raises(CalledProcessError) as ex_ctx:
            render_chart(
                values={
                    "dagProcessor": {
                        "enableDefault": False,
                        "serviceAccount": {"annotations": annotations},
                        "sets": sets,
                    }
                },
                show_only=[SERVICE_ACCOUNT],
            )

        assert "conflicting" in ex_ctx.value.stderr.decode()

    def test_set_service_account_annotations_are_templated_with_set_values(self):
        docs = render_chart(
            name="test",
            values={
                "dagProcessor": {
                    "enableDefault": True,
                    "serviceAccount": {
                        "name": "parent",
                        "annotations": {"role": "{{ .Values.dagProcessor.serviceAccount.name }}"},
                    },
                    "sets": [{"name": "one", "serviceAccount": {"name": "team-a"}}],
                }
            },
            show_only=[SERVICE_ACCOUNT],
        )

        assert {doc["metadata"]["name"]: doc["metadata"]["annotations"]["role"] for doc in docs} == {
            "parent": "parent",
            "team-a": "team-a",
        }

    def test_set_container_env_is_templated_with_set_values(self):
        env = [{"name": "SET", "value": "{{ .Values.dagProcessor.name }}"}]
        docs = render_chart(
            name="test",
            values={
                "dagProcessor": {
                    "enableDefault": True,
                    "waitForMigrations": {"env": env},
                    "logGroomerSidecar": {"env": env},
                    "sets": [{"name": "one"}],
                }
            },
            show_only=[DEPLOYMENT],
        )

        for doc, expected in zip(docs, ["default", "one"], strict=True):
            pod = doc["spec"]["template"]["spec"]
            init_env = jmespath.search("initContainers[?name=='wait-for-airflow-migrations'] | [0].env", pod)
            sidecar_env = jmespath.search("containers[?name=='dag-processor-log-groomer'] | [0].env", pod)
            assert {"name": "SET", "value": expected} in init_env
            assert {"name": "SET", "value": expected} in sidecar_env

    def test_custom_command_and_args_are_passed_through(self):
        docs = render_chart(
            values={
                "dagProcessor": {
                    "enableDefault": False,
                    "dagBundleConfigList": BUNDLES,
                    "command": ["airflow"],
                    "args": ["dag-processor", "--bundle-name", "bundle1"],
                    "sets": [{"name": "one", "bundleNames": ["bundle1"]}],
                }
            },
            show_only=[DEPLOYMENT],
        )

        container = docs[0]["spec"]["template"]["spec"]["containers"][0]
        assert container["command"] == ["airflow"]
        assert container["args"] == ["dag-processor", "--bundle-name", "bundle1"]

    def test_bundle_names_not_passed_by_custom_args_fail(self):
        with pytest.raises(CalledProcessError) as ex_ctx:
            render_chart(
                values={
                    "dagProcessor": {
                        "enableDefault": False,
                        "dagBundleConfigList": BUNDLES,
                        "command": ["airflow"],
                        "args": ["dag-processor"],
                        "sets": [{"name": "one", "bundleNames": ["bundle1"]}],
                    }
                },
                show_only=[DEPLOYMENT],
            )

        assert "do not select" in ex_ctx.value.stderr.decode()

    @pytest.mark.parametrize(
        "args",
        [
            ["dag-processor", "--bundle-name", "b10"],
            ["dag-processor", "--bundle-name=b10"],
            ["bash", "-c", "exec airflow dag-processor --bundle-name 'b10'"],
            ["dag-processor", "--bundle-name", "xb1"],
            ["dag-processor", "--other", "b1"],
            ["dag-processor", "-B", "b10"],
            ["dag-processor", "-Bb10"],
        ],
    )
    def test_bundle_name_must_match_the_whole_argument(self, args):
        with pytest.raises(CalledProcessError) as ex_ctx:
            render_chart(
                values={
                    "dagProcessor": {
                        "enableDefault": False,
                        "dagBundleConfigList": SIMILAR_BUNDLES,
                        "command": ["airflow"],
                        "args": args,
                        "sets": [{"name": "one", "bundleNames": ["b1"]}],
                    }
                },
                show_only=[DEPLOYMENT],
            )

        assert 'do not select bundle "b1"' in ex_ctx.value.stderr.decode()

    @pytest.mark.parametrize(
        ("command", "args"),
        [
            (["airflow"], ["dag-processor", "--bundle-name", "b1"]),
            (["airflow"], ["dag-processor", "--bundle-name=b1"]),
            (["airflow"], ["dag-processor", "--bundle-name", "b10", "--bundle-name", "b1"]),
            (["airflow"], ["bash", "-c", "exec airflow dag-processor --bundle-name 'b1'"]),
            (["airflow"], ["dag-processor", "-B", "b1"]),
            (["airflow"], ["dag-processor", "-Bb1"]),
            (["airflow"], ["dag-processor", "-B=b1"]),
            (["bash", "-c", "exec airflow dag-processor -B b1"], None),
        ],
    )
    def test_bundle_name_in_custom_command_or_args_is_accepted(self, command, args):
        docs = render_chart(
            values={
                "dagProcessor": {
                    "enableDefault": False,
                    "dagBundleConfigList": SIMILAR_BUNDLES,
                    "command": command,
                    "args": args,
                    "sets": [{"name": "one", "bundleNames": ["b1"]}],
                }
            },
            show_only=[DEPLOYMENT],
        )

        container = docs[0]["spec"]["template"]["spec"]["containers"][0]
        assert container["command"] == command
        assert container.get("args") == args

    @pytest.mark.parametrize("name", ['it\'s $(b) "x"', "a: b", "a #b"])
    def test_bundle_names_are_shell_quoted(self, name):
        docs = render_chart(
            values={
                "dagProcessor": {
                    "dagBundleConfigList": [{"name": name, "classpath": "a.B", "kwargs": {}}],
                    "bundleNames": [name],
                }
            },
            show_only=[DEPLOYMENT],
        )

        command = docs[0]["spec"]["template"]["spec"]["containers"][0]["args"][-1]
        assert shlex.split(command) == ["exec", "airflow", "dag-processor", "--bundle-name", name]

    def test_set_name_label_is_a_string(self):
        docs = render_chart(
            name="test",
            values={
                "dagProcessor": {
                    "enableDefault": False,
                    "podDisruptionBudget": {"enabled": True},
                    "sets": [{"name": "123"}],
                }
            },
            show_only=[DEPLOYMENT, PDB],
        )

        deployment, pdb = docs
        assert deployment["spec"]["selector"]["matchLabels"]["dag-processor-set"] == "123"
        assert deployment["spec"]["template"]["metadata"]["labels"]["dag-processor-set"] == "123"
        assert pdb["spec"]["selector"]["matchLabels"]["dag-processor-set"] == "123"

    def test_set_strategy_replaces_parent_strategy(self):
        docs = render_chart(
            name="test",
            values={
                "dagProcessor": {
                    "enableDefault": True,
                    "sets": [{"name": "one", "strategy": {"type": "Recreate"}}],
                }
            },
            show_only=[DEPLOYMENT],
        )

        assert docs[0]["spec"]["strategy"] == {"rollingUpdate": {"maxSurge": "100%", "maxUnavailable": "50%"}}
        assert docs[1]["spec"]["strategy"] == {"type": "Recreate"}


@pytest.fixture(scope="class")
def chart_with_bundle_overlaps(tmp_path_factory) -> str:
    """Copy of the chart with a template that exposes ``dagProcessor.bundleOverlaps``, used by NOTES.txt."""
    chart_dir = tmp_path_factory.mktemp("chart") / "chart"
    copytree(Path(__file__).parents[3], chart_dir)
    (chart_dir / "templates" / "bundle-overlaps.yaml").write_text(
        "apiVersion: v1\n"
        "kind: ConfigMap\n"
        "metadata:\n"
        "  name: bundle-overlaps\n"
        "  labels:\n"
        "    tier: test\n"
        "data:\n"
        '  overlaps: {{ include "dagProcessor.bundleOverlaps" . | fromYaml | toJson | quote }}\n'
    )
    return chart_dir.as_posix()


class TestDagProcessorBundleOverlaps:
    """Tests the bundles reported by the NOTES.txt warning."""

    @pytest.mark.parametrize(
        ("dag_processor", "expected"),
        [
            ({}, {}),
            (
                {
                    "sets": [
                        {"name": "one", "bundleNames": ["bundle1"]},
                        {"name": "two", "bundleNames": ["bundle2"]},
                    ]
                },
                {},
            ),
            (
                {
                    "sets": [
                        {"name": "one", "bundleNames": ["bundle1"]},
                        {"name": "two", "bundleNames": ["bundle1"]},
                    ]
                },
                {"bundle1": ["one", "two"]},
            ),
            ({"sets": [{"name": "one", "bundleNames": ["bundle1", "bundle1"]}]}, {}),
            (
                {"enableDefault": True, "sets": [{"name": "one", "bundleNames": ["bundle1"]}]},
                {"bundle1": ["default", "one"]},
            ),
            (
                {"sets": [{"name": "one", "bundleNames": ["bundle1"]}, {"name": "all"}]},
                {"bundle1": ["one", "all"]},
            ),
            (
                {"bundleNames": ["bundle2"], "sets": [{"name": "one"}, {"name": "two", "bundleNames": []}]},
                {"bundle2": ["one", "two"]},
            ),
        ],
    )
    def test_bundle_overlaps(self, chart_with_bundle_overlaps, dag_processor, expected):
        docs = render_chart(
            values={"dagProcessor": {"dagBundleConfigList": BUNDLES, **dag_processor}},
            show_only=["templates/bundle-overlaps.yaml"],
            chart_dir=chart_with_bundle_overlaps,
        )

        assert json.loads(docs[0]["data"]["overlaps"]) == expected

    @pytest.mark.parametrize(
        ("values", "expected"),
        [
            pytest.param(
                {"config": {"dag_processor": {"dag_bundle_config_list": json.dumps(CONFIG_BUNDLES)}}},
                {"team-a": ["default", "one", "all"], "team-b": ["default", "all"]},
                id="config",
            ),
            # The bundles parsed by every Dag processor are unknown, so only the selected ones are reported
            pytest.param(
                {"config": {"dag_processor": {"dag_bundle_config_list": "not json"}}},
                {"team-a": ["default", "one", "all"]},
                id="not-json",
            ),
            pytest.param(
                {
                    "config": {"dag_processor": {"dag_bundle_config_list": json.dumps(CONFIG_BUNDLES)}},
                    "env": [{"name": BUNDLE_LIST_ENV, "value": "[]"}],
                },
                {"team-a": ["default", "one", "all"]},
                id="env",
            ),
        ],
    )
    def test_bundle_overlaps_use_bundles_set_in_config(self, chart_with_bundle_overlaps, values, expected):
        docs = render_chart(
            values={
                **values,
                "dagProcessor": {
                    "enableDefault": True,
                    "sets": [{"name": "one", "bundleNames": ["team-a"]}, {"name": "all"}],
                },
            },
            show_only=["templates/bundle-overlaps.yaml"],
            chart_dir=chart_with_bundle_overlaps,
        )

        assert json.loads(docs[0]["data"]["overlaps"]) == expected
