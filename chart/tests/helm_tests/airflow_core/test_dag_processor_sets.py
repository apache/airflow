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
from subprocess import CalledProcessError

import jmespath
import pytest
from chart_utils.helm_template_generator import render_chart

DEPLOYMENT = "templates/dag-processor/dag-processor-deployment.yaml"
PDB = "templates/dag-processor/dag-processor-poddisruptionbudget.yaml"
SERVICE_ACCOUNT = "templates/dag-processor/dag-processor-serviceaccount.yaml"
CONFIGMAP = "templates/configmaps/configmap.yaml"
BUNDLE_LIST_ENV = "AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST"


def _bundle(name):
    return {"name": name, "classpath": "a.B", "kwargs": {}}


def _set(name, *bundle_names, **values):
    """A set with its own ``dagBundleConfigList``, one bundle named after the set unless names are given."""
    return {"name": name, "dagBundleConfigList": [_bundle(b) for b in bundle_names or (name,)], **values}


TEAM_SETS = {
    "enableDefault": True,
    "dagBundleConfigList": [_bundle("dags-folder")],
    "sets": [_set("team-a", "a1", "a2"), _set("misc", "shared")],
}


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


def _shared_bundle_names(values):
    docs = render_chart(values=values, show_only=[CONFIGMAP])
    line = re.search(r"^\s*dag_bundle_config_list = (.*)$", docs[0]["data"]["airflow.cfg"], re.MULTILINE)
    return [bundle["name"] for bundle in json.loads(line.group(1))]


def _bundle_list_envs(doc):
    env = doc["spec"]["template"]["spec"]["containers"][0]["env"]
    return [item for item in env if item["name"] == BUNDLE_LIST_ENV]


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
            values={"dagProcessor": {"enableDefault": enable_default, "sets": [_set("set1"), _set("set2")]}},
            show_only=[DEPLOYMENT],
        )

        assert jmespath.search("[*].metadata.name", docs) == expected

    @pytest.mark.parametrize(
        ("dag_processor", "expected"),
        [
            ({"sets": [_set("set1")]}, ["test-dag-processor-set1"]),
            ({"sets": [_set("set1")], "enableDefault": None}, ["test-dag-processor-set1"]),
            (
                {"sets": [_set("set1")], "enableDefault": True},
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
                        _set("big", replicas=3, resources={"limits": {"memory": "4Gi"}}),
                        _set("small"),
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

    def test_bundles_of_each_dag_processor_are_passed_as_args(self):
        docs = render_chart(values={"dagProcessor": TEAM_SETS}, show_only=[DEPLOYMENT])

        assert jmespath.search("[*].spec.template.spec.containers[0].args[-1]", docs) == [
            "exec airflow dag-processor --bundle-name 'dags-folder'",
            "exec airflow dag-processor --bundle-name 'a1' --bundle-name 'a2'",
            "exec airflow dag-processor --bundle-name 'shared'",
        ]

    @pytest.mark.parametrize("set_values", [{}, {"dagBundleConfigList": []}])
    def test_set_without_its_own_bundles_uses_the_parent_bundles(self, set_values):
        docs = render_chart(
            values={
                "dagProcessor": {
                    "dagBundleConfigList": [_bundle("bundle1"), _bundle("bundle2")],
                    "sets": [{"name": "one", **set_values}],
                }
            },
            show_only=[DEPLOYMENT],
        )

        assert jmespath.search("spec.template.spec.containers[0].args[-1]", docs[0]) == (
            "exec airflow dag-processor --bundle-name 'bundle1' --bundle-name 'bundle2'"
        )

    def test_args_untouched_without_sets(self):
        docs = render_chart(
            values={"dagProcessor": {"dagBundleConfigList": [_bundle("bundle1"), _bundle("bundle2")]}},
            show_only=[DEPLOYMENT],
        )

        assert jmespath.search("spec.template.spec.containers[0].args", docs[0]) == [
            "bash",
            "-c",
            "exec airflow dag-processor",
        ]

    @pytest.mark.parametrize(
        ("dag_processor", "expected"),
        [
            pytest.param(TEAM_SETS, ["dags-folder", "a1", "a2", "shared"], id="with-default"),
            pytest.param({**TEAM_SETS, "enableDefault": False}, ["a1", "a2", "shared"], id="without-default"),
            pytest.param(
                {"dagBundleConfigList": [_bundle("dags-folder")], "sets": [{"name": "one"}, _set("two")]},
                ["dags-folder", "two"],
                id="set-uses-parent-bundles",
            ),
            pytest.param({"dagBundleConfigList": [_bundle("dags-folder")]}, ["dags-folder"], id="no-sets"),
            pytest.param({**TEAM_SETS, "enabled": False}, ["dags-folder"], id="dag-processor-disabled"),
        ],
    )
    def test_shared_config_lists_the_bundles_of_every_dag_processor(self, dag_processor, expected):
        assert _shared_bundle_names({"dagProcessor": dag_processor}) == expected

    def test_config_checksum_is_the_same_for_every_dag_processor(self):
        docs = render_chart(values={"dagProcessor": TEAM_SETS}, show_only=[DEPLOYMENT])

        checksums = {
            jmespath.search('spec.template.metadata.annotations."checksum/airflow-config"', doc)
            for doc in docs
        }
        assert len(checksums) == 1

    @pytest.mark.parametrize("airflow_version", ["3.3.1", "3.4.0"])
    def test_each_dag_processor_gets_only_its_bundles_from_airflow_3_3_1(self, airflow_version):
        docs = render_chart(
            values={"airflowVersion": airflow_version, "dagProcessor": TEAM_SETS}, show_only=[DEPLOYMENT]
        )

        bundle_names = [
            [bundle["name"] for bundle in json.loads(env["value"])]
            for doc in docs
            for env in _bundle_list_envs(doc)
        ]
        assert bundle_names == [["dags-folder"], ["a1", "a2"], ["shared"]]

    @pytest.mark.parametrize(
        ("airflow_version", "dag_processor"),
        [
            pytest.param("3.3.0", TEAM_SETS, id="before-3.3.1"),
            pytest.param("3.1.0", TEAM_SETS, id="3.1.0"),
            pytest.param("3.4.0", {"dagBundleConfigList": [_bundle("dags-folder")]}, id="no-sets"),
        ],
    )
    def test_dag_processors_use_the_shared_config(self, airflow_version, dag_processor):
        docs = render_chart(
            values={"airflowVersion": airflow_version, "dagProcessor": dag_processor}, show_only=[DEPLOYMENT]
        )

        assert [_bundle_list_envs(doc) for doc in docs] == [[] for _ in docs]

    @pytest.mark.parametrize(
        "values",
        [
            pytest.param({"env": [{"name": BUNDLE_LIST_ENV, "value": "[]"}]}, id="env"),
            pytest.param(
                {"secret": [{"envName": BUNDLE_LIST_ENV, "secretName": "bundles", "secretKey": "list"}]},
                id="secret",
            ),
            pytest.param(
                {"dagProcessor": {"env": [{"name": BUNDLE_LIST_ENV, "value": "[]"}]}}, id="dag-processor-env"
            ),
            pytest.param(
                {"dagProcessor": {"sets": [_set("one", env=[{"name": BUNDLE_LIST_ENV, "value": "[]"}])]}},
                id="set-env",
            ),
        ],
    )
    def test_bundle_list_env_set_by_the_user_is_kept(self, values):
        dag_processor = values.get("dagProcessor", {})
        docs = render_chart(
            values={**values, "dagProcessor": {"sets": [_set("one")], **dag_processor}},
            show_only=[DEPLOYMENT],
        )

        assert len(_bundle_list_envs(docs[0])) == 1
        assert _bundle_list_envs(docs[0])[0].get("value") != json.dumps([_bundle("one")])

    @pytest.mark.parametrize(
        ("dag_processor", "message"),
        [
            ({"sets": [{"replicas": 2}]}, "missing property 'name'|name is required"),
            ({"sets": [_set("one", enabled=False)]}, "cannot define `enabled`"),
            ({"sets": [_set("one"), _set("one")]}, 'the name "one" more than once'),
            ({"sets": [_set("default")]}, "cannot be named `default`"),
            ({"enableDefault": False, "sets": [_set("default")]}, "cannot be named `default`"),
            ({"sets": [_set("team_a")]}, "not a valid DNS-1123 label"),
            ({"sets": [_set("Team")]}, "not a valid DNS-1123 label"),
            ({"sets": [_set("-team")]}, "not a valid DNS-1123 label"),
            ({"sets": [_set("team-")]}, "not a valid DNS-1123 label"),
            ({"sets": [_set("a" * 64)]}, "not a valid DNS-1123 label"),
            ({"sets": [], "enableDefault": False}, "no Dag processor would run"),
            (
                {"sets": [_set("one", "b"), _set("two", "b")]},
                'Dag bundle "b" is in the `dagBundleConfigList` of Dag processors "one" and "two"',
            ),
            (
                {"enableDefault": True, "sets": [{"name": "one"}]},
                'Dag bundle "dags-folder" is in the `dagBundleConfigList` of Dag processors "default" and "one"',
            ),
            (
                {"sets": [_set("one", "b", "b")]},
                'Dag bundle "b" is defined more than once in the `dagBundleConfigList` of Dag processor "one"',
            ),
            (
                {"dagBundleConfigList": [], "sets": [{"name": "one"}]},
                'Dag processor "one" has no Dag bundles',
            ),
            (
                {"sets": [{"name": "one", "dagBundleConfigList": [{"name": "b"}]}]},
                "missing property 'classpath'|classpath is required",
            ),
            ({"bundleNames": ["b"]}, "bundleNames"),
        ],
    )
    def test_invalid_sets_fail(self, dag_processor, message):
        with pytest.raises(CalledProcessError) as ex_ctx:
            render_chart(values={"dagProcessor": dag_processor}, show_only=[DEPLOYMENT])

        assert re.search(message, ex_ctx.value.stderr.decode())

    @pytest.mark.parametrize("config_value", [json.dumps([_bundle("one")]), "[]"])
    def test_bundle_config_list_set_directly_fails_with_sets(self, config_value):
        with pytest.raises(CalledProcessError) as ex_ctx:
            render_chart(
                values={
                    "config": {"dag_processor": {"dag_bundle_config_list": config_value}},
                    "dagProcessor": {"sets": [_set("one")]},
                },
                show_only=[DEPLOYMENT],
            )

        assert "cannot be set directly together with `dagProcessor.sets`" in ex_ctx.value.stderr.decode()

    def test_bundle_config_list_set_directly_without_sets(self):
        config_value = json.dumps([_bundle("one")])
        docs = render_chart(
            values={"config": {"dag_processor": {"dag_bundle_config_list": config_value}}},
            show_only=[CONFIGMAP],
        )

        assert f"dag_bundle_config_list = {config_value}" in docs[0]["data"]["airflow.cfg"]

    def test_pdb_per_set(self):
        docs = render_chart(
            name="test",
            values={
                "dagProcessor": {
                    "enableDefault": True,
                    "podDisruptionBudget": {"enabled": True},
                    "sets": [
                        _set("one", podDisruptionBudget={"config": {"maxUnavailable": 2}}),
                        _set("two", podDisruptionBudget={"enabled": False}),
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
                [_set("one"), _set("two")],
                {
                    "test-dag-processor": ["test-dag-processor-pdb"],
                    "test-dag-processor-one": ["test-dag-processor-pdb-one"],
                    "test-dag-processor-two": ["test-dag-processor-pdb-two"],
                },
            ),
            (
                [_set("one"), _set("two", podDisruptionBudget={"enabled": False})],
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
                    "sets": [_set("one", serviceAccount={"create": True, "name": "team-a"}), _set("two")],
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
            ([_set("one"), _set("two")], ["test-airflow-dag-processor"]),
            (
                [
                    _set("one", serviceAccount={"name": "shared"}),
                    _set("two", serviceAccount={"name": "shared"}),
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
                    _set("one", serviceAccount={"name": "shared", "annotations": {"owner": "one"}}),
                    _set("two", serviceAccount={"name": "shared", "annotations": {"owner": "two"}}),
                ],
            ),
            (
                {"owner": "{{ .Values.dagProcessor.name }}"},
                [
                    _set("one", serviceAccount={"name": "shared"}),
                    _set("two", serviceAccount={"name": "shared"}),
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
                    "sets": [_set("one", serviceAccount={"name": "team-a"})],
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
                    "sets": [_set("one")],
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
                    "command": ["airflow"],
                    "args": ["dag-processor", "--bundle-name", "bundle1"],
                    "sets": [_set("one", "bundle1")],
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
                        "command": ["airflow"],
                        "args": ["dag-processor"],
                        "sets": [_set("one", "bundle1")],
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
                values={"dagProcessor": {"command": ["airflow"], "args": args, "sets": [_set("one", "b1")]}},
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
            values={"dagProcessor": {"command": command, "args": args, "sets": [_set("one", "b1")]}},
            show_only=[DEPLOYMENT],
        )

        container = docs[0]["spec"]["template"]["spec"]["containers"][0]
        assert container["command"] == command
        assert container.get("args") == args

    @pytest.mark.parametrize("name", ['it\'s $(b) "x"', "a: b", "a #b"])
    def test_bundle_names_are_shell_quoted(self, name):
        docs = render_chart(
            values={"dagProcessor": {"sets": [_set("one", name)]}},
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
                    "sets": [_set("one", strategy={"type": "Recreate"})],
                }
            },
            show_only=[DEPLOYMENT],
        )

        assert docs[0]["spec"]["strategy"] == {"rollingUpdate": {"maxSurge": "100%", "maxUnavailable": "50%"}}
        assert docs[1]["spec"]["strategy"] == {"type": "Recreate"}
