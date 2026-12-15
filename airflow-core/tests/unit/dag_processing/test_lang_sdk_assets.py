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
"""How the Lang SDK Dag processor gives the assets of a Dag the stored form a Python Dag's have."""

from __future__ import annotations

import datetime
import selectors
import socket
import uuid
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any, BinaryIO
from unittest.mock import MagicMock, patch
from urllib.parse import SplitResult

import pytest
import structlog
from sqlalchemy import select
from structlog.typing import FilteringBoundLogger

from airflow.dag_processing import lang_sdk_processor
from airflow.dag_processing.collection import AssetModelOperation
from airflow.dag_processing.lang_sdk_processor import LangSDKDagFileProcessorProcess
from airflow.dag_processing.post_parse import PostParseContext
from airflow.dag_processing.post_parse.assets import iter_declared_assets
from airflow.dag_processing.post_parse.steps import DeriveDagDependencies
from airflow.dag_processing.processor import DagFileParseRequest, DagFileParsingResult
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.triggers.file import FileDeleteTrigger, FileTrigger
from airflow.sdk import (
    DAG,
    Asset,
    AssetAccessControl,
    AssetAlias,
    AssetOrTimeSchedule,
    AssetWatcher,
    BaseOperator,
    CronTriggerTimetable,
    PartitionedAssetTimetable,
    StartOfDayMapper,
)
from airflow.sdk.coordinators._sidecar.context import SidecarContext
from airflow.sdk.coordinators._sidecar.jobs.parse import ResolvePythonValues, resolve
from airflow.sdk.execution_time.supervisor import PsutilTracker
from airflow.serialization.serialized_objects import DagSerialization, LazyDeserializedDAG

from unit.dag_processing.fake_lang_sdk import (
    FakeCoordinator,
    fake_coordinator,
    play_runtime,
    write_native_file,
)

BUNDLE_NAME = "testing"


class InProcessSidecar:
    """Stands in for ``ParseSidecarClient``, and answers a call at once with the real handlers of the parse job."""

    instances: list[InProcessSidecar] = []

    def __init__(self, **kwargs: Any):
        self.calls: list[ResolvePythonValues] = []
        InProcessSidecar.instances.append(self)

    def call(self, call: ResolvePythonValues, finish: Callable[..., None]) -> None:
        self.calls.append(call)
        finish(resolve(call, SidecarContext()))

    def check_deadlines(self) -> None:
        pass

    def try_close(self) -> bool:
        return True

    def kill(self) -> None:
        pass


def _make_process() -> LangSDKDagFileProcessorProcess:
    return LangSDKDagFileProcessorProcess(
        id=uuid.uuid4(),
        pid=1,
        process=MagicMock(spec=PsutilTracker),
        logger_filehandle=MagicMock(spec=BinaryIO),
        stdin=MagicMock(spec=socket.socket),
        process_log=MagicMock(spec=FilteringBoundLogger),
        selector=MagicMock(spec=selectors.BaseSelector),
        bundle_name=BUNDLE_NAME,
        dag_file_rel_path="dag.native",
        listeners={},
        parse_request=DagFileParseRequest(
            file="/b/dag.native", bundle_path=Path("/b"), bundle_name=BUNDLE_NAME
        ),
    )


def _parse(*dags: LazyDeserializedDAG) -> LangSDKDagFileProcessorProcess:
    InProcessSidecar.instances = []
    proc = _make_process()
    with patch.object(lang_sdk_processor, "ParseSidecarClient", InProcessSidecar):
        proc._handle_request(
            DagFileParsingResult(fileloc="/b/dag.native", serialized_dags=list(dags)),
            MagicMock(spec=FilteringBoundLogger),
            1,
        )
        proc._poll_exchange()
    return proc


def _python_dag(
    dag_id: str, *, schedule: Any = None, outlets: Sequence[Any] = (), inlets: Sequence[Any] = ()
) -> DAG:
    with DAG(dag_id, schedule=schedule) as dag:
        BaseOperator(task_id="produce", outlets=list(outlets), inlets=list(inlets))
    return dag


def _sdk_dag(dag: DAG) -> LazyDeserializedDAG:
    """Return what a Lang SDK sends for *dag*: the serialized Dag without the dependencies the processor derives."""
    data = DagSerialization.to_dict(dag)
    data["dag"]["dag_dependencies"] = []
    return LazyDeserializedDAG(data=data)


def _outlet(dag: LazyDeserializedDAG, index: int = 0) -> dict[str, Any]:
    return dag.data["dag"]["tasks"][0]["__var"]["outlets"][index]["__var"]


def _stored(proc: LangSDKDagFileProcessorProcess, dag_id: str) -> dict[str, Any]:
    assert proc.parsing_result is not None
    [dag] = [dag for dag in proc.parsing_result.serialized_dags if dag.dag_id == dag_id]
    return dag.data["dag"]


def _outlet_key(proc: LangSDKDagFileProcessorProcess, dag_id: str) -> tuple[str, str]:
    fields = _stored(proc, dag_id)["tasks"][0]["__var"]["outlets"][0]["__var"]
    return fields["name"], fields["uri"]


class TestNormalizeAssets:
    @pytest.mark.parametrize(
        "sent",
        [
            pytest.param({"uri": "HTTP://example.com/a/?b=2&a=1"}, id="uri only"),
            pytest.param({"name": "orders"}, id="name only"),
            pytest.param({"name": "orders/daily"}, id="name only with a slash"),
            pytest.param({"name": "orders", "uri": "GS://b/orders/"}, id="name and uri"),
            pytest.param({"uri": "x-custom://Anything/"}, id="x- scheme"),
            pytest.param({"uri": "file:///tmp/orders/"}, id="file scheme"),
            pytest.param({"uri": "gs://b/orders/?z=1&a=2#top"}, id="query and fragment"),
        ],
    )
    def test_an_asset_gets_the_name_and_uri_a_python_asset_gets(self, sent):
        dag = _sdk_dag(_python_dag("producer", outlets=[Asset("orders")]))
        fields = _outlet(dag)
        del fields["name"], fields["uri"]
        fields.update(sent)

        proc = _parse(dag)

        expected = Asset(**sent)
        assert proc.parsing_result.import_errors is None
        assert _outlet_key(proc, "producer") == (expected.name, expected.uri)

    def test_a_uri_only_asset_keeps_its_raw_uri_as_its_name(self):
        dag = _sdk_dag(_python_dag("producer", outlets=[Asset("orders")]))
        fields = _outlet(dag)
        del fields["name"]
        fields["uri"] = "gs://b/orders/"

        proc = _parse(dag)

        assert _outlet_key(proc, "producer") == ("gs://b/orders/", "gs://b/orders")

    def test_every_place_an_asset_appears_is_normalized(self):
        inbound, outbound, scheduled = Asset("in"), Asset("out"), Asset("scheduled")
        paired = Asset("paired")
        dag = _sdk_dag(
            _python_dag(
                "consumer",
                schedule=PartitionedAssetTimetable(
                    assets=scheduled & paired,
                    partition_mapper_config={paired: StartOfDayMapper()},
                    default_partition_mapper=StartOfDayMapper(),
                ),
                inlets=[inbound],
                outlets=[outbound],
            )
        )
        raw = {"in": "gs://b/in/", "out": "gs://b/out/", "scheduled": "gs://b/s/", "paired": "gs://b/p/"}
        for location in iter_declared_assets(dag.data["dag"]):
            location.fields["uri"] = raw[location.fields["name"]]

        proc = _parse(dag)

        stored = _stored(proc, "consumer")
        timetable = stored["timetable"]["__var"]
        task = stored["tasks"][0]["__var"]
        assert [o["uri"] for o in timetable["asset_condition"]["objects"]] == ["gs://b/s", "gs://b/p"]
        assert timetable["partition_mapper_config"][0][0]["uri"] == "gs://b/p"
        assert task["inlets"][0]["__var"]["uri"] == "gs://b/in"
        assert task["outlets"][0]["__var"]["uri"] == "gs://b/out"

    def test_the_asset_condition_of_a_schedule_that_also_has_a_timetable_is_normalized(self):
        dag = _sdk_dag(
            _python_dag(
                "mixed",
                schedule=AssetOrTimeSchedule(
                    assets=Asset("a") | Asset("b"),
                    timetable=CronTriggerTimetable("0 0 * * *", timezone="UTC"),
                ),
            )
        )
        for asset in iter_declared_assets(dag.data["dag"]):
            asset.fields["uri"] = f"gs://B/{asset.fields['name']}/"

        proc = _parse(dag)

        objects = _stored(proc, "mixed")["timetable"]["__var"]["asset_condition"]["objects"]
        assert [o["uri"] for o in objects] == ["gs://B/a", "gs://B/b"]

    def test_the_outlets_of_a_mapped_task_are_normalized(self):
        with DAG("mapped", schedule=None) as python_dag:
            BashOperator.partial(task_id="produce", outlets=[Asset("orders")]).expand(bash_command=["a", "b"])
        dag = _sdk_dag(python_dag)
        fields = dag.data["dag"]["tasks"][0]["__var"]["partial_kwargs"]["outlets"][0]["__var"]
        fields["uri"] = "gs://b/orders/"

        proc = _parse(dag)

        assert proc.parsing_result.import_errors is None
        [request] = InProcessSidecar.instances[0].calls[0].requests
        assert request.location == "/tasks/0/__var/partial_kwargs/outlets/0/__var"
        stored = _stored(proc, "mapped")["tasks"][0]["__var"]["partial_kwargs"]["outlets"][0]["__var"]
        assert stored["uri"] == "gs://b/orders"

    def test_the_asset_rows_are_the_ones_a_python_dag_gets(self):
        python_dag = _python_dag(
            "pipeline",
            schedule=[Asset("a", "gs://b/a")],
            outlets=[Asset("a", "gs://b/a"), Asset("c", "gs://b/c")],
            inlets=[Asset("d", "gs://b/d")],
        )
        expected = AssetModelOperation.collect(
            {"pipeline": LazyDeserializedDAG(data=DagSerialization.to_dict(python_dag))}
        )
        dag = _sdk_dag(python_dag)
        for asset in iter_declared_assets(dag.data["dag"]):
            asset.fields["uri"] = f"GS://b/{asset.fields['name']}/"

        proc = _parse(dag)

        assert proc.parsing_result.import_errors is None
        actual = AssetModelOperation.collect({d.dag_id: d for d in proc.parsing_result.serialized_dags})
        assert set(actual.assets) == {("a", "gs://b/a"), ("c", "gs://b/c"), ("d", "gs://b/d")}
        assert actual.assets == expected.assets
        assert actual.schedule_asset_references == expected.schedule_asset_references
        assert actual.outlet_references == expected.outlet_references
        assert actual.inlet_references == expected.inlet_references

    def test_a_reference_and_an_alias_keep_what_they_are(self):
        dag = _sdk_dag(
            _python_dag(
                "refs",
                schedule=[Asset.ref(uri="GS://b/raw/"), AssetAlias("daily")],
                outlets=[Asset.ref(uri="GS://b/out/"), AssetAlias("exports")],
            )
        )

        proc = _parse(dag)

        assert proc.parsing_result.import_errors is None
        assert InProcessSidecar.instances == []
        stored = _stored(proc, "refs")
        assert stored["timetable"]["__var"]["asset_condition"]["objects"] == [
            {"__type": "asset_ref", "uri": "GS://b/raw/"},
            {"__type": "asset_alias", "name": "daily", "group": "asset"},
        ]
        assert [o["__type"] for o in stored["tasks"][0]["__var"]["outlets"]] == ["asset_ref", "asset_alias"]

    def test_the_group_and_extra_a_python_asset_defaults_are_filled(self):
        dag = _sdk_dag(_python_dag("producer", outlets=[Asset("orders", extra={"keep": "me"})]))
        fields = _outlet(dag)
        fields["uri"] = "gs://b/orders/"
        del fields["group"]
        fields["extra"] = None
        second = {"__type": "asset", "__var": {"name": "plain", "extra": {"keep": "me"}}}
        dag.data["dag"]["tasks"][0]["__var"]["outlets"].append(second)

        proc = _parse(dag)

        [first, plain] = [o["__var"] for o in _stored(proc, "producer")["tasks"][0]["__var"]["outlets"]]
        assert (first["group"], first["extra"]) == ("asset", {})
        assert (plain["group"], plain["extra"], plain["uri"]) == ("asset", {"keep": "me"}, "plain")

    @pytest.mark.parametrize(
        ("sent", "expected"),
        [
            pytest.param(
                {
                    "name": "a",
                    "group": "sales",
                    "description": "All",
                    "access_control": {"producer_teams": ["t"]},
                },
                Asset(
                    "a",
                    group="sales",
                    description="All",
                    access_control=AssetAccessControl(producer_teams=["t"]),
                ),
                id="set",
            ),
            pytest.param(
                {
                    "name": "a",
                    "uri": None,
                    "group": None,
                    "extra": None,
                    "description": None,
                    "watchers": None,
                    "access_control": None,
                },
                Asset("a"),
                id="null",
            ),
            pytest.param(
                {"name": "a", "watchers": [], "access_control": {"allow_global": True}},
                Asset("a"),
                id="empty",
            ),
        ],
    )
    @pytest.mark.parametrize("place", ["schedule", "outlet"])
    def test_an_asset_is_stored_as_a_python_dag_stores_it(self, sent, expected, place):
        ports = {"schedule": [Asset("x")]} if place == "schedule" else {"outlets": [Asset("x")]}
        dag = _sdk_dag(_python_dag("d", **ports))
        [asset] = iter_declared_assets(dag.data["dag"])
        asset.fields.clear()
        asset.fields.update({"__type": "asset", **sent} if place == "schedule" else sent)

        proc = _parse(dag)

        ports = {"schedule": [expected]} if place == "schedule" else {"outlets": [expected]}
        assert proc.parsing_result.import_errors is None
        assert _stored(proc, "d") == DagSerialization.to_dict(_python_dag("d", **ports))["dag"]

    @pytest.mark.parametrize(
        ("sent", "expected"),
        [
            pytest.param({"__type": "asset_alias", "name": "a"}, AssetAlias("a"), id="alias without group"),
            pytest.param(
                {"__type": "asset_alias", "name": "a", "group": None}, AssetAlias("a"), id="alias null group"
            ),
            pytest.param(
                {"__type": "asset_ref", "name": None, "uri": "GS://b/raw/"},
                Asset.ref(uri="GS://b/raw/"),
                id="reference with a null name",
            ),
        ],
    )
    def test_what_an_sdk_leaves_out_of_an_alias_or_a_reference_is_filled(self, sent, expected):
        dag = _sdk_dag(_python_dag("refs", schedule=[AssetAlias("x")], outlets=[AssetAlias("x")]))
        dag.data["dag"]["timetable"]["__var"]["asset_condition"]["objects"] = [dict(sent)]
        fields = dict(sent)
        dag.data["dag"]["tasks"][0]["__var"]["outlets"] = [{"__type": fields.pop("__type"), "__var": fields}]

        proc = _parse(dag)

        python_dag = _python_dag("refs", schedule=[expected], outlets=[expected])
        assert proc.parsing_result.import_errors is None
        assert _stored(proc, "refs") == DagSerialization.to_dict(python_dag)["dag"]

    @pytest.mark.parametrize(
        ("sent", "error"),
        [
            pytest.param(
                {"__type": "asset_alias", "name": None},
                "asset alias at /timetable/__var/asset_condition: "
                "AssetAlias.__init__() missing 1 required positional argument: 'name'",
                id="alias without name",
            ),
            pytest.param(
                {"__type": "asset_alias", "name": "  "},
                "asset alias at /timetable/__var/asset_condition: AssetAlias name cannot be just whitespace",
                id="blank alias",
            ),
            pytest.param(
                {"__type": "asset_alias", "name": "a", "group": ["x"]},
                "asset alias at /timetable/__var/asset_condition: AssetAlias group must be a string",
                id="alias group not a string",
            ),
            pytest.param(
                {"__type": "asset_ref", "name": None},
                "asset reference at /timetable/__var/asset_condition: "
                "Asset reference expects keyword argument 'name' or 'uri'",
                id="empty reference",
            ),
            pytest.param(
                {"__type": "asset_ref", "uri": 5},
                "asset reference at /timetable/__var/asset_condition/uri: Input should be a valid string",
                id="reference not a string",
            ),
            pytest.param(
                {"__type": "asset", "name": "a", "description": ["x"]},
                "asset at /timetable/__var/asset_condition/description: Input should be a valid string",
                id="description not a string",
            ),
            pytest.param(
                {"__type": "asset", "name": "a", "extra": "x"},
                "asset at /timetable/__var/asset_condition/extra: Input should be a valid dictionary",
                id="extra not a map",
            ),
            pytest.param(
                {"__type": "asset", "name": "a", "access_control": {"allow_global": "no"}},
                "asset at /timetable/__var/asset_condition/access_control/allow_global: "
                "Input should be a valid boolean",
                id="access control",
            ),
            pytest.param(
                {"__type": "asset", "name": "a", "owner": "x"},
                "asset at /timetable/__var/asset_condition/owner: Extra inputs are not permitted",
                id="unknown field",
            ),
        ],
    )
    def test_what_the_database_or_python_refuses_is_an_import_error_for_its_dag_only(self, sent, error):
        bad = _sdk_dag(_python_dag("bad", schedule=Asset("x")))
        bad.data["dag"]["timetable"]["__var"]["asset_condition"] = sent

        proc = _parse(bad, _sdk_dag(_python_dag("good", outlets=[Asset("orders")])))

        assert [d.dag_id for d in proc.parsing_result.serialized_dags] == ["good"]
        assert proc.parsing_result.import_errors == {"dag.native": f"ValueError: Invalid {error}"}

    @pytest.mark.parametrize("nested", [False, True], ids=["asset", "condition"])
    def test_an_asset_with_its_fields_in_a_var_is_normalized_too(self, nested):
        asset = {"__type": "asset", "__var": {"name": "a", "uri": "GS://b/a/"}}
        dag = _sdk_dag(_python_dag("d", schedule=Asset("a")))
        dag.data["dag"]["timetable"]["__var"]["asset_condition"] = (
            {"__type": "asset_any", "__var": {"objects": [asset]}} if nested else asset
        )

        proc = _parse(dag)

        assert proc.parsing_result.import_errors is None
        [stored] = iter_declared_assets(_stored(proc, "d"))
        assert stored.fields["uri"] == "gs://b/a"
        assert {d["dependency_id"] for d in _stored(proc, "d")["dag_dependencies"]} == {
            d["dependency_id"]
            for d in DagSerialization.to_dict(_python_dag("d", schedule=Asset("a", "gs://b/a")))["dag"][
                "dag_dependencies"
            ]
        }

    @pytest.mark.parametrize("mapped", [False, True], ids=["unmapped", "mapped"])
    def test_null_inlets_and_outlets_are_left_out_as_in_python(self, mapped):
        with DAG("d", schedule=None) as python_dag:
            if mapped:
                BashOperator.partial(task_id="produce").expand(bash_command=["a"])
            else:
                BashOperator(task_id="produce", bash_command="a")
        dag = _sdk_dag(python_dag)
        task = dag.data["dag"]["tasks"][0]["__var"]
        ports = task["partial_kwargs"] if mapped else task
        ports.update(inlets=None, outlets=None)

        proc = _parse(dag)

        assert proc.parsing_result.import_errors is None
        assert _stored(proc, "d")["tasks"] == DagSerialization.to_dict(python_dag)["dag"]["tasks"]

    @pytest.mark.parametrize("task", [{"task_id": "a"}, None, {"__type": "operator", "__var": None}])
    def test_a_task_without_fields_is_one_import_error(self, task):
        dag = _sdk_dag(_python_dag("bad"))
        dag.data["dag"]["tasks"].append(task)

        proc = _parse(dag)

        [message] = proc.parsing_result.import_errors.values()
        assert "\n" not in message

    def test_the_same_uri_in_many_places_and_dags_is_one_request(self):
        dags = []
        for dag_id in ("north", "south"):
            dag = _sdk_dag(
                _python_dag(
                    dag_id,
                    schedule=[Asset("a"), Asset("b")],
                    inlets=[Asset("a")],
                    outlets=[Asset("a"), Asset("b")],
                )
            )
            for asset in iter_declared_assets(dag.data["dag"]):
                asset.fields["uri"] = "gs://b/k/" if asset.fields["name"] == "a" else "gs://b/j/"
            dags.append(dag)

        proc = _parse(*dags)

        [sidecar] = InProcessSidecar.instances
        [call] = sidecar.calls
        assert sorted(r.uri for r in call.requests) == ["gs://b/j/", "gs://b/k/"]
        assert proc.parsing_result.import_errors is None
        assert [d.dag_id for d in proc.parsing_result.serialized_dags] == ["north", "south"]

    def test_no_sidecar_starts_for_a_dag_without_assets(self):
        proc = _parse(_sdk_dag(_python_dag("plain")))

        assert InProcessSidecar.instances == []
        assert proc.parsing_result.import_errors is None

    def test_a_uri_handler_of_a_provider_applies(self):
        def lowercase(parts: SplitResult) -> SplitResult:
            return parts._replace(netloc=parts.netloc.lower(), path=parts.path.lower())

        def handler(scheme: str):
            return lowercase if scheme == "lake" else None

        dag = _sdk_dag(_python_dag("producer", outlets=[Asset("orders")]))
        _outlet(dag)["uri"] = "lake://BUCKET/Orders/"

        with patch("airflow.sdk.definitions.asset._get_uri_normalizer", autospec=True, side_effect=handler):
            proc = _parse(dag)
            expected = Asset(name="orders", uri="lake://BUCKET/Orders/")

        assert _outlet_key(proc, "producer") == ("orders", "lake://bucket/orders")
        assert _outlet_key(proc, "producer") == (expected.name, expected.uri)

    @pytest.mark.parametrize(
        ("change", "error"),
        [
            pytest.param(
                {"name": None}, ": TypeError: Asset() requires either 'name' or 'uri'", id="no name or uri"
            ),
            pytest.param({"name": ""}, ": ValueError: Asset name cannot be empty", id="refused by Python"),
            pytest.param({"name": 5}, "/name: Input should be a valid string", id="name not a string"),
            pytest.param({"uri": 5}, "/uri: Input should be a valid string", id="uri not a string"),
            pytest.param({"group": 5}, "/group: Input should be a valid string", id="group not a string"),
        ],
    )
    def test_an_invalid_asset_is_an_import_error_for_its_dag_only(self, change, error):
        bad = _sdk_dag(_python_dag("bad", outlets=[Asset("orders")]))
        fields = _outlet(bad)
        del fields["uri"]
        fields.update(change)
        good = _sdk_dag(_python_dag("good", outlets=[Asset("orders")]))

        proc = _parse(bad, good)

        assert [d.dag_id for d in proc.parsing_result.serialized_dags] == ["good"]
        assert proc.parsing_result.import_errors == {
            "dag.native": f"ValueError: Invalid asset at /tasks/0/__var/outlets/0/__var{error}"
        }

    def test_every_invalid_asset_of_a_dag_is_reported(self):
        dag = _sdk_dag(
            _python_dag("bad", schedule=[Asset("a"), Asset("b")], outlets=[Asset("c"), Asset("d")])
        )
        for asset, change in zip(
            iter_declared_assets(dag.data["dag"]),
            [{"name": "self"}, {}, {"name": 5}, {"uri": "airflow://reserved"}],
            strict=True,
        ):
            asset.fields.update(change)

        proc = _parse(dag)

        assert proc.parsing_result.import_errors == {
            "dag.native": "ValueError: "
            "Invalid asset at /tasks/0/__var/outlets/0/__var/name: Input should be a valid string\n"
            "Invalid asset at /timetable/__var/asset_condition/objects/0: "
            "ValueError: prohibited name for asset: self\n"
            "Invalid asset at /tasks/0/__var/outlets/1/__var: ValueError: Asset scheme 'airflow' is reserved"
        }


FILE_DELETE = "airflow.providers.standard.triggers.file.FileDeleteTrigger"
MESSAGE_QUEUE = "airflow.providers.common.messaging.triggers.msg_queue.MessageQueueTrigger"
SQS_QUEUE = "https://sqs.us-east-1.amazonaws.com/1/q"


def _watching(trigger: Any, *, name: str = "incoming") -> Asset:
    return Asset("orders", "gs://b/orders", watchers=[AssetWatcher(name=name, trigger=trigger)])


def _schedule_watchers(dag: LazyDeserializedDAG) -> list[dict[str, Any]]:
    return dag.data["dag"]["timetable"]["__var"]["asset_condition"]["objects"][0]["watchers"]


def _stored_watchers(proc: LangSDKDagFileProcessorProcess, dag_id: str) -> list[dict[str, Any]]:
    return _stored(proc, dag_id)["timetable"]["__var"]["asset_condition"]["objects"][0]["watchers"]


class TestBuildWatcherTriggers:
    def test_a_watcher_is_stored_as_a_python_dag_stores_it(self):
        python_dag = _python_dag("watched", schedule=[_watching(FileDeleteTrigger("/tmp/in.csv", 2))])
        expected = DagSerialization.to_dict(python_dag)["dag"]["timetable"]["__var"]["asset_condition"]
        dag = _sdk_dag(python_dag)
        _schedule_watchers(dag)[0]["trigger"] = {
            "classpath": FILE_DELETE,
            "kwargs": {"filepath": "/tmp/in.csv", "poke_interval": 2},
        }

        proc = _parse(dag)

        assert proc.parsing_result.import_errors is None
        stored = _stored(proc, "watched")["timetable"]["__var"]["asset_condition"]
        assert stored == expected
        assert stored["objects"][0]["watchers"] == [
            {
                "name": "incoming",
                "trigger": {
                    "classpath": FILE_DELETE,
                    "kwargs": {"filepath": "/tmp/in.csv", "poke_interval": 2},
                },
            }
        ]

    def test_a_wrapper_is_stored_as_the_trigger_it_wraps_with_its_queue(self):
        MessageQueueTrigger = pytest.importorskip(
            "airflow.providers.common.messaging.triggers.msg_queue"
        ).MessageQueueTrigger

        wrapper = MessageQueueTrigger(
            scheme="sqs", sqs_queue=SQS_QUEUE, aws_conn_id="aws_default", queue="fast"
        )
        python_dag = _python_dag("watched", schedule=[_watching(wrapper)])
        expected = DagSerialization.to_dict(python_dag)["dag"]["timetable"]["__var"]["asset_condition"]
        dag = _sdk_dag(python_dag)
        _schedule_watchers(dag)[0]["trigger"] = {
            "classpath": MESSAGE_QUEUE,
            "kwargs": {"scheme": "sqs", "sqs_queue": SQS_QUEUE, "aws_conn_id": "aws_default"},
            "queue": "fast",
        }

        proc = _parse(dag)

        assert proc.parsing_result.import_errors is None
        [watcher] = _stored_watchers(proc, "watched")
        assert watcher["trigger"]["classpath"] == "airflow.providers.amazon.aws.triggers.sqs.SqsSensorTrigger"
        assert watcher["trigger"]["queue"] == "fast"
        assert _stored(proc, "watched")["timetable"]["__var"]["asset_condition"] == expected

    def test_the_arguments_of_a_reference_are_constructed_with_the_python_values(self):
        dag = _sdk_dag(_python_dag("watched", schedule=[_watching(FileDeleteTrigger("/tmp/in.csv"))]))
        _schedule_watchers(dag)[0]["trigger"] = {
            "classpath": FILE_DELETE,
            "kwargs": {"filepath": "/tmp/in.csv", "poke_interval": {"__type": "timedelta", "__var": 3}},
        }

        with patch.object(FileDeleteTrigger, "__init__", autospec=True, return_value=None) as init:
            with patch.object(FileDeleteTrigger, "serialize", autospec=True, return_value=(FILE_DELETE, {})):
                _parse(dag)

        assert init.call_args.kwargs == {
            "filepath": "/tmp/in.csv",
            "poke_interval": datetime.timedelta(seconds=3),
        }

    def test_every_asset_a_watcher_sits_in_is_built(self):
        scheduled = _watching(FileDeleteTrigger("/tmp/in.csv"), name="in")
        produced = Asset(
            "made",
            "gs://b/made",
            watchers=[AssetWatcher(name="made", trigger=FileDeleteTrigger("/tmp/out.csv"))],
        )
        dag = _sdk_dag(_python_dag("watched", schedule=[scheduled], outlets=[produced]))
        _schedule_watchers(dag)[0]["trigger"] = {
            "classpath": FILE_DELETE,
            "kwargs": {"filepath": "/tmp/in.csv"},
            "queue": "a",
        }
        dag.data["dag"]["tasks"][0]["__var"]["outlets"][0]["__var"]["watchers"][0]["trigger"] = {
            "classpath": FILE_DELETE,
            "kwargs": {"filepath": "/tmp/out.csv"},
            "queue": "b",
        }

        proc = _parse(dag)

        assert proc.parsing_result.import_errors is None
        [call] = InProcessSidecar.instances[0].calls
        assert sorted(r.location for r in call.requests if r.type == "BuildWatcherTrigger") == [
            "/tasks/0/__var/outlets/0/__var/watchers/0",
            "/timetable/__var/asset_condition/objects/0/watchers/0",
        ]
        assert _stored_watchers(proc, "watched")[0]["trigger"]["queue"] == "a"
        outlet = _stored(proc, "watched")["tasks"][0]["__var"]["outlets"][0]["__var"]
        assert outlet["watchers"][0]["trigger"]["queue"] == "b"

    def test_the_same_trigger_in_many_places_and_dags_is_one_request(self):
        dags = []
        for dag_id in ("north", "south"):
            dag = _sdk_dag(
                _python_dag(
                    dag_id,
                    schedule=[_watching(FileDeleteTrigger("/tmp/in.csv"))],
                    outlets=[_watching(FileDeleteTrigger("/tmp/in.csv"))],
                )
            )
            dags.append(dag)

        proc = _parse(*dags)

        [call] = InProcessSidecar.instances[0].calls
        assert [r.type for r in call.requests].count("BuildWatcherTrigger") == 1
        assert proc.parsing_result.import_errors is None
        assert [d.dag_id for d in proc.parsing_result.serialized_dags] == ["north", "south"]

    def test_an_asset_without_watchers_asks_for_no_trigger(self):
        proc = _parse(_sdk_dag(_python_dag("plain", schedule=[Asset("orders", "gs://b/orders")])))

        [call] = InProcessSidecar.instances[0].calls
        assert [r.type for r in call.requests] == ["NormalizeAsset"]
        assert proc.parsing_result.import_errors is None

    def test_a_class_that_is_not_an_event_trigger_is_an_import_error_for_its_dag_only(self):
        bad = _sdk_dag(_python_dag("bad", schedule=[_watching(FileDeleteTrigger("/tmp/in.csv"))]))
        _schedule_watchers(bad)[0]["trigger"] = {
            "classpath": "airflow.providers.standard.triggers.file.FileTrigger",
            "kwargs": {"filepath": "/tmp/in.csv"},
        }
        good = _sdk_dag(_python_dag("good", schedule=[_watching(FileDeleteTrigger("/tmp/in.csv"))]))

        with patch.object(FileTrigger, "__init__", autospec=True) as init:
            proc = _parse(bad, good)

        init.assert_not_called()
        assert [d.dag_id for d in proc.parsing_result.serialized_dags] == ["good"]
        assert proc.parsing_result.import_errors == {
            "dag.native": "ValueError: Invalid asset watcher at "
            "/timetable/__var/asset_condition/objects/0/watchers/0: "
            "TypeError: airflow.providers.standard.triggers.file.FileTrigger is not a BaseEventTrigger, "
            "which an asset watcher needs"
        }

    @pytest.mark.parametrize(
        ("trigger", "error"),
        [
            pytest.param(
                {"classpath": "no_such_package.Trigger", "kwargs": {}},
                "ModuleNotFoundError: No module named 'no_such_package'",
                id="unknown module",
            ),
            pytest.param(
                {"classpath": FILE_DELETE, "kwargs": {"filepath": {"a": 1}}},
                "ValueError: filepath: A map must be wrapped as",
                id="an unwrapped map",
            ),
            pytest.param(
                {
                    "classpath": FILE_DELETE,
                    "kwargs": {"filepath": "/tmp/in.csv", "bogus": {"__type": "set", "__var": []}},
                },
                "ValueError: bogus: The value type 'set' is not supported",
                id="an unsupported value",
            ),
            pytest.param(
                {"classpath": FILE_DELETE, "kwargs": {"filepath": "/tmp/in.csv"}, "queue": "a"},
                None,
                id="valid",
            ),
        ],
    )
    def test_a_trigger_that_cannot_be_built_is_an_import_error_with_the_reason(self, trigger, error):
        dag = _sdk_dag(_python_dag("watched", schedule=[_watching(FileDeleteTrigger("/tmp/in.csv"))]))
        _schedule_watchers(dag)[0]["trigger"] = trigger

        proc = _parse(dag)

        if error is None:
            assert proc.parsing_result.import_errors is None
            return
        [message] = proc.parsing_result.import_errors.values()
        assert message.startswith("ValueError: Invalid asset watcher at ")
        assert error in message

    @pytest.mark.parametrize(
        ("watcher", "errors"),
        [
            pytest.param(
                "nope",
                [": Input should be a valid dictionary or instance of BuildWatcherTrigger"],
                id="string",
            ),
            pytest.param({}, ["/name: Field required", "/trigger: Field required"], id="empty"),
            pytest.param(
                {"name": "", "trigger": {}},
                ["/name: String should have at least 1 character", "/trigger/classpath: Field required"],
                id="empty name and trigger",
            ),
            pytest.param(
                {"name": "w", "trigger": {"classpath": 5, "kwargs": [], "queue": 5}},
                [
                    "/trigger/classpath: Input should be a valid string",
                    "/trigger/kwargs: Input should be a valid dictionary",
                    "/trigger/queue: Input should be a valid string",
                ],
                id="wrong types",
            ),
            pytest.param(
                {"name": "w", "trigger": {"classpath": "pkg.T", "kwarg": {}}, "que": "a"},
                [
                    "/trigger/kwarg: Extra inputs are not permitted",
                    "/que: Extra inputs are not permitted",
                ],
                id="misspelled",
            ),
            pytest.param(
                {"name": "w", "trigger": {"classpath": "pkg.T", "kwargs": {"path": b"\xff"}}},
                ["/trigger/kwargs/path: input was not a valid JSON value"],
                id="not JSON",
            ),
        ],
    )
    def test_a_watcher_that_is_not_the_shape_an_sdk_writes_is_an_import_error(self, watcher, errors):
        dag = _sdk_dag(_python_dag("watched", schedule=[_watching(FileDeleteTrigger("/tmp/in.csv"))]))
        _schedule_watchers(dag)[0] = watcher

        proc = _parse(dag)

        at = "Invalid asset watcher at /timetable/__var/asset_condition/objects/0/watchers/0"
        assert proc.parsing_result.import_errors == {
            "dag.native": "ValueError: " + "\n".join(f"{at}{error}" for error in errors)
        }

    @pytest.mark.parametrize("kwargs", [{}, {"kwargs": None}, {"kwargs": {}}], ids=["none", "null", "empty"])
    def test_a_trigger_without_kwargs_is_built_without_arguments(self, kwargs):
        dag = _sdk_dag(_python_dag("watched", schedule=[_watching(FileDeleteTrigger("/tmp/in.csv"))]))
        _schedule_watchers(dag)[0]["trigger"] = {"classpath": FILE_DELETE, **kwargs}

        proc = _parse(dag)

        [error] = proc.parsing_result.import_errors.values()
        assert "TypeError" in error
        assert "filepath" in error

    def test_the_watcher_of_an_asset_with_its_fields_in_a_var_is_checked_too(self):
        watcher = {"name": "w", "trigger": {"classpath": "no_such_package.Trigger"}}
        dag = _sdk_dag(_python_dag("watched", schedule=Asset("a")))
        dag.data["dag"]["timetable"]["__var"]["asset_condition"] = {
            "__type": "asset_any",
            "__var": {"objects": [{"__type": "asset", "name": "a", "watchers": [watcher]}]},
        }

        proc = _parse(dag)

        [message] = proc.parsing_result.import_errors.values()
        assert "No module named 'no_such_package'" in message

    @pytest.mark.db_test
    @pytest.mark.usefixtures("testing_dag_bundle")
    def test_the_trigger_rows_are_the_ones_a_python_dag_gets(self, session):
        from airflow.dag_processing.collection import DagModelOperation
        from airflow.models.asset import AssetModel

        python_dag = _python_dag("watched", schedule=[_watching(FileDeleteTrigger("/tmp/in.csv", 2))])
        dag = _sdk_dag(python_dag)
        _schedule_watchers(dag)[0]["trigger"] = {
            "classpath": FILE_DELETE,
            "kwargs": {"filepath": "/tmp/in.csv", "poke_interval": 2},
            "queue": "fast",
        }
        proc = _parse(dag)
        dags = {d.dag_id: d for d in proc.parsing_result.serialized_dags}

        orm_dags = DagModelOperation(dags, "testing", None).add_dags(session=session)
        orm_dags["watched"].is_paused = False
        orm_dags["watched"].is_stale = False
        asset_op = AssetModelOperation.collect(dags)
        orm_assets = asset_op.sync_assets(session=session)
        session.flush()
        asset_op.add_dag_asset_references(orm_dags, orm_assets, session=session)
        asset_op.activate_assets_if_possible(orm_assets.values(), session=session)
        asset_op.add_asset_trigger_references(orm_assets, session=session)
        session.flush()

        [trigger] = session.scalars(select(AssetModel)).one().triggers
        assert (trigger.classpath, trigger.kwargs) == (
            FILE_DELETE,
            {"filepath": "/tmp/in.csv", "poke_interval": 2},
        )


class TestDeclaredAssets:
    def test_each_asset_is_found_at_the_pointer_it_is_reported_with(self):
        a, b = Asset("a"), Asset("b")
        with DAG(
            "d",
            schedule=PartitionedAssetTimetable(
                assets=a & b,
                partition_mapper_config={b: StartOfDayMapper()},
                default_partition_mapper=StartOfDayMapper(),
            ),
        ) as python_dag:
            BaseOperator(task_id="first", inlets=[Asset("in"), Asset.ref(name="ref")], outlets=[Asset("out")])
            BashOperator.partial(task_id="second", outlets=[Asset("mapped"), AssetAlias("al")]).expand(
                bash_command=["a"]
            )
        dag = DagSerialization.to_dict(python_dag)["dag"]

        found = list(iter_declared_assets(dag))

        assert [asset.location for asset in found] == [
            "/timetable/__var/asset_condition/objects/0",
            "/timetable/__var/asset_condition/objects/1",
            "/timetable/__var/partition_mapper_config/0/0",
            "/tasks/0/__var/inlets/0/__var",
            "/tasks/0/__var/outlets/0/__var",
            "/tasks/1/__var/partial_kwargs/outlets/0/__var",
        ]
        for asset in found:
            node: Any = dag
            for part in asset.location.strip("/").split("/"):
                node = node[int(part)] if isinstance(node, (list, tuple)) else node[part]
            assert node is asset.fields
        assert [asset.fields["name"] for asset in found] == ["a", "b", "b", "in", "out", "mapped"]

    def test_a_timetable_that_is_not_an_envelope_has_no_assets(self):
        assert list(iter_declared_assets({"timetable": "@daily", "tasks": []})) == []
        assert list(iter_declared_assets({"timetable": None})) == []


class TestDeriveDagDependencies:
    @staticmethod
    def _derive(dag: LazyDeserializedDAG) -> list[dict[str, Any]]:
        ctx = PostParseContext(bundle_name=BUNDLE_NAME, dag_file_rel_path="dag.native")
        DeriveDagDependencies().apply(dag.data, DagSerialization.validate_serialized_dag(dag.data), ctx)
        return dag.data["dag"]["dag_dependencies"]

    def test_a_dag_gets_the_dependencies_a_python_dag_gets(self):
        orders, daily = Asset("orders", "gs://b/orders"), AssetAlias("daily")
        python_dag = _python_dag(
            "pipeline",
            schedule=[orders, daily, Asset.ref(name="raw"), Asset.ref(uri="gs://b/raw")],
            outlets=[orders, daily, Asset.ref(name="out")],
        )
        expected = DagSerialization.to_dict(python_dag)["dag"]["dag_dependencies"]

        assert {d["dependency_type"] for d in expected} == {
            "asset",
            "asset-alias",
            "asset-name-ref",
            "asset-uri-ref",
        }
        assert self._derive(_sdk_dag(python_dag)) == expected

    def test_the_outlets_of_a_mapped_task_are_a_dependency_too(self):
        with DAG("mapped", schedule=None) as python_dag:
            BashOperator.partial(
                task_id="produce", outlets=[Asset("orders", "gs://b/orders"), AssetAlias("daily")]
            ).expand(bash_command=["a", "b"])
        expected = DagSerialization.to_dict(python_dag)["dag"]["dag_dependencies"]

        assert len(expected) == 2
        assert self._derive(_sdk_dag(python_dag)) == expected

    def test_the_dependencies_the_sdk_wrote_are_kept_without_duplicates(self):
        python_dag = _python_dag(
            "pipeline", schedule=[Asset("a", "gs://b/a")], outlets=[Asset("a", "gs://b/a")]
        )
        expected = DagSerialization.to_dict(python_dag)["dag"]["dag_dependencies"]
        trigger = {
            "source": "pipeline",
            "target": "downstream",
            "label": "start",
            "dependency_type": "trigger",
            "dependency_id": "start",
        }
        dag = _sdk_dag(python_dag)
        dag.data["dag"]["dag_dependencies"] = [trigger, *expected]

        deps = self._derive(dag)

        assert len(deps) == len(expected) + 1
        assert trigger in deps
        assert deps == sorted([trigger, *expected], key=lambda d: (d["source"], d["target"], d["label"]))

    def test_a_dependency_the_sdk_wrote_replaces_the_derived_one_of_its_type_only(self):
        python_dag = _python_dag("pipeline", outlets=[Asset("a", "gs://b/a")])
        [derived] = DagSerialization.to_dict(python_dag)["dag"]["dag_dependencies"]
        labelled = {**derived, "label": "mine"}
        other_type = {**derived, "label": "other", "dependency_type": "trigger"}
        dag = _sdk_dag(python_dag)
        dag.data["dag"]["dag_dependencies"] = [labelled, other_type]

        assert self._derive(dag) == [labelled, other_type]

    def test_a_dag_without_assets_keeps_the_dependencies_the_sdk_wrote(self):
        trigger = {
            "source": "plain",
            "target": "downstream",
            "label": "start",
            "dependency_type": "trigger",
            "dependency_id": "start",
        }
        dag = _sdk_dag(_python_dag("plain"))
        dag.data["dag"]["dag_dependencies"] = [trigger]

        assert self._derive(dag) == [trigger]

    def test_a_dag_without_any_dependency_has_an_empty_list(self):
        dag = _sdk_dag(_python_dag("plain"))
        del dag.data["dag"]["dag_dependencies"]

        assert self._derive(dag) == []

    def test_the_dependencies_name_the_normalized_uri(self):
        python_dag = _python_dag(
            "pipeline", schedule=[Asset("a", "gs://b/a")], outlets=[Asset("a", "gs://b/a")]
        )
        expected = DagSerialization.to_dict(python_dag)["dag"]["dag_dependencies"]
        dag = _sdk_dag(python_dag)
        for asset in iter_declared_assets(dag.data["dag"]):
            asset.fields["uri"] = "GS://b/a/"

        proc = _parse(dag)

        assert proc.parsing_result.import_errors is None
        assert _stored(proc, "pipeline")["dag_dependencies"] == expected


class TestRealSidecar:
    """A real parse-time sidecar process, which the forked test process inherits the patches of."""

    def test_the_assets_of_a_file_are_normalized_by_the_sidecar(self, tmp_path):
        dag = _sdk_dag(_python_dag("producer", schedule=[Asset("a")], outlets=[Asset("a"), Asset("b")]))
        for asset in iter_declared_assets(dag.data["dag"]):
            asset.fields["uri"] = f"HTTP://example.com/{asset.fields['name']}/?b=2&a=1"

        with fake_coordinator(), patch.object(FakeCoordinator, "parse_dag", autospec=True) as parse_dag:
            parse_dag.side_effect = play_runtime(
                lambda request, comms: DagFileParsingResult(fileloc=request.file, serialized_dags=[dag])
            )
            result = LangSDKDagFileProcessorProcess.run(
                path=write_native_file(tmp_path / "dag.native"),
                bundle_path=tmp_path,
                bundle_name=BUNDLE_NAME,
                dag_file_rel_path="dag.native",
                logger=structlog.get_logger(),
            )

        assert result.import_errors is None
        [stored] = result.serialized_dags
        tasks = stored.data["dag"]["tasks"][0]["__var"]
        assert [o["__var"]["uri"] for o in tasks["outlets"]] == [
            "http://example.com/a?a=1&b=2",
            "http://example.com/b?a=1&b=2",
        ]
        assert {d["dependency_type"] for d in stored.data["dag"]["dag_dependencies"]} == {"asset"}
        assert len(stored.data["dag"]["dag_dependencies"]) == 3

    def test_the_watchers_of_a_file_are_built_by_the_sidecar(self, tmp_path):
        dag = _sdk_dag(_python_dag("watched", schedule=[_watching(FileDeleteTrigger("/tmp/in.csv"))]))
        _schedule_watchers(dag)[0]["trigger"] = {
            "classpath": FILE_DELETE,
            "kwargs": {"filepath": "/tmp/in.csv", "poke_interval": 2},
            "queue": "fast",
        }

        with fake_coordinator(), patch.object(FakeCoordinator, "parse_dag", autospec=True) as parse_dag:
            parse_dag.side_effect = play_runtime(
                lambda request, comms: DagFileParsingResult(fileloc=request.file, serialized_dags=[dag])
            )
            result = LangSDKDagFileProcessorProcess.run(
                path=write_native_file(tmp_path / "dag.native"),
                bundle_path=tmp_path,
                bundle_name=BUNDLE_NAME,
                dag_file_rel_path="dag.native",
                logger=structlog.get_logger(),
            )

        assert result.import_errors is None
        [stored] = result.serialized_dags
        [watcher] = stored.data["dag"]["timetable"]["__var"]["asset_condition"]["objects"][0]["watchers"]
        assert watcher["trigger"] == {
            "classpath": FILE_DELETE,
            "kwargs": {"filepath": "/tmp/in.csv", "poke_interval": 2},
            "queue": "fast",
        }
