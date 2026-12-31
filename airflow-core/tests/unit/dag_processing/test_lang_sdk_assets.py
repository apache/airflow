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

import copy
import datetime
import json
import selectors
import socket
import uuid
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Any, BinaryIO
from unittest.mock import MagicMock, patch
from urllib.parse import SplitResult

import pytest
import structlog
from sqlalchemy import select
from structlog.typing import FilteringBoundLogger

from airflow.dag_processing import lang_sdk_processor
from airflow.dag_processing.collection import AssetModelOperation, update_dag_parsing_results_in_db
from airflow.dag_processing.lang_sdk_processor import LangSDKDagFileProcessorProcess
from airflow.dag_processing.post_parse import DagRequests, PostParseContext, collect_requests
from airflow.dag_processing.post_parse.assets import iter_declared_assets
from airflow.dag_processing.post_parse.steps import (
    BuildPartitionMappers,
    DeriveDagDependencies,
    NormalizeAssets,
)
from airflow.dag_processing.processor import DagFileParseRequest, DagFileParsingResult
from airflow.example_dags.plugins.custom_partition_mapper import PrefixStripMapper
from airflow.example_dags.plugins.custom_partition_timetable import ScheduledRuntimePartitionTimetable
from airflow.models.serialized_dag import SerializedDagModel
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.triggers.file import FileDeleteTrigger, FileTrigger
from airflow.sdk import (
    DAG,
    Asset,
    AssetAccessControl,
    AssetAlias,
    AssetAndTimeSchedule,
    AssetOrTimeSchedule,
    AssetWatcher,
    BaseOperator,
    ChainMapper,
    CronTriggerTimetable,
    DayWindow,
    FixedKeyMapper,
    PartitionedAssetTimetable,
    RollupMapper,
    SegmentWindow,
    StartOfDayMapper,
    StartOfHourMapper,
)
from airflow.sdk.coordinators._sidecar.context import SidecarContext
from airflow.sdk.coordinators._sidecar.jobs.parse import (
    BuildPartitionMapperRef,
    BuildTimetableRef,
    ResolvePythonValues,
    resolve,
)
from airflow.sdk.definitions.timetables.assets import AssetTriggeredTimetable
from airflow.sdk.execution_time.supervisor import PsutilTracker
from airflow.serialization.encoders import encode_asset_like, encode_partition_mapper, encode_timetable
from airflow.serialization.serialized_objects import DagSerialization, LazyDeserializedDAG

from tests_common.test_utils.config import conf_vars
from unit.dag_processing.fake_lang_sdk import (
    FakeCoordinator,
    fake_coordinator,
    play_runtime,
    write_native_file,
)

if TYPE_CHECKING:
    from airflow.serialization.dag_dependency import DagDependency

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


PARTITION_MAPPERS = "airflow.partition_mappers."
PREFIX_STRIP = "airflow.example_dags.plugins.custom_partition_mapper.PrefixStripMapper"


def _envelope(path: str, **kwargs: Any) -> dict[str, Any]:
    return {"__type": path, "__kwargs": kwargs}


def _timetable(name: str, **kwargs: Any) -> dict[str, Any]:
    return _envelope(f"airflow.timetables.{name}", **kwargs)


def _mapper(name: str, **kwargs: Any) -> dict[str, Any]:
    return _envelope(f"{PARTITION_MAPPERS}{name}", **kwargs)


def _partitioned(
    dag_id: str, *, default: Any = None, pairs: Sequence[tuple[str, Any]] = ()
) -> LazyDeserializedDAG:
    """Return a Dag with the partitioned asset schedule in the form an SDK writes it."""
    dag = _sdk_dag(_python_dag(dag_id))
    kwargs: dict[str, Any] = {"assets": {"__type": "asset", "name": "orders", "uri": "orders"}}
    if default is not None:
        kwargs["default_mapper"] = default
    if pairs:
        kwargs["mappers"] = [[{"__type": "asset", "name": name, "uri": name}, m] for name, m in pairs]
    dag.data["dag"]["timetable"] = _timetable("simple.PartitionedAssetTimetable", **kwargs)
    return dag


def _build_mappers(*dags: LazyDeserializedDAG) -> list[Any]:
    """Run the step on *dags* as the Dag processor does, and return the requests it sent."""
    step = BuildPartitionMappers()
    batch = collect_requests(list(dags), [step])
    results = resolve(ResolvePythonValues(requests=batch.requests), SidecarContext()).results
    for position, dag in enumerate(dags):
        ctx = PostParseContext(
            bundle_name=BUNDLE_NAME,
            sidecar_results=batch.get_dag_results(position, results),
        )
        step.apply(dag.data, ctx)
    return batch.requests


@pytest.fixture
def plugin_mapper():
    with patch(
        "airflow.plugins_manager.get_partition_mapper_plugins",
        autospec=True,
        return_value={PREFIX_STRIP: PrefixStripMapper},
    ):
        yield


MALFORMED_PLUGIN_ENVELOPES = [
    pytest.param({"__kwargs": {"a": 1}}, "/__type: Field required", id="no import path"),
    pytest.param(
        {"__type": 3, "__kwargs": {}}, "/__type: Input should be a valid string", id="path not a string"
    ),
    pytest.param(
        {"__type": "my.Plugin", "__kwargs": []},
        "/__kwargs: Input should be a valid dictionary",
        id="arguments not an object",
    ),
    pytest.param(
        {"__type": "my.Plugin", "__kwarg": {}},
        "/__kwarg: Extra inputs are not permitted",
        id="misspelled arguments",
    ),
    pytest.param(
        {"__type": "my.Plugin", "__kwargs": {"key": b"\xff"}},
        "/__kwargs/key: input was not a valid JSON value",
        id="not JSON",
    ),
]


class TestBuildPartitionMappers:
    def test_a_built_in_mapper_is_left_for_the_timetable_step(self):
        dag = _partitioned("consumer", default=_mapper("identity.IdentityMapper"))
        sent = copy.deepcopy(dag.data)

        assert _build_mappers(dag) == []

        assert dag.data == sent

    @pytest.mark.usefixtures("plugin_mapper")
    def test_a_mapper_of_a_plugin_is_built_by_the_sidecar_at_any_depth(self):
        chain = _mapper(
            "chain.ChainMapper",
            mappers=[
                _envelope(PREFIX_STRIP, prefix="eu"),
                _mapper("fixed_key.FixedKeyMapper", downstream_key="all"),
            ],
        )
        rollup = _mapper(
            "base.RollupMapper",
            upstream_mapper=_envelope(PREFIX_STRIP, prefix="us", max_downstream_keys=3),
            window=_mapper("window.SegmentWindow", segments=["a", "b"]),
        )
        default = _envelope(PREFIX_STRIP, prefix="eu", separator="/")
        dag = _partitioned("consumer", default=default, pairs=[("a", chain), ("b", rollup)])

        requests = _build_mappers(copy.deepcopy(dag))

        assert [(type(r), r.import_path, r.location) for r in requests] == [
            (BuildPartitionMapperRef, PREFIX_STRIP, "/timetable/__kwargs/default_mapper"),
            (BuildPartitionMapperRef, PREFIX_STRIP, "/timetable/__kwargs/mappers/0/1/__kwargs/mappers/0"),
            (
                BuildPartitionMapperRef,
                PREFIX_STRIP,
                "/timetable/__kwargs/mappers/1/1/__kwargs/upstream_mapper",
            ),
        ]
        proc = _parse(dag)

        assert proc.parsing_result.import_errors is None
        expected = PartitionedAssetTimetable(
            assets=Asset("orders"),
            partition_mapper_config={
                Asset("a"): ChainMapper(PrefixStripMapper("eu"), FixedKeyMapper("all")),
                Asset("b"): RollupMapper(
                    upstream_mapper=PrefixStripMapper("us", max_downstream_keys=3),
                    window=SegmentWindow(["a", "b"]),
                ),
            },
            default_partition_mapper=PrefixStripMapper("eu", separator="/"),
        )
        assert _stored(proc, "consumer")["timetable"] == encode_timetable(expected)

    @pytest.mark.usefixtures("plugin_mapper")
    def test_the_same_plugin_mapper_in_many_places_and_dags_is_one_request(self):
        def same() -> dict[str, Any]:
            return _envelope(PREFIX_STRIP, prefix="eu")

        north = _partitioned("north", default=same(), pairs=[("a", same()), ("b", same())])
        south = _partitioned("south", default=same())

        assert len(_build_mappers(north, south)) == 1

        stored = encode_partition_mapper(PrefixStripMapper("eu"))
        assert south.data["dag"]["timetable"]["__kwargs"]["default_mapper"] == stored
        assert [m for _, m in north.data["dag"]["timetable"]["__kwargs"]["mappers"]] == [stored, stored]

    def test_a_python_partitioned_schedule_in_the_stored_form_is_left_alone(self):
        asset = Asset("orders")
        timetable = PartitionedAssetTimetable(
            assets=asset, partition_mapper_config={asset: StartOfDayMapper()}
        )
        dag = _sdk_dag(_python_dag("consumer", schedule=timetable))

        proc = _parse(dag)

        assert proc.parsing_result.import_errors is None
        [call] = InProcessSidecar.instances[0].calls
        assert not any(isinstance(request, BuildPartitionMapperRef) for request in call.requests)

    def test_a_mapper_that_cannot_be_built_is_an_import_error_for_its_dag_only(self):
        bad = _partitioned("bad", pairs=[("a", _mapper("identity.IdentityMapper", other=1))])
        good = _sdk_dag(_python_dag("good"))

        proc = _parse(bad, good)

        assert [dag.dag_id for dag in proc.parsing_result.serialized_dags] == ["good"]
        assert proc.parsing_result.import_errors == {
            "dag.native": (
                "ValueError: Invalid timetable at /timetable/__kwargs/mappers/0/1/__kwargs/other: "
                "Extra inputs are not permitted"
            )
        }

    @pytest.mark.parametrize(
        "path",
        [
            pytest.param("my_plugin.mappers.Fiscal", id="not registered"),
            pytest.param("os.path.join", id="not a class of a plugin"),
        ],
    )
    def test_a_mapper_that_no_plugin_registers_is_an_import_error_for_its_dag_only(self, path):
        bad = _partitioned("bad", pairs=[("a", _envelope(path, prefix="eu"))])
        good = _sdk_dag(_python_dag("good"))

        proc = _parse(bad, good)

        assert [dag.dag_id for dag in proc.parsing_result.serialized_dags] == ["good"]
        assert proc.parsing_result.import_errors["dag.native"].startswith(
            "ValueError: Invalid partition mapper at /timetable/__kwargs/mappers/0/1: "
            f"PartitionMapperNotFound: PartitionMapper class '{path}' could not be imported"
        )

    @pytest.mark.parametrize(("sent", "error"), MALFORMED_PLUGIN_ENVELOPES)
    def test_a_plugin_mapper_that_is_not_the_shape_an_sdk_writes_is_an_import_error(self, sent, error):
        proc = _parse(_partitioned("bad", default=sent))

        assert proc.parsing_result.import_errors == {
            "dag.native": f"ValueError: Invalid partition mapper at /timetable/__kwargs/default_mapper{error}"
        }

    @pytest.mark.usefixtures("plugin_mapper")
    def test_every_plugin_mapper_that_cannot_be_built_is_reported(self):
        pairs = [("a", _envelope(PREFIX_STRIP, prefix="")), ("b", {"__type": PREFIX_STRIP, "__kwargs": []})]

        proc = _parse(_partitioned("bad", pairs=pairs))

        assert proc.parsing_result.import_errors["dag.native"].splitlines() == [
            "ValueError: Invalid partition mapper at /timetable/__kwargs/mappers/1/1/__kwargs: "
            "Input should be a valid dictionary",
            "Invalid partition mapper at /timetable/__kwargs/mappers/0/1: "
            "ValueError: prefix must be a non-empty string.",
        ]

    @pytest.mark.usefixtures("plugin_mapper")
    def test_a_plugin_mapper_that_the_sidecar_cannot_construct_is_an_import_error_with_the_reason(self):
        proc = _parse(_partitioned("bad", default=_envelope(PREFIX_STRIP, prefix="")))

        assert proc.parsing_result.serialized_dags == []
        assert proc.parsing_result.import_errors == {
            "dag.native": (
                "ValueError: Invalid partition mapper at /timetable/__kwargs/default_mapper: "
                "ValueError: prefix must be a non-empty string."
            )
        }


PLUGIN_TIMETABLE = (
    "airflow.example_dags.plugins.custom_partition_timetable.ScheduledRuntimePartitionTimetable"
)
FILE_DELETE_TRIGGER = {"classpath": FILE_DELETE, "kwargs": {"filepath": "/tmp/in.csv"}}


def _raw_asset(name: str, uri: str, **kwargs: Any) -> dict[str, Any]:
    """Return an asset as an SDK writes it, with the URI as its author wrote it."""
    return {**encode_asset_like(Asset(name, uri, **kwargs)), "uri": uri}


def _scheduled(dag_id: str, timetable: Any) -> LazyDeserializedDAG:
    """Return a Dag whose ``timetable`` is a copy of *timetable*, as an SDK writes the schedule."""
    dag = _sdk_dag(_python_dag(dag_id))
    dag.data["dag"]["timetable"] = copy.deepcopy(timetable)
    return dag


def _python_stored(dag_id: str, schedule: Any) -> dict[str, Any]:
    """Return what a Python Dag with *schedule* stores of itself."""
    return DagSerialization.to_dict(_python_dag(dag_id, schedule=schedule))["dag"]


def _by_content(dependencies: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return sorted(dependencies, key=lambda dependency: json.dumps(dependency, sort_keys=True))


ORDERS, STOCK = _raw_asset("orders", "GS://b/orders/"), _raw_asset("stock", "GS://b/stock/")
PYTHON_ORDERS, PYTHON_STOCK = Asset("orders", "GS://b/orders/"), Asset("stock", "GS://b/stock/")
BOTH = {"__type": "asset_all", "objects": [ORDERS, STOCK]}
CRON_ENVELOPE = _timetable("trigger.CronTriggerTimetable", expression="0 5 * * *", timezone="UTC")
CRON = CronTriggerTimetable("0 5 * * *", timezone="UTC")

SCHEDULES = [
    pytest.param(
        _timetable("simple.AssetTriggeredTimetable", assets=ORDERS),
        AssetTriggeredTimetable(PYTHON_ORDERS),
        id="asset",
    ),
    pytest.param(
        _timetable(
            "simple.AssetTriggeredTimetable", assets={"__type": "asset_any", "objects": [ORDERS, STOCK]}
        ),
        AssetTriggeredTimetable(PYTHON_ORDERS | PYTHON_STOCK),
        id="any",
    ),
    pytest.param(
        _timetable("simple.AssetTriggeredTimetable", assets=BOTH),
        AssetTriggeredTimetable(PYTHON_ORDERS & PYTHON_STOCK),
        id="all",
    ),
    pytest.param(
        _timetable("assets.AssetOrTimeSchedule", assets=BOTH, timetable=CRON_ENVELOPE),
        AssetOrTimeSchedule(assets=PYTHON_ORDERS & PYTHON_STOCK, timetable=CRON),
        id="asset or time",
    ),
    pytest.param(
        _timetable("assets.AssetAndTimeSchedule", assets=BOTH, timetable=CRON_ENVELOPE),
        AssetAndTimeSchedule(assets=PYTHON_ORDERS & PYTHON_STOCK, timetable=CRON),
        id="asset and time",
    ),
    pytest.param(
        _timetable(
            "simple.PartitionedAssetTimetable",
            assets=BOTH,
            default_mapper=_mapper("temporal.StartOfHourMapper"),
            mappers=[[STOCK, _mapper("temporal.StartOfDayMapper", timezone="Europe/Amsterdam")]],
        ),
        PartitionedAssetTimetable(
            assets=PYTHON_ORDERS & PYTHON_STOCK,
            partition_mapper_config={PYTHON_STOCK: StartOfDayMapper(timezone="Europe/Amsterdam")},
            default_partition_mapper=StartOfHourMapper(),
        ),
        id="partitioned",
    ),
    pytest.param(
        _timetable(
            "simple.PartitionedAssetTimetable",
            assets=ORDERS,
            default_mapper=_mapper(
                "base.RollupMapper",
                upstream_mapper=_mapper("temporal.StartOfDayMapper"),
                window=_mapper("window.DayWindow"),
            ),
        ),
        PartitionedAssetTimetable(
            assets=PYTHON_ORDERS,
            default_partition_mapper=RollupMapper(upstream_mapper=StartOfDayMapper(), window=DayWindow()),
        ),
        id="partitioned with a rollup",
    ),
    pytest.param(
        _timetable("simple.PartitionedAssetTimetable", assets=ORDERS),
        PartitionedAssetTimetable(assets=PYTHON_ORDERS),
        id="partitioned without mappers",
    ),
]


@pytest.fixture
def plugin_timetable():
    with patch(
        "airflow.plugins_manager.get_timetables_plugins",
        autospec=True,
        return_value={PLUGIN_TIMETABLE: ScheduledRuntimePartitionTimetable},
    ):
        yield


class TestBuildTimetables:
    @pytest.mark.parametrize(("sent", "expected"), SCHEDULES)
    def test_a_timetable_with_assets_is_stored_as_a_python_dag_stores_it(self, sent, expected):
        python = _python_stored("scheduled", expected)

        proc = _parse(_scheduled("scheduled", sent))

        assert proc.parsing_result.import_errors is None
        stored = _stored(proc, "scheduled")
        assert stored["timetable"] == python["timetable"]
        assert _by_content(stored["dag_dependencies"]) == _by_content(python["dag_dependencies"])

    def test_the_assets_of_the_schedule_are_normalized_where_the_sdk_writes_them(self):
        sent = _timetable(
            "simple.PartitionedAssetTimetable",
            assets=BOTH,
            mappers=[[STOCK, _mapper("temporal.StartOfDayMapper")]],
        )
        dag = _scheduled("scheduled", sent)
        requests = DagRequests()
        NormalizeAssets().collect_sidecar_requests(dag.data, requests)

        assert list(requests.by_location) == [
            "/timetable/__kwargs/assets/objects/0",
            "/timetable/__kwargs/assets/objects/1",
            "/timetable/__kwargs/mappers/0/0",
        ]
        proc = _parse(dag)
        assert [
            o["uri"] for o in _stored(proc, "scheduled")["timetable"]["__var"]["asset_condition"]["objects"]
        ] == [
            "gs://b/orders",
            "gs://b/stock",
        ]
        assert _stored(proc, "scheduled")["timetable"]["__var"]["partition_mapper_config"][0][0]["uri"] == (
            "gs://b/stock"
        )

    def test_a_watcher_of_the_schedule_is_built_by_the_sidecar_and_kept(self):
        watched = _raw_asset("incoming", "gs://b/incoming")
        watched["watchers"] = [{"name": "w", "trigger": FILE_DELETE_TRIGGER}]
        python = Asset(
            "incoming",
            "gs://b/incoming",
            watchers=[AssetWatcher(name="w", trigger=FileDeleteTrigger(filepath="/tmp/in.csv"))],
        )

        proc = _parse(_scheduled("watched", _timetable("simple.AssetTriggeredTimetable", assets=watched)))

        assert proc.parsing_result.import_errors is None
        assert (
            _stored(proc, "watched")["timetable"]
            == _python_stored("w", AssetTriggeredTimetable(python))["timetable"]
        )
        assert [type(request).__name__ for request in InProcessSidecar.instances[0].calls[0].requests] == [
            "NormalizeAsset",
            "BuildWatcherTrigger",
        ]

    @pytest.mark.parametrize("config", ["False", "True"])
    def test_batching_defaults_for_an_sdk_that_leaves_it_out_as_it_does_for_a_python_dag(self, config):
        both = _timetable("simple.AssetTriggeredTimetable", assets=BOTH)
        one = _timetable("simple.AssetTriggeredTimetable", assets=ORDERS)

        with conf_vars({("scheduler", "batch_asset_events"): config}):
            proc = _parse(_scheduled("both", both), _scheduled("one", one))

        assert _stored(proc, "both")["timetable"]["__var"]["batch_asset_events"] is True
        assert _stored(proc, "one")["timetable"]["__var"]["batch_asset_events"] is (config == "True")

    @pytest.mark.parametrize(
        ("sent", "message"),
        [
            pytest.param(
                _timetable("simple.AssetTriggeredTimetable", assets=BOTH, batch_asset_events=False),
                "Asset AND conditions require batch_asset_events=True",
                id="all without batching",
            ),
            pytest.param(
                _timetable(
                    "simple.PartitionedAssetTimetable",
                    assets=ORDERS,
                    batch_asset_events=False,
                    default_mapper=_mapper(
                        "base.RollupMapper",
                        upstream_mapper=_mapper("temporal.StartOfDayMapper"),
                        window=_mapper("window.DayWindow"),
                    ),
                ),
                "Partition rollups require batch_asset_events=True",
                id="rollup without batching",
            ),
        ],
    )
    def test_no_batching_where_python_needs_it_is_an_import_error_for_its_dag_only(self, sent, message):
        proc = _parse(_scheduled("bad", sent), _scheduled("good", "@daily"))

        assert [dag.dag_id for dag in proc.parsing_result.serialized_dags] == ["good"]
        assert message in proc.parsing_result.import_errors["dag.native"]

    @pytest.mark.parametrize(
        ("sent", "message"),
        [
            pytest.param(
                _timetable(
                    "assets.AssetOrTimeSchedule",
                    assets=ORDERS,
                    timetable=_timetable("simple.NullTimetable"),
                ),
                "ValueError: Invalid timetable at /timetable/__kwargs/timetable: A timetable that never schedules",
                id="nothing to combine with assets",
            ),
            pytest.param(
                _timetable(
                    "assets.AssetOrTimeSchedule",
                    assets=ORDERS,
                    timetable=_timetable("simple.AssetTriggeredTimetable", assets=STOCK),
                ),
                "ValueError: Invalid timetable at /timetable/__kwargs/timetable: "
                "A timetable that takes assets cannot be combined with assets",
                id="nested assets",
            ),
            pytest.param(
                _timetable("simple.AssetTriggeredTimetable", assets={"__type": "asset_any"}),
                "/timetable/__kwargs/assets: Input is not an asset condition: KeyError('objects')",
                id="condition without assets",
            ),
        ],
    )
    def test_a_timetable_that_cannot_be_built_is_an_import_error_for_its_dag_only(self, sent, message):
        proc = _parse(_scheduled("bad", sent), _scheduled("good", "@daily"))

        assert [dag.dag_id for dag in proc.parsing_result.serialized_dags] == ["good"]
        assert message in proc.parsing_result.import_errors["dag.native"]

    def test_a_plugin_timetable_that_is_not_registered_is_an_import_error_for_its_dag_only(self):
        bad = _scheduled("bad", {"__type": "my_plugin.Fiscal", "__kwargs": {"cron": "@daily"}})

        proc = _parse(bad, _scheduled("good", "@daily"))

        assert [dag.dag_id for dag in proc.parsing_result.serialized_dags] == ["good"]
        assert proc.parsing_result.import_errors == {
            "dag.native": "ValueError: Invalid timetable at /timetable: "
            "TimetableNotRegistered: Timetable class 'my_plugin.Fiscal' is not registered or "
            "you have a top level database access that disrupted the session. "
            "Please check the airflow best practices documentation."
        }

    @pytest.mark.parametrize(("sent", "error"), MALFORMED_PLUGIN_ENVELOPES)
    @pytest.mark.parametrize("combined", [False, True], ids=["schedule", "combined with assets"])
    def test_a_plugin_timetable_that_is_not_the_shape_an_sdk_writes_is_an_import_error(
        self, sent, error, combined
    ):
        location = "/timetable"
        if combined:
            location = "/timetable/__kwargs/timetable"
            sent = _timetable("assets.AssetOrTimeSchedule", assets=ORDERS, timetable=sent)

        proc = _parse(_scheduled("bad", sent), _scheduled("good", "@daily"))

        assert [dag.dag_id for dag in proc.parsing_result.serialized_dags] == ["good"]
        assert proc.parsing_result.import_errors == {
            "dag.native": f"ValueError: Invalid timetable at {location}{error}"
        }

    def test_a_plugin_path_is_refused_before_it_is_imported(self):
        bad = _scheduled("bad", {"__type": "os.path.join", "__kwargs": {}})

        with patch("airflow.sdk._shared.module_loading.import_string", autospec=True) as import_string:
            proc = _parse(bad)

        assert "TimetableNotRegistered" in proc.parsing_result.import_errors["dag.native"]
        import_string.assert_not_called()

    @pytest.mark.usefixtures("plugin_timetable")
    def test_a_plugin_timetable_is_built_by_the_sidecar(self):
        sent = {"__type": PLUGIN_TIMETABLE, "__kwargs": {"cron": "0 5 * * *", "timezone": "Europe/Amsterdam"}}

        proc = _parse(_scheduled("scheduled", sent))

        assert proc.parsing_result.import_errors is None
        assert _stored(proc, "scheduled")["timetable"] == encode_timetable(
            ScheduledRuntimePartitionTimetable("0 5 * * *", timezone="Europe/Amsterdam")
        )
        [call] = InProcessSidecar.instances[0].calls
        assert call.requests == [
            BuildTimetableRef(
                import_path=PLUGIN_TIMETABLE,
                kwargs={"cron": "0 5 * * *", "timezone": "Europe/Amsterdam"},
                location="/timetable",
            )
        ]

    @pytest.mark.usefixtures("plugin_timetable")
    @pytest.mark.parametrize(
        ("path", "sdk_class"),
        [
            ("assets.AssetOrTimeSchedule", AssetOrTimeSchedule),
            ("assets.AssetAndTimeSchedule", AssetAndTimeSchedule),
        ],
    )
    def test_a_plugin_timetable_combined_with_assets_is_built_into_it(self, path, sdk_class):
        inner = {"__type": PLUGIN_TIMETABLE, "__kwargs": {"cron": "0 5 * * *", "timezone": "UTC"}}
        sent = _timetable(path, assets=BOTH, timetable=inner)

        proc = _parse(_scheduled("scheduled", sent))

        assert proc.parsing_result.import_errors is None
        expected = sdk_class(
            assets=PYTHON_ORDERS & PYTHON_STOCK,
            timetable=ScheduledRuntimePartitionTimetable("0 5 * * *", timezone="UTC"),
        )
        assert _stored(proc, "scheduled")["timetable"] == encode_timetable(expected)
        requests = InProcessSidecar.instances[0].calls[0].requests
        assert [r.location for r in requests if isinstance(r, BuildTimetableRef)] == [
            "/timetable/__kwargs/timetable"
        ]

    @pytest.mark.usefixtures("plugin_timetable")
    def test_the_same_plugin_timetable_in_many_dags_is_one_request(self):
        sent = {"__type": PLUGIN_TIMETABLE, "__kwargs": {"cron": "0 5 * * *", "timezone": "UTC"}}

        proc = _parse(*(_scheduled(f"scheduled_{n}", copy.deepcopy(sent)) for n in range(3)))

        assert len(proc.parsing_result.serialized_dags) == 3
        [call] = InProcessSidecar.instances[0].calls
        assert len(call.requests) == 1

    @pytest.mark.usefixtures("plugin_timetable")
    def test_a_plugin_timetable_that_the_sidecar_cannot_construct_is_an_import_error_with_the_reason(self):
        sent = {"__type": PLUGIN_TIMETABLE, "__kwargs": {"cron": "0 5 * * *"}}

        proc = _parse(_scheduled("bad", sent))

        assert proc.parsing_result.serialized_dags == []
        message = proc.parsing_result.import_errors["dag.native"]
        assert message.startswith("ValueError: Invalid timetable at /timetable: TypeError: ")
        assert "timezone" in message

    @pytest.mark.usefixtures("plugin_mapper")
    def test_a_plugin_partition_mapper_is_built_into_the_timetable(self):
        sent = _timetable(
            "simple.PartitionedAssetTimetable",
            assets=ORDERS,
            default_mapper=_envelope(PREFIX_STRIP, prefix="eu", separator="/"),
            mappers=[[ORDERS, _envelope(PREFIX_STRIP, prefix="us")]],
        )

        proc = _parse(_scheduled("scheduled", sent))

        assert proc.parsing_result.import_errors is None
        expected = PartitionedAssetTimetable(
            assets=PYTHON_ORDERS,
            partition_mapper_config={PYTHON_ORDERS: PrefixStripMapper("us")},
            default_partition_mapper=PrefixStripMapper("eu", separator="/"),
        )
        assert _stored(proc, "scheduled")["timetable"] == _python_stored("scheduled", expected)["timetable"]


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

    def test_each_asset_of_a_schedule_in_the_form_an_sdk_writes_is_found_at_its_pointer(self):
        sent = _timetable(
            "simple.PartitionedAssetTimetable",
            assets={
                "__type": "asset_any",
                "objects": [ORDERS, {"__type": "asset_alias", "name": "al"}, STOCK],
            },
            mappers=[
                [STOCK, _mapper("temporal.StartOfDayMapper")],
                [{"__type": "asset_ref", "name": "r"}, {}],
            ],
        )
        dag = _scheduled("scheduled", sent).data["dag"]

        found = list(iter_declared_assets(dag))

        assert [asset.location for asset in found] == [
            "/timetable/__kwargs/assets/objects/0",
            "/timetable/__kwargs/assets/objects/2",
            "/timetable/__kwargs/mappers/0/0",
        ]
        for asset in found:
            node: Any = dag
            for part in asset.location.strip("/").split("/"):
                node = node[int(part)] if isinstance(node, (list, tuple)) else node[part]
            assert node is asset.fields

    @pytest.mark.parametrize(
        "timetable",
        [
            pytest.param(
                {"__type": "my_plugin.Fiscal", "__kwargs": {"assets": {"__type": "asset", "name": "a"}}},
                id="a timetable of a plugin",
            ),
            pytest.param(
                _timetable("simple.AssetTriggeredTimetable", assets="a"),
                id="assets that are not a map",
            ),
            pytest.param(_timetable("simple.AssetTriggeredTimetable"), id="no assets"),
            pytest.param(
                {"__type": "airflow.timetables.simple.AssetTriggeredTimetable", "__kwargs": [ORDERS]},
                id="arguments that are not a map",
            ),
        ],
    )
    def test_a_timetable_in_the_sdk_form_that_holds_no_asset_condition_has_no_assets(self, timetable):
        assert list(iter_declared_assets({"timetable": timetable, "tasks": []})) == []


class TestDeriveDagDependencies:
    @staticmethod
    def _derive(dag: LazyDeserializedDAG) -> list[dict[str, Any]]:
        ctx = PostParseContext(bundle_name=BUNDLE_NAME)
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

    def test_a_trigger_dependency_the_sdk_wrote_is_kept_next_to_the_derived_asset_one(self):
        python_dag = _python_dag("pipeline", outlets=[Asset("a", "gs://b/a")])
        [derived] = DagSerialization.to_dict(python_dag)["dag"]["dag_dependencies"]
        labelled = {**derived, "label": "mine"}
        other_type = {**derived, "label": "other", "dependency_type": "trigger"}
        dag = _sdk_dag(python_dag)
        dag.data["dag"]["dag_dependencies"] = [labelled, other_type]

        assert self._derive(dag) == [derived, other_type]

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

    def test_an_asset_dependency_the_sdk_wrote_is_dropped(self):
        python_dag = _python_dag("pipeline", outlets=[Asset("a", "gs://b/a")])
        [derived] = DagSerialization.to_dict(python_dag)["dag"]["dag_dependencies"]
        written = {**derived, "dependency_id": '{"name": "a", "uri": "GS://b/a/"}'}
        trigger = {**derived, "label": "start", "dependency_type": "trigger"}
        dag = _sdk_dag(python_dag)
        dag.data["dag"]["dag_dependencies"] = [written, trigger]

        assert self._derive(dag) == sorted(
            [derived, trigger], key=lambda d: (d["source"], d["target"], d["label"])
        )

    @staticmethod
    def _store_and_get_dependencies(session, *dags: LazyDeserializedDAG) -> dict[str, list[DagDependency]]:
        update_dag_parsing_results_in_db("testing", None, list(dags), {}, None, set(), session=session)
        session.flush()
        return SerializedDagModel.get_dag_dependencies(session=session)

    @pytest.mark.db_test
    @pytest.mark.usefixtures("testing_dag_bundle")
    def test_a_python_dag_and_a_lang_sdk_dag_meet_at_one_asset(self, session):
        orders = Asset("orders", "gs://b/orders")
        producer = LazyDeserializedDAG(
            data=DagSerialization.to_dict(_python_dag("producer", outlets=[orders]))
        )
        consumer = _sdk_dag(_python_dag("consumer", schedule=[orders]))
        for asset in iter_declared_assets(consumer.data["dag"]):
            asset.fields["uri"] = "GS://b/orders/"
        [consumer] = _parse(consumer).parsing_result.serialized_dags

        dependencies = self._store_and_get_dependencies(session, producer, consumer)

        [produced] = dependencies["producer"]
        [scheduled] = dependencies["consumer"]
        assert (produced.source, produced.target) == ("producer", "asset")
        assert (scheduled.source, scheduled.target) == ("asset", "consumer")
        assert produced.dependency_id == scheduled.dependency_id

    @pytest.mark.db_test
    @pytest.mark.usefixtures("testing_dag_bundle")
    def test_an_asset_dependency_the_sdk_wrote_does_not_break_the_dependency_graph(self, session):
        python_dag = _python_dag("pipeline", outlets=[Asset("a", "gs://b/a")])
        [derived] = DagSerialization.to_dict(python_dag)["dag"]["dag_dependencies"]
        dag = _sdk_dag(python_dag)
        dag.data["dag"]["dag_dependencies"] = [
            {**derived, "dependency_id": '{"name": "a", "uri": "GS://b/a/"}'}
        ]
        [dag] = _parse(dag).parsing_result.serialized_dags

        dependencies = self._store_and_get_dependencies(session, dag)

        assert [(d.source, d.target, d.dependency_type) for d in dependencies["pipeline"]] == [
            ("pipeline", "asset", "asset")
        ]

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

    @pytest.mark.usefixtures("plugin_timetable")
    def test_the_timetable_of_a_file_is_built_by_the_sidecar(self, tmp_path):
        inner = {"__type": PLUGIN_TIMETABLE, "__kwargs": {"cron": "0 5 * * *", "timezone": "UTC"}}
        sent = _timetable("assets.AssetOrTimeSchedule", assets=BOTH, timetable=inner)
        dag = _scheduled("scheduled", sent)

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
        assert stored.data["dag"]["timetable"] == encode_timetable(
            AssetOrTimeSchedule(
                assets=PYTHON_ORDERS & PYTHON_STOCK,
                timetable=ScheduledRuntimePartitionTimetable("0 5 * * *", timezone="UTC"),
            )
        )
