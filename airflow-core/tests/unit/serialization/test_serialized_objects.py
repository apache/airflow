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

import builtins
import json
import math
import pickle
import sys
import threading
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from typing import TYPE_CHECKING

import pendulum
import pytest
from dateutil import relativedelta
from kubernetes.client import Configuration, models as k8s
from pendulum.tz.timezone import FixedTimezone, Timezone
from uuid6 import uuid7

from airflow._shared.module_loading import import_string
from airflow._shared.timezones import timezone
from airflow.api_fastapi.execution_api.datamodels import taskinstance as ti_datamodel
from airflow.callbacks.callback_requests import DagCallbackRequest, TaskCallbackRequest
from airflow.exceptions import (
    AirflowException,
    AirflowFailException,
    AirflowRescheduleException,
    SerializationError,
)
from airflow.models.connection import Connection
from airflow.models.dag import DAG
from airflow.models.xcom_arg import XComArg
from airflow.partition_mappers.identity import IdentityMapper as CoreIdentityMapper
from airflow.partition_mappers.temporal import (
    StartOfDayMapper as CoreStartOfDayMapper,
    StartOfHourMapper as CoreStartOfHourMapper,
    StartOfMonthMapper as CoreStartOfMonthMapper,
    StartOfQuarterMapper as CoreStartOfQuarterMapper,
    StartOfWeekMapper as CoreStartOfWeekMapper,
    StartOfYearMapper as CoreStartOfYearMapper,
)
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.triggers.file import FileDeleteTrigger
from airflow.sdk import (
    DAG as SdkDAG,
    BaseOperator,
    IdentityMapper,
    StartOfDayMapper,
    StartOfHourMapper,
    StartOfMonthMapper,
    StartOfQuarterMapper,
    StartOfWeekMapper,
    StartOfYearMapper,
)
from airflow.sdk.definitions.asset import (
    Asset,
    AssetAlias,
    AssetAliasEvent,
    AssetUniqueKey,
    AssetWatcher,
    BaseAsset,
)
from airflow.sdk.definitions.deadline import (
    AsyncCallback,
    DeadlineAlert,
    DeadlineReference,
    SyncCallback,
    VariableInterval,
)
from airflow.sdk.definitions.decorators import task
from airflow.sdk.definitions.iterableoperator import IterableOperator
from airflow.sdk.definitions.operator_resources import Resources
from airflow.sdk.definitions.param import Param
from airflow.sdk.definitions.retry_policy import ExceptionRetryPolicy, RetryAction, RetryRule
from airflow.sdk.definitions.taskgroup import TaskGroup
from airflow.sdk.execution_time.context import OutletEventAccessor, OutletEventAccessors
from airflow.serialization import serialized_objects
from airflow.serialization.decoders import decode_asset_like
from airflow.serialization.definitions.assets import (
    SerializedAsset,
    SerializedAssetAlias,
    SerializedAssetAll,
    SerializedAssetAny,
    SerializedAssetBase,
    SerializedAssetRef,
)
from airflow.serialization.definitions.deadline import (
    DeadlineAlertFields,
    SerializedDeadlineAlert,
    SerializedVariableInterval,
)
from airflow.serialization.encoders import (
    encode_asset_like,
    ensure_serialized_asset,
    ensure_serialized_deadline_alert,
)
from airflow.serialization.enums import DagAttributeTypes as DAT, Encoding
from airflow.serialization.helpers import PartitionMapperNotFound
from airflow.serialization.json_schema import load_dag_schema_dict
from airflow.serialization.serialized_objects import (
    BaseSerialization,
    DagSerialization,
    LazyDeserializedDAG,
    OperatorSerialization,
    _has_kubernetes,
)
from airflow.utils.db import LazySelectSequence

from unit.models import DEFAULT_DATE

if TYPE_CHECKING:
    from pydantic.types import JsonValue

DAG_ID = "dag_id_1"

TEST_CALLBACK_PATH = f"{__name__}.empty_callback_for_deadline"
TEST_CALLBACK_KWARGS = {"arg1": "value1"}

REFERENCE_TYPES = [
    pytest.param(DeadlineReference.DAGRUN_LOGICAL_DATE, id="logical_date"),
    pytest.param(DeadlineReference.DAGRUN_QUEUED_AT, id="queued_at"),
    pytest.param(DeadlineReference.FIXED_DATETIME(DEFAULT_DATE), id="fixed_deadline"),
]


async def empty_callback_for_deadline():
    """Used in a number of tests to confirm that Deadlines and DeadlineAlerts function correctly."""
    pass


def test_recursive_serialize_calls_must_forward_kwargs():
    """Any time we recurse cls.serialize, we must forward all kwargs."""
    import ast
    from pathlib import Path

    import airflow.serialization

    valid_recursive_call_count = 0
    skipped_recursive_calls = 0  # when another serialize method called
    file = Path(airflow.serialization.__path__[0]) / "serialized_objects.py"
    content = file.read_text()
    tree = ast.parse(content)

    class_def = None
    for stmt in ast.walk(tree):
        if isinstance(stmt, ast.ClassDef) and stmt.name == "BaseSerialization":
            class_def = stmt

    method_def = None
    for elem in ast.walk(class_def):
        if isinstance(elem, ast.FunctionDef) and elem.name == "serialize":
            method_def = elem
            break
    kwonly_args = [x.arg for x in method_def.args.kwonlyargs]
    for elem in ast.walk(method_def):
        if isinstance(elem, ast.Call) and getattr(elem.func, "attr", "") == "serialize":
            if not elem.func.value.id == "cls":
                skipped_recursive_calls += 1
                break
            kwargs = {y.arg: y.value for y in elem.keywords}
            for name in kwonly_args:
                if name not in kwargs or getattr(kwargs[name], "id", "") != name:
                    ref = f"{file}:{elem.lineno}"
                    message = (
                        f"Error at {ref}; recursive calls to `cls.serialize` "
                        f"must forward the `{name}` argument"
                    )
                    raise Exception(message)
                valid_recursive_call_count += 1
    print(f"validated calls: {valid_recursive_call_count}")
    assert valid_recursive_call_count > 0
    assert skipped_recursive_calls == 1


def test_strict_mode():
    """If strict=True, serialization should fail when object is not JSON serializable."""

    class Test:
        a = 1

    from airflow.serialization.serialized_objects import BaseSerialization

    obj = [[[Test()]]]  # nested to verify recursive behavior
    BaseSerialization.serialize(obj)  # does not raise
    with pytest.raises(SerializationError, match="Encountered unexpected type"):
        BaseSerialization.serialize(obj, strict=True)  # now raises


def test_prevent_re_serialization_of_serialized_operators():
    """SerializedBaseOperator should not be re-serializable."""
    from airflow.serialization.definitions.baseoperator import SerializedBaseOperator

    serialized_op = SerializedBaseOperator(task_id="test_task")

    with pytest.raises(SerializationError, match="Encountered unexpected type"):
        BaseSerialization.serialize(serialized_op, strict=True)


def test_validate_schema():
    from airflow.serialization.serialized_objects import BaseSerialization

    with pytest.raises(AirflowException, match="BaseSerialization is not set"):
        BaseSerialization.validate_schema({"any": "thing"})

    BaseSerialization._json_schema = object()
    with pytest.raises(TypeError, match="Invalid type: Only dict and str are supported"):
        BaseSerialization.validate_schema(123)


def test_serde_validate_schema_valid_json():
    from airflow.serialization.serialized_objects import BaseSerialization

    class Test:
        def validate(self, obj):
            self.obj = obj

    t = Test()
    BaseSerialization._json_schema = t
    BaseSerialization.validate_schema('{"foo": "bar"}')
    assert t.obj == {"foo": "bar"}


TASK_CALLBACK_TI = ti_datamodel.TaskInstance(
    id=uuid7(),
    task_id="test-task",
    dag_id="test-dag",
    run_id="fake_run",
    try_number=1,
    dag_version_id=uuid7(),
)

# we add the tasks out of order, to ensure they are deserialized in the correct order
DAG_WITH_TASKS = DAG(dag_id="test_dag", start_date=datetime.now())
EmptyOperator(task_id="task2", dag=DAG_WITH_TASKS)
EmptyOperator(task_id="task1", dag=DAG_WITH_TASKS)


def create_outlet_event_accessors(
    key: Asset | AssetAlias, extra: dict[str, JsonValue], asset_alias_events: list[AssetAliasEvent]
) -> OutletEventAccessors:
    o = OutletEventAccessors()
    o[key].extra = extra
    o[key].asset_alias_events = asset_alias_events

    return o


def equals(a, b) -> bool:
    return a == b


def equal_time(a: datetime, b: datetime) -> bool:
    return a.strftime("%s") == b.strftime("%s")


def equal_exception(a: AirflowException, b: AirflowException) -> bool:
    return a.__class__ == b.__class__ and str(a) == str(b)


def equal_outlet_event_accessors(a: OutletEventAccessors, b: OutletEventAccessors) -> bool:
    return a._dict.keys() == b._dict.keys() and all(
        equal_outlet_event_accessor(a._dict[key], b._dict[key]) for key in a._dict
    )


def equal_outlet_event_accessor(a: OutletEventAccessor, b: OutletEventAccessor) -> bool:
    return a.key == b.key and a.extra == b.extra and a.asset_alias_events == b.asset_alias_events


def equal_serialized_asset(a: SerializedAssetBase | BaseAsset, b: SerializedAssetBase | BaseAsset) -> bool:
    return ensure_serialized_asset(a) == ensure_serialized_asset(b)


def equal_serialized_deadline_alert(
    a: DeadlineAlert | SerializedDeadlineAlert,
    b: DeadlineAlert | SerializedDeadlineAlert,
) -> bool:
    """Compare deadline alerts for equality, normalizing to serialized form."""
    a_ser = ensure_serialized_deadline_alert(a)
    b_ser = ensure_serialized_deadline_alert(b)

    return a_ser == b_ser


class MockLazySelectSequence(LazySelectSequence):
    _data = ["a", "b", "c"]

    def __init__(self):
        super().__init__(None, None, session="MockSession")

    def __iter__(self) -> Iterator[str]:
        return iter(self._data)

    def __len__(self) -> int:
        return len(self._data)


@pytest.mark.parametrize(
    ("input", "encoded_type", "cmp_func"),
    [
        ("test_str", None, equals),
        (1, None, equals),
        (math.nan, None, lambda a, b: b == "nan"),
        (math.inf, None, lambda a, b: b == "inf"),
        (-math.inf, None, lambda a, b: b == "-inf"),
        (timezone.utcnow(), DAT.DATETIME, equal_time),
        (timedelta(minutes=2), DAT.TIMEDELTA, equals),
        (Timezone("UTC"), DAT.TIMEZONE, lambda a, b: a.name == b.name),
        (
            relativedelta.relativedelta(hours=+1),
            DAT.RELATIVEDELTA,
            lambda a, b: a.hours == b.hours,
        ),
        ({"test": "dict", "test-1": 1}, None, equals),
        (["array_item", 2], None, equals),
        (("tuple_item", 3), DAT.TUPLE, equals),
        (set(["set_item", 3]), DAT.SET, equals),
        (
            k8s.V1Pod(
                metadata=k8s.V1ObjectMeta(
                    name="test",
                    annotations={"test": "annotation"},
                    creation_timestamp=timezone.utcnow(),
                )
            ),
            DAT.POD,
            equals,
        ),
        (
            DAG(
                "fake-dag",
                schedule="*/10 * * * *",
                default_args={"depends_on_past": True},
                start_date=timezone.utcnow(),
                catchup=False,
            ),
            DAT.DAG,
            lambda a, b: a.dag_id == b.dag_id and equal_time(a.start_date, b.start_date),
        ),
        (Resources(cpus=0.1, ram=2048), None, None),
        (EmptyOperator(task_id="test-task"), None, None),
        (
            TaskGroup(
                group_id="test-group",
                dag=DAG(dag_id="test_dag", start_date=datetime.now()),
            ),
            None,
            None,
        ),
        (
            Param("test", "desc"),
            DAT.PARAM,
            lambda a, b: a.value == b.value and a.description == b.description,
        ),
        (
            XComArg(
                operator=PythonOperator(
                    python_callable=int,
                    task_id="test_xcom_op",
                    do_xcom_push=True,
                )
            ),
            DAT.XCOM_REF,
            None,
        ),
        (
            MockLazySelectSequence(),
            None,
            lambda a, b: len(a) == len(b) and isinstance(b, list),
        ),
        (Asset(uri="test://asset1", name="test"), DAT.ASSET, equal_serialized_asset),
        (
            Asset(
                uri="test://asset1",
                name="test",
                watchers=[AssetWatcher(name="test", trigger=FileDeleteTrigger(filepath="/tmp"))],
            ),
            DAT.ASSET,
            equal_serialized_asset,
        ),
        (
            TaskCallbackRequest(
                filepath="filepath",
                ti=TASK_CALLBACK_TI,
                bundle_name="testing",
                bundle_version=None,
            ),
            DAT.TASK_CALLBACK_REQUEST,
            lambda a, b: a.ti == b.ti,
        ),
        (
            DagCallbackRequest(
                filepath="filepath",
                dag_id="fake_dag",
                run_id="fake_run",
                bundle_name="testing",
                bundle_version=None,
            ),
            DAT.DAG_CALLBACK_REQUEST,
            lambda a, b: a.dag_id == b.dag_id,
        ),
        (Asset.ref(name="test"), DAT.ASSET_REF, lambda a, b: a.name == b.name),
        (
            DeadlineAlert(
                reference=DeadlineReference.DAGRUN_LOGICAL_DATE,
                interval=timedelta(),
                callback=AsyncCallback("fake_callable"),
            ),
            None,
            None,
        ),
        (
            create_outlet_event_accessors(
                Asset(uri="test", name="test", group="test-group"), {"key": "value"}, []
            ),
            DAT.ASSET_EVENT_ACCESSORS,
            equal_outlet_event_accessors,
        ),
        (
            create_outlet_event_accessors(
                AssetAlias(name="test_alias", group="test-alias-group"),
                {"key": "value"},
                [
                    AssetAliasEvent(
                        source_alias_name="test_alias",
                        dest_asset_key=AssetUniqueKey(name="test_name", uri="test://asset-uri"),
                        dest_asset_extra={"extra": "from asset itself"},
                        extra={"extra": "from event"},
                    )
                ],
            ),
            DAT.ASSET_EVENT_ACCESSORS,
            equal_outlet_event_accessors,
        ),
        (
            AirflowException("test123 wohoo!"),
            DAT.AIRFLOW_EXC_SER,
            equal_exception,
        ),
        (
            AirflowFailException("uuups, failed :-("),
            DAT.AIRFLOW_EXC_SER,
            equal_exception,
        ),
        (
            DAG_WITH_TASKS,
            DAT.DAG,
            lambda _, b: list(b.task_group.children.keys()) == sorted(b.task_group.children.keys()),
        ),
        (
            DeadlineAlert(
                reference=DeadlineReference.DAGRUN_QUEUED_AT,
                interval=timedelta(hours=1),
                callback=AsyncCallback("valid.callback.path", kwargs={"arg1": "value1"}),
            ),
            DAT.DEADLINE_ALERT,
            equal_serialized_deadline_alert,
        ),
    ],
)
def test_serialize_deserialize(input, encoded_type, cmp_func):
    from airflow.serialization.serialized_objects import BaseSerialization

    serialized = BaseSerialization.serialize(input)  # does not raise
    json.dumps(serialized)  # does not raise
    if encoded_type is not None:
        assert serialized[Encoding.TYPE] == encoded_type
        assert serialized[Encoding.VAR] is not None
    if cmp_func is not None:
        deserialized = BaseSerialization.deserialize(serialized)
        assert cmp_func(input, deserialized)

    # Verify recursive behavior
    obj = [[input]]
    serialized = BaseSerialization.serialize(obj)  # does not raise
    # Verify the result is JSON-serializable
    json.dumps(serialized)  # does not raise


@pytest.mark.db_test
def test_serialize_deserialize_connection():
    from airflow.serialization.serialized_objects import BaseSerialization

    connection = Connection(conn_id="TEST_ID", uri="mysql://")
    serialized = BaseSerialization.serialize(connection)
    json.dumps(serialized)
    assert serialized[Encoding.TYPE] == DAT.CONNECTION

    deserialized = BaseSerialization.deserialize(serialized)
    assert deserialized.get_uri() == connection.get_uri()


@pytest.mark.parametrize("reference", REFERENCE_TYPES)
@pytest.mark.parametrize(
    ("alert_class", "interval", "expected_interval"),
    [
        pytest.param(
            DeadlineAlert,
            timedelta(hours=1),
            timedelta(hours=1),
            id="timedelta",
        ),
        pytest.param(
            DeadlineAlert,
            VariableInterval("deadline_seconds"),
            SerializedVariableInterval("deadline_seconds"),
            id="sdk_variable_interval",
        ),
        pytest.param(
            SerializedDeadlineAlert,
            SerializedVariableInterval("deadline_seconds"),
            SerializedVariableInterval("deadline_seconds"),
            id="core_serialized_alert",
        ),
    ],
)
def test_serialize_deserialize_deadline_alert(reference, alert_class, interval, expected_interval):
    public_deadline_alert_fields = {
        field.lower() for field in vars(DeadlineAlertFields) if not field.startswith("_")
    }
    original = alert_class(
        reference=reference,
        interval=interval,
        callback=AsyncCallback(empty_callback_for_deadline, kwargs=TEST_CALLBACK_KWARGS),
    )

    # Use BaseSerialization like assets do
    serialized = BaseSerialization.serialize(original)
    assert serialized[Encoding.TYPE] == DAT.DEADLINE_ALERT
    assert set(serialized[Encoding.VAR].keys()) == public_deadline_alert_fields

    deserialized = BaseSerialization.deserialize(serialized)
    assert deserialized.reference.serialize_reference() == reference.serialize_reference()
    assert deserialized.interval == expected_interval
    assert deserialized.callback == original.callback


def test_deserialize_deadline_alert_none_interval_raises():
    valid = DeadlineAlert(
        reference=DeadlineReference.DAGRUN_QUEUED_AT,
        interval=timedelta(hours=1),
        callback=AsyncCallback(TEST_CALLBACK_PATH, kwargs=TEST_CALLBACK_KWARGS),
    )

    serialized = BaseSerialization.serialize(valid)

    # Inject downgrade corruption.
    serialized[Encoding.VAR][DeadlineAlertFields.INTERVAL] = None

    with pytest.raises(ValueError, match="interval"):
        BaseSerialization.deserialize(serialized)


@pytest.mark.parametrize(
    "conn_uri",
    [
        pytest.param("aws://", id="only-conn-type"),
        pytest.param(
            "postgres://username:password@ec2.compute.com:5432/the_database",
            id="all-non-extra",
        ),
        pytest.param(
            "///?__extra__=%7B%22foo%22%3A+%22bar%22%2C+%22answer%22%3A+42%2C+%22"
            "nullable%22%3A+null%2C+%22empty%22%3A+%22%22%2C+%22zero%22%3A+0%7D",
            id="extra",
        ),
    ],
)
@pytest.mark.db_test
def test_backcompat_deserialize_connection(conn_uri):
    """Test deserialize connection which serialised by previous serializer implementation."""
    from airflow.serialization.serialized_objects import BaseSerialization

    conn_obj = {
        Encoding.TYPE: DAT.CONNECTION,
        Encoding.VAR: {"conn_id": "TEST_ID", "uri": conn_uri},
    }
    deserialized = BaseSerialization.deserialize(conn_obj)
    assert deserialized.get_uri() == conn_uri


def test_ser_of_asset_event_accessor():
    # todo: (Airflow 3.0) we should force reserialization on upgrade
    d = OutletEventAccessors()
    d[
        Asset("hi")
    ].extra = "blah1"  # todo: this should maybe be forbidden?  i.e. can extra be any json or just dict?
    d[Asset(name="yo", uri="test://yo")].extra = {"this": "that", "the": "other"}
    ser = BaseSerialization.serialize(var=d)
    deser = BaseSerialization.deserialize(ser)
    assert deser[Asset(uri="hi", name="hi")].extra == "blah1"
    assert d[Asset(name="yo", uri="test://yo")].extra == {"this": "that", "the": "other"}


def test_roundtrip_exceptions():
    """Non-error AirflowExceptions (e.g. AirflowRescheduleException) round-trip through BaseSerialization."""
    some_date = pendulum.now()
    resched_exc = AirflowRescheduleException(reschedule_date=some_date)
    ser = BaseSerialization.serialize(resched_exc)
    deser = BaseSerialization.deserialize(ser)
    assert isinstance(deser, AirflowRescheduleException)
    assert deser.reschedule_date == some_date


@pytest.mark.parametrize(
    "concurrency_parameter",
    [
        "max_active_tis_per_dag",
        "max_active_tis_per_dagrun",
    ],
)
@pytest.mark.db_test
def test_serialized_dag_has_task_concurrency_limits(dag_maker, concurrency_parameter):
    with dag_maker() as dag:
        BashOperator(task_id="task1", bash_command="echo 1", **{concurrency_parameter: 1})

    ser_dict = DagSerialization.to_dict(dag)
    lazy_serialized_dag = LazyDeserializedDAG(data=ser_dict)

    assert lazy_serialized_dag.has_task_concurrency_limits


@pytest.mark.parametrize(
    "concurrency_parameter",
    [
        "max_active_tis_per_dag",
        "max_active_tis_per_dagrun",
    ],
)
@pytest.mark.db_test
def test_serialized_dag_mapped_task_has_task_concurrency_limits(dag_maker, concurrency_parameter):
    with dag_maker() as dag:

        @task
        def my_task():
            return [1, 2, 3, 4, 5, 6, 7]

        @task(**{concurrency_parameter: 1})
        def map_me_but_slowly(a):
            pass

        map_me_but_slowly.expand(a=my_task())

    ser_dict = DagSerialization.to_dict(dag)
    lazy_serialized_dag = LazyDeserializedDAG(data=ser_dict)

    assert lazy_serialized_dag.has_task_concurrency_limits


def test_hash_property():
    from airflow.models.serialized_dag import SerializedDagModel

    data = {"dag": {"dag_id": "dag1"}}
    lazy_serialized_dag = LazyDeserializedDAG(data=data)
    assert lazy_serialized_dag.hash == SerializedDagModel.hash(data)


def test_timetable_property_serialize():
    data = {
        "dag": {
            "timetable": {
                "__type": "airflow.timetables.trigger.DeltaTriggerTimetable",
                "__var": {"delta": {"weekday": [6]}, "interval": 0.0},
            }
        }
    }
    lazy_serialized_dag = LazyDeserializedDAG(data=data)
    before_get_timetable_property = json.dumps(lazy_serialized_dag.data["dag"]["timetable"]["__var"]["delta"])
    _ = lazy_serialized_dag.timetable
    assert (
        json.dumps(lazy_serialized_dag.data["dag"]["timetable"]["__var"]["delta"])
        == before_get_timetable_property
    )


@pytest.mark.parametrize(
    ("payload", "expected_cls"),
    [
        pytest.param(
            {
                "__type": DAT.ASSET,
                "name": "test_asset",
                "uri": "test://asset-uri",
                "group": "test-group",
                "extra": {},
            },
            SerializedAsset,
            id="asset",
        ),
        pytest.param(
            {
                "__type": DAT.ASSET_ALL,
                "objects": [
                    {
                        "__type": DAT.ASSET,
                        "name": "x",
                        "uri": "test://x",
                        "group": "g",
                        "extra": {},
                    },
                    {
                        "__type": DAT.ASSET,
                        "name": "x",
                        "uri": "test://x",
                        "group": "g",
                        "extra": {},
                    },
                ],
            },
            SerializedAssetAll,
            id="asset_all",
        ),
        pytest.param(
            {
                "__type": DAT.ASSET_ANY,
                "objects": [
                    {
                        "__type": DAT.ASSET,
                        "name": "y",
                        "uri": "test://y",
                        "group": "g",
                        "extra": {},
                    }
                ],
            },
            SerializedAssetAny,
            id="asset_any",
        ),
        pytest.param(
            {"__type": DAT.ASSET_ALIAS, "name": "alias", "group": "g"},
            SerializedAssetAlias,
            id="asset_alias",
        ),
        pytest.param(
            {"__type": DAT.ASSET_REF, "name": "ref"},
            SerializedAssetRef,
            id="asset_ref",
        ),
    ],
)
def test_serde_decode_asset_condition_success(payload, expected_cls):
    from airflow.serialization.serialized_objects import decode_asset_like

    assert isinstance(decode_asset_like(payload), expected_cls)


def test_serde_decode_asset_condition_unknown_type():
    from airflow.serialization.serialized_objects import decode_asset_like

    with pytest.raises(
        ValueError,
        match="deserialization not implemented for DAT 'UNKNOWN_TYPE'",
    ):
        decode_asset_like({"__type": "UNKNOWN_TYPE"})


def test_encode_asset_with_access_control():
    from airflow.sdk import Asset, AssetAccessControl
    from airflow.serialization.encoders import encode_asset_like

    asset = Asset(
        name="test",
        uri="s3://bucket/key",
        access_control=AssetAccessControl(producer_teams=["team_a"], allow_global=False),
    )
    encoded = encode_asset_like(asset)
    assert encoded["access_control"] == {
        "producer_teams": ["team_a"],
        "allow_global": False,
    }


def test_encode_asset_with_consumer_teams():
    from airflow.sdk import Asset, AssetAccessControl
    from airflow.serialization.encoders import encode_asset_like

    asset = Asset(
        name="test",
        uri="s3://bucket/key",
        access_control=AssetAccessControl(consumer_teams=["team_ml", "team_data"]),
    )
    encoded = encode_asset_like(asset)
    assert encoded["access_control"] == {
        "producer_teams": [],
        "consumer_teams": ["team_ml", "team_data"],
        "allow_global": True,
    }


def test_encode_asset_with_both_producer_and_consumer_teams():
    from airflow.sdk import Asset, AssetAccessControl
    from airflow.serialization.encoders import encode_asset_like

    asset = Asset(
        name="test",
        uri="s3://bucket/key",
        access_control=AssetAccessControl(
            producer_teams=["team_a"], consumer_teams=["team_b"], allow_global=False
        ),
    )
    encoded = encode_asset_like(asset)
    assert encoded["access_control"] == {
        "producer_teams": ["team_a"],
        "consumer_teams": ["team_b"],
        "allow_global": False,
    }


def test_encode_asset_without_access_control_omits_key():
    from airflow.sdk import Asset
    from airflow.serialization.encoders import encode_asset_like

    asset = Asset(name="test", uri="s3://bucket/key")
    encoded = encode_asset_like(asset)
    assert "access_control" not in encoded


def test_asset_description_survives_encoding_and_decoding():
    encoded = encode_asset_like(
        Asset(name="orders", uri="s3://bucket/orders", description="One row per order")
    )

    assert encoded["description"] == "One row per order"
    assert decode_asset_like(encoded).description == "One row per order"


def test_asset_without_description_encodes_no_key_and_decodes_to_none():
    encoded = encode_asset_like(Asset(name="orders", uri="s3://bucket/orders"))

    assert "description" not in encoded
    assert decode_asset_like(encoded).description is None


def test_decode_asset_with_access_control():
    from airflow.serialization.decoders import decode_asset_like

    decoded = decode_asset_like(
        {
            "__type": "asset",
            "name": "test",
            "uri": "s3://bucket/key",
            "group": "asset",
            "extra": {},
            "watchers": [],
            "access_control": {"producer_teams": ["team_a"], "allow_global": False},
        }
    )
    assert decoded.access_control == {"producer_teams": ["team_a"], "allow_global": False}


def test_decode_asset_with_consumer_teams():
    from airflow.serialization.decoders import decode_asset_like

    decoded = decode_asset_like(
        {
            "__type": "asset",
            "name": "test",
            "uri": "s3://bucket/key",
            "group": "asset",
            "extra": {},
            "watchers": [],
            "access_control": {
                "producer_teams": ["team_a"],
                "consumer_teams": ["team_ml"],
                "allow_global": False,
            },
        }
    )
    assert decoded.access_control == {
        "producer_teams": ["team_a"],
        "consumer_teams": ["team_ml"],
        "allow_global": False,
    }


@pytest.mark.parametrize("q_val", [None, "my_q"])
def test_decode_asset_preserves_watcher_trigger_queue(q_val: str | None):
    from airflow.serialization.decoders import decode_asset_like

    decoded = decode_asset_like(
        {
            "__type": "asset",
            "name": "test",
            "uri": "s3://bucket/key",
            "group": "asset",
            "extra": {},
            "watchers": [
                {
                    "name": "watcher",
                    "trigger": {
                        "classpath": "airflow.providers.standard.triggers.file.FileDeleteTrigger",
                        "kwargs": {"filepath": "/tmp"},
                        **({"queue": q_val} if q_val else {}),
                    },
                }
            ],
        }
    )
    assert isinstance(decoded, SerializedAsset)
    if q_val:
        assert decoded.watchers[0].trigger["queue"] == q_val
    else:
        assert "queue" not in decoded.watchers[0].trigger


def test_decode_asset_defaults_access_control_to_empty_dict():
    from airflow.serialization.decoders import decode_asset_like

    decoded = decode_asset_like(
        {
            "__type": "asset",
            "name": "test",
            "uri": "s3://bucket/key",
            "group": "asset",
            "extra": {},
            "watchers": [],
        }
    )
    assert decoded.access_control == {}


def test_access_control_round_trip_with_consumer_teams():
    from airflow.sdk import Asset, AssetAccessControl
    from airflow.serialization.decoders import decode_asset_like
    from airflow.serialization.encoders import encode_asset_like

    asset = Asset(
        name="test",
        uri="s3://bucket/key",
        access_control=AssetAccessControl(
            producer_teams=["team_a"], consumer_teams=["team_ml", "team_data"], allow_global=False
        ),
    )
    encoded = encode_asset_like(asset)
    decoded = decode_asset_like(encoded)

    assert decoded.access_control == {
        "producer_teams": ["team_a"],
        "consumer_teams": ["team_ml", "team_data"],
        "allow_global": False,
    }


def test_access_control_round_trip_consumer_teams_only():
    from airflow.sdk import Asset, AssetAccessControl
    from airflow.serialization.decoders import decode_asset_like
    from airflow.serialization.encoders import encode_asset_like

    asset = Asset(
        name="test",
        uri="s3://bucket/key",
        access_control=AssetAccessControl(consumer_teams=["team_ml"]),
    )
    encoded = encode_asset_like(asset)
    decoded = decode_asset_like(encoded)

    assert decoded.access_control["consumer_teams"] == ["team_ml"]
    assert decoded.access_control["producer_teams"] == []
    assert decoded.access_control["allow_global"] is True


def test_encode_timezone():
    from airflow.serialization.serialized_objects import encode_timezone

    assert encode_timezone(FixedTimezone(0)) == "UTC"
    with pytest.raises(ValueError, match="DAG timezone should be a pendulum.tz.Timezone"):
        encode_timezone(object())


@pytest.mark.parametrize(
    ("cls", "kwargs", "encode_type", "encode_var"),
    [
        (IdentityMapper, {}, "airflow.partition_mappers.identity.IdentityMapper", {}),
        (
            StartOfHourMapper,
            {},
            "airflow.partition_mappers.temporal.StartOfHourMapper",
            {"timezone": "UTC", "input_format": "%Y-%m-%dT%H:%M:%S", "output_format": "%Y-%m-%dT%H"},
        ),
        (
            StartOfHourMapper,
            {"timezone": "Asia/Taipei"},
            "airflow.partition_mappers.temporal.StartOfHourMapper",
            {"timezone": "Asia/Taipei", "input_format": "%Y-%m-%dT%H:%M:%S", "output_format": "%Y-%m-%dT%H"},
        ),
        (
            StartOfDayMapper,
            {},
            "airflow.partition_mappers.temporal.StartOfDayMapper",
            {"timezone": "UTC", "input_format": "%Y-%m-%dT%H:%M:%S", "output_format": "%Y-%m-%d"},
        ),
        (
            StartOfDayMapper,
            {"timezone": "Asia/Taipei"},
            "airflow.partition_mappers.temporal.StartOfDayMapper",
            {"timezone": "Asia/Taipei", "input_format": "%Y-%m-%dT%H:%M:%S", "output_format": "%Y-%m-%d"},
        ),
        (
            StartOfWeekMapper,
            {},
            "airflow.partition_mappers.temporal.StartOfWeekMapper",
            {"timezone": "UTC", "input_format": "%Y-%m-%dT%H:%M:%S", "output_format": "%Y-%m-%d (W%V)"},
        ),
        (
            StartOfWeekMapper,
            {"timezone": "Asia/Taipei"},
            "airflow.partition_mappers.temporal.StartOfWeekMapper",
            {
                "timezone": "Asia/Taipei",
                "input_format": "%Y-%m-%dT%H:%M:%S",
                "output_format": "%Y-%m-%d (W%V)",
            },
        ),
        (
            StartOfMonthMapper,
            {},
            "airflow.partition_mappers.temporal.StartOfMonthMapper",
            {"timezone": "UTC", "input_format": "%Y-%m-%dT%H:%M:%S", "output_format": "%Y-%m"},
        ),
        (
            StartOfMonthMapper,
            {"timezone": "Asia/Taipei"},
            "airflow.partition_mappers.temporal.StartOfMonthMapper",
            {"timezone": "Asia/Taipei", "input_format": "%Y-%m-%dT%H:%M:%S", "output_format": "%Y-%m"},
        ),
        (
            StartOfQuarterMapper,
            {},
            "airflow.partition_mappers.temporal.StartOfQuarterMapper",
            {"timezone": "UTC", "input_format": "%Y-%m-%dT%H:%M:%S", "output_format": "%Y-Q{quarter}"},
        ),
        (
            StartOfQuarterMapper,
            {"timezone": "Asia/Taipei"},
            "airflow.partition_mappers.temporal.StartOfQuarterMapper",
            {
                "timezone": "Asia/Taipei",
                "input_format": "%Y-%m-%dT%H:%M:%S",
                "output_format": "%Y-Q{quarter}",
            },
        ),
        (
            StartOfYearMapper,
            {},
            "airflow.partition_mappers.temporal.StartOfYearMapper",
            {"timezone": "UTC", "input_format": "%Y-%m-%dT%H:%M:%S", "output_format": "%Y"},
        ),
        (
            StartOfYearMapper,
            {"timezone": "Asia/Taipei"},
            "airflow.partition_mappers.temporal.StartOfYearMapper",
            {"timezone": "Asia/Taipei", "input_format": "%Y-%m-%dT%H:%M:%S", "output_format": "%Y"},
        ),
    ],
)
def test_encode_partition_mapper(cls, kwargs, encode_type, encode_var):
    from airflow.serialization.encoders import encode_partition_mapper

    partition_mapper = cls(**kwargs)
    assert encode_partition_mapper(partition_mapper) == {
        Encoding.TYPE: encode_type,
        Encoding.VAR: encode_var,
    }


@pytest.mark.parametrize(
    ("sdk_cls", "core_cls"),
    [
        (IdentityMapper, CoreIdentityMapper),
        (StartOfHourMapper, CoreStartOfHourMapper),
        (StartOfDayMapper, CoreStartOfDayMapper),
        (StartOfWeekMapper, CoreStartOfWeekMapper),
        (StartOfMonthMapper, CoreStartOfMonthMapper),
        (StartOfQuarterMapper, CoreStartOfQuarterMapper),
        (StartOfYearMapper, CoreStartOfYearMapper),
    ],
)
def test_decode_partition_mapper(sdk_cls, core_cls):
    from airflow.serialization.decoders import decode_partition_mapper
    from airflow.serialization.encoders import encode_partition_mapper

    partition_mapper = sdk_cls()
    encoded_pm = encode_partition_mapper(partition_mapper)

    core_pm = decode_partition_mapper(encoded_pm)
    assert isinstance(core_pm, core_cls)


def test_decode_partition_mapper_not_exists():
    from airflow.serialization.decoders import decode_partition_mapper

    with pytest.raises(
        PartitionMapperNotFound,
        match=(
            "PartitionMapper class 'not_exists' could not be imported or "
            "you have a top level database access that disrupted the session. "
            "Please check the airflow best practices documentation."
        ),
    ):
        decode_partition_mapper({Encoding.TYPE: "not_exists", Encoding.VAR: {}})


def test_encode_product_mapper():
    from airflow.sdk import IdentityMapper, ProductMapper, StartOfHourMapper
    from airflow.serialization.encoders import encode_partition_mapper

    partition_mapper = ProductMapper(IdentityMapper(), StartOfHourMapper())
    assert encode_partition_mapper(partition_mapper) == {
        Encoding.TYPE: "airflow.partition_mappers.product.ProductMapper",
        Encoding.VAR: {
            "delimiter": "|",
            "mappers": [
                {
                    Encoding.TYPE: "airflow.partition_mappers.identity.IdentityMapper",
                    Encoding.VAR: {},
                },
                {
                    Encoding.TYPE: "airflow.partition_mappers.temporal.StartOfHourMapper",
                    Encoding.VAR: {
                        "timezone": "UTC",
                        "input_format": "%Y-%m-%dT%H:%M:%S",
                        "output_format": "%Y-%m-%dT%H",
                    },
                },
            ],
        },
    }


def test_decode_product_mapper():
    from airflow.partition_mappers.product import ProductMapper as CoreProductMapper
    from airflow.sdk import ProductMapper, StartOfDayMapper, StartOfHourMapper
    from airflow.serialization.decoders import decode_partition_mapper
    from airflow.serialization.encoders import encode_partition_mapper

    partition_mapper = ProductMapper(StartOfHourMapper(), StartOfDayMapper())
    encoded_pm = encode_partition_mapper(partition_mapper)

    core_pm = decode_partition_mapper(encoded_pm)

    assert isinstance(core_pm, CoreProductMapper)
    assert len(core_pm.mappers) == 2
    assert core_pm.delimiter == "|"
    assert core_pm.to_downstream("2024-06-15T10:30:00|2024-06-15T10:30:00") == "2024-06-15T10|2024-06-15"


def test_encode_fan_out_mapper():
    from airflow.sdk import FanOutMapper, StartOfDayMapper, StartOfWeekMapper, WeekWindow
    from airflow.serialization.encoders import encode_partition_mapper

    partition_mapper = FanOutMapper(
        upstream_mapper=StartOfWeekMapper(),
        window=WeekWindow(),
        downstream_mapper=StartOfDayMapper(),
    )
    assert encode_partition_mapper(partition_mapper) == {
        Encoding.TYPE: "airflow.partition_mappers.temporal.FanOutMapper",
        Encoding.VAR: {
            "upstream_mapper": {
                Encoding.TYPE: "airflow.partition_mappers.temporal.StartOfWeekMapper",
                Encoding.VAR: {
                    "input_format": "%Y-%m-%dT%H:%M:%S",
                    "output_format": "%Y-%m-%d (W%V)",
                    "timezone": "UTC",
                },
            },
            "window": {
                Encoding.TYPE: "airflow.partition_mappers.window.WeekWindow",
                Encoding.VAR: {"direction": "forward"},
            },
            "downstream_mapper": {
                Encoding.TYPE: "airflow.partition_mappers.temporal.StartOfDayMapper",
                Encoding.VAR: {
                    "input_format": "%Y-%m-%dT%H:%M:%S",
                    "output_format": "%Y-%m-%d",
                    "timezone": "UTC",
                },
            },
        },
    }


def test_decode_fan_out_mapper():
    from airflow.partition_mappers.temporal import (
        FanOutMapper as CoreFanOutMapper,
        StartOfDayMapper as CoreStartOfDayMapper,
        StartOfWeekMapper as CoreStartOfWeekMapper,
    )
    from airflow.partition_mappers.window import WeekWindow as CoreWeekWindow
    from airflow.sdk import FanOutMapper, StartOfWeekMapper, WeekWindow
    from airflow.serialization.decoders import decode_partition_mapper
    from airflow.serialization.encoders import encode_partition_mapper

    partition_mapper = FanOutMapper(upstream_mapper=StartOfWeekMapper(), window=WeekWindow())
    encoded_pm = encode_partition_mapper(partition_mapper)

    core_pm = decode_partition_mapper(encoded_pm)

    assert isinstance(core_pm, CoreFanOutMapper)
    assert isinstance(core_pm.upstream_mapper, CoreStartOfWeekMapper)
    assert isinstance(core_pm.window, CoreWeekWindow)
    # downstream_mapper is auto-resolved to StartOfDayMapper for WeekWindow.
    assert isinstance(core_pm.downstream_mapper, CoreStartOfDayMapper)
    assert list(core_pm.to_downstream("2024-01-15T00:00:00")) == [
        "2024-01-15",
        "2024-01-16",
        "2024-01-17",
        "2024-01-18",
        "2024-01-19",
        "2024-01-20",
        "2024-01-21",
    ]


def test_encode_chain_mapper():
    from airflow.sdk import ChainMapper, StartOfDayMapper, StartOfHourMapper
    from airflow.serialization.encoders import encode_partition_mapper

    partition_mapper = ChainMapper(StartOfHourMapper(), StartOfDayMapper(input_format="%Y-%m-%dT%H"))
    assert encode_partition_mapper(partition_mapper) == {
        Encoding.TYPE: "airflow.partition_mappers.chain.ChainMapper",
        Encoding.VAR: {
            "mappers": [
                {
                    Encoding.TYPE: "airflow.partition_mappers.temporal.StartOfHourMapper",
                    Encoding.VAR: {
                        "timezone": "UTC",
                        "input_format": "%Y-%m-%dT%H:%M:%S",
                        "output_format": "%Y-%m-%dT%H",
                    },
                },
                {
                    Encoding.TYPE: "airflow.partition_mappers.temporal.StartOfDayMapper",
                    Encoding.VAR: {
                        "timezone": "UTC",
                        "input_format": "%Y-%m-%dT%H",
                        "output_format": "%Y-%m-%d",
                    },
                },
            ]
        },
    }


def test_decode_chain_mapper():
    from airflow.partition_mappers.chain import ChainMapper as CoreChainMapper
    from airflow.sdk import ChainMapper, StartOfDayMapper, StartOfHourMapper
    from airflow.serialization.decoders import decode_partition_mapper
    from airflow.serialization.encoders import encode_partition_mapper

    partition_mapper = ChainMapper(StartOfHourMapper(), StartOfDayMapper(input_format="%Y-%m-%dT%H"))
    encoded_pm = encode_partition_mapper(partition_mapper)

    core_pm = decode_partition_mapper(encoded_pm)

    assert isinstance(core_pm, CoreChainMapper)
    assert len(core_pm.mappers) == 2
    assert core_pm.to_downstream("2024-06-15T10:30:00") == "2024-06-15"


def test_encode_allowed_key_mapper():
    from airflow.sdk import AllowedKeyMapper
    from airflow.serialization.encoders import encode_partition_mapper

    partition_mapper = AllowedKeyMapper(["us", "eu", "apac"])
    assert encode_partition_mapper(partition_mapper) == {
        Encoding.TYPE: "airflow.partition_mappers.allowed_key.AllowedKeyMapper",
        Encoding.VAR: {"allowed_keys": ["us", "eu", "apac"]},
    }


def test_decode_allowed_key_mapper():
    from airflow.partition_mappers.allowed_key import AllowedKeyMapper as CoreAllowedKeyMapper
    from airflow.sdk import AllowedKeyMapper
    from airflow.serialization.decoders import decode_partition_mapper
    from airflow.serialization.encoders import encode_partition_mapper

    partition_mapper = AllowedKeyMapper(["us", "eu", "apac"])
    encoded_pm = encode_partition_mapper(partition_mapper)
    core_pm = decode_partition_mapper(encoded_pm)

    assert isinstance(core_pm, CoreAllowedKeyMapper)
    assert core_pm.allowed_keys == ["us", "eu", "apac"]


class TestSerializedBaseOperator:
    # ensure the default logging config is used for this test, no matter what ran before
    @pytest.mark.usefixtures("reset_logging_config")
    def test_logging_propogated_by_default(self, caplog):
        """Test that when set_context hasn't been called that log records are emitted"""
        BaseOperator(task_id="test").log.warning("test")
        # This looks like "how could it fail" but this actually checks that the handler called `emit`. Testing
        # the other case (that when we have set_context it goes to the file is harder to achieve without
        # leaking a lot of state)
        assert caplog.messages == ["test"]

    def test_resume_execution(self):
        from airflow.models.trigger import TriggerFailureReason
        from airflow.sdk.exceptions import TaskDeferralTimeout

        op = BaseOperator(task_id="hi")
        with pytest.raises(TaskDeferralTimeout):
            op.resume_execution(
                next_method="__fail__",
                next_kwargs={"error": TriggerFailureReason.TRIGGER_TIMEOUT},
                context={},
            )

    def test_deserialize_datetime_with_template_string(self):
        """Test that _deserialize_datetime handles template strings correctly."""
        from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
        from airflow.serialization.serialized_objects import DagSerialization

        # Create a DAG with a mapped operator that has a template string for logical_date
        with DAG(DAG_ID, start_date=DEFAULT_DATE) as dag:
            TriggerDagRunOperator.partial(
                task_id="test_trigger",
                logical_date="{{ ts_nodash_with_tz }}",  # Template string
                pool="default_pool",
            ).expand(trigger_dag_id=["dag1", "dag2"])

        # Serialize the DAG
        serialized_dag = DagSerialization.serialize_dag(dag)

        # Deserialize the DAG
        deserialized_dag = DagSerialization.deserialize_dag(serialized_dag)

        # Verify the operator was deserialized correctly
        task = deserialized_dag.task_dict["test_trigger"]
        assert task.partial_kwargs["logical_date"] == "{{ ts_nodash_with_tz }}"

    def test_deserialize_datetime_with_timestamp(self):
        """Test that _deserialize_datetime handles timestamp values correctly."""
        from airflow.serialization.serialized_objects import BaseSerialization

        # Test with a numeric timestamp
        timestamp = 1234567890.0
        result = BaseSerialization._deserialize_datetime(timestamp)

        # Should return a datetime object
        assert isinstance(result, datetime)
        assert result.timestamp() == timestamp


class TestRetryPolicySerialization:
    """Test that retry_policy is serialized as a boolean flag (has_retry_policy)."""

    def test_has_retry_policy_flag_set_when_policy_present(self):
        """When retry_policy is set, has_retry_policy=True in serialized form."""
        from airflow.sdk import DAG, BaseOperator
        from airflow.serialization.serialized_objects import DagSerialization

        policy = ExceptionRetryPolicy(
            rules=[RetryRule(exception=ValueError, action=RetryAction.FAIL, reason="bad data")],
        )

        with DAG(dag_id="test_retry_policy_ser", start_date=DEFAULT_DATE) as dag:
            BaseOperator(task_id="op_with_policy", retries=3, retry_policy=policy)

        serialized = DagSerialization.serialize_dag(dag)
        deserialized = DagSerialization.deserialize_dag(serialized)

        task = deserialized.task_dict["op_with_policy"]
        assert task.has_retry_policy is True

    def test_has_retry_policy_flag_false_when_no_policy(self):
        """Without retry_policy, has_retry_policy defaults to False."""
        from airflow.sdk import DAG, BaseOperator
        from airflow.serialization.serialized_objects import DagSerialization

        with DAG(dag_id="test_no_retry_policy_ser", start_date=DEFAULT_DATE) as dag:
            BaseOperator(task_id="op_no_policy", retries=3)

        serialized = DagSerialization.serialize_dag(dag)
        deserialized = DagSerialization.deserialize_dag(serialized)

        task = deserialized.task_dict["op_no_policy"]
        assert task.has_retry_policy is False

    def test_mapped_task_retry_policy_serializes_as_flag(self):
        """A mapped task's retry_policy must serialize as has_retry_policy, not the object."""
        from airflow.sdk import DAG  # module-level DAG is airflow.models.dag.DAG

        policy = ExceptionRetryPolicy(
            rules=[RetryRule(exception=ValueError, action=RetryAction.FAIL, reason="bad data")],
        )

        with DAG(dag_id="test_mapped_retry_policy_ser", start_date=DEFAULT_DATE) as dag:

            @task(retries=3, retry_policy=policy)
            def mapped(x):
                return x

            mapped.expand(x=[1, 2, 3])

        serialized = DagSerialization.serialize_dag(dag)
        # The RetryPolicy object must never be embedded -- str(obj) leaks a memory address.
        assert "ExceptionRetryPolicy object at 0x" not in json.dumps(serialized)

        deserialized = DagSerialization.deserialize_dag(serialized)
        assert deserialized.task_dict["mapped"].has_retry_policy is True

    def test_mapped_task_retry_policy_serialization_is_deterministic(self):
        """Serializing the same mapped-task-with-policy DAG twice yields identical output.

        Regression test: the RetryPolicy object was serialized via str(obj), embedding a
        per-process memory address, so every re-parse produced a different serialized DAG
        (and a spurious new DagVersion).
        """
        from airflow.sdk import DAG  # module-level DAG is airflow.models.dag.DAG

        def build():
            policy = ExceptionRetryPolicy(
                rules=[RetryRule(exception=ValueError, action=RetryAction.FAIL)],
            )
            with DAG(dag_id="test_mapped_retry_policy_determinism", start_date=DEFAULT_DATE) as dag:

                @task(retries=3, retry_policy=policy)
                def mapped(x):
                    return x

                mapped.expand(x=[1, 2, 3])
            return dag

        assert DagSerialization.serialize_dag(build()) == DagSerialization.serialize_dag(build())

    def test_dag_default_args_retry_policy_serializes_as_flag(self):
        """A retry_policy in DAG default_args must not leak the object into serialized default_args.

        Regression test: serialize_dag serializes the raw default_args dict, so a RetryPolicy
        there hit the str(obj) fallback (memory address -> new DagVersion every parse) even
        though each task's has_retry_policy was set correctly.
        """
        from airflow.sdk import DAG  # module-level DAG is airflow.models.dag.DAG

        def build():
            policy = ExceptionRetryPolicy(
                rules=[RetryRule(exception=ValueError, action=RetryAction.FAIL)],
            )
            with DAG(
                dag_id="test_default_args_retry_policy",
                start_date=DEFAULT_DATE,
                default_args={"retry_policy": policy},
            ) as dag:

                @task
                def plain():
                    return 1

                plain()
            return dag

        serialized = DagSerialization.serialize_dag(build())
        # The RetryPolicy object must never be embedded in serialized default_args...
        assert "ExceptionRetryPolicy object at 0x" not in json.dumps(serialized)
        # ...and the has_retry_policy flag must be written in its place.
        default_args_dict = serialized["default_args"][Encoding.VAR]
        assert default_args_dict.get("has_retry_policy") is True
        assert "retry_policy" not in default_args_dict
        # Deterministic across independent parses (no embedded memory address).
        assert DagSerialization.serialize_dag(build()) == DagSerialization.serialize_dag(build())

    def test_mapped_task_no_retry_policy_flag_false(self):
        """A mapped task without a retry_policy must not spuriously set has_retry_policy.

        Mapped resolves the flag via _get_partial_kwargs_or_operator_default (falling back to
        SerializedBaseOperator.has_retry_policy=False), a different path than the non-mapped
        dataclass default — so it needs its own negative test.
        """
        from airflow.sdk import DAG  # module-level DAG is airflow.models.dag.DAG

        with DAG(dag_id="test_mapped_no_retry_policy", start_date=DEFAULT_DATE) as dag:

            @task(retries=3)
            def mapped(x):
                return x

            mapped.expand(x=[1, 2, 3])

        serialized = DagSerialization.serialize_dag(dag)
        deserialized = DagSerialization.deserialize_dag(serialized)
        assert deserialized.task_dict["mapped"].has_retry_policy is False

    def test_has_retry_policy_has_no_schema_default_so_python_hash_is_stable(self):
        """
        ``has_retry_policy`` has no schema default, so the hash of an existing Python Dag stays the same.

        The serializer drops a field that equals its schema default, and Python already writes
        ``has_retry_policy: false`` on every task. A default would drop it, which changes the serialized
        form and the hash of every existing Python Dag, so each would get a new Dag version on upgrade.
        """
        flag_schema = load_dag_schema_dict()["definitions"]["operator"]["properties"]["has_retry_policy"]
        assert "default" not in flag_schema
        with SdkDAG(dag_id="test_retry_policy_schema", start_date=DEFAULT_DATE) as dag:
            BaseOperator(task_id="op")

        task = DagSerialization.to_dict(dag)["dag"]["tasks"][0]["__var"]

        assert task["has_retry_policy"] is False


class TestKubernetesImportAvoidance:
    """Test that serialization doesn't import kubernetes unnecessarily."""

    def test_has_kubernetes_no_import_when_not_needed(self):
        """Ensure _has_kubernetes() doesn't import k8s when not already loaded."""
        # Remove kubernetes from sys.modules if present
        k8s_modules = [m for m in list(sys.modules.keys()) if m.startswith("kubernetes")]
        if k8s_modules:
            pytest.skip("Kubernetes already imported, cannot test import avoidance")

        # Call _has_kubernetes() - should check sys.modules and return False without importing
        _has_kubernetes.cache_clear()
        result = _has_kubernetes()

        assert result is False
        assert "kubernetes.client" not in sys.modules

    def test_has_kubernetes_uses_existing_import(self):
        """Ensure _has_kubernetes() uses k8s when it's already imported."""
        pytest.importorskip("kubernetes")

        # Now k8s is imported, should return True
        _has_kubernetes.cache_clear()
        result = _has_kubernetes()

        assert result is True

    def test_serialize_v1pod_attempts_import_before_serializing(self, monkeypatch):
        """Regression test: V1Pod serialization must call _has_kubernetes(attempt_import=True)."""
        k8s = pytest.importorskip("kubernetes.client.models")
        from kubernetes.client.api_client import ApiClient

        calls = []

        def fake_has_kubernetes(*, attempt_import=False):
            calls.append(attempt_import)
            return True

        monkeypatch.setattr(serialized_objects, "_has_kubernetes", fake_has_kubernetes)
        monkeypatch.setattr(serialized_objects, "k8s", k8s, raising=False)
        monkeypatch.setattr(serialized_objects, "ApiClient", ApiClient, raising=False)

        pod = k8s.V1Pod(metadata=k8s.V1ObjectMeta(name="test-pod"))
        result = BaseSerialization.serialize(pod)

        assert isinstance(result, dict), "V1Pod should serialize to a dict, not a string"
        assert result.get(Encoding.TYPE) == DAT.POD, "V1Pod should have type DAT.POD"
        assert True in calls

    def test_v1pod_serde_without_cncf_kubernetes_provider(self, monkeypatch):
        """V1Pod ser/deser must work when the cncf.kubernetes provider is not installed.

        Regression test for the K8s executor ``pod_override`` getting stringified during DAG
        serialization on deployments that install ``kubernetes`` but not
        ``apache-airflow-providers-cncf-kubernetes``.
        """
        k8s = pytest.importorskip("kubernetes.client.models")

        # Simulate the cncf.kubernetes provider being unimportable. Setting a module to ``None``
        # in ``sys.modules`` makes importing it raise ``ModuleNotFoundError``. We must block the
        # exact module the old code imported (``...pod_generator``) and not just the parent
        # package: if the submodule is already cached in ``sys.modules`` from an earlier test,
        # ``from ...pod_generator import PodGenerator`` resolves the cached leaf without ever
        # touching the parent, so blocking only the parent would not exercise the regression.
        monkeypatch.setitem(sys.modules, "airflow.providers.cncf.kubernetes", None)
        monkeypatch.setitem(sys.modules, "airflow.providers.cncf.kubernetes.pod_generator", None)
        _has_kubernetes.cache_clear()

        pod = k8s.V1Pod(metadata=k8s.V1ObjectMeta(name="test-pod"))
        encoded = BaseSerialization.serialize(pod)

        assert isinstance(encoded, dict), "V1Pod should serialize to a dict, not a string"
        assert encoded[Encoding.TYPE] == DAT.POD

        decoded = BaseSerialization.deserialize(encoded)
        assert isinstance(decoded, k8s.V1Pod)
        assert decoded.metadata.name == "test-pod"

        _has_kubernetes.cache_clear()

    @pytest.mark.parametrize(
        "error", [ImportError, getattr(sys.modules.get("_frozen_importlib"), "_DeadlockError", None)]
    )
    def test_has_kubernetes_retries_transient_import_error(self, monkeypatch, error):
        if error is None:
            pytest.skip("Interpreter does not expose import deadlocks")
        real_import = builtins.__import__
        attempts = 0

        def flaky_import(name, *args, **kwargs):
            nonlocal attempts
            if name == "kubernetes.client":
                attempts += 1
                if attempts == 1:
                    raise error("transient import failure")
            return real_import(name, *args, **kwargs)

        _has_kubernetes.cache_clear()
        monkeypatch.setattr(builtins, "__import__", flaky_import)
        try:
            if error is ImportError:
                assert not _has_kubernetes(attempt_import=True)
            assert _has_kubernetes(attempt_import=True)
            assert attempts == 2
        finally:
            _has_kubernetes.cache_clear()

    @pytest.mark.parametrize("installed", [True, False])
    def test_has_kubernetes_concurrent_import_serialized(self, monkeypatch, installed):
        real_import = builtins.__import__
        start = threading.Barrier(6, timeout=10)
        overlap = threading.Event()
        attempts = 0

        def tracked_import(name, *args, **kwargs):
            nonlocal attempts
            if name == "kubernetes.client":
                attempts += 1
                if attempts == 1:
                    overlap.wait(timeout=0.2)
                else:
                    overlap.set()
                if not installed:
                    raise ModuleNotFoundError(name)
            return real_import(name, *args, **kwargs)

        def worker():
            start.wait()
            return _has_kubernetes(attempt_import=True)

        _has_kubernetes.cache_clear()
        monkeypatch.setattr(builtins, "__import__", tracked_import)
        try:
            with ThreadPoolExecutor(max_workers=6) as pool:
                results = [pool.submit(worker) for _ in range(6)]
                assert [result.result(timeout=10) for result in results] == [installed] * 6
            assert attempts == 1
        finally:
            _has_kubernetes.cache_clear()

    def test_deserialized_v1pod_does_not_capture_unpicklable_config(self, monkeypatch):
        """A deserialized V1Pod must not capture the in-cluster Configuration.

        In-cluster, the kubernetes client installs a process-global default ``Configuration`` whose
        ``refresh_api_key_hook`` is an unpicklable local closure. Under kubernetes-client v36,
        ``ApiClient.__deserialize_model`` copies that config onto the pod and every nested model, so a
        naively deserialized ``pod_override`` cannot be pickled onto the KubernetesExecutor queue and
        crashes the scheduler. Deserializing through a fresh ``Configuration`` keeps the pod picklable.
        """
        k8s = pytest.importorskip("kubernetes.client.models")

        def _make_unpicklable_hook():
            def _refresh_api_key(config):
                return None

            return _refresh_api_key

        dirty = Configuration()
        dirty.refresh_api_key_hook = _make_unpicklable_hook()
        monkeypatch.setattr(Configuration, "_default", dirty, raising=False)

        pod = k8s.V1Pod(
            metadata=k8s.V1ObjectMeta(name="test-pod"),
            spec=k8s.V1PodSpec(containers=[k8s.V1Container(name="base", image="airflow:3")]),
        )
        decoded = BaseSerialization.deserialize(BaseSerialization.serialize(pod))

        assert isinstance(decoded, k8s.V1Pod)
        assert pickle.loads(pickle.dumps(decoded)).to_dict() == pod.to_dict()


@pytest.mark.db_test
def test_serialized_dag_getitem_returns_task(dag_maker):
    from airflow.serialization.definitions.dag import SerializedDAG

    with dag_maker() as dag:
        BashOperator(task_id="my_task", bash_command="echo 1")

    ser_dict = DagSerialization.to_dict(dag)
    ser_dag = DagSerialization.from_dict(ser_dict)
    assert isinstance(ser_dag, SerializedDAG)
    assert ser_dag["my_task"].task_id == "my_task"


@pytest.mark.db_test
def test_serialized_dag_getitem_missing_raises_node_not_found(dag_maker):
    from airflow.exceptions import NodeNotFound

    with dag_maker() as dag:
        BashOperator(task_id="my_task", bash_command="echo 1")

    ser_dict = DagSerialization.to_dict(dag)
    ser_dag = DagSerialization.from_dict(ser_dict)
    with pytest.raises(NodeNotFound):
        ser_dag["nonexistent"]


@pytest.mark.db_test
def test_serialized_dag_getitem_missing_is_key_error(dag_maker):
    with dag_maker() as dag:
        BashOperator(task_id="my_task", bash_command="echo 1")

    ser_dict = DagSerialization.to_dict(dag)
    ser_dag = DagSerialization.from_dict(ser_dict)
    with pytest.raises(KeyError):
        ser_dag["nonexistent"]


@pytest.mark.db_test
def test_serialized_dag_getitem_returns_task_group(dag_maker):
    from airflow.serialization.definitions.dag import SerializedDAG

    with dag_maker() as dag:
        with TaskGroup(group_id="section") as tg:
            BashOperator(task_id="t", bash_command="echo 1")

    ser_dict = DagSerialization.to_dict(dag)
    ser_dag = DagSerialization.from_dict(ser_dict)
    assert isinstance(ser_dag, SerializedDAG)
    assert ser_dag["section"].group_id == tg.group_id


class _DeadlineGadget:
    """Stands in for any allow-listed class a Dag author could name in a deadline field.

    Deliberately constructible by serde -- it carries the ``serialize`` /
    ``deserialize`` pair serde requires. A gadget serde cannot build would make the
    test pass for the wrong reason: deserialization would fail on its own and the
    "was it constructed" assertion would never be exercised.
    """

    instantiated = False

    def __init__(self, **kwargs):
        type(self).instantiated = True
        self.kwargs = kwargs

    def serialize(self):
        return {}

    @staticmethod
    def deserialize(data, version):
        return _DeadlineGadget(**(data or {}))


def _encode_as(classname: str) -> dict:
    """Build a serde payload naming ``classname``."""
    from airflow.sdk.serde import CLASSNAME, DATA, VERSION

    return {CLASSNAME: classname, VERSION: 1, DATA: {}}


@pytest.mark.parametrize("field", [DeadlineAlertFields.CALLBACK, DeadlineAlertFields.INTERVAL])
def test_deadline_fields_refuse_unexpected_classes_without_constructing_them(field):
    """A Dag author must not be able to name an arbitrary class in a deadline field.

    These decoders run in the scheduler and API server whenever a serialized Dag is
    loaded, and the Security Model says a Dag author reaches those processes only
    through registered plugins. The assertion that matters is that the class is never
    *constructed*: `deserialize()` instantiates before returning, so a check on the
    returned object would already be too late for a class with side effects in
    `__init__`.
    """
    from unittest import mock

    from airflow.sdk import serde

    gadget_name = f"{_DeadlineGadget.__module__}.{_DeadlineGadget.__qualname__}"
    _DeadlineGadget.instantiated = False

    valid = DeadlineAlert(
        reference=DeadlineReference.DAGRUN_QUEUED_AT,
        interval=timedelta(hours=1),
        callback=AsyncCallback(TEST_CALLBACK_PATH, kwargs=TEST_CALLBACK_KWARGS),
    )
    serialized = BaseSerialization.serialize(valid)
    serialized[Encoding.VAR][field] = _encode_as(gadget_name)

    # Make the gadget acceptable to serde itself, so the refusal comes from the
    # deadline gate rather than from the general deserialization allow list.
    with mock.patch.object(serde, "_extra_allowed", serde._extra_allowed | {gadget_name}):
        with pytest.raises(ValueError, match="Refusing to deserialize"):
            BaseSerialization.deserialize(serialized)

    assert _DeadlineGadget.instantiated is False, "the class was constructed before being rejected"


@pytest.mark.parametrize("encoding", ["current", "legacy"])
def test_deadline_callback_kwargs_are_kept_encoded(encoding):
    """Callback kwargs are not decoded with the alert: classes named there are not constructed.

    The kwargs are decoded where the callback runs, so the decoded alert holds them exactly as
    they were stored, and encoding the alert again writes them back unchanged.
    """
    from unittest import mock

    from airflow.sdk import serde
    from airflow.sdk._shared.serialization import OLD_DATA, OLD_TYPE

    gadget_name = f"{_DeadlineGadget.__module__}.{_DeadlineGadget.__qualname__}"
    _DeadlineGadget.instantiated = False
    nested = _encode_as(gadget_name) if encoding == "current" else {OLD_TYPE: gadget_name, OLD_DATA: {}}
    encoded_kwargs = {"nested": nested, "items": [nested], "plain": "value"}

    valid = DeadlineAlert(
        reference=DeadlineReference.DAGRUN_QUEUED_AT,
        interval=timedelta(hours=1),
        callback=AsyncCallback(TEST_CALLBACK_PATH, kwargs=TEST_CALLBACK_KWARGS),
    )
    serialized = BaseSerialization.serialize(valid)
    callback_payload = serialized[Encoding.VAR][DeadlineAlertFields.CALLBACK]
    callback_payload[serde.DATA]["kwargs"] = encoded_kwargs

    with mock.patch.object(serde, "_extra_allowed", serde._extra_allowed | {gadget_name}):
        decoded = BaseSerialization.deserialize(serialized)
        reencoded = BaseSerialization.serialize(decoded)

    assert _DeadlineGadget.instantiated is False
    assert isinstance(decoded.callback, AsyncCallback)
    assert decoded.callback.kwargs == encoded_kwargs
    assert reencoded[Encoding.VAR][DeadlineAlertFields.CALLBACK] == callback_payload


def test_deadline_callback_kwargs_legacy_container_is_unwrapped():
    from airflow.sdk import serde
    from airflow.sdk._shared.serialization import OLD_DATA, OLD_DICT, OLD_TYPE

    valid = DeadlineAlert(
        reference=DeadlineReference.DAGRUN_QUEUED_AT,
        interval=timedelta(hours=1),
        callback=AsyncCallback(TEST_CALLBACK_PATH, kwargs=TEST_CALLBACK_KWARGS),
    )
    serialized = BaseSerialization.serialize(valid)
    callback_payload = serialized[Encoding.VAR][DeadlineAlertFields.CALLBACK]
    callback_payload[serde.DATA]["kwargs"] = {OLD_TYPE: OLD_DICT, OLD_DATA: TEST_CALLBACK_KWARGS}

    decoded = BaseSerialization.deserialize(serialized)

    assert decoded.callback.kwargs == TEST_CALLBACK_KWARGS


@pytest.mark.parametrize("kwargs", [["not", "a", "mapping"], _encode_as("builtins.dict")])
def test_deadline_callback_kwargs_must_be_a_mapping(kwargs):
    from airflow.sdk import serde

    valid = DeadlineAlert(
        reference=DeadlineReference.DAGRUN_QUEUED_AT,
        interval=timedelta(hours=1),
        callback=AsyncCallback(TEST_CALLBACK_PATH, kwargs=TEST_CALLBACK_KWARGS),
    )
    serialized = BaseSerialization.serialize(valid)
    serialized[Encoding.VAR][DeadlineAlertFields.CALLBACK][serde.DATA]["kwargs"] = kwargs

    with pytest.raises(ValueError, match="kwargs is not a mapping"):
        BaseSerialization.deserialize(serialized)


def test_deadline_alert_with_live_callback_kwargs_round_trips():
    """An alert written by the Dag processor keeps its kwargs encoded through decode and re-encode."""
    from airflow.sdk import serde

    original = DeadlineAlert(
        reference=DeadlineReference.DAGRUN_QUEUED_AT,
        interval=timedelta(hours=1),
        callback=AsyncCallback(
            TEST_CALLBACK_PATH, kwargs={"interval": timedelta(minutes=5), "pair": (1, 2), "plain": {"a": 1}}
        ),
    )
    serialized = BaseSerialization.serialize(original)

    decoded = BaseSerialization.deserialize(serialized)

    assert (
        decoded.callback.kwargs
        == serialized[Encoding.VAR][DeadlineAlertFields.CALLBACK][serde.DATA]["kwargs"]
    )
    assert BaseSerialization.serialize(decoded) == serialized


@pytest.mark.parametrize("field", [DeadlineAlertFields.CALLBACK, DeadlineAlertFields.INTERVAL])
def test_deadline_fields_refuse_legacy_encoded_classes(field):
    """The legacy ``{"__type", "__var"}`` spelling must not slip past the check.

    serde rewrites that shape into ``__classname__`` *inside* deserialize, so a payload
    inspected beforehand carries no ``__classname__`` at all and an unnormalised check
    sees nothing to reject.
    """
    from unittest import mock

    from airflow.sdk import serde
    from airflow.sdk._shared.serialization import OLD_DATA, OLD_TYPE

    gadget_name = f"{_DeadlineGadget.__module__}.{_DeadlineGadget.__qualname__}"
    _DeadlineGadget.instantiated = False

    valid = DeadlineAlert(
        reference=DeadlineReference.DAGRUN_QUEUED_AT,
        interval=timedelta(hours=1),
        callback=AsyncCallback(TEST_CALLBACK_PATH, kwargs=TEST_CALLBACK_KWARGS),
    )
    serialized = BaseSerialization.serialize(valid)
    serialized[Encoding.VAR][field] = {OLD_TYPE: gadget_name, OLD_DATA: {}}

    with mock.patch.object(serde, "_extra_allowed", serde._extra_allowed | {gadget_name}):
        with pytest.raises(ValueError, match="Refusing to deserialize"):
            BaseSerialization.deserialize(serialized)

    assert _DeadlineGadget.instantiated is False


@pytest.mark.parametrize("callback_cls", [AsyncCallback, SyncCallback])
def test_deadline_callback_accepts_pre_3_2_module_path(callback_cls):
    """Callbacks serialized before 3.2 name the module they were defined in back then.

    3.2 moved them out of ``airflow.sdk.definitions.deadline`` into
    ``...definitions.callback``, so an alert stored by an earlier version carries the old
    path. Rejecting it would make those rows undecodable on upgrade.
    """
    from airflow.sdk import serde

    valid = DeadlineAlert(
        reference=DeadlineReference.DAGRUN_QUEUED_AT,
        interval=timedelta(hours=1),
        callback=callback_cls(TEST_CALLBACK_PATH, kwargs=TEST_CALLBACK_KWARGS),
    )
    serialized = BaseSerialization.serialize(valid)
    payload = serialized[Encoding.VAR][DeadlineAlertFields.CALLBACK]
    payload[serde.CLASSNAME] = f"airflow.sdk.definitions.deadline.{callback_cls.__qualname__}"

    decoded = BaseSerialization.deserialize(serialized)

    assert isinstance(decoded.callback, callback_cls)
    assert decoded.callback.path == TEST_CALLBACK_PATH
    assert decoded.callback.kwargs == TEST_CALLBACK_KWARGS


@pytest.mark.parametrize(
    ("callback_cls", "foreign_field"),
    [(AsyncCallback, "executor"), (SyncCallback, "queue")],
    ids=["async-rejects-executor", "sync-rejects-queue"],
)
def test_deadline_callback_rejects_field_belonging_to_the_other_subclass(callback_cls, foreign_field):
    """``queue`` and ``executor`` belong to one subclass each, not to both.

    Accepting either for both classes would hand the constructor an argument it does not
    take, turning a malformed payload into a TypeError from deep inside the rebuild.
    """
    from airflow.sdk import serde

    valid = DeadlineAlert(
        reference=DeadlineReference.DAGRUN_QUEUED_AT,
        interval=timedelta(hours=1),
        callback=callback_cls(TEST_CALLBACK_PATH, kwargs=TEST_CALLBACK_KWARGS),
    )
    serialized = BaseSerialization.serialize(valid)
    serialized[Encoding.VAR][DeadlineAlertFields.CALLBACK][serde.DATA][foreign_field] = "something"

    with pytest.raises(ValueError, match=f"Unexpected deadline callback fields: {foreign_field}"):
        BaseSerialization.deserialize(serialized)


def _iterate_classic_operator():
    return BashOperator.partial(task_id="a").iterate(bash_command=["echo 1"])


def _iterate_taskflow_task():
    @task
    def double(x):
        return x * 2

    return double.iterate(x=[1, 2]).operator


@pytest.mark.parametrize(
    ("iterate", "operator_name"),
    [
        pytest.param(_iterate_classic_operator, "BashOperator", id="classic"),
        pytest.param(_iterate_taskflow_task, "@task", id="taskflow"),
    ],
)
def test_operator_iterate_serde_refers_to_the_class_that_runs(iterate, operator_name):
    """The class an iterated task is serialized under can be imported: the IterableOperator that runs it."""

    with SdkDAG("iterated"):
        real_op = iterate()

    serialized = OperatorSerialization.serialize_operator(real_op)

    assert import_string(f"{serialized['_task_module']}.{serialized['task_type']}") is IterableOperator
    assert serialized["_operator_name"] == operator_name
    assert OperatorSerialization.deserialize_operator(serialized).operator_name == operator_name
