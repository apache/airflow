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
"""How the parse job answers the requests that the Dag file of a language SDK makes of Python."""

from __future__ import annotations

import datetime
import signal
import time
import warnings
from typing import Any
from unittest.mock import patch
from urllib.parse import SplitResult

import pytest

from airflow.example_dags.plugins.custom_partition_mapper import PrefixStripMapper
from airflow.example_dags.plugins.custom_partition_timetable import ScheduledRuntimePartitionTimetable
from airflow.partition_mappers.base import PartitionMapper as CorePartitionMapper
from airflow.partition_mappers.wait_policy import WaitForAll as CoreWaitForAll
from airflow.providers.standard.triggers.file import FileDeleteTrigger, FileTrigger
from airflow.sdk import Asset, AssetAccessControl, StartOfDayMapper
from airflow.sdk.coordinators._sidecar.app import SidecarApp
from airflow.sdk.coordinators._sidecar.comms import SidecarCallDone, SidecarCallFailed
from airflow.sdk.coordinators._sidecar.context import SidecarContext
from airflow.sdk.coordinators._sidecar.jobs.parse import (
    BuildPartitionMapperRef,
    BuildTimetableRef,
    BuildWatcherTrigger,
    BuiltPartitionMapper,
    BuiltTimetable,
    BuiltWatcherTrigger,
    NormalizeAsset,
    NormalizedAsset,
    RequestError,
    ResolvedPythonValues,
    ResolvePythonValues,
    TriggerReference,
    resolve,
    router,
)
from airflow.sdk.coordinators._sidecar.process import answer_call, build_decoder, read_reply
from airflow.sdk.exceptions import AirflowTaskTimeout
from airflow.serialization.encoders import (
    encode_asset_like,
    encode_partition_mapper,
    encode_timetable,
    encode_trigger,
)
from airflow.timetables.base import DagRunInfo
from airflow.timetables.trigger import CronTriggerTimetable as CoreCronTriggerTimetable
from airflow.triggers.base import BaseEventTrigger, TriggerEvent

from tests_common.test_utils.version_compat import AIRFLOW_V_3_3_PLUS

if not AIRFLOW_V_3_3_PLUS:
    pytest.skip("Coordinator is only compatible with Airflow >= 3.3.0", allow_module_level=True)

_CTX = SidecarContext()
_NORMALIZER = "airflow.sdk.definitions.asset._get_uri_normalizer"


def _uri(uri: str) -> NormalizeAsset:
    return NormalizeAsset(name="named", uri=uri, location="/timetable")


def _normalized(uri: str, name: str = "named", **fields: Any) -> NormalizedAsset:
    stored = {"__type": "asset", "name": name, "uri": uri, "group": "asset", "extra": {}, **fields}
    return NormalizedAsset(asset=stored)


def _resolve(*requests: Any) -> list[Any]:
    return resolve(ResolvePythonValues(requests=list(requests)), _CTX).results


def _lowercase_bucket(parsed: SplitResult) -> SplitResult:
    return parsed._replace(netloc=parsed.netloc.lower())


class RecordingTrigger(BaseEventTrigger):
    """An event trigger that keeps the arguments it was constructed with, which it stores as they are."""

    def __init__(self, *, queue: str | None = None, **kwargs: Any):
        super().__init__(queue=queue)
        self.kwargs = kwargs

    def serialize(self) -> tuple[str, dict[str, Any]]:
        return f"{__name__}.RecordingTrigger", self.kwargs

    async def run(self):
        yield TriggerEvent({})


class DeprecatingTrigger(RecordingTrigger):
    """An event trigger that warns that its ``legacy`` argument is deprecated, whether it is given or not."""

    def __init__(self, **kwargs: Any):
        super().__init__(**kwargs)
        warnings.warn("`legacy` is deprecated, use `modern`", DeprecationWarning, stacklevel=2)


class NoisyTrigger(RecordingTrigger):
    """An event trigger whose construction warns about something that no argument caused."""

    def __init__(self, **kwargs: Any):
        super().__init__(**kwargs)
        warnings.warn("datetime.utcnow() is deprecated", DeprecationWarning, stacklevel=2)
        warnings.warn("Something else is wrong", UserWarning, stacklevel=2)


def _classpath(cls: type) -> str:
    return f"{cls.__module__}.{cls.__qualname__}"


def _watch(cls: type | str, *, ref_queue: str | None = None, **kwargs: Any) -> BuildWatcherTrigger:
    classpath = cls if isinstance(cls, str) else _classpath(cls)
    trigger = TriggerReference(classpath=classpath, kwargs=kwargs, queue=ref_queue)
    return BuildWatcherTrigger(name="incoming", trigger=trigger, location="/watcher")


@pytest.fixture
def restore_sigalrm():
    """Restore the SIGALRM handler, which a call with a timeout replaces."""
    previous = signal.getsignal(signal.SIGALRM)
    yield
    signal.signal(signal.SIGALRM, previous)


def test_the_job_takes_the_resolve_call():
    assert dict(router.handlers) == {ResolvePythonValues: resolve}
    assert SidecarApp.build(router).call_types == (ResolvePythonValues,)


@pytest.mark.parametrize(
    "uri",
    [
        "HTTP://example.com/a/b/?z=1&a=2#fragment",
        "file:///tmp/data/",
        "x-custom://anything/Goes/",
        "airflow-docs-without-a-scheme",
    ],
)
def test_a_uri_is_normalized_as_an_asset_normalizes_it(uri):
    [reply] = _resolve(_uri(uri))

    assert reply == _normalized(Asset(uri=uri, name="named").uri)


@pytest.mark.parametrize(
    ("sent", "expected"),
    [
        pytest.param({"name": "orders"}, Asset("orders"), id="name only"),
        pytest.param({"uri": "GS://bucket/key/"}, Asset(uri="GS://bucket/key/"), id="uri only"),
        pytest.param({"name": "orders", "group": ""}, Asset("orders", group=""), id="empty group"),
        pytest.param(
            {
                "name": "orders",
                "uri": "gs://bucket/key/",
                "group": "sales",
                "extra": {"rows": None, "tags": ["a"]},
                "description": "All orders",
                "access_control": {"producer_teams": ["a"], "consumer_teams": [], "allow_global": False},
            },
            Asset(
                "orders",
                "gs://bucket/key/",
                group="sales",
                extra={"rows": None, "tags": ["a"]},
                description="All orders",
                access_control=AssetAccessControl(
                    producer_teams=["a"], consumer_teams=[], allow_global=False
                ),
            ),
            id="all",
        ),
        pytest.param(
            {"name": "orders", "access_control": {"producer_teams": None, "allow_global": None}},
            Asset("orders"),
            id="empty access control",
        ),
    ],
)
def test_the_answer_is_what_a_python_dag_stores_for_the_asset(sent, expected):
    [reply] = _resolve(NormalizeAsset(**sent, location="/a"))

    assert reply == NormalizedAsset(asset=encode_asset_like(expected))


@pytest.mark.parametrize(
    ("sent", "error"),
    [
        pytest.param({}, "TypeError: Asset() requires either 'name' or 'uri'", id="neither"),
        pytest.param({"name": ""}, "ValueError: Asset name cannot be empty", id="empty name"),
        pytest.param({"name": "context"}, "ValueError: prohibited name for asset: context", id="reserved"),
        pytest.param(
            {"name": "a", "group": "g" * 1501},
            "ValueError: Asset group cannot exceed 1500 characters",
            id="long group",
        ),
        pytest.param(
            {"name": "a", "access_control": {"producer_teams": [""]}},
            "ValueError: Each entry in producer_teams must be a non-empty string",
            id="empty team",
        ),
    ],
)
def test_an_asset_that_python_refuses_is_an_error(sent, error):
    assert _resolve(NormalizeAsset(**sent, location="/a")) == [RequestError(error=error)]


@pytest.mark.parametrize(
    ("stored", "error"),
    [
        pytest.param({"tags": {"a"}}, "Object of type set is not JSON serializable", id="set"),
        pytest.param({"key": b"\xff"}, "Object of type bytes is not JSON serializable", id="bytes"),
        pytest.param({"key": object()}, "Object of type object is not JSON serializable", id="object"),
    ],
)
def test_an_answer_that_is_not_json_is_the_error_of_its_request_only(stored, error):
    with patch("airflow.serialization.encoders.encode_asset_like", autospec=True) as encode:
        encode.side_effect = [stored, {"name": "good"}]
        replies = _resolve(_uri("gs://b/one"), _uri("gs://b/two"))

    assert replies == [RequestError(error=f"TypeError: {error}"), NormalizedAsset(asset={"name": "good"})]


def test_a_uri_goes_through_the_handler_of_its_scheme():
    def normalizer(scheme: str):
        return _lowercase_bucket if scheme == "s3" else None

    with patch(_NORMALIZER, autospec=True, side_effect=normalizer):
        replies = _resolve(_uri("s3://BUCKET/Key/"), _uri("gs://BUCKET/Key/"))

    assert replies == [_normalized("s3://bucket/Key"), _normalized("gs://BUCKET/Key")]


def test_the_user_info_of_a_uri_with_a_password_is_dropped_with_a_warning():
    with pytest.warns(UserWarning, match="should not contain a password"):
        [reply] = _resolve(_uri("s3://user:secret@bucket/key"))

    assert reply == _normalized("s3://bucket/key")


def test_a_failing_request_does_not_fail_the_others():
    replies = _resolve(_uri("gs://b/one/"), _uri("airflow://reserved"), _uri("gs://b/two/"))

    assert replies == [
        _normalized("gs://b/one"),
        RequestError(error="ValueError: Asset scheme 'airflow' is reserved"),
        _normalized("gs://b/two"),
    ]


def test_a_call_without_requests_is_answered_with_no_replies():
    assert _resolve() == []


def test_the_replies_keep_the_order_of_the_requests():
    uris = [f"gs://bucket/key-{n}/" for n in range(20)]

    replies = _resolve(*(_uri(uri) for uri in uris))

    assert replies == [_normalized(uri.rstrip("/")) for uri in uris]


def test_an_error_of_the_whole_call_is_not_taken_as_the_error_of_one_request():
    with (
        patch(_NORMALIZER, autospec=True, side_effect=AirflowTaskTimeout("call timed out")),
        pytest.raises(AirflowTaskTimeout),
    ):
        _resolve(_uri("gs://bucket/"), _uri("gs://other/"))


@pytest.mark.usefixtures("restore_sigalrm")
def test_a_call_past_its_timeout_fails_as_a_whole():
    def slow(scheme: str):
        time.sleep(30)

    call = ResolvePythonValues(requests=[_uri("gs://bucket/"), _uri("gs://other/")], timeout=0.2)

    with patch(_NORMALIZER, autospec=True, side_effect=slow):
        outcome = answer_call(resolve, call, _CTX)

    assert outcome == SidecarCallFailed(error="ResolvePythonValues did not finish within its timeout of 0.2s")


def test_the_timeout_of_the_call_is_the_one_it_carries():
    assert ResolvePythonValues(requests=[]).get_timeout() is None
    assert ResolvePythonValues(requests=[], timeout=7.5).get_timeout() == 7.5


def test_a_call_and_its_reply_cross_the_wire_as_their_types():
    requests = [
        _uri("gs://bucket/"),
        _uri("airflow://reserved"),
        _watch("no_such_package.Trigger", path="/x", ref_queue="q"),
    ]
    call = ResolvePythonValues(requests=requests, timeout=3.0)

    decoded = build_decoder(SidecarApp.build(router)).validate_python(call.model_dump(mode="json"))
    replies = ResolvedPythonValues(results=_resolve(*requests))
    read = read_reply(call, SidecarCallDone(reply=replies.model_dump(mode="json")))

    assert decoded == call
    assert [type(request) for request in decoded.requests] == [type(request) for request in requests]
    assert read == replies
    assert [type(reply) for reply in read.results] == [NormalizedAsset, RequestError, RequestError]


def test_a_reply_that_names_no_known_type_fails_the_call():
    call = ResolvePythonValues(requests=[_uri("gs://bucket/")])

    outcome = read_reply(call, SidecarCallDone(reply={"results": [{"type": "Mystery", "uri": "x"}]}))

    assert isinstance(outcome, SidecarCallFailed)
    assert outcome.error.startswith("The Python sidecar answered ResolvePythonValues with an invalid reply")


def test_logging_a_call_or_a_reply_leaves_out_what_it_carries():
    call = ResolvePythonValues(
        requests=[
            _uri("s3://user:hunter2@bucket/key"),
            NormalizeAsset(name="a", extra={"token": "hunter2"}, location="/a"),
            _watch("pkg.Trigger", token="hunter2"),
        ]
    )
    replies = ResolvedPythonValues(results=[_normalized("s3://user:hunter2@bucket/key")])

    for logged in (repr(call), repr(call.requests[0]), repr(call.requests[1]), repr(replies)):
        assert "hunter2" not in logged


class TestBuildWatcherTrigger:
    def test_a_trigger_is_stored_as_a_python_dag_stores_it(self):
        [reply] = _resolve(_watch(FileDeleteTrigger, filepath="/tmp/in.csv", poke_interval=2))

        expected = encode_trigger(FileDeleteTrigger(filepath="/tmp/in.csv", poke_interval=2))
        assert reply == BuiltWatcherTrigger(trigger=expected)
        assert expected == {
            "classpath": "airflow.providers.standard.triggers.file.FileDeleteTrigger",
            "kwargs": {"filepath": "/tmp/in.csv", "poke_interval": 2},
        }

    def test_a_wrapper_is_stored_as_the_trigger_it_wraps(self):
        MessageQueueTrigger = pytest.importorskip(
            "airflow.providers.common.messaging.triggers.msg_queue"
        ).MessageQueueTrigger

        arguments = {"sqs_queue": "https://sqs.us-east-1.amazonaws.com/1/q", "aws_conn_id": "aws_default"}

        [reply] = _resolve(_watch(MessageQueueTrigger, scheme="sqs", **arguments))

        assert reply.trigger["classpath"] == "airflow.providers.amazon.aws.triggers.sqs.SqsSensorTrigger"
        assert reply.trigger["kwargs"]["sqs_queue"] == arguments["sqs_queue"]
        assert "queue" not in reply.trigger

    @pytest.mark.parametrize(
        "cls",
        [FileTrigger, Asset],
        ids=["a trigger that is not an event trigger", "a class that is not a trigger"],
    )
    def test_a_class_that_is_not_an_event_trigger_is_refused_before_it_is_constructed(self, cls):
        with patch.object(cls, "__init__", autospec=True) as init:
            [reply] = _resolve(_watch(cls, filepath="/tmp/in.csv"))

        assert isinstance(reply, RequestError)
        assert reply.error.startswith("TypeError: ")
        assert "is not a BaseEventTrigger" in reply.error
        init.assert_not_called()

    def test_a_path_that_is_not_a_class_is_refused(self):
        [reply] = _resolve(_watch("os.system"))

        assert reply == RequestError(
            error="TypeError: os.system is not a BaseEventTrigger, which an asset watcher needs"
        )

    @pytest.mark.parametrize(
        ("classpath", "error"),
        [
            ("no_such_package.Trigger", "ModuleNotFoundError: No module named 'no_such_package'"),
            (
                f"{__name__}.Missing",
                f'ImportError: Module "{__name__}" does not define a "Missing" attribute/class',
            ),
            ("Trigger", "ImportError: Trigger doesn't look like a module path"),
        ],
    )
    def test_a_class_that_cannot_be_imported_is_an_error_of_its_request(self, classpath, error):
        [reply] = _resolve(_watch(classpath))

        assert reply == RequestError(error=error)

    def test_a_failing_trigger_does_not_fail_the_others(self):
        replies = _resolve(_watch(FileTrigger), _uri("gs://b/one/"), _watch(RecordingTrigger, a=1))

        assert [type(reply) for reply in replies] == [RequestError, NormalizedAsset, BuiltWatcherTrigger]

    def test_the_arguments_are_decoded_before_the_class_gets_them(self):
        kwargs = {
            "path": "/tmp/in.csv",
            "options": {"__type": "dict", "__var": {"depth": 2, "tags": ["a", "b"]}},
            "since": {"__type": "datetime", "__var": 1_700_000_000.0},
            "every": {"__type": "timedelta", "__var": 90.5},
            "asset": {"__type": "asset", "name": "orders", "uri": "HTTP://example.com/orders/?b=2&a=1"},
        }

        with (
            patch.object(RecordingTrigger, "__init__", autospec=True, return_value=None) as init,
            patch.object(RecordingTrigger, "serialize", autospec=True, return_value=("x.Y", {})),
        ):
            _resolve(_watch(RecordingTrigger, **kwargs))

        received = init.call_args.kwargs
        assert received["path"] == "/tmp/in.csv"
        assert received["options"] == {"depth": 2, "tags": ["a", "b"]}
        assert received["since"] == datetime.datetime(2023, 11, 14, 22, 13, 20, tzinfo=datetime.UTC)
        assert received["every"] == datetime.timedelta(seconds=90.5)
        assert received["asset"] == Asset(name="orders", uri="http://example.com/orders?a=1&b=2")

    def test_an_argument_that_python_has_no_value_for_is_an_error_of_its_request(self):
        [reply] = _resolve(_watch(RecordingTrigger, options={"depth": 2}))

        assert reply == RequestError(
            error="ValueError: options: A map must be wrapped as {'__type': 'dict', '__var': {...}}"
        )

    @pytest.mark.parametrize(
        ("kwargs", "queue", "stored"),
        [
            pytest.param({}, "fast", "fast", id="the queue of the reference"),
            pytest.param({"queue": "slow"}, None, "slow", id="the queue of the trigger"),
            pytest.param({"queue": "same"}, "same", "same", id="the same queue twice"),
            pytest.param({}, None, None, id="no queue"),
        ],
    )
    def test_the_stored_queue_is_the_one_either_side_sets(self, kwargs, queue, stored):
        [reply] = _resolve(_watch(RecordingTrigger, ref_queue=queue, **kwargs))

        assert reply.trigger.get("queue") == stored

    def test_two_different_queues_are_an_error(self):
        [reply] = _resolve(_watch(RecordingTrigger, ref_queue="fast", queue="slow"))

        assert reply == RequestError(
            error="ValueError: The reference has the queue 'fast' but its trigger has 'slow'"
        )

    @pytest.mark.parametrize(
        "kwargs",
        [
            pytest.param({"legacy": "x"}, id="a deprecated argument"),
            pytest.param({"legacy": "x", "other": 1}, id="among others"),
        ],
    )
    def test_a_deprecated_argument_is_an_error(self, kwargs):
        [reply] = _resolve(_watch(DeprecatingTrigger, **kwargs))

        assert reply == RequestError(error="ValueError: `legacy` is deprecated, use `modern`")

    def test_a_deprecation_of_an_argument_the_author_did_not_pass_is_not_an_error(self):
        [reply] = _resolve(_watch(DeprecatingTrigger, other=1))

        assert isinstance(reply, BuiltWatcherTrigger)

    def test_a_warning_that_names_no_argument_of_the_author_is_not_an_error(self):
        [reply] = _resolve(_watch(NoisyTrigger, path="/tmp/in.csv"))

        assert isinstance(reply, BuiltWatcherTrigger)

    @pytest.mark.parametrize(
        "kwargs",
        [{"queue": "https://sqs.us-east-1.amazonaws.com/1/q"}, {"scheme": "sqs", "trigger_queue": "q"}],
    )
    def test_the_deprecated_arguments_of_a_message_queue_trigger_are_an_error(self, kwargs):
        MessageQueueTrigger = pytest.importorskip(
            "airflow.providers.common.messaging.triggers.msg_queue"
        ).MessageQueueTrigger

        [reply] = _resolve(_watch(MessageQueueTrigger, **kwargs))

        assert isinstance(reply, RequestError)
        assert "is deprecated" in reply.error


PREFIX_STRIP = "airflow.example_dags.plugins.custom_partition_mapper.PrefixStripMapper"


class RecordingMapper(CorePartitionMapper):
    """A mapper that stores the Python type of each argument it was constructed with."""

    def __init__(self, **kwargs: Any):
        super().__init__()
        self.kwargs = kwargs

    def to_downstream(self, key: str) -> str:
        return key

    def serialize(self) -> dict[str, Any]:
        return {"types": {name: type(value).__name__ for name, value in self.kwargs.items()}}

    @classmethod
    def deserialize(cls, data: dict[str, Any]) -> CorePartitionMapper:
        return cls()


RECORDING = _classpath(RecordingMapper)
CORE_PATH = "airflow.partition_mappers."


def _mapper(path: str, **kwargs: Any) -> BuildPartitionMapperRef:
    return BuildPartitionMapperRef(import_path=path, kwargs=kwargs, location="/mapper")


@pytest.fixture
def plugin_mappers():
    registered = {PREFIX_STRIP: PrefixStripMapper, RECORDING: RecordingMapper}
    with patch(
        "airflow.plugins_manager.get_partition_mapper_plugins", autospec=True, return_value=registered
    ):
        yield


@pytest.mark.usefixtures("plugin_mappers")
class TestBuildPartitionMapperRef:
    def test_a_mapper_of_a_plugin_is_stored_as_a_python_dag_stores_it(self):
        [reply] = _resolve(_mapper(PREFIX_STRIP, prefix="eu", separator="/", max_downstream_keys=3))

        expected = encode_partition_mapper(PrefixStripMapper("eu", separator="/", max_downstream_keys=3))
        assert reply == BuiltPartitionMapper(envelope=expected)
        assert reply.model_dump(mode="json")["envelope"] == {
            "__type": PREFIX_STRIP,
            "__var": {"prefix": "eu", "separator": "/", "max_downstream_keys": 3},
        }

    def test_a_mapper_of_core_is_stored_as_a_python_dag_stores_it(self):
        [reply] = _resolve(_mapper(f"{CORE_PATH}temporal.StartOfDayMapper", timezone="Europe/Amsterdam"))

        assert reply == BuiltPartitionMapper(
            envelope=encode_partition_mapper(StartOfDayMapper(timezone="Europe/Amsterdam"))
        )

    @pytest.mark.parametrize("arguments", [{}, {"__kwargs": None}, {"__kwargs": {}}], ids=str)
    def test_an_envelope_without_arguments_constructs_the_class_without_any(self, arguments):
        envelope = {"__type": f"{CORE_PATH}temporal.StartOfDayMapper", **arguments}

        [reply] = _resolve(BuildPartitionMapperRef.model_validate({**envelope, "location": "/mapper"}))

        assert reply == BuiltPartitionMapper(envelope=encode_partition_mapper(StartOfDayMapper()))

    def test_the_arguments_are_decoded_before_the_class_gets_them(self):
        kwargs = {
            "window": {"__type": "timedelta", "__var": 3},
            "starts": {"__type": "datetime", "__var": 0},
            "tags": {"__type": "dict", "__var": {"a": 1}},
            "keys": ["a", "b"],
            "limit": 2,
        }

        [reply] = _resolve(_mapper(RECORDING, **kwargs))

        assert reply.envelope["__var"] == {
            "types": {
                "window": "timedelta",
                "starts": "DateTime",
                "tags": "dict",
                "keys": "list",
                "limit": "int",
            }
        }

    def test_an_argument_that_python_has_no_value_for_is_an_error_of_its_request(self):
        inner = {"__type": f"{CORE_PATH}identity.IdentityMapper", "__kwargs": {}}

        [reply] = _resolve(_mapper(RECORDING, inner=inner))

        assert isinstance(reply, RequestError)
        assert reply.error == (
            "ValueError: inner: The value type 'airflow.partition_mappers.identity.IdentityMapper' is not supported"
        )

    @pytest.mark.parametrize(
        "path",
        [RECORDING.replace("RecordingMapper", "Other"), "os.system", "no_such_package.Mapper"],
        ids=["a class that no plugin registers", "a function", "a package that does not exist"],
    )
    def test_a_path_that_core_and_the_plugins_do_not_have_is_refused_before_it_is_imported(self, path):
        with patch("airflow.sdk._shared.module_loading.import_string", autospec=True) as import_string:
            [reply] = _resolve(_mapper(path))

        assert isinstance(reply, RequestError)
        assert reply.error.startswith("PartitionMapperNotFound: ")
        import_string.assert_not_called()

    def test_a_class_of_core_that_is_not_a_partition_mapper_is_refused_before_it_is_constructed(self):
        with patch.object(CoreWaitForAll, "__init__", autospec=True) as init:
            [reply] = _resolve(_mapper(f"{CORE_PATH}wait_policy.WaitForAll"))

        assert reply == RequestError(
            error="TypeError: airflow.partition_mappers.wait_policy.WaitForAll is not a PartitionMapper"
        )
        init.assert_not_called()

    def test_a_path_of_core_that_is_not_a_class_is_refused(self):
        [reply] = _resolve(_mapper(f"{CORE_PATH}base.annotations"))

        assert reply == RequestError(
            error="TypeError: airflow.partition_mappers.base.annotations is not a PartitionMapper"
        )

    def test_a_module_of_core_that_does_not_exist_is_an_error_of_its_request(self):
        [reply] = _resolve(_mapper(f"{CORE_PATH}nothing.Mapper"))

        assert reply == RequestError(
            error="ModuleNotFoundError: No module named 'airflow.partition_mappers.nothing'"
        )

    def test_a_class_that_cannot_be_constructed_is_an_error_of_its_request(self):
        [abstract, empty] = _resolve(
            _mapper(f"{CORE_PATH}base.PartitionMapper"), _mapper(PREFIX_STRIP, prefix="")
        )

        assert isinstance(abstract, RequestError)
        assert abstract.error.startswith("TypeError: Can't instantiate abstract class PartitionMapper")
        assert empty == RequestError(error="ValueError: prefix must be a non-empty string.")

    def test_a_failing_mapper_does_not_fail_the_others(self):
        replies = _resolve(_mapper("os.system"), _uri("gs://b/one/"), _mapper(PREFIX_STRIP, prefix="eu"))

        assert [type(reply) for reply in replies] == [RequestError, NormalizedAsset, BuiltPartitionMapper]


PLUGIN_TIMETABLE = (
    "airflow.example_dags.plugins.custom_partition_timetable.ScheduledRuntimePartitionTimetable"
)
CORE_TIMETABLES = "airflow.timetables."


class RecordingTimetable(ScheduledRuntimePartitionTimetable):
    """A timetable that stores the Python type of each extra argument it was constructed with."""

    def __init__(self, cron: str, *, timezone: str, **kwargs: Any):
        super().__init__(cron, timezone=timezone)
        self.kwargs = kwargs

    def serialize(self) -> dict[str, Any]:
        return {
            **super().serialize(),
            "types": {name: type(value).__name__ for name, value in self.kwargs.items()},
        }


RECORDING_TIMETABLE = _classpath(RecordingTimetable)


def _timetable(path: str, **kwargs: Any) -> BuildTimetableRef:
    return BuildTimetableRef(import_path=path, kwargs=kwargs, location="/timetable")


@pytest.fixture
def plugin_timetables():
    registered = {
        PLUGIN_TIMETABLE: ScheduledRuntimePartitionTimetable,
        RECORDING_TIMETABLE: RecordingTimetable,
    }
    with patch("airflow.plugins_manager.get_timetables_plugins", autospec=True, return_value=registered):
        yield


@pytest.mark.usefixtures("plugin_timetables")
class TestBuildTimetableRef:
    def test_a_timetable_of_a_plugin_is_stored_as_a_python_dag_stores_it(self):
        [reply] = _resolve(_timetable(PLUGIN_TIMETABLE, cron="0 5 * * *", timezone="Europe/Amsterdam"))

        expected = encode_timetable(
            ScheduledRuntimePartitionTimetable("0 5 * * *", timezone="Europe/Amsterdam")
        )
        assert reply == BuiltTimetable(envelope=expected)
        assert reply.model_dump(mode="json")["envelope"]["__type"] == PLUGIN_TIMETABLE

    def test_a_timetable_of_core_is_stored_as_a_python_dag_stores_it(self):
        [reply] = _resolve(
            _timetable(
                f"{CORE_TIMETABLES}trigger.CronTriggerTimetable",
                cron="@daily",
                timezone="UTC",
                interval={"__type": "timedelta", "__var": 300},
            )
        )

        assert reply == BuiltTimetable(
            envelope=encode_timetable(
                CoreCronTriggerTimetable("@daily", timezone="UTC", interval=datetime.timedelta(minutes=5))
            )
        )

    def test_the_arguments_are_decoded_before_the_class_gets_them(self):
        kwargs = {
            "window": {"__type": "timedelta", "__var": 3},
            "starts": {"__type": "datetime", "__var": 0},
            "tags": {"__type": "dict", "__var": {"a": 1}},
            "keys": ["a", "b"],
            "limit": 2,
        }

        [reply] = _resolve(_timetable(RECORDING_TIMETABLE, cron="@daily", timezone="UTC", **kwargs))

        assert reply.envelope["__var"]["types"] == {
            "window": "timedelta",
            "starts": "DateTime",
            "tags": "dict",
            "keys": "list",
            "limit": "int",
        }

    def test_an_argument_that_python_has_no_value_for_is_an_error_of_its_request(self):
        inner = {"__type": f"{CORE_TIMETABLES}simple.OnceTimetable", "__kwargs": {}}

        [reply] = _resolve(_timetable(RECORDING_TIMETABLE, cron="@daily", timezone="UTC", inner=inner))

        assert reply == RequestError(
            error="ValueError: inner: The value type 'airflow.timetables.simple.OnceTimetable' is not supported"
        )

    @pytest.mark.parametrize(
        "path",
        [PLUGIN_TIMETABLE.replace("Scheduled", "Other"), "os.system", "no_such_package.Timetable"],
        ids=["a class that no plugin registers", "a function", "a package that does not exist"],
    )
    def test_a_path_that_core_and_the_plugins_do_not_have_is_refused_before_it_is_imported(self, path):
        with patch("airflow.sdk._shared.module_loading.import_string", autospec=True) as import_string:
            [reply] = _resolve(_timetable(path))

        assert isinstance(reply, RequestError)
        assert reply.error.startswith("TimetableNotRegistered: ")
        import_string.assert_not_called()

    def test_a_class_of_core_that_is_not_a_timetable_is_refused_before_it_is_constructed(self):
        with patch.object(DagRunInfo, "__init__", autospec=True) as init:
            [reply] = _resolve(_timetable(f"{CORE_TIMETABLES}base.DagRunInfo"))

        assert reply == RequestError(error="TypeError: airflow.timetables.base.DagRunInfo is not a Timetable")
        init.assert_not_called()

    def test_a_path_of_core_that_is_not_a_class_is_refused(self):
        [reply] = _resolve(_timetable(f"{CORE_TIMETABLES}base.annotations"))

        assert reply == RequestError(
            error="TypeError: airflow.timetables.base.annotations is not a Timetable"
        )

    def test_a_module_of_core_that_does_not_exist_is_an_error_of_its_request(self):
        [reply] = _resolve(_timetable(f"{CORE_TIMETABLES}nothing.Timetable"))

        assert reply == RequestError(
            error="ModuleNotFoundError: No module named 'airflow.timetables.nothing'"
        )

    def test_a_class_that_cannot_be_constructed_is_an_error_of_its_request(self):
        [reply] = _resolve(_timetable(PLUGIN_TIMETABLE, cron="@daily"))

        assert isinstance(reply, RequestError)
        assert reply.error.startswith("TypeError: ")
        assert "timezone" in reply.error

    def test_a_failing_timetable_does_not_fail_the_others(self):
        replies = _resolve(
            _timetable("os.system"),
            _uri("gs://b/one/"),
            _timetable(PLUGIN_TIMETABLE, cron="@daily", timezone="UTC"),
        )

        assert [type(reply) for reply in replies] == [RequestError, NormalizedAsset, BuiltTimetable]
