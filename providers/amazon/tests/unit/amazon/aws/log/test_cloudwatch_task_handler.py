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
from __future__ import annotations

import contextlib
import json
import logging
import logging.config
import os
import re
import textwrap
import threading
import time
from datetime import UTC, datetime as dt, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest import mock
from unittest.mock import ANY, call

import boto3
import pendulum
import pytest
import time_machine
from botocore.exceptions import ClientError, ConnectionClosedError
from moto import mock_aws
from pydantic import TypeAdapter
from watchtower import CloudWatchLogHandler

from airflow.jobs.job import Job, JobState
from airflow.models import DAG, DagRun, TaskInstance
from airflow.providers.amazon.aws.hooks.logs import AwsLogsHook
from airflow.providers.amazon.aws.log.cloudwatch_task_handler import (
    CloudWatchRemoteLogIO,
    CloudwatchTaskHandler,
    _cloudwatch_stream_name,
)
from airflow.providers.amazon.aws.utils import datetime_to_epoch_utc_ms
from airflow.providers.common.compat.sdk import timezone
from airflow.utils.state import State

from tests_common.test_utils.compat import EmptyOperator
from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.dag import sync_dag_to_db
from tests_common.test_utils.db import clear_db_dag_bundles, clear_db_dags, clear_db_runs
from tests_common.test_utils.taskinstance import create_task_instance
from tests_common.test_utils.version_compat import AIRFLOW_V_3_0_PLUS, AIRFLOW_V_3_2_PLUS


def get_time_str(time_in_milliseconds):
    dt_time = dt.fromtimestamp(time_in_milliseconds / 1000.0, tz=UTC)
    return dt_time.strftime("%Y-%m-%dT%H:%M:%SZ")


@pytest.fixture(autouse=True)
def logmock():
    with mock_aws():
        yield


@pytest.fixture(autouse=True)
def _cleanup_cloudwatch_handlers():
    # Watchtower's CloudWatchLogHandler spawns a queue worker thread that keeps
    # the handler alive even after the test fixture tears down, so it stays
    # registered in logging._handlerList. Several tests here never call close()
    # or mock watchtower.CloudWatchLogHandler.close, leaking the handler across
    # tests. When a later test in the same xdist worker calls
    # logging.config.dictConfig (e.g. settings.configure_logging()), its
    # _clearExistingHandlers path runs close() on the leaked handler and blocks
    # up to FLUSH_TIMEOUT waiting for an undrainable queue — mock_aws is gone.
    # Closing here while mock_aws is still active drains cleanly.
    yield
    CloudWatchRemoteLogIO._close_live_handlers()
    for handler_ref in logging._handlerList[:]:
        handler = handler_ref()
        if handler is not None and isinstance(handler, CloudWatchLogHandler):
            with contextlib.suppress(Exception):
                handler.close()
            logging._removeHandlerRef(handler_ref)


class TestCloudWatchRemoteLogIOFromConfig:
    @conf_vars(
        {
            ("logging", "base_log_folder"): "~/airflow/logs",
            ("logging", "remote_base_log_folder"): (
                "cloudwatch://arn:aws:logs:us-west-2:123456789098:log-group:log_group_name"
            ),
            ("logging", "delete_local_logs"): "True",
        }
    )
    def test_from_config(self):
        subject = CloudWatchRemoteLogIO.from_config()

        assert (
            subject.remote_base == "cloudwatch://arn:aws:logs:us-west-2:123456789098:log-group:log_group_name"
        )
        assert subject.base_log_folder == Path(os.path.expanduser("~/airflow/logs"))
        assert subject.delete_local_copy is True
        assert subject.log_group_arn == "arn:aws:logs:us-west-2:123456789098:log-group:log_group_name"
        assert subject.log_group == "log_group_name"
        assert subject.region_name == "us-west-2"

    @conf_vars(
        {
            ("logging", "base_log_folder"): "/tmp/airflow/logs",
            ("logging", "remote_base_log_folder"): (
                "cloudwatch://arn:aws:logs:us-west-2:123456789098:log-group:log_group_name"
            ),
            ("logging", "delete_local_logs"): "False",
            ("logging", "remote_task_handler_kwargs"): (
                '{"log_stream_name": "custom-stream", "max_bytes": 1024}'
            ),
        }
    )
    def test_from_config_applies_io_kwargs_and_filters_file_handler_kwargs(self):
        subject = CloudWatchRemoteLogIO.from_config()

        assert subject.log_stream_name == "custom-stream"
        assert subject.delete_local_copy is False
        assert not hasattr(subject, "max_bytes")

    @conf_vars(
        {
            ("logging", "base_log_folder"): "/tmp/airflow/logs",
            ("logging", "remote_base_log_folder"): (
                "cloudwatch://arn:aws:logs:us-west-2:123456789098:log-group:log_group_name"
            ),
            ("logging", "remote_task_handler_kwargs"): (
                '{"trigger_log_group_arn": "arn:aws:logs:us-west-2:123456789098:log-group:trigger_logs"}'
            ),
        }
    )
    def test_from_config_sets_trigger_log_group_arn(self):
        subject = CloudWatchRemoteLogIO.from_config()

        assert subject.trigger_log_group_arn == "arn:aws:logs:us-west-2:123456789098:log-group:trigger_logs"
        assert subject.trigger_log_group == "trigger_logs"

    @pytest.mark.parametrize(
        ("arn", "match"),
        [
            pytest.param("not-an-arn", "trigger_log_group_arn", id="malformed"),
            pytest.param(
                "arn:aws:logs:eu-west-1:123456789098:log-group:trigger_logs",
                "region",
                id="region-mismatch",
            ),
        ],
    )
    def test_trigger_log_group_arn_validation(self, arn, match):
        with pytest.raises(ValueError, match=match):
            CloudWatchRemoteLogIO(
                base_log_folder="/tmp",
                log_group_arn="arn:aws:logs:us-west-2:11111111:log-group:tasks",
                trigger_log_group_arn=arn,
            )

    @conf_vars({("logging", "remote_task_handler_kwargs"): '["not", "a", "dict"]'})
    def test_from_config_rejects_non_dict_remote_task_handler_kwargs(self):
        with pytest.raises(ValueError, match="remote_task_handler_kwargs"):
            CloudWatchRemoteLogIO.from_config()

    @conf_vars(
        {
            ("logging", "remote_base_log_folder"): (
                "cloudwatch://arn:aws:logs:us-west-2:123456789098:log-group:log_group_name"
            ),
            ("logging", "remote_task_handler_kwargs"): (
                '{"log_level": "warning", "write_to_cloudwatch": false}'
            ),
        }
    )
    def test_from_config_applies_log_level_and_write_to_cloudwatch(self):
        subject = CloudWatchRemoteLogIO.from_config()

        assert subject.log_level == logging.WARNING
        assert subject.write_to_cloudwatch is False

    @pytest.mark.parametrize("log_level", ['"verbose"', "null", "true"])
    def test_from_config_rejects_invalid_log_level(self, log_level):
        with conf_vars(
            {
                ("logging", "remote_base_log_folder"): (
                    "cloudwatch://arn:aws:logs:us-west-2:123456789098:log-group:log_group_name"
                ),
                ("logging", "remote_task_handler_kwargs"): f'{{"log_level": {log_level}}}',
            }
        ):
            with pytest.raises(ValueError, match=re.escape(f"log_level {json.loads(log_level)!r}")):
                CloudWatchRemoteLogIO.from_config()

    @pytest.mark.parametrize("write_to_cloudwatch", ['"false"', "0", "null"])
    def test_from_config_rejects_invalid_write_to_cloudwatch(self, write_to_cloudwatch):
        with conf_vars(
            {
                ("logging", "remote_base_log_folder"): (
                    "cloudwatch://arn:aws:logs:us-west-2:123456789098:log-group:log_group_name"
                ),
                (
                    "logging",
                    "remote_task_handler_kwargs",
                ): f'{{"write_to_cloudwatch": {write_to_cloudwatch}}}',
            }
        ):
            with pytest.raises(
                ValueError, match=re.escape(f"write_to_cloudwatch {json.loads(write_to_cloudwatch)!r}")
            ):
                CloudWatchRemoteLogIO.from_config()

    @pytest.mark.parametrize("send_interval", ['"5"', "0", "-1", "true", "null"])
    def test_from_config_rejects_invalid_send_interval(self, send_interval):
        with conf_vars(
            {
                ("logging", "remote_base_log_folder"): (
                    "cloudwatch://arn:aws:logs:us-west-2:123456789098:log-group:log_group_name"
                ),
                ("logging", "remote_task_handler_kwargs"): f'{{"send_interval": {send_interval}}}',
            }
        ):
            with pytest.raises(ValueError, match=re.escape(f"send_interval {json.loads(send_interval)!r}")):
                CloudWatchRemoteLogIO.from_config()

    @conf_vars({("logging", "remote_base_log_folder"): "cloudwatch://"})
    def test_from_config_rejects_remote_base_without_log_group_arn(self):
        with pytest.raises(ValueError, match="log group ARN"):
            CloudWatchRemoteLogIO.from_config()

    def test_provider_registers_cloudwatch_scheme(self):
        from airflow.providers_manager import ProvidersManager

        manager = ProvidersManager()
        if not hasattr(manager, "remote_logging_handler_by_scheme"):
            pytest.skip("Airflow core does not support remote logging provider dispatch")

        info = manager.remote_logging_handler_by_scheme("cloudwatch")

        assert info is not None
        assert (
            info.classpath == "airflow.providers.amazon.aws.log.cloudwatch_task_handler.CloudWatchRemoteLogIO"
        )

    @pytest.mark.parametrize(
        "manager_classpath",
        [
            pytest.param("airflow.providers_manager.ProvidersManager", id="core"),
            pytest.param(
                "airflow.sdk.providers_manager_runtime.ProvidersManagerTaskRuntime", id="task-runtime"
            ),
        ],
    )
    @conf_vars(
        {
            ("logging", "remote_logging"): "True",
            ("logging", "remote_base_log_folder"): (
                "cloudwatch://arn:aws:logs:us-west-2:123456789098:log-group:log_group_name"
            ),
            ("logging", "remote_log_conn_id"): "aws_default",
        }
    )
    def test_resolve_remote_task_log_uses_provider_dispatch_not_local_settings(self, manager_classpath):
        factory = pytest.importorskip("airflow._shared.logging.factory")
        from airflow._shared.module_loading import import_string
        from airflow.configuration import conf

        with mock.patch.object(factory, "discover_remote_log_handler", autospec=True) as legacy_discover:
            remote_task_log, conn_id = factory.resolve_remote_task_log(
                conf=conf,
                providers_manager=import_string(manager_classpath)(),
                import_string=import_string,
            )

        assert isinstance(remote_task_log, CloudWatchRemoteLogIO)
        assert remote_task_log.log_group_arn == "arn:aws:logs:us-west-2:123456789098:log-group:log_group_name"
        assert conn_id == "aws_default"
        legacy_discover.assert_not_called()


TASKS_ARN = "arn:aws:logs:us-west-2:11111111:log-group:tasks"
TRIGGER_STREAM = "triggers/trigger_id=7/triggerer_job_id=3/trigger.log"


def _subject(**kwargs):
    return CloudWatchRemoteLogIO(base_log_folder="/tmp", log_group_arn=TASKS_ARN, **kwargs)


def _put_events(group, streams):
    conn = boto3.client("logs", region_name="us-west-2")
    conn.create_log_group(logGroupName=group)
    now = int(time.time() * 1000)
    for name, events in streams.items():
        conn.create_log_stream(logGroupName=group, logStreamName=name)
        conn.put_log_events(
            logGroupName=group,
            logStreamName=name,
            logEvents=[
                {"timestamp": now - len(events) + i, "message": json.dumps({"event": event})}
                for i, event in enumerate(events)
            ],
        )


def _events(logs):
    return [json.loads(line)["event"] for stream in logs for line in stream]


_real_list_log_stream_names = CloudWatchRemoteLogIO._list_log_stream_names
_spy_list_log_stream_names = mock.patch.object(
    CloudWatchRemoteLogIO, "_list_log_stream_names", autospec=True, side_effect=_real_list_log_stream_names
)


# We only test this directly on Airflow 3
@pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="This path only works on Airflow 3")
class TestCloudRemoteLogIO:
    # We use the cap_structlog so that our changes get reverted for us
    @pytest.fixture(autouse=True)
    def setup_tests(self, create_runtime_ti, tmp_path, monkeypatch):
        import structlog

        import airflow.logging_config
        import airflow.sdk.log
        from airflow.sdk import BaseOperator

        task = BaseOperator(task_id="task_1")
        self.ti = create_runtime_ti(task)

        self.remote_log_group = "log_group_name"
        self.region_name = "us-west-2"
        self.task_log_path = "dag_id=a/0:0.log"
        self.local_log_location = tmp_path / "local-cloudwatch-log-location"
        self.local_log_location.mkdir()
        # Create the local log file structure
        task_log_path_parts = self.task_log_path.split("/")
        dag_dir = self.local_log_location / task_log_path_parts[0]
        dag_dir.mkdir()
        task_log_file = dag_dir / task_log_path_parts[1]
        task_log_file.touch()

        # The subject under test
        self.subject = CloudWatchRemoteLogIO(
            base_log_folder=self.local_log_location,
            log_group_arn=f"arn:aws:logs:{self.region_name}:11111111:log-group:{self.remote_log_group}",
        )

        conn = boto3.client("logs", region_name=self.region_name)
        conn.create_log_group(logGroupName=self.remote_log_group)

        processors = structlog.get_config()["processors"]
        logger_factory = structlog.get_config()["logger_factory"]
        old_processors = processors.copy()

        try:
            # Modify `_Configuration.default_processors` set via `configure` but always
            # keep the list instance intact to not break references held by bound
            # loggers.

            # Set up the right chain of processors so the event looks like we want for our full test
            if AIRFLOW_V_3_2_PLUS:
                airflow.sdk.log._ActiveLoggingConfig.set(self.subject, None)
            else:
                monkeypatch.setattr(airflow.logging_config, "REMOTE_TASK_LOG", self.subject)
            # Clear @cache'd processors so this test picks up self.subject.
            airflow.sdk.log.logging_processors.cache_clear()
            try:
                procs = airflow.sdk.log.logging_processors(colors=False, json_output=False)
            except TypeError:
                # Compat issue only comes up in the tests, not in the real code
                procs, _ = airflow.sdk.log.logging_processors(enable_pretty_log=False)
            processors.clear()
            processors.extend(procs)

            # Replace the last "output" one with a DropEvent one instead - else we get the output on stdout
            def drop(*args):
                raise structlog.DropEvent()

            processors[-1] = drop
            structlog.configure(
                processors=processors,
                # Create a logger factory and pass in the file path we want it to use
                # This is because we use the logger to determine the streamname/filepath
                # in the CloudWatchRemoteLogIO processor.
                logger_factory=structlog.PrintLoggerFactory(file=task_log_file.open("w+")),
            )
            yield
        finally:
            # remove LogCapture and restore original processors
            processors.clear()
            processors.extend(old_processors)
            structlog.configure(processors=old_processors, logger_factory=logger_factory)
            # Clear @cache to avoid cross-test contamination.
            airflow.sdk.log.logging_processors.cache_clear()

    def test_upload_deletes_local_log_dir_when_delete_local_copy_true(self):
        """upload() with delete_local_copy=True deletes the local log parent directory."""
        assert self.subject.delete_local_copy is True  # attrs default
        dag_dir = self.local_log_location / "dag_id=a"
        assert dag_dir.exists()

        with mock.patch.object(self.subject, "close", autospec=True):
            self.subject.upload(self.task_log_path, self.ti)

        assert not dag_dir.exists()
        # Close watchtower handler; conf_vars needed because base_log_folder differs from tmp_path.
        with conf_vars({("logging", "base_log_folder"): self.local_log_location.as_posix()}):
            self.subject.handler.close()

    def test_upload_does_not_delete_when_delete_local_copy_false(self):
        """upload() with delete_local_copy=False leaves local files untouched."""
        self.subject.delete_local_copy = False
        dag_dir = self.local_log_location / "dag_id=a"
        assert dag_dir.exists()

        with mock.patch.object(self.subject, "close", autospec=True):
            self.subject.upload(self.task_log_path, self.ti)

        assert dag_dir.exists()
        with conf_vars({("logging", "base_log_folder"): self.local_log_location.as_posix()}):
            self.subject.handler.close()

    def test_upload_handles_absolute_path(self):
        """upload() resolves an absolute path to the correct parent directory."""
        dag_dir = self.local_log_location / "dag_id=a"
        assert dag_dir.exists()
        absolute_path = self.local_log_location / self.task_log_path

        with mock.patch.object(self.subject, "close", autospec=True):
            self.subject.upload(absolute_path, self.ti)

        assert not dag_dir.exists()
        with conf_vars({("logging", "base_log_folder"): self.local_log_location.as_posix()}):
            self.subject.handler.close()

    def test_upload_deletes_only_the_file_directly_under_base_log_folder(self):
        log_file = self.local_log_location / "a.log"
        log_file.touch()

        with mock.patch.object(self.subject, "close", autospec=True):
            self.subject.upload("a.log", self.ti)

        assert not log_file.exists()
        assert (self.local_log_location / "dag_id=a").exists()

    @pytest.mark.parametrize("path", [".", "dag_id=a/.."])
    def test_upload_of_base_log_folder_itself_deletes_nothing(self, path):
        with mock.patch.object(self.subject, "close", autospec=True):
            self.subject.upload(path, self.ti)

        assert (self.local_log_location / "dag_id=a").exists()

    def test_write_to_cloudwatch_false_writes_and_deletes_nothing_but_reads(self):
        subject = CloudWatchRemoteLogIO(
            base_log_folder=self.local_log_location,
            log_group_arn=f"arn:aws:logs:{self.region_name}:11111111:log-group:{self.remote_log_group}",
            write_to_cloudwatch=False,
        )
        conn = boto3.client("logs", region_name=self.region_name)
        conn.create_log_stream(logGroupName=self.remote_log_group, logStreamName="dag_id=a/0_0.log")
        conn.put_log_events(
            logGroupName=self.remote_log_group,
            logStreamName="dag_id=a/0_0.log",
            logEvents=[{"timestamp": int(time.time() * 1000), "message": '{"event": "Hi"}'}],
        )

        assert subject.processors == ()
        subject.upload(self.task_log_path, self.ti)

        assert subject._cached_handler is None
        assert (self.local_log_location / "dag_id=a").exists()
        _, logs = subject.read(self.task_log_path, None)
        assert [json.loads(line)["event"] for line in logs] == ["Hi"]

    @pytest.mark.parametrize(
        ("kwargs", "expected"),
        [
            pytest.param({}, False, id="sends-every-line"),
            pytest.param({"delete_local_copy": False}, False, id="sends-every-line-and-keeps-files"),
            pytest.param({"write_to_cloudwatch": False}, True, id="writes-nowhere"),
            pytest.param(
                {"log_level": "WARNING", "delete_local_copy": False}, True, id="below-log-level-kept"
            ),
            pytest.param({"log_level": "WARNING"}, False, id="below-log-level-deleted"),
        ],
    )
    def test_local_files_are_kept_when_they_hold_lines_not_sent(self, kwargs, expected):
        subject = CloudWatchRemoteLogIO(
            base_log_folder=self.local_log_location,
            log_group_arn=f"arn:aws:logs:{self.region_name}:11111111:log-group:{self.remote_log_group}",
            **kwargs,
        )

        assert subject.keeps_local_files is expected

    def test_upload_skips_deletion_outside_base_log_folder(self):
        """upload() logs a warning and skips deletion for paths outside base_log_folder."""
        outside_path = "/tmp/evil/../../../etc/passwd"
        with conf_vars({("logging", "base_log_folder"): self.local_log_location.as_posix()}):
            with mock.patch.object(self.subject, "close", autospec=True):
                self.subject.upload(outside_path, self.ti)
        dag_dir = self.local_log_location / "dag_id=a"
        assert dag_dir.exists()

    @mock.patch("airflow.sdk.log.relative_path_from_logger", autospec=True)
    @mock.patch.object(CloudWatchRemoteLogIO, "handler", spec=CloudWatchLogHandler)
    def test_processors_skip_log_file_outside_base_log_folder(self, mock_handler, mock_relative_path):
        mock_relative_path.side_effect = ValueError("'/elsewhere/x.log' is not in the subpath of '/logs'")
        subject = CloudWatchRemoteLogIO(
            base_log_folder=self.local_log_location,
            log_group_arn=f"arn:aws:logs:{self.region_name}:11111111:log-group:{self.remote_log_group}",
        )
        event = {"event": "Hi"}

        result = subject.processors[0](mock.sentinel.logger, "info", event)

        assert result is event
        mock_handler.handle.assert_not_called()

    @time_machine.travel(timezone.datetime(2025, 3, 27, 21, 58, 1, 2345), tick=False)
    def test_log_message(self):
        # Use a context instead of a decorator on the test method because we need access to self to
        # get the path from the setup method.
        with conf_vars({("logging", "base_log_folder"): self.local_log_location.as_posix()}):
            import structlog

            log = structlog.get_logger()
            log.info("Hi", foo="bar")
            # We need to close in order to flush the logs etc.
            self.subject.close()

            # close call should only flush the logs and not set shutting_down to True
            assert self.subject.handler.shutting_down is False

            # Inside the Cloudwatch logger we percent-encode colons since they are not allowed in stream names.
            stream_name = _cloudwatch_stream_name(self.task_log_path)
            logs = self.subject.read(self.task_log_path, self.ti)

            metadata, logs = logs

            assert metadata == [
                f"Reading remote log from Cloudwatch log_group: log_group_name log_stream: {stream_name}"
            ]
            assert logs == [
                '{"foo": "bar", "event": "Hi", "timestamp": "2025-03-27T21:58:01.002345Z", "level": "info"}\n'
            ]

    @time_machine.travel(timezone.datetime(2025, 3, 27, 21, 58, 1, 2345), tick=False)
    def test_log_message_after_handler_closed_by_dictconfig(self):
        # configure_logging() ends in logging.config.dictConfig(), whose
        # _clearExistingHandlers closes every handler in logging._handlerList,
        # including the streaming watchtower handler built moments earlier. The
        # processor must rebuild it instead of feeding the closed one (which
        # silently drops every record), otherwise no task log ever ships.
        with conf_vars({("logging", "base_log_folder"): self.local_log_location.as_posix()}):
            import structlog

            closed = self.subject.handler
            closed.close()
            assert closed.shutting_down is True

            log = structlog.get_logger()
            log.info("Hi", foo="bar")
            self.subject.close()

            # A fresh handler was built rather than reusing the closed one.
            assert self.subject.handler is not closed
            assert self.subject.handler.shutting_down is False

            _, logs = self.subject.read(self.task_log_path, self.ti)
            assert logs == [
                '{"foo": "bar", "event": "Hi", "timestamp": "2025-03-27T21:58:01.002345Z", "level": "info"}\n'
            ]

    @time_machine.travel(timezone.datetime(2025, 3, 27, 21, 58, 1, 2345), tick=False)
    def test_interleave_logs_dedupes_local_and_cloudwatch_lines(self, tmp_path):
        import structlog

        from airflow.utils.log.file_task_handler import _interleave_logs

        rel = "dag_id=d/run_id=r/task_id=t/attempt=1.log"
        local_file = tmp_path / rel
        local_file.parent.mkdir(parents=True)
        boto3.client("logs", region_name="us-west-2").create_log_group(logGroupName="tasks")
        subject = CloudWatchRemoteLogIO(
            base_log_folder=tmp_path,
            log_group_arn=TASKS_ARN,
            delete_local_copy=False,
        )

        with conf_vars({("logging", "base_log_folder"): tmp_path.as_posix()}):
            with local_file.open("w+") as fh:
                logger = structlog.wrap_logger(
                    structlog.PrintLogger(file=fh),
                    processors=[
                        structlog.processors.add_log_level,
                        structlog.processors.TimeStamper(fmt="iso", utc=True),
                        subject.processors[0],
                        structlog.processors.JSONRenderer(),
                    ],
                )
                logger.info("before defer")
            subject.close()
            subject.handler.close()

            local_lines = local_file.read_text().splitlines()
            _, cw_streams = subject.stream(rel, None)
            merged = list(_interleave_logs(iter(local_lines), cw_streams[0]))

        assert len(merged) == 1
        assert merged[0].event == "before defer"

    @pytest.mark.parametrize(
        ("raw_message", "expected_timestamp"),
        [
            pytest.param(
                json.dumps({"event": "stored-ts", "timestamp": "2025-03-27T21:58:01.002345Z"}),
                "2025-03-27T21:58:01.002345Z",
                id="preserves-stored-timestamp",
            ),
            pytest.param(
                json.dumps({"event": "legacy-no-ts"}),
                "2025-03-27T21:58:01.002000+00:00",
                id="falls-back-when-missing",
            ),
            pytest.param(
                "plain text line",
                "2025-03-27T21:58:01.002000+00:00",
                id="falls-back-for-non-json",
            ),
        ],
    )
    def test_parse_log_event_preserves_stored_timestamp(self, raw_message, expected_timestamp):
        ts_ms = datetime_to_epoch_utc_ms(timezone.datetime(2025, 3, 27, 21, 58, 1, 2345))
        parsed = json.loads(
            _subject()._parse_log_event_as_dumped_json({"timestamp": ts_ms, "message": raw_message})
        )
        assert parsed["timestamp"] == expected_timestamp

    @time_machine.travel(timezone.datetime(2025, 3, 27, 22, 0, 0), tick=False)
    def test_datetime_timestamp_sets_cloudwatch_event_time(self, tmp_path):
        import structlog

        rel = "dag_id=d/run_id=r/task_id=t/attempt=1.log"
        local_file = tmp_path / rel
        local_file.parent.mkdir(parents=True)
        event_dt = timezone.datetime(2025, 3, 27, 21, 58, 1, 2345)
        boto3.client("logs", region_name="us-west-2").create_log_group(logGroupName="tasks")
        subject = CloudWatchRemoteLogIO(
            base_log_folder=tmp_path,
            log_group_arn=TASKS_ARN,
            delete_local_copy=False,
        )

        with conf_vars({("logging", "base_log_folder"): tmp_path.as_posix()}):
            proc = subject.processors[0]
            with local_file.open("w+") as fh:
                proc(structlog.PrintLogger(file=fh), "info", {"event": "from task", "timestamp": event_dt})
            subject.close()
            subject.handler.close()

        events = boto3.client("logs", region_name="us-west-2").get_log_events(
            logGroupName="tasks", logStreamName=rel
        )["events"]
        assert len(events) == 1
        assert events[0]["timestamp"] == datetime_to_epoch_utc_ms(event_dt)

    @pytest.mark.parametrize("log_level", ["WARNING", logging.WARNING])
    @time_machine.travel(timezone.datetime(2025, 3, 27, 21, 58, 1, 2345), tick=False)
    def test_log_message_below_log_level_is_not_sent(self, log_level):
        self.subject.log_level = log_level
        with conf_vars({("logging", "base_log_folder"): self.local_log_location.as_posix()}):
            import structlog

            log = structlog.get_logger()
            log.info("Dropped")
            log.warning("Kept")
            self.subject.close()

            _, logs = self.subject.read(self.task_log_path, self.ti)
            assert logs == [
                '{"event": "Kept", "timestamp": "2025-03-27T21:58:01.002345Z", "level": "warning"}\n'
            ]

    def test_handler_not_rebuilt_after_close(self):
        # Once the IO has been closed, a closed handler must NOT be rebuilt: a record arriving
        # after teardown should be dropped silently rather than spin up an orphan handler and its
        # background queue thread. Only dictConfig closing it mid-task should trigger a rebuild.
        with conf_vars({("logging", "base_log_folder"): self.local_log_location.as_posix()}):
            original = self.subject.handler
            self.subject.close()
            original.close()
            assert original.shutting_down is True

            assert self.subject.handler is original
            assert self.subject.handler.shutting_down is True

    @pytest.mark.parametrize(
        ("path", "expected"),
        [
            pytest.param("triggers/trigger_id=7/", ["7/3 rotated", "7/3", "7/30", "7/4"], id="watcher"),
            pytest.param("triggers/trigger_id=7/triggerer_job_id=3/", ["7/3 rotated", "7/3"], id="one-job"),
            pytest.param("triggers/trigger_id=8/", [], id="without-streams"),
        ],
    )
    def test_stream_of_a_directory_reads_the_streams_under_it(self, path, expected):
        _put_events(
            "tasks",
            {
                "triggers/trigger_id=7/triggerer_job_id=3/rotated/trigger.log": ["7/3 rotated"],
                "triggers/trigger_id=7/triggerer_job_id=3/trigger.log": ["7/3"],
                "triggers/trigger_id=7/triggerer_job_id=30/trigger.log": ["7/30"],
                "triggers/trigger_id=7/triggerer_job_id=4/trigger.log": ["7/4"],
                "triggers/trigger_id=70/triggerer_job_id=3/trigger.log": ["70/3"],
            },
        )

        _, logs = _subject().stream(path, None)

        assert sorted(_events(logs)) == sorted(expected)

    @mock.patch.object(CloudWatchRemoteLogIO, "_list_log_stream_names", autospec=True)
    def test_stream_of_a_directory_raises_when_listing_fails(self, mock_list):
        mock_list.side_effect = ClientError({"Error": {"Code": "AccessDenied"}}, "DescribeLogStreams")

        with pytest.raises(ClientError, match="AccessDenied"):
            _subject().stream("triggers/7/3/", None)

    @pytest.mark.parametrize(
        ("tail_lines", "page_limit", "expected_calls"),
        [
            pytest.param(5, 10_000, 1, id="one-page"),
            pytest.param(9, 4, 3, id="paged-backwards"),
            pytest.param(50, 10_000, 2, id="more-than-the-stream"),
        ],
    )
    def test_stream_with_tail_lines_reads_the_end_of_the_stream(self, tail_lines, page_limit, expected_calls):
        _put_events("tasks", {TRIGGER_STREAM: [f"line {i}" for i in range(30)]})
        subject = _subject()
        conn = subject.hook.conn

        with (
            mock.patch.object(
                conn, "get_log_events", autospec=True, side_effect=conn.get_log_events
            ) as get_events,
            mock.patch(
                "airflow.providers.amazon.aws.log.cloudwatch_task_handler._GET_LOG_EVENTS_MAX_LIMIT",
                page_limit,
            ),
        ):
            _, logs = subject.stream("triggers/trigger_id=7/triggerer_job_id=3/", None, tail_lines=tail_lines)
            events = _events(logs)

        assert events == [f"line {i}" for i in range(max(0, 30 - tail_lines), 30)]
        assert get_events.call_count == expected_calls
        assert all(c.kwargs["startFromHead"] is False for c in get_events.call_args_list)

    def test_get_cloudwatch_logs_tail_of_a_missing_stream_yields_hint(self):
        boto3.client("logs", region_name="us-west-2").create_log_group(logGroupName="tasks")

        (event,) = _subject().get_cloudwatch_logs_tail("triggers/trigger_id=7/x.log", None, tail_lines=10)

        assert event["message"].startswith("No log stream found in CloudWatch (log_group=tasks, ")

    def test_get_cloudwatch_logs_tail_other_client_error_propagates(self):
        subject = _subject()
        error = ClientError({"Error": {"Code": "AccessDeniedException"}}, "GetLogEvents")

        with mock.patch.object(subject.hook.conn, "get_log_events", autospec=True, side_effect=error):
            events = subject.get_cloudwatch_logs_tail("triggers/trigger_id=7/x.log", None, tail_lines=10)
            with pytest.raises(ClientError, match="AccessDeniedException"):
                list(events)

    def test_stream_dedupes_retried_put_log_events_batch(self, tmp_path):
        rel = TRIGGER_STREAM
        conn = boto3.client("logs", region_name="us-west-2")
        conn.create_log_group(logGroupName="tasks")
        conn.create_log_stream(logGroupName="tasks", logStreamName=rel)
        subject = CloudWatchRemoteLogIO(
            base_log_folder=tmp_path, log_group_arn=TASKS_ARN, delete_local_copy=False
        )

        with conf_vars({("logging", "base_log_folder"): tmp_path.as_posix()}):
            proc = subject.processors[0]
            client = subject.handler.cwl_client
            real_put = client.put_log_events
            failed = False

            def flaky_put(**kwargs):
                nonlocal failed
                response = real_put(**kwargs)
                if not failed:
                    failed = True
                    raise ConnectionClosedError(endpoint_url="https://logs.us-west-2.amazonaws.com")
                return response

            with mock.patch.object(client, "put_log_events", autospec=True, side_effect=flaky_put):
                logger = SimpleNamespace(_file=SimpleNamespace(name=str(tmp_path / rel), fileno=lambda: 99))
                proc(logger, "info", {"event": "line 1"})
                proc(logger, "info", {"event": "line 2"})
                subject.close()
            subject.handler.close()

            _, logs = subject.stream(rel, None)
            assert _events(logs) == ["line 1", "line 2"]

    def test_get_cloudwatch_logs_dedupes_same_timestamp_and_preserves_distinct_timestamps(self):
        conn = boto3.client("logs", region_name="us-west-2")
        conn.create_log_group(logGroupName="tasks")
        conn.create_log_stream(logGroupName="tasks", logStreamName=TRIGGER_STREAM)
        now = int(time.time() * 1000)
        batch = [
            {"timestamp": now, "message": json.dumps({"event": "a"})},
            {"timestamp": now, "message": json.dumps({"event": "b"})},
        ]
        # Same-millisecond batch sent twice (simulating one retry), plus the same message at a later ms.
        conn.put_log_events(logGroupName="tasks", logStreamName=TRIGGER_STREAM, logEvents=batch)
        conn.put_log_events(logGroupName="tasks", logStreamName=TRIGGER_STREAM, logEvents=batch)
        conn.put_log_events(
            logGroupName="tasks",
            logStreamName=TRIGGER_STREAM,
            logEvents=[{"timestamp": now + 1000, "message": json.dumps({"event": "a"})}],
        )

        _, logs = _subject().stream(TRIGGER_STREAM, None)
        assert _events(logs) == ["a", "b", "a"]

    def test_get_cloudwatch_logs_collapses_identical_events_in_same_millisecond(self):
        conn = boto3.client("logs", region_name="us-west-2")
        conn.create_log_group(logGroupName="tasks")
        conn.create_log_stream(logGroupName="tasks", logStreamName=TRIGGER_STREAM)
        now = int(time.time() * 1000)
        event = {"timestamp": now, "message": json.dumps({"event": "dup"})}
        conn.put_log_events(logGroupName="tasks", logStreamName=TRIGGER_STREAM, logEvents=[event, event])

        _, logs = _subject().stream(TRIGGER_STREAM, None)
        assert _events(logs) == ["dup"]

    def test_stream_with_tail_lines_dedupes_retried_batch(self):
        conn = boto3.client("logs", region_name="us-west-2")
        conn.create_log_group(logGroupName="tasks")
        conn.create_log_stream(logGroupName="tasks", logStreamName=TRIGGER_STREAM)
        now = int(time.time() * 1000)
        early = [
            {"timestamp": now - 10, "message": json.dumps({"event": "line 0"})},
            {"timestamp": now - 9, "message": json.dumps({"event": "line 1"})},
        ]
        tail_batch = [
            {"timestamp": now - 8, "message": json.dumps({"event": "line 2"})},
            {"timestamp": now - 7, "message": json.dumps({"event": "line 3"})},
            {"timestamp": now - 6, "message": json.dumps({"event": "line 4"})},
        ]
        conn.put_log_events(logGroupName="tasks", logStreamName=TRIGGER_STREAM, logEvents=early)
        conn.put_log_events(logGroupName="tasks", logStreamName=TRIGGER_STREAM, logEvents=tail_batch)
        conn.put_log_events(logGroupName="tasks", logStreamName=TRIGGER_STREAM, logEvents=tail_batch)

        _, logs = _subject().stream(TRIGGER_STREAM, None, tail_lines=4)
        assert _events(logs) == ["line 1", "line 2", "line 3", "line 4"]

    @pytest.mark.parametrize(
        ("state", "next_method", "suffixes"),
        [
            pytest.param(None, None, [""], id="no-ti"),
            pytest.param(State.SUCCESS, None, ["", ".trigger.3.log", ".trigger.4.log"], id="finished"),
            pytest.param(State.DEFERRED, "resume", ["", ".trigger.3.log", ".trigger.4.log"], id="deferred"),
            pytest.param(State.RUNNING, "resume", ["", ".trigger.3.log", ".trigger.4.log"], id="resumed"),
            pytest.param(State.RUNNING, None, [""], id="never-deferred"),
        ],
    )
    @_spy_list_log_stream_names
    def test_stream_reads_the_trigger_log_streams_of_a_task_log(
        self, mock_list, state, next_method, suffixes
    ):
        names = [f"dag_id=a/attempt=1.log{suffix}" for suffix in ("", ".trigger.3.log", ".trigger.4.log")]
        _put_events("tasks", {name: [name] for name in [*names, "dag_id=a/attempt=10.log"]})
        ti = (
            None
            if state is None
            else mock.create_autospec(
                TaskInstance,
                instance=True,
                state=state,
                next_method=next_method,
                triggerer_job=mock.Mock(spec=Job, id=4, is_alive=lambda: True),
                end_date=None,
            )
        )

        messages, logs = _subject().stream("dag_id=a/attempt=1.log", ti)

        assert mock_list.called is (suffixes != [""])

        expected = [f"dag_id=a/attempt=1.log{suffix}" for suffix in suffixes]
        assert messages == [
            f"Reading remote log from Cloudwatch log_group: tasks log_stream: {name}" for name in expected
        ]
        assert _events(logs) == expected

    @mock.patch.object(CloudWatchRemoteLogIO, "_list_log_stream_names", autospec=True)
    def test_stream_reads_the_exact_stream_when_listing_fails(self, mock_list):
        mock_list.side_effect = ClientError({"Error": {"Code": "ThrottlingException"}}, "DescribeLogStreams")
        _put_events("tasks", {"dag_id=a/attempt=1.log": ["w"]})
        ti = mock.create_autospec(TaskInstance, instance=True, state=State.SUCCESS, end_date=None)

        messages, logs = _subject().stream("dag_id=a/attempt=1.log", ti)

        assert messages[0].startswith("Could not list Cloudwatch log streams under dag_id=a/attempt=1.log: ")
        assert messages[1:] == [
            "Reading remote log from Cloudwatch log_group: tasks log_stream: dag_id=a/attempt=1.log"
        ]
        assert _events(logs) == ["w"]

    @staticmethod
    def _deferred_ti(state=State.DEFERRED, job_id=4, triggerer_job=None):
        return mock.create_autospec(
            TaskInstance,
            instance=True,
            state=state,
            next_method="resume",
            try_number=1,
            triggerer_job=triggerer_job or mock.Mock(spec=Job, id=job_id, is_alive=lambda: True),
            end_date=None,
        )

    @staticmethod
    def _put_trigger_streams():
        names = [f"dag_id=a/attempt=1.log{suffix}" for suffix in ("", ".trigger.3.log", ".trigger.4.log")]
        _put_events("tasks", {name: [name] for name in names})
        return names

    @_spy_list_log_stream_names
    def test_stream_lists_a_deferred_task_log_once(self, mock_list):
        names = self._put_trigger_streams()
        subject = _subject()

        subject.stream("dag_id=a/attempt=1.log", self._deferred_ti())
        boto3.client("logs", region_name="us-west-2").put_log_events(
            logGroupName="tasks",
            logStreamName=names[1],
            logEvents=[{"timestamp": int(time.time() * 1000), "message": json.dumps({"event": "new"})}],
        )
        _, logs = subject.stream("dag_id=a/attempt=1.log", self._deferred_ti())

        assert mock_list.call_count == 1
        assert _events(logs) == [names[0], names[1], "new", names[2]]

    @_spy_list_log_stream_names
    def test_stream_reads_the_live_trigger_stream_by_name(self, mock_list):
        names = [f"dag_id=a/attempt=1.log{suffix}" for suffix in ("", ".trigger.3.log")]
        _put_events("tasks", {name: [name] for name in names})
        subject = _subject()

        messages, logs = subject.stream("dag_id=a/attempt=1.log", self._deferred_ti())
        # Until the trigger's first upload, its stream does not exist, and that is no notice.
        assert _events(logs) == names
        conn = boto3.client("logs", region_name="us-west-2")
        conn.create_log_stream(logGroupName="tasks", logStreamName="dag_id=a/attempt=1.log.trigger.4.log")
        conn.put_log_events(
            logGroupName="tasks",
            logStreamName="dag_id=a/attempt=1.log.trigger.4.log",
            logEvents=[{"timestamp": int(time.time() * 1000), "message": json.dumps({"event": "live"})}],
        )
        _, logs = subject.stream("dag_id=a/attempt=1.log", self._deferred_ti())

        assert mock_list.call_count == 1
        assert messages[-1] == (
            "Reading remote log from Cloudwatch log_group: tasks log_stream: dag_id=a/attempt=1.log.trigger.4.log"
        )
        assert _events(logs) == [*names, "live"]

    def test_stream_with_tail_lines_reads_the_live_trigger_stream(self):
        names = self._put_trigger_streams()

        _, logs = _subject().stream("dag_id=a/attempt=1.log", self._deferred_ti(), tail_lines=5)

        assert _events(logs) == names

    @pytest.mark.parametrize(
        "served", [pytest.param(True, id="served"), pytest.param(False, id="not-served")]
    )
    @time_machine.travel(timezone.datetime(2025, 3, 27, 21, 58, 1, 2345), tick=False)
    def test_deferred_task_log_shows_each_trigger_line_once(self, tmp_path, served):
        import structlog

        from airflow.utils.log.file_task_handler import FileTaskHandler

        lines = [f"trigger line {i}" for i in range(3)]
        writer_dir, reader_dir = tmp_path / "triggerer", tmp_path / "api-server"
        rel = "dag_id=d/run_id=r/task_id=t/attempt=1.log"
        trigger_file = writer_dir / f"{rel}.trigger.4.log"
        trigger_file.parent.mkdir(parents=True)
        reader_dir.mkdir()
        boto3.client("logs", region_name="us-west-2").create_log_group(logGroupName="tasks")
        writer = CloudWatchRemoteLogIO(base_log_folder=writer_dir, log_group_arn=TASKS_ARN)
        with conf_vars({("logging", "base_log_folder"): writer_dir.as_posix()}):
            with trigger_file.open("w+") as fh:
                logger = structlog.wrap_logger(
                    structlog.PrintLogger(file=fh),
                    processors=[
                        structlog.processors.add_log_level,
                        structlog.processors.TimeStamper(fmt="iso", utc=True),
                        writer.processors[0],
                        structlog.processors.JSONRenderer(),
                    ],
                )
                for event in lines:
                    logger.info(event)
            writer.close()
            writer.handler.close()
        served_logs = (
            (
                [f"http://triggerer:8794/log/{rel}.trigger.4.log"],
                [iter(trigger_file.read_text().splitlines())],
            )
            if served
            else (["Could not read served logs: timed out"], [])
        )
        handler = FileTaskHandler(base_log_folder=reader_dir.as_posix())
        ti = self._deferred_ti()
        reader = _subject()

        with (
            mock.patch.object(
                handler,
                "_read_remote_logs",
                autospec=True,
                side_effect=lambda ti, *_: reader.stream(rel, ti),
            ),
            mock.patch.object(handler, "_render_filename", autospec=True, return_value=rel),
            mock.patch.object(handler, "_read_from_logs_server", autospec=True, return_value=served_logs),
        ):
            stream, _ = handler._read(ti, 1)
            events = [message.event for message in stream]

        assert [event for event in events if event.startswith("trigger line")] == lines

    @pytest.mark.parametrize(
        "job_state",
        [
            pytest.param(JobState.SUCCESS, id="graceful-stop"),
            pytest.param(JobState.RUNNING, id="stale-heartbeat"),
        ],
    )
    def test_stream_reads_the_triggerer_stream_when_its_job_is_not_alive(self, job_state):
        names = self._put_trigger_streams()
        subject = _subject()
        job = Job(
            id=4,
            job_type="TriggererJob",
            state=job_state,
            latest_heartbeat=pendulum.datetime(2020, 1, 1, tz="UTC"),
        )
        ti = self._deferred_ti(triggerer_job=job)

        assert not job.is_alive()

        _, logs = subject.stream("dag_id=a/attempt=1.log", ti)

        assert _events(logs) == names

    @pytest.mark.parametrize(
        "second_ti",
        [
            pytest.param({"job_id": 5}, id="trigger-moved"),
            pytest.param({"state": State.RUNNING}, id="resumed"),
        ],
    )
    @_spy_list_log_stream_names
    def test_stream_lists_again_when_the_state_or_triggerer_job_changes(self, mock_list, second_ti):
        names = self._put_trigger_streams()
        subject = _subject()

        subject.stream("dag_id=a/attempt=1.log", self._deferred_ti())
        _, logs = subject.stream("dag_id=a/attempt=1.log", self._deferred_ti(**second_ti))

        assert mock_list.call_count == 2
        assert _events(logs) == names

    def test_trigger_log_group_routes_watcher_reads_and_keeps_tasks_in_main_group(self):
        triggers_arn = "arn:aws:logs:us-west-2:11111111:log-group:watcher_triggers"
        _put_events(
            "tasks",
            {
                "dag_id=a/attempt=1.log": ["task line"],
                "dag_id=a/attempt=1.log.trigger.3.log": ["deferred trigger line"],
                "triggers/trigger_id=7/triggerer_job_id=2/trigger.log": ["before switch"],
            },
        )
        _put_events(
            "watcher_triggers",
            {
                "triggers/trigger_id=7/triggerer_job_id=3/trigger.log": ["watcher line 1", "watcher line 2"],
            },
        )
        subject = _subject(trigger_log_group_arn=triggers_arn)

        watcher_msgs, watcher_logs = subject.stream("triggers/trigger_id=7/", None)
        assert watcher_msgs == [
            "Reading remote log from Cloudwatch log_group: tasks "
            "log_stream: triggers/trigger_id=7/triggerer_job_id=2/trigger.log",
            "Reading remote log from Cloudwatch log_group: watcher_triggers "
            "log_stream: triggers/trigger_id=7/triggerer_job_id=3/trigger.log",
        ]
        assert _events(watcher_logs) == ["before switch", "watcher line 1", "watcher line 2"]

        _, tail_logs = subject.stream("triggers/trigger_id=7/", None, tail_lines=1)
        assert _events(tail_logs) == ["before switch", "watcher line 2"]

        (missing_event,) = subject.get_cloudwatch_logs("triggers/trigger_id=9/missing.log", None)
        assert "log_group=watcher_triggers" in missing_event["message"]

        ti = mock.create_autospec(TaskInstance, instance=True, state=State.SUCCESS, end_date=None)
        task_msgs, task_logs = subject.stream("dag_id=a/attempt=1.log", ti)
        assert all("log_group: tasks " in m for m in task_msgs)
        assert _events(task_logs) == ["task line", "deferred trigger line"]

    @pytest.mark.parametrize(
        ("task_lines", "trigger_lines", "expected", "tail_expected"),
        [
            pytest.param(["before switch"], None, ["before switch"], ["before switch"], id="only-in-tasks"),
            pytest.param(None, ["after switch"], ["after switch"], ["after switch"], id="only-in-trigger"),
            pytest.param(
                ["before switch"],
                ["after 1", "after 2"],
                ["before switch", "after 1", "after 2"],
                ["before switch", "after 2"],
                id="in-both",
            ),
        ],
    )
    def test_trigger_log_group_named_watcher_stream_checks_both_groups(
        self, task_lines, trigger_lines, expected, tail_expected
    ):
        triggers_arn = "arn:aws:logs:us-west-2:11111111:log-group:watcher_triggers"
        stream_name = "triggers/trigger_id=7/triggerer_job_id=2/trigger.log"
        conn = boto3.client("logs", region_name="us-west-2")
        if task_lines is not None:
            _put_events("tasks", {stream_name: task_lines})
        else:
            conn.create_log_group(logGroupName="tasks")
        if trigger_lines is not None:
            _put_events("watcher_triggers", {stream_name: trigger_lines})
        else:
            conn.create_log_group(logGroupName="watcher_triggers")

        subject = _subject(trigger_log_group_arn=triggers_arn)
        msgs, logs = subject.stream(stream_name, None)
        assert msgs == [
            f"Reading remote log from Cloudwatch log_group: tasks log_stream: {stream_name}",
            f"Reading remote log from Cloudwatch log_group: watcher_triggers log_stream: {stream_name}",
        ]
        assert _events(logs) == expected

        _, tail_logs = subject.stream(stream_name, None, tail_lines=1)
        assert _events(tail_logs) == tail_expected

    def test_trigger_log_group_named_watcher_stream_missing_in_both_groups_yields_notice(self):
        triggers_arn = "arn:aws:logs:us-west-2:11111111:log-group:watcher_triggers"
        stream_name = "triggers/trigger_id=7/triggerer_job_id=9/trigger.log"
        conn = boto3.client("logs", region_name="us-west-2")
        conn.create_log_group(logGroupName="tasks")
        conn.create_log_group(logGroupName="watcher_triggers")

        subject = _subject(trigger_log_group_arn=triggers_arn)
        _, logs = subject.stream(stream_name, None)
        events = _events(logs)
        assert len(events) == 1
        assert "log_group=watcher_triggers" in events[0]

    def test_trigger_log_group_upload_flushes_trigger_handler_queue(self, tmp_path):
        import structlog

        triggers_arn = "arn:aws:logs:us-west-2:11111111:log-group:watcher_triggers"
        conn = boto3.client("logs", region_name="us-west-2")
        conn.create_log_group(logGroupName="tasks")
        conn.create_log_group(logGroupName="watcher_triggers")

        watcher_rel = Path("triggers/trigger_id=7/triggerer_job_id=3/trigger.log")
        subject = CloudWatchRemoteLogIO(
            base_log_folder=tmp_path,
            log_group_arn=TASKS_ARN,
            trigger_log_group_arn=triggers_arn,
            delete_local_copy=False,
        )
        watcher_logger = mock.Mock(spec=structlog.PrintLogger)
        with (
            conf_vars({("logging", "base_log_folder"): tmp_path.as_posix()}),
            mock.patch(
                "airflow.sdk.log.relative_path_from_logger",
                autospec=True,
                return_value=watcher_rel,
            ),
        ):
            (proc,) = subject.processors
            proc(watcher_logger, "info", {"event": "watcher-flushed-on-upload"})
            subject.upload(tmp_path / watcher_rel)

        events = conn.get_log_events(
            logGroupName="watcher_triggers",
            logStreamName=watcher_rel.as_posix(),
        )["events"]
        assert any("watcher-flushed-on-upload" in event["message"] for event in events)

    def test_trigger_log_group_routes_watcher_writes_separately_from_task_writes(self, tmp_path):
        import structlog

        triggers_arn = "arn:aws:logs:us-west-2:11111111:log-group:watcher_triggers"
        conn = boto3.client("logs", region_name="us-west-2")
        conn.create_log_group(logGroupName="tasks")
        conn.create_log_group(logGroupName="watcher_triggers")

        subject = CloudWatchRemoteLogIO(
            base_log_folder=tmp_path,
            log_group_arn=TASKS_ARN,
            trigger_log_group_arn=triggers_arn,
        )
        task_logger = mock.Mock(spec=structlog.PrintLogger)
        watcher_logger = mock.Mock(spec=structlog.PrintLogger)
        with (
            conf_vars({("logging", "base_log_folder"): tmp_path.as_posix()}),
            mock.patch(
                "airflow.sdk.log.relative_path_from_logger",
                autospec=True,
                side_effect=lambda lgr: (
                    Path("triggers/trigger_id=7/triggerer_job_id=3/trigger.log")
                    if lgr is watcher_logger
                    else Path("dag_id=a/attempt=1.log")
                ),
            ),
        ):
            (proc,) = subject.processors
            proc(task_logger, "info", {"event": "task-msg"})
            proc(watcher_logger, "info", {"event": "watcher-msg"})
            subject.close()

        task_streams = conn.describe_log_streams(logGroupName="tasks")["logStreams"]
        watcher_streams = conn.describe_log_streams(logGroupName="watcher_triggers")["logStreams"]
        assert [s["logStreamName"] for s in task_streams] == ["dag_id=a/attempt=1.log"]
        assert [s["logStreamName"] for s in watcher_streams] == [
            "triggers/trigger_id=7/triggerer_job_id=3/trigger.log"
        ]

    @mock.patch("airflow.providers.amazon.aws.log.cloudwatch_task_handler._STREAM_NAMES_TTL", 0)
    @_spy_list_log_stream_names
    def test_stream_lists_again_once_the_listing_expires(self, mock_list):
        self._put_trigger_streams()
        subject = _subject()

        subject.stream("dag_id=a/attempt=1.log", self._deferred_ti())
        subject.stream("dag_id=a/attempt=1.log", self._deferred_ti())

        assert mock_list.call_count == 2

    @mock.patch.object(CloudWatchRemoteLogIO, "_list_log_stream_names", autospec=True)
    def test_stream_does_not_keep_a_failed_listing(self, mock_list):
        names = self._put_trigger_streams()
        mock_list.side_effect = [
            ClientError({"Error": {"Code": "ThrottlingException"}}, "DescribeLogStreams"),
            names,
        ]
        subject = _subject()

        subject.stream("dag_id=a/attempt=1.log", self._deferred_ti())
        messages, logs = subject.stream("dag_id=a/attempt=1.log", self._deferred_ti())

        assert mock_list.call_count == 2
        assert not any(message.startswith("Could not list") for message in messages)
        assert _events(logs) == names

    @pytest.mark.parametrize(
        ("path", "expected_calls"),
        [
            pytest.param("dag_id=a/", 2, id="folder"),
            pytest.param("dag_id=a/attempt=1.log", 0, id="no-ti"),
        ],
    )
    @_spy_list_log_stream_names
    def test_stream_does_not_keep_a_folder_or_no_ti_listing(self, mock_list, path, expected_calls):
        self._put_trigger_streams()
        subject = _subject()

        subject.stream(path, None)
        subject.stream(path, None)

        assert mock_list.call_count == expected_calls


@pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="This path only works on Airflow 3")
class TestCloudWatchPerStreamFlush:
    @pytest.fixture(autouse=True)
    def _close_handlers(self, logmock):
        # Depend on logmock so teardown closes watchtower handlers before mock_aws exits.
        self._ios: list[CloudWatchRemoteLogIO] = []
        yield
        for io in self._ios:
            if isinstance(io._cached_handler, CloudWatchLogHandler):
                io._cached_handler.close()

    def _make_io(self, tmp_path: Path) -> CloudWatchRemoteLogIO:
        boto3.client("logs", region_name="us-west-2").create_log_group(logGroupName="tasks")
        io = CloudWatchRemoteLogIO(
            base_log_folder=tmp_path,
            log_group_arn=TASKS_ARN,
            delete_local_copy=False,
            # On a loaded CI worker the default interval can pass mid-test and send batches the test
            # expects only an upload or close to send.
            send_interval=3600,
        )
        self._ios.append(io)
        return io

    @staticmethod
    def _emit(proc, base: Path, rel_path: str, event: str) -> None:
        logger = SimpleNamespace(_file=SimpleNamespace(name=str(base / rel_path), fileno=lambda: 99))
        proc(logger, "info", {"event": event})

    def test_upload_flushes_only_its_own_stream(self, tmp_path):
        subject = self._make_io(tmp_path)
        paths = [f"triggers/trigger_id={i}/triggerer_job_id=1/trigger.log" for i in range(50)]
        boto3.client("logs", region_name="us-west-2").create_log_stream(
            logGroupName="tasks", logStreamName=paths[0]
        )

        with conf_vars({("logging", "base_log_folder"): tmp_path.as_posix()}):
            proc = subject.processors[0]
            client = subject.handler.cwl_client
            with mock.patch.object(
                client, "put_log_events", autospec=True, side_effect=client.put_log_events
            ) as mock_put:
                for i, rel in enumerate(paths):
                    self._emit(proc, tmp_path, rel, f"line-{i}")

                subject.upload(paths[0], None)

            assert mock_put.call_count == 1
            assert mock_put.call_args.kwargs["logStreamName"] == paths[0]
            _, logs = subject.stream(paths[0], None)
            assert _events(logs) == ["line-0"]

    def test_n_uploads_flush_n_times_not_n_squared(self, tmp_path):
        subject = self._make_io(tmp_path)
        paths = [f"triggers/trigger_id={i}/triggerer_job_id=1/trigger.log" for i in range(20)]

        with conf_vars({("logging", "base_log_folder"): tmp_path.as_posix()}):
            proc = subject.processors[0]
            handler = subject.handler
            with (
                mock.patch.object(
                    handler, "_submit_batch", autospec=True, side_effect=handler._submit_batch
                ) as mock_submit,
                mock.patch.object(handler, "flush", autospec=True) as mock_flush,
            ):
                for i, rel in enumerate(paths):
                    self._emit(proc, tmp_path, rel, f"line-{i}")

                for rel in paths:
                    subject.upload(rel, None)

            assert mock_submit.call_count == len(paths)
            mock_flush.assert_not_called()

    def test_upload_flushes_exact_task_stream_among_siblings(self, tmp_path):
        subject = self._make_io(tmp_path)
        stream_a = "dag_id=a/run_id=r/task_id=t/attempt=1:0.log"
        stream_b = "dag_id=a/run_id=r/task_id=t/attempt=2:0.log"
        boto3.client("logs", region_name="us-west-2").create_log_stream(
            logGroupName="tasks", logStreamName=_cloudwatch_stream_name(stream_a)
        )

        with conf_vars({("logging", "base_log_folder"): tmp_path.as_posix()}):
            proc = subject.processors[0]
            client = subject.handler.cwl_client
            with mock.patch.object(
                client, "put_log_events", autospec=True, side_effect=client.put_log_events
            ) as mock_put:
                self._emit(proc, tmp_path, stream_a, "from-a")
                self._emit(proc, tmp_path, stream_b, "from-b")

                subject.upload(stream_a, None)

            assert mock_put.call_count == 1
            assert mock_put.call_args.kwargs["logStreamName"] == _cloudwatch_stream_name(stream_a)
            _, logs = subject.stream(stream_a, None)
            assert _events(logs) == ["from-a"]

    def test_upload_with_absolute_path_flushes_its_stream(self, tmp_path):
        subject = self._make_io(tmp_path)
        rel = "dag_id=a/attempt=1.log"
        other = "dag_id=b/attempt=1.log"
        boto3.client("logs", region_name="us-west-2").create_log_stream(
            logGroupName="tasks", logStreamName=rel
        )

        with conf_vars({("logging", "base_log_folder"): tmp_path.as_posix()}):
            proc = subject.processors[0]
            client = subject.handler.cwl_client
            with mock.patch.object(
                client, "put_log_events", autospec=True, side_effect=client.put_log_events
            ) as mock_put:
                self._emit(proc, tmp_path, rel, "abs-line")
                self._emit(proc, tmp_path, other, "other-line")

                subject.upload(tmp_path / rel, None)

            assert mock_put.call_count == 1
            assert mock_put.call_args.kwargs["logStreamName"] == rel
            _, logs = subject.stream(rel, None)
            assert _events(logs) == ["abs-line"]

    @pytest.mark.parametrize(
        "upload_paths",
        [
            pytest.param(
                [
                    "triggers/trigger_id=7/triggerer_job_id=3/rotated/trigger.log",
                    TRIGGER_STREAM,
                ],
                id="rotated-then-live",
            ),
            pytest.param(
                ["triggers/trigger_id=7/triggerer_job_id=3/rotated/trigger.000001.log"],
                id="numbered-rotated-keep-live",
            ),
            pytest.param(
                ["triggers/trigger_id=7/triggerer_job_id=3/trigger.held.log"],
                id="held-keep-live",
            ),
        ],
    )
    def test_upload_of_rotated_or_held_watcher_file_flushes_live_stream(self, tmp_path, upload_paths):
        subject = self._make_io(tmp_path)
        other = "triggers/trigger_id=8/triggerer_job_id=3/trigger.log"

        with conf_vars({("logging", "base_log_folder"): tmp_path.as_posix()}):
            proc = subject.processors[0]
            client = subject.handler.cwl_client
            with mock.patch.object(
                client, "put_log_events", autospec=True, side_effect=client.put_log_events
            ) as mock_put:
                self._emit(proc, tmp_path, TRIGGER_STREAM, "before-rotate")
                self._emit(proc, tmp_path, TRIGGER_STREAM, "after-rotate")
                self._emit(proc, tmp_path, other, "other-watcher")

                for rel in upload_paths:
                    subject.upload(rel, None)

            flushed_streams = {c.kwargs["logStreamName"] for c in mock_put.call_args_list}
            assert flushed_streams == {TRIGGER_STREAM}
            _, logs = subject.stream(TRIGGER_STREAM, None)
            assert _events(logs) == ["before-rotate", "after-rotate"]

    def test_upload_of_path_that_never_wrote_is_noop(self, tmp_path):
        subject = self._make_io(tmp_path)
        written = "triggers/trigger_id=1/triggerer_job_id=1/trigger.log"
        unwritten = "triggers/trigger_id=99/triggerer_job_id=1/trigger.log"

        with conf_vars({("logging", "base_log_folder"): tmp_path.as_posix()}):
            proc = subject.processors[0]
            handler = subject.handler
            client = handler.cwl_client
            with (
                mock.patch.object(client, "put_log_events", autospec=True) as mock_put,
                mock.patch.object(handler, "flush", autospec=True) as mock_flush,
            ):
                self._emit(proc, tmp_path, written, "still-queued")

                subject.upload(unwritten, None)

            mock_put.assert_not_called()
            mock_flush.assert_not_called()

    @pytest.mark.parametrize(
        "extra_attrs",
        [
            pytest.param({}, id="missing-queues"),
            pytest.param(
                {"queues": {TRIGGER_STREAM: object()}, "FLUSH": object(), "FLUSH_TIMEOUT": 10},
                id="unexpected-queue-type",
            ),
        ],
    )
    def test_upload_falls_back_to_handler_flush_when_watchtower_shape_changes(self, tmp_path, extra_attrs):
        subject = self._make_io(tmp_path)
        base_spec = ["log_stream_name", "handle", "flush", "shutting_down"]
        fake_handler = mock.Mock(spec=[*base_spec, *extra_attrs], shutting_down=False, **extra_attrs)
        subject._cached_handler = fake_handler

        with (
            conf_vars({("logging", "base_log_folder"): tmp_path.as_posix()}),
            mock.patch.object(subject.log, "warning", autospec=True) as mock_warn,
        ):
            proc = subject.processors[0]
            self._emit(proc, tmp_path, TRIGGER_STREAM, "fallback-line")

            subject.upload(TRIGGER_STREAM, None)
            subject.upload(TRIGGER_STREAM, None)

        assert fake_handler.flush.call_count == 2
        mock_warn.assert_called_once()

    def test_cloudwatch_stream_name_is_valid_distinct_and_preserves_trigger_prefix(self):
        colon = _cloudwatch_stream_name("dag_id=d/run_id=c:1/task_id=t/attempt=1.log")
        underscore = _cloudwatch_stream_name("dag_id=d/run_id=c_1/task_id=t/attempt=1.log")
        percent = _cloudwatch_stream_name("dag_id=d/run_id=c%3A1/task_id=t/attempt=1.log")
        star = _cloudwatch_stream_name("dag_id=d/run_id=a*b/task_id=t/attempt=1.log")
        assert len({colon, underscore, percent}) == 3
        for name in (colon, underscore, percent, star):
            assert ":" not in name
            assert "*" not in name

        long_task = f"dag_id={'d' * 200}/run_id={'r' * 200}/task_id={'t' * 80}/attempt=1.log"
        long_task_other = f"dag_id={'d' * 200}/run_id={'r' * 200}/task_id={'t' * 79}x/attempt=1.log"
        long_trigger = f"{long_task}.trigger.42.log"
        long_callback = f"triggerer_callbacks/{'d' * 250}/{'r' * 250}/uuid-1/callback.log"

        task_stream = _cloudwatch_stream_name(long_task)
        other_stream = _cloudwatch_stream_name(long_task_other)
        trigger_stream = _cloudwatch_stream_name(long_trigger)
        callback_stream = _cloudwatch_stream_name(long_callback)

        for name in (task_stream, other_stream, trigger_stream, callback_stream):
            assert len(name) <= 512
        assert task_stream != other_stream
        assert trigger_stream.startswith(task_stream)

    def test_runs_differing_only_in_colon_vs_underscore_keep_separate_streams(self, tmp_path):
        subject = self._make_io(tmp_path)
        run_colon = "dag_id=d/run_id=c:1/task_id=t/attempt=1.log"
        run_underscore = "dag_id=d/run_id=c_1/task_id=t/attempt=1.log"

        with conf_vars({("logging", "base_log_folder"): tmp_path.as_posix()}):
            proc = subject.processors[0]
            self._emit(proc, tmp_path, run_colon, "from-colon")
            self._emit(proc, tmp_path, run_underscore, "from-underscore")
            subject.upload(run_colon, None)
            subject.upload(run_underscore, None)

        ti = SimpleNamespace(state=State.SUCCESS, try_number=1, end_date=None)
        _, colon_logs = subject.stream(run_colon, ti)
        _, underscore_logs = subject.stream(run_underscore, ti)
        assert _events(colon_logs) == ["from-colon"]
        assert _events(underscore_logs) == ["from-underscore"]

    def test_long_task_trigger_and_callback_streams_roundtrip_within_512_chars(self, tmp_path):
        subject = self._make_io(tmp_path)
        long_task = f"dag_id={'d' * 200}/run_id={'r' * 200}/task_id={'t' * 80}/attempt=1.log"
        long_trigger = f"{long_task}.trigger.7.log"
        long_callback = f"triggerer_callbacks/{'d' * 250}/{'r' * 250}/uuid-1/callback.log"
        assert len(long_trigger) > 512
        assert len(long_callback) > 512

        with conf_vars({("logging", "base_log_folder"): tmp_path.as_posix()}):
            proc = subject.processors[0]
            self._emit(proc, tmp_path, long_task, "task-line")
            self._emit(proc, tmp_path, long_trigger, "trigger-line")
            self._emit(proc, tmp_path, long_callback, "callback-line")
            subject.upload(long_task, None)
            subject.upload(long_trigger, None)
            subject.upload(long_callback, None)

        streams = [
            s["logStreamName"]
            for s in boto3.client("logs", region_name="us-west-2").describe_log_streams(logGroupName="tasks")[
                "logStreams"
            ]
        ]
        assert len(streams) == 3
        assert all(len(s) <= 512 for s in streams)

        ti = SimpleNamespace(state=State.SUCCESS, try_number=1, end_date=None)
        _, task_and_trigger_logs = subject.stream(long_task, ti)
        assert sorted(_events(task_and_trigger_logs)) == ["task-line", "trigger-line"]

        _, callback_logs = subject.stream(long_callback, None)
        assert _events(callback_logs) == ["callback-line"]

    @pytest.mark.parametrize(
        "rel_path",
        [
            pytest.param(
                "dag_id=d/run_id=manual__2025-03-27T21:58:01+00:00/task_id=t/attempt=1.log",
                id="manual-timestamp",
            ),
            pytest.param("dag_id=d/run_id=c:1/task_id=t/attempt=1.log", id="colon-run-id"),
            pytest.param(
                f"dag_id={'d' * 200}/run_id={'r' * 200}/task_id={'t' * 50}/attempt=1.log", id="480-chars"
            ),
        ],
    )
    def test_reads_legacy_streams_written_before_upgrade(self, tmp_path, rel_path):
        subject = self._make_io(tmp_path)
        conn = boto3.client("logs", region_name="us-west-2")
        legacy_task = rel_path.replace(":", "_")
        legacy_trigger = f"{rel_path}.trigger.9.log".replace(":", "_")
        now_ms = int(time.time() * 1000)
        for stream_name, ts, event in (
            (legacy_task, now_ms, "legacy-task"),
            (legacy_trigger, now_ms + 1000, "legacy-trigger"),
        ):
            conn.create_log_stream(logGroupName="tasks", logStreamName=stream_name)
            conn.put_log_events(
                logGroupName="tasks",
                logStreamName=stream_name,
                logEvents=[{"timestamp": ts, "message": json.dumps({"event": event})}],
            )

        # Direct read (ti=None) and tail read fall back to the legacy stream.
        _, direct_logs = subject.stream(rel_path, None)
        assert _events(direct_logs) == ["legacy-task"]
        _, tail_logs = subject.stream(rel_path, None, tail_lines=5)
        assert _events(tail_logs) == ["legacy-task"]

        # Task read with ti lists the legacy prefix and reads both task and trigger streams.
        ti = SimpleNamespace(state=State.SUCCESS, try_number=1, end_date=None)
        _, task_logs = subject.stream(rel_path, ti)
        assert sorted(_events(task_logs)) == ["legacy-task", "legacy-trigger"]

    def test_upload_does_not_prevent_handler_rebuild_after_close(self, tmp_path):
        subject = self._make_io(tmp_path)
        stream_a = "triggers/trigger_id=1/triggerer_job_id=1/trigger.log"
        stream_b = "triggers/trigger_id=2/triggerer_job_id=1/trigger.log"

        with conf_vars({("logging", "base_log_folder"): tmp_path.as_posix()}):
            proc = subject.processors[0]
            self._emit(proc, tmp_path, stream_a, "from-a")
            subject.upload(stream_a, None)

            closed = subject.handler
            closed.close()
            assert closed.shutting_down is True

            self._emit(proc, tmp_path, stream_b, "from-b")
            subject.upload(stream_b, None)

            assert subject.handler is not closed
            assert subject.handler.shutting_down is False
            _, logs = subject.stream(stream_b, None)
            assert _events(logs) == ["from-b"]

    @pytest.fixture
    def _restore_logging_state(self):
        root = logging.getLogger()
        saved_root = (root.level, list(root.handlers), list(root.filters))
        manager = logging.Logger.manager
        saved_disable = manager.disable
        saved_logger_dict = dict(manager.loggerDict)
        saved_logger_attrs = {
            name: (lgr.level, list(lgr.handlers), list(lgr.filters), lgr.propagate, lgr.disabled)
            for name, lgr in saved_logger_dict.items()
            if isinstance(lgr, logging.Logger)
        }
        saved_handler_list = list(logging._handlerList)
        saved_handlers = dict(logging._handlers)
        try:
            yield
        finally:
            root.setLevel(saved_root[0])
            root.handlers[:] = saved_root[1]
            root.filters[:] = saved_root[2]
            manager.disable = saved_disable
            manager.loggerDict.clear()
            manager.loggerDict.update(saved_logger_dict)
            for name, (level, handlers, filters, propagate, disabled) in saved_logger_attrs.items():
                lgr = manager.loggerDict[name]
                if isinstance(lgr, logging.Logger):
                    lgr.setLevel(level)
                    lgr.handlers[:] = handlers
                    lgr.filters[:] = filters
                    lgr.propagate = propagate
                    lgr.disabled = disabled
            logging._handlerList[:] = saved_handler_list
            logging._handlers.clear()
            logging._handlers.update(saved_handlers)

    def test_dictconfig_reset_keeps_streaming_after_upload(self, tmp_path, _restore_logging_state):
        subject = self._make_io(tmp_path)
        stream_a = "triggers/trigger_id=1/triggerer_job_id=1/trigger.log"
        stream_b = "triggers/trigger_id=2/triggerer_job_id=1/trigger.log"

        with conf_vars({("logging", "base_log_folder"): tmp_path.as_posix()}):
            proc = subject.processors[0]
            self._emit(proc, tmp_path, stream_a, "from-a")
            subject.upload(stream_a, None)

            handler = subject.handler
            logging.config.dictConfig({"version": 1, "disable_existing_loggers": False})
            assert handler.shutting_down is False

            self._emit(proc, tmp_path, stream_b, "from-b")
            subject.upload(stream_b, None)

            _, logs = subject.stream(stream_b, None)
            assert _events(logs) == ["from-b"]

    def test_dictconfig_reset_does_not_block_on_throttled_create_log_stream(
        self, tmp_path, _restore_logging_state
    ):
        subject = self._make_io(tmp_path)
        stream = "triggers/trigger_id=3/triggerer_job_id=1/trigger.log"
        in_create = threading.Event()
        release_create = threading.Event()

        with conf_vars({("logging", "base_log_folder"): tmp_path.as_posix()}):
            proc = subject.processors[0]
            handler = subject.handler
            client = handler.cwl_client
            real_create = client.create_log_stream

            def blocked_create_log_stream(**kwargs):
                in_create.set()
                release_create.wait(timeout=5)
                return real_create(**kwargs)

            with mock.patch.object(
                client, "create_log_stream", autospec=True, side_effect=blocked_create_log_stream
            ):
                try:
                    self._emit(proc, tmp_path, stream, "queued-while-throttled")
                    handler.queues[stream].put(handler.FLUSH)
                    assert in_create.wait(timeout=5)

                    errors: list[BaseException] = []

                    def run_dictconfig() -> None:
                        try:
                            logging.config.dictConfig({"version": 1, "disable_existing_loggers": False})
                        except BaseException as exc:
                            errors.append(exc)

                    reset_thread = threading.Thread(target=run_dictconfig, daemon=True)
                    reset_thread.start()
                    reset_thread.join(timeout=5)

                    assert not reset_thread.is_alive()
                    assert not errors
                    assert handler.shutting_down is False
                finally:
                    release_create.set()

    def test_atexit_hook_flushes_queued_logs_without_upload_or_close(self, tmp_path):
        subject = self._make_io(tmp_path)
        stream = "triggers/trigger_id=4/triggerer_job_id=1/trigger.log"

        with conf_vars({("logging", "base_log_folder"): tmp_path.as_posix()}):
            proc = subject.processors[0]
            for i in range(20):
                self._emit(proc, tmp_path, stream, f"line-{i}")

            CloudWatchRemoteLogIO._close_live_handlers()

            _, logs = subject.stream(stream, None)
            assert _events(logs) == [f"line-{i}" for i in range(20)]

    def test_default_send_interval_is_short_and_configurable(self, tmp_path):
        default_io = CloudWatchRemoteLogIO(base_log_folder=tmp_path, log_group_arn=TASKS_ARN)
        self._ios.append(default_io)
        assert default_io.handler.send_interval == 5

        with conf_vars(
            {
                ("logging", "base_log_folder"): tmp_path.as_posix(),
                ("logging", "remote_base_log_folder"): f"cloudwatch://{TASKS_ARN}",
                ("logging", "delete_local_logs"): "False",
                ("logging", "remote_task_handler_kwargs"): '{"send_interval": 2.5}',
            }
        ):
            custom_io = CloudWatchRemoteLogIO.from_config()
            self._ios.append(custom_io)
            assert custom_io.handler.send_interval == 2.5

    @pytest.mark.parametrize("method", ["upload", "close"])
    def test_flush_timeout_names_stream_with_undelivered_events(self, tmp_path, method):
        subject = self._make_io(tmp_path)
        stuck_stream = "triggers/trigger_id=10/triggerer_job_id=3/trigger.log"
        cond = mock.MagicMock(spec=["__enter__", "__exit__", "wait_for"])
        cond.__enter__.return_value = cond
        cond.__exit__.return_value = False
        cond.wait_for.return_value = False
        stuck_queue = mock.Mock(
            spec=["put", "all_tasks_done", "unfinished_tasks"],
            all_tasks_done=cond,
            unfinished_tasks=3,
        )
        fake_handler = mock.Mock(
            spec=["queues", "FLUSH", "FLUSH_TIMEOUT", "flush", "shutting_down"],
            queues={stuck_stream: stuck_queue},
            FLUSH=object(),
            FLUSH_TIMEOUT=0.01,
            shutting_down=False,
        )
        subject._cached_handler = fake_handler

        with mock.patch.object(subject.log, "warning", autospec=True) as mock_log_warn:
            if method == "upload":
                subject.upload(stuck_stream, None)
            else:
                subject.close()

        mock_log_warn.assert_called_once_with(
            "Timed out waiting to flush CloudWatch log stream %s; queued items remain",
            stuck_stream,
        )


@pytest.mark.db_test
class TestCloudwatchTaskHandler:
    def clear_db(self):
        if AIRFLOW_V_3_0_PLUS:
            clear_db_runs()
            clear_db_dags()
            clear_db_dag_bundles()

    @pytest.fixture(autouse=True)
    def setup(self, create_log_template, tmp_path_factory, session, testing_dag_bundle):
        # self.clear_db()
        with conf_vars({("logging", "remote_log_conn_id"): "aws_default"}):
            self.remote_log_group = "log_group_name"
            self.region_name = "us-west-2"
            self.local_log_location = str(tmp_path_factory.mktemp("local-cloudwatch-log-location"))
            if AIRFLOW_V_3_0_PLUS:
                create_log_template("{dag_id}/{task_id}/{logical_date}/{try_number}.log")
            else:
                create_log_template("{dag_id}/{task_id}/{execution_date}/{try_number}.log")
            self.cloudwatch_task_handler = CloudwatchTaskHandler(
                self.local_log_location,
                f"arn:aws:logs:{self.region_name}:11111111:log-group:{self.remote_log_group}",
            )

        date = timezone.datetime(2020, 1, 1)
        dag_id = "dag_for_testing_cloudwatch_task_handler"
        task_id = "task_for_testing_cloudwatch_log_handler"
        self.dag = DAG(dag_id=dag_id, schedule=None, start_date=date)
        task = EmptyOperator(task_id=task_id, dag=self.dag)
        if AIRFLOW_V_3_0_PLUS:
            sync_dag_to_db(self.dag)
            dag_run = DagRun(
                dag_id=self.dag.dag_id,
                logical_date=date,
                run_id="test",
                run_type="scheduled",
            )
        else:
            dag_run = DagRun(
                dag_id=self.dag.dag_id,
                execution_date=date,
                run_id="test",
                run_type="scheduled",
            )
        session.add(dag_run)
        session.commit()
        session.refresh(dag_run)

        if AIRFLOW_V_3_0_PLUS:
            from airflow.models.dag_version import DagVersion

            dag_version = DagVersion.get_latest_version(self.dag.dag_id, session=session)
            self.ti = create_task_instance(task=task, run_id=dag_run.run_id, dag_version_id=dag_version.id)
        else:
            self.ti = TaskInstance(task=task, run_id=dag_run.run_id)
        self.ti.dag_run = dag_run
        self.ti.try_number = 1
        self.ti.state = State.RUNNING
        session.add(self.ti)
        session.commit()

        self.remote_log_stream = _cloudwatch_stream_name(
            f"{dag_id}/{task_id}/{date.isoformat()}/{self.ti.try_number}.log"
        )
        self.conn = boto3.client("logs", region_name=self.region_name)

        yield

        self.cloudwatch_task_handler.handler = None
        del self.cloudwatch_task_handler

        self.clear_db()

    def test_hook(self):
        assert isinstance(self.cloudwatch_task_handler.hook, AwsLogsHook)

    def test_handler(self):
        self.cloudwatch_task_handler.set_context(self.ti)
        assert isinstance(self.cloudwatch_task_handler.handler, CloudWatchLogHandler)

    def test_write(self):
        handler = self.cloudwatch_task_handler
        handler.set_context(self.ti)
        messages = [str(i) for i in range(10)]

        with mock.patch("watchtower.CloudWatchLogHandler.emit", autospec=True) as mock_emit:
            for message in messages:
                handler.handle(message)
            mock_emit.assert_has_calls([call(ANY, message) for message in messages])

    # TODO: Remove when we stop testing for 2.11 compatibility
    @conf_vars({("core", "use_historical_filename_templates"): "True"})
    @time_machine.travel(timezone.datetime(2025, 3, 27, 21, 58, 1, 2345), tick=False)
    def test_read(self, monkeypatch):
        # Confirmed via AWS Support call:
        # CloudWatch events must be ordered chronologically otherwise
        # boto3 put_log_event API throws InvalidParameterException
        # (moto does not throw this exception)
        current_time = int(time.time()) * 1000
        generate_log_events(
            self.conn,
            self.remote_log_group,
            self.remote_log_stream,
            [
                {"timestamp": current_time - 2000, "message": "First"},
                {"timestamp": current_time - 1000, "message": "Second"},
                {"timestamp": current_time, "message": "Third"},
            ],
        )
        monkeypatch.setattr(
            self.cloudwatch_task_handler,
            "_read_from_logs_server",
            lambda ti, worker_log_rel_path: ([], []),
        )
        msg_template = textwrap.dedent("""
             INFO - ::group::Log message source details
            *** Reading remote log from Cloudwatch log_group: {} log_stream: {}
             INFO - ::endgroup::
            {}
        """)[1:][:-1]  # Strip off leading and trailing new lines, but not spaces

        logs, metadata = self.cloudwatch_task_handler.read(self.ti)
        if AIRFLOW_V_3_0_PLUS:
            from airflow.utils.log.file_task_handler import StructuredLogMessage

            logs = list(logs)
            results = TypeAdapter(list[StructuredLogMessage]).dump_python(logs)
            assert results[-4:] == [
                {"event": "::endgroup::", "timestamp": None},
                {
                    "event": "[2025-03-27T21:57:59Z] First",
                    "timestamp": pendulum.datetime(2025, 3, 27, 21, 57, 59),
                },
                {
                    "event": "[2025-03-27T21:58:00Z] Second",
                    "timestamp": pendulum.datetime(2025, 3, 27, 21, 58, 0),
                },
                {
                    "event": "[2025-03-27T21:58:01Z] Third",
                    "timestamp": pendulum.datetime(2025, 3, 27, 21, 58, 1),
                },
            ]
            assert metadata == {"end_of_log": False, "log_pos": 3}
        else:
            events = "\n".join(
                [
                    f"[{get_time_str(current_time - 2000)}] First",
                    f"[{get_time_str(current_time - 1000)}] Second",
                    f"[{get_time_str(current_time)}] Third",
                ]
            )
            assert logs == [
                [
                    (
                        "",
                        msg_template.format(self.remote_log_group, self.remote_log_stream, events),
                    )
                ]
            ]

    # TODO: Remove when we stop testing for 2.11 compatibility
    @conf_vars({("core", "use_historical_filename_templates"): "True"})
    @mock.patch.object(CloudWatchRemoteLogIO, "_list_log_stream_names", autospec=True)
    def test_read_remote_logs_does_not_list_log_streams(self, mock_list):
        generate_log_events(
            self.conn,
            self.remote_log_group,
            self.remote_log_stream,
            [{"timestamp": int(time.time()) * 1000, "message": "First"}],
        )

        _, logs = self.cloudwatch_task_handler._read_remote_logs(self.ti, self.ti.try_number)

        assert len(logs) == 1
        assert logs[0].endswith("] First")
        mock_list.assert_not_called()

    @pytest.mark.parametrize(
        ("end_date", "expected_end_time"),
        [
            (None, None),
            (
                timezone.datetime(2020, 1, 2),
                datetime_to_epoch_utc_ms(timezone.datetime(2020, 1, 2) + timedelta(seconds=30)),
            ),
        ],
    )
    @mock.patch.object(AwsLogsHook, "get_log_events", autospec=True)
    def test_get_cloudwatch_logs(self, mock_get_log_events, end_date, expected_end_time):
        self.ti.end_date = end_date
        self.cloudwatch_task_handler.io.get_cloudwatch_logs(self.remote_log_stream, self.ti)
        mock_get_log_events.assert_called_once_with(
            ANY,
            log_group=self.remote_log_group,
            log_stream_name=self.remote_log_stream,
            end_time=expected_end_time,
        )

    @mock.patch.object(AwsLogsHook, "get_log_events", autospec=True)
    def test_get_cloudwatch_logs_missing_stream_yields_hint(self, mock_get_log_events):
        # A missing log stream (no logs written for this try -- e.g. the task logged
        # to stdout instead of remote storage) must not raise (so the log reader does
        # not surface a 500) and must yield a hint instead of nothing, so the reader
        # does not show a blank view that looks like remote logging silently failed.
        def _raise_not_found(_self, *args, **kwargs):
            raise ClientError({"Error": {"Code": "ResourceNotFoundException"}}, "GetLogEvents")
            yield  # pragma: no cover -- makes this a generator function

        mock_get_log_events.side_effect = _raise_not_found
        events = list(self.cloudwatch_task_handler.io.get_cloudwatch_logs(self.remote_log_stream, self.ti))
        assert len(events) == 1
        assert "No log stream found in CloudWatch" in events[0]["message"]
        assert self.remote_log_stream in events[0]["message"]

    @mock.patch.object(AwsLogsHook, "get_log_events", autospec=True)
    def test_get_cloudwatch_logs_other_client_error_propagates(self, mock_get_log_events):
        # Errors other than a missing stream must still surface.
        def _raise_access_denied(_self, *args, **kwargs):
            raise ClientError({"Error": {"Code": "AccessDeniedException"}}, "GetLogEvents")
            yield  # pragma: no cover -- makes this a generator function

        mock_get_log_events.side_effect = _raise_access_denied
        with pytest.raises(ClientError):
            list(self.cloudwatch_task_handler.io.get_cloudwatch_logs(self.remote_log_stream, self.ti))

    @pytest.mark.parametrize(
        ("conf_json_serialize", "expected_serialized_output"),
        [
            pytest.param(
                "airflow.providers.amazon.aws.log.cloudwatch_task_handler.json_serialize_legacy",
                '{"datetime": "2023-01-01T00:00:00+00:00", "customObject": null}',
                id="json-serialize-legacy",
            ),
            pytest.param(
                "airflow.providers.amazon.aws.log.cloudwatch_task_handler.json_serialize",
                '{"datetime": "2023-01-01T00:00:00+00:00", "customObject": "SomeCustomSerialization(...)"}',
                id="json-serialize",
            ),
            pytest.param(
                None,
                '{"datetime": "2023-01-01T00:00:00+00:00", "customObject": null}',
                id="not-set",
            ),
        ],
    )
    @mock.patch.object(AwsLogsHook, "get_log_events", autospec=True)
    def test_write_json_logs(self, mock_get_log_events, conf_json_serialize, expected_serialized_output):
        class ToSerialize:
            def __init__(self):
                pass

            def __repr__(self):
                return "SomeCustomSerialization(...)"

        with conf_vars({("aws", "cloudwatch_task_handler_json_serializer"): conf_json_serialize}):
            handler = self.cloudwatch_task_handler
            handler.set_context(self.ti)
            message = logging.LogRecord(
                name="test_log_record",
                level=logging.DEBUG,
                pathname="fake.path",
                lineno=42,
                args=None,
                exc_info=None,
                msg={
                    "datetime": timezone.datetime(2023, 1, 1),
                    "customObject": ToSerialize(),
                },
            )
            with (
                mock.patch("watchtower.threading.Thread", autospec=True),
                mock.patch("watchtower.queue.Queue", autospec=True) as mq,
            ):
                handler.handle(message)
                mq.return_value.put.assert_called_once_with(
                    {"message": expected_serialized_output, "timestamp": ANY}
                )

    def test_close_prevents_duplicate_calls(self):
        with mock.patch("watchtower.CloudWatchLogHandler.close", autospec=True) as mock_log_handler_close:
            with mock.patch("airflow.utils.log.file_task_handler.FileTaskHandler.set_context", autospec=True):
                with mock.patch.object(self.cloudwatch_task_handler.io, "upload", autospec=True):
                    self.cloudwatch_task_handler.set_context(self.ti)
                    for _ in range(5):
                        self.cloudwatch_task_handler.close()

                    mock_log_handler_close.assert_called_once()

    def test_set_context_stores_ti_and_log_relative_path(self):
        """set_context() stores the task instance and rendered log path for use in close()."""
        self.cloudwatch_task_handler.set_context(self.ti)

        assert self.cloudwatch_task_handler.ti is self.ti
        assert self.cloudwatch_task_handler.log_relative_path != ""
        assert (
            self.cloudwatch_task_handler.log_relative_path == self.cloudwatch_task_handler.io.log_stream_name
        )

    def test_close_calls_upload_once(self):
        """close() calls io.upload() exactly once, even when called multiple times."""
        with mock.patch("airflow.utils.log.file_task_handler.FileTaskHandler.set_context", autospec=True):
            with mock.patch.object(self.cloudwatch_task_handler.io, "upload", autospec=True) as mock_upload:
                with mock.patch("watchtower.CloudWatchLogHandler.close", autospec=True):
                    self.cloudwatch_task_handler.set_context(self.ti)
                    for _ in range(3):
                        self.cloudwatch_task_handler.close()

                    mock_upload.assert_called_once_with(
                        self.cloudwatch_task_handler.log_relative_path, self.ti
                    )

    def test_close_closes_live_io_handler_after_rebuild(self):
        """close() closes the handler the IO is currently using, not a stale captured reference."""
        handler = self.cloudwatch_task_handler
        with mock.patch("airflow.utils.log.file_task_handler.FileTaskHandler.set_context", autospec=True):
            with mock.patch.object(handler.io, "upload", autospec=True):
                handler.set_context(self.ti)
                stale = handler.handler
                # Simulate dictConfig closing the handler mid-task and the IO rebuilding it.
                stale.close()
                rebuilt = handler.io._cached_handler = handler.io._build_handler()
                assert rebuilt is not stale

                handler.close()

                # The live (rebuilt) handler is the one that gets closed, not the stale reference.
                assert rebuilt.shutting_down is True

    def test_close_skips_upload_without_set_context(self):
        """close() without a prior set_context() should not call io.upload()."""
        with mock.patch.object(self.cloudwatch_task_handler.io, "upload", autospec=True) as mock_upload:
            self.cloudwatch_task_handler.close()
            mock_upload.assert_not_called()

    @pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="delete_local_copy only relevant for Airflow 3")
    def test_close_deletes_local_log_dir(self):
        """close() after set_context() deletes the local log directory."""
        log_file_path = Path(self.local_log_location) / self.remote_log_stream
        log_file_path.parent.mkdir(parents=True, exist_ok=True)
        log_file_path.write_text("some log content")
        assert log_file_path.parent.exists()

        with conf_vars({("logging", "delete_local_logs"): "True"}):
            handler = CloudwatchTaskHandler(
                self.local_log_location,
                f"arn:aws:logs:{self.region_name}:11111111:log-group:{self.remote_log_group}",
            )
        with mock.patch("airflow.utils.log.file_task_handler.FileTaskHandler.set_context", autospec=True):
            with mock.patch("watchtower.CloudWatchLogHandler.close", autospec=True):
                handler.set_context(self.ti)
                handler.close()

        assert not log_file_path.parent.exists()

    def test_filename_template_for_backward_compatibility(self):
        # filename_template arg support for running the latest provider on airflow 2
        CloudwatchTaskHandler(
            self.local_log_location,
            f"arn:aws:logs:{self.region_name}:11111111:log-group:{self.remote_log_group}",
            filename_template=None,
        )

    def test_event_to_str(self):
        handler = self.cloudwatch_task_handler
        current_time = int(time.time()) * 1000
        events = [
            {"timestamp": current_time - 2000, "message": "First"},
            {"timestamp": current_time - 1000, "message": "Second"},
            {"timestamp": current_time, "message": "Third"},
        ]
        assert [handler._event_to_str(event) for event in events] == (
            [
                f"[{get_time_str(current_time - 2000)}] First",
                f"[{get_time_str(current_time - 1000)}] Second",
                f"[{get_time_str(current_time)}] Third",
            ]
        )


def generate_log_events(conn, log_group_name, log_stream_name, log_events):
    conn.create_log_group(logGroupName=log_group_name)
    conn.create_log_stream(logGroupName=log_group_name, logStreamName=log_stream_name)
    conn.put_log_events(logGroupName=log_group_name, logStreamName=log_stream_name, logEvents=log_events)
