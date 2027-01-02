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
import copy
import logging
import os
import pathlib
from unittest import mock

import boto3
import pytest
from botocore.exceptions import ClientError
from moto import mock_aws

from airflow.models import DAG, DagRun, TaskInstance
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.amazon.aws.log.s3_task_handler import S3RemoteLogIO, S3TaskHandler
from airflow.providers.common.compat.sdk import timezone
from airflow.utils.state import State, TaskInstanceState

from tests_common.test_utils.compat import EmptyOperator
from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.dag import sync_dag_to_db
from tests_common.test_utils.db import clear_db_dag_bundles, clear_db_dags, clear_db_runs
from tests_common.test_utils.taskinstance import create_task_instance
from tests_common.test_utils.version_compat import AIRFLOW_V_3_0_PLUS, AIRFLOW_V_3_2_2_PLUS


@pytest.fixture(autouse=True)
def s3mock():
    with mock_aws():
        yield


class TestS3RemoteLogIOFromConfig:
    @conf_vars(
        {
            ("logging", "base_log_folder"): "~/airflow/logs",
            ("logging", "remote_base_log_folder"): "s3://bucket/remote/log/location",
            ("logging", "delete_local_logs"): "True",
        }
    )
    def test_from_config(self):
        subject = S3RemoteLogIO.from_config()

        assert subject.remote_base == "s3://bucket/remote/log/location"
        assert subject.base_log_folder == pathlib.Path(os.path.expanduser("~/airflow/logs"))
        assert subject.delete_local_copy is True

    @conf_vars(
        {
            ("logging", "base_log_folder"): "/tmp/airflow/logs",
            ("logging", "remote_base_log_folder"): "s3://bucket/remote/log/location",
            ("logging", "delete_local_logs"): "False",
            ("logging", "remote_task_handler_kwargs"): '{"delete_local_copy": true, "max_bytes": 1024}',
        }
    )
    def test_from_config_applies_io_kwargs_and_filters_file_handler_kwargs(self):
        subject = S3RemoteLogIO.from_config()

        assert subject.delete_local_copy is True
        assert not hasattr(subject, "max_bytes")

    @conf_vars({("logging", "remote_task_handler_kwargs"): '["not", "a", "dict"]'})
    def test_from_config_rejects_non_dict_remote_task_handler_kwargs(self):
        with pytest.raises(ValueError, match="remote_task_handler_kwargs"):
            S3RemoteLogIO.from_config()

    def test_provider_registers_s3_scheme(self):
        from airflow.providers_manager import ProvidersManager

        manager = ProvidersManager()
        if not hasattr(manager, "remote_logging_handler_by_scheme"):
            pytest.skip("Airflow core does not support remote logging provider dispatch")

        info = manager.remote_logging_handler_by_scheme("s3")

        assert info is not None
        assert info.classpath == "airflow.providers.amazon.aws.log.s3_task_handler.S3RemoteLogIO"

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
            ("logging", "remote_base_log_folder"): "s3://bucket/remote/log/location",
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

        assert isinstance(remote_task_log, S3RemoteLogIO)
        assert remote_task_log.remote_base == "s3://bucket/remote/log/location"
        assert conn_id == "aws_default"
        legacy_discover.assert_not_called()

    @conf_vars(
        {
            ("logging", "remote_base_log_folder"): "s3://bucket/remote/log/location",
            ("aws", "s3_task_handler_acl_policy"): "bucket-owner-full-control",
        }
    )
    def test_from_config_reads_acl_policy(self):
        subject = S3RemoteLogIO.from_config()

        assert subject.acl_policy == "bucket-owner-full-control"

    @conf_vars({("logging", "remote_base_log_folder"): "s3://bucket/remote/log/location"})
    def test_from_config_acl_policy_defaults_to_none(self):
        subject = S3RemoteLogIO.from_config()

        assert subject.acl_policy is None

    @conf_vars(
        {
            ("logging", "remote_base_log_folder"): "s3://bucket/remote/log/location",
            ("logging", "remote_task_handler_kwargs"): '{"acl_policy": "bucket-owner-full-control"}',
        }
    )
    def test_from_config_acl_policy_via_remote_task_handler_kwargs(self):
        subject = S3RemoteLogIO.from_config()

        assert subject.acl_policy == "bucket-owner-full-control"


class TestS3TaskHandlerInit:
    @conf_vars({("aws", "s3_task_handler_acl_policy"): "bucket-owner-full-control"})
    def test_init_reads_acl_policy_from_conf(self):
        handler = S3TaskHandler("/tmp/local", "s3://bucket/remote/log/location")

        assert handler.io.acl_policy == "bucket-owner-full-control"

    @conf_vars({("aws", "s3_task_handler_acl_policy"): "bucket-owner-full-control"})
    def test_init_acl_policy_kwarg_overrides_conf(self):
        handler = S3TaskHandler(
            "/tmp/local", "s3://bucket/remote/log/location", acl_policy="bucket-owner-read"
        )

        assert handler.io.acl_policy == "bucket-owner-read"


@pytest.mark.db_test
class TestS3RemoteLogIO:
    def clear_db(self):
        clear_db_dags()
        clear_db_runs()
        if AIRFLOW_V_3_0_PLUS:
            clear_db_dag_bundles()

    @pytest.fixture(autouse=True)
    def setup_tests(self, create_log_template, tmp_path_factory, session, testing_dag_bundle):
        with conf_vars({("logging", "remote_log_conn_id"): "aws_default"}):
            self.remote_log_base = "s3://bucket/remote/log/location"
            self.remote_log_location = "s3://bucket/remote/log/location/1.log"
            self.remote_log_key = "remote/log/location/1.log"
            self.local_log_location = str(tmp_path_factory.mktemp("local-s3-log-location"))
            create_log_template("{try_number}.log")
            self.s3_task_handler = S3TaskHandler(self.local_log_location, self.remote_log_base)
            # Verify the hook now with the config override
            self.subject = self.s3_task_handler.io
            assert self.subject.hook is not None

        date = timezone.datetime(2016, 1, 1)
        self.dag = DAG("dag_for_testing_s3_task_handler", schedule=None, start_date=date)
        task = EmptyOperator(task_id="task_for_testing_s3_log_handler", dag=self.dag)
        if AIRFLOW_V_3_0_PLUS:
            scheduler_dag = sync_dag_to_db(self.dag)
            dag_run = DagRun(
                dag_id=self.dag.dag_id,
                logical_date=date,
                run_id="test",
                run_type="manual",
            )
        else:
            scheduler_dag = self.dag
            dag_run = DagRun(
                dag_id=self.dag.dag_id,
                execution_date=date,
                run_id="test",
                run_type="manual",
            )
        session.add(dag_run)
        session.commit()
        session.refresh(dag_run)
        if AIRFLOW_V_3_0_PLUS:
            from airflow.models.dag_version import DagVersion

            dag_version = DagVersion.get_latest_version(self.dag.dag_id)
            self.ti = create_task_instance(task=task, dag_version_id=dag_version.id)
        else:
            self.ti = TaskInstance(task=task, run_id=dag_run.run_id)
        self.ti.dag_run = dag_run
        self.ti.try_number = 1
        self.ti.state = State.RUNNING
        session.add(self.ti)
        session.commit()

        self.conn = boto3.client("s3")
        self.conn.create_bucket(Bucket="bucket")
        yield

        scheduler_dag.clear()

        self.clear_db()
        if self.s3_task_handler.handler:
            with contextlib.suppress(Exception):
                os.remove(self.s3_task_handler.handler.baseFilename)

    def test_hook(self):
        assert isinstance(self.subject.hook, S3Hook)
        assert self.subject.hook.transfer_config.use_threads is False

    def test_log_exists(self):
        self.conn.put_object(Bucket="bucket", Key=self.remote_log_key, Body=b"")
        assert self.subject.s3_log_exists(self.remote_log_location)

    def test_log_exists_none(self):
        assert not self.subject.s3_log_exists(self.remote_log_location)

    def test_log_exists_raises(self):
        assert not self.subject.s3_log_exists("s3://nonexistentbucket/foo")

    def test_log_exists_no_hook(self):
        subject = S3TaskHandler(self.local_log_location, self.remote_log_base).io
        with mock.patch.object(S3Hook, "__init__", spec=S3Hook) as mock_hook:
            mock_hook.side_effect = ConnectionError("Fake: Failed to connect")
            with pytest.raises(ConnectionError, match="Fake: Failed to connect"):
                subject.s3_log_exists(self.remote_log_location)

    def test_s3_read_when_log_missing(self, caplog):
        url = "s3://bucket/foo"
        with caplog.at_level(logging.ERROR):
            result = self.subject.s3_read(url, return_error=True)
        msg = (
            f"Could not read logs from {url} with error: An error occurred (404) when calling the "
            f"HeadObject operation: Not Found"
        )
        assert result == msg
        assert len(caplog.records) == 1
        rec = caplog.records[0]
        assert rec.levelno == logging.ERROR
        assert rec.exc_info is not None

    def test_read_raises_return_error(self, caplog):
        url = "s3://nonexistentbucket/foo"
        with caplog.at_level(logging.ERROR):
            result = self.subject.s3_read(url, return_error=True)
            msg = (
                f"Could not read logs from {url} with error: An error occurred (NoSuchBucket) when "
                f"calling the HeadObject operation: The specified bucket does not exist"
            )
        assert result == msg
        assert len(caplog.records) == 1
        rec = caplog.records[0]
        assert rec.levelno == logging.ERROR
        assert rec.exc_info is not None

    @staticmethod
    def _expected_messages(*locations: str) -> list[str]:
        """Source messages as ``stream()`` and ``read()`` format them, which differs on Airflow 2."""
        if AIRFLOW_V_3_0_PLUS:
            return list(locations)
        return ["Found logs in s3:", *(f"  * {location}" for location in locations)]

    def test_stream_returns_no_streams_when_there_are_no_logs(self):
        messages, log_streams = self.subject.stream("1.log", self.ti)

        assert messages == []
        assert log_streams == []

    def test_read_returns_none_when_there_are_no_logs(self):
        messages, logs = self.subject.read("1.log", self.ti)

        assert messages == []
        assert logs is None

    def test_stream_yields_lines_without_the_trailing_newline(self):
        self.conn.put_object(Bucket="bucket", Key=self.remote_log_key, Body=b"Log line\nLine 2\n")

        messages, log_streams = self.subject.stream("1.log", self.ti)

        assert messages == self._expected_messages(self.remote_log_location)
        assert list(log_streams[0]) == ["Log line", "Line 2"]

    def test_stream_sorts_the_keys_of_the_task_instance(self):
        self.conn.put_object(Bucket="bucket", Key=self.remote_log_key + ".trigger.log", Body=b"Line 3\n")
        self.conn.put_object(Bucket="bucket", Key=self.remote_log_key, Body=b"Line 1\n")

        messages, log_streams = self.subject.stream("1.log", self.ti)

        assert messages == self._expected_messages(
            self.remote_log_location, self.remote_log_location + ".trigger.log"
        )
        assert [list(log_stream) for log_stream in log_streams] == [["Line 1"], ["Line 3"]]

    def test_stream_does_not_fetch_the_object_until_it_is_consumed(self):
        self.conn.put_object(Bucket="bucket", Key=self.remote_log_key, Body=b"Log line\n")

        with mock.patch.object(
            self.subject.hook, "get_key", autospec=True, side_effect=self.subject.hook.get_key
        ) as get_key:
            _, log_streams = self.subject.stream("1.log", self.ti)
            get_key.assert_not_called()

            assert list(log_streams[0]) == ["Log line"]
            get_key.assert_called_once()

    def test_read_does_not_load_the_object_as_a_single_string(self):
        self.conn.put_object(Bucket="bucket", Key=self.remote_log_key, Body=b"Log line\nLine 2\n")

        with mock.patch.object(S3RemoteLogIO, "s3_read", autospec=True) as s3_read:
            messages, logs = self.subject.read("1.log", self.ti)

        s3_read.assert_not_called()
        assert messages == self._expected_messages(self.remote_log_location)
        assert logs == ["Log line\nLine 2\n"]

    def test_stream_keeps_multibyte_characters_intact_across_chunks(self):
        self.conn.put_object(
            Bucket="bucket", Key=self.remote_log_key, Body="첫 번째 줄\n두 번째 줄\n".encode()
        )

        # A chunk size that is guaranteed to split multi-byte characters in half.
        with mock.patch("airflow.providers.amazon.aws.log.s3_task_handler.CHUNK_SIZE", 3):
            _, log_streams = self.subject.stream("1.log", self.ti)

            assert list(log_streams[0]) == ["첫 번째 줄", "두 번째 줄"]

    def test_stream_yields_an_error_line_when_the_object_cannot_be_read(self, caplog):
        self.conn.put_object(Bucket="bucket", Key=self.remote_log_key, Body=b"Log line\n")
        error = ClientError({"Error": {"Code": "403", "Message": "Forbidden"}}, "GetObject")

        with mock.patch.object(S3Hook, "get_key", side_effect=error, autospec=True):
            _, log_streams = self.subject.stream("1.log", self.ti)
            with caplog.at_level(logging.ERROR):
                lines = list(log_streams[0])

        assert len(lines) == 1
        assert lines[0].startswith(f"Could not read logs from {self.remote_log_location} with error:")
        errors = [record for record in caplog.records if record.levelno == logging.ERROR]
        assert len(errors) == 1
        assert errors[0].exc_info is not None

    def test_write(self):
        with mock.patch.object(self.subject.log, "error", autospec=True) as mock_error:
            self.subject.write("text", self.remote_log_location)
            # We shouldn't expect any error logs in the default working case.
            mock_error.assert_not_called()
        body = boto3.resource("s3").Object("bucket", self.remote_log_key).get()["Body"].read()

        assert body == b"text"

    def test_write_existing(self):
        self.conn.put_object(Bucket="bucket", Key=self.remote_log_key, Body=b"previous ")
        self.subject.write("text", self.remote_log_location)
        body = boto3.resource("s3").Object("bucket", self.remote_log_key).get()["Body"].read()

        assert body == b"previous \ntext"

    def test_write_does_not_expose_lineage(self, hook_lineage_collector):
        # Remote task logs are not task data assets, so uploading them must not add the S3 object
        # as a task output in OpenLineage events.
        self.subject.write("text", self.remote_log_location)
        assert hook_lineage_collector.collected_assets.outputs == []
        assert hook_lineage_collector.collected_assets.inputs == []

    @conf_vars({("logging", "encrypt_s3_logs"): "True"})
    def test_write_with_encryption(self):
        self.subject.write("text", self.remote_log_location)
        resp = self.conn.head_object(Bucket="bucket", Key=self.remote_log_key)
        assert resp["ServerSideEncryption"] == "AES256"
        body = boto3.resource("s3").Object("bucket", self.remote_log_key).get()["Body"].read()
        assert body == b"text"

    def test_write_with_acl_policy(self):
        self.subject.acl_policy = "bucket-owner-full-control"
        conn = self.subject.hook.get_conn()
        with mock.patch.object(conn, "put_object", wraps=conn.put_object, autospec=True) as mock_put_object:
            self.subject.write("text", self.remote_log_location)
        assert mock_put_object.call_args.kwargs["ACL"] == "bucket-owner-full-control"
        body = boto3.resource("s3").Object("bucket", self.remote_log_key).get()["Body"].read()
        assert body == b"text"

    def test_upload_repeated_appends_no_duplication(self):
        """Simulate reschedule-mode sensor: each cycle appends to the local log, then uploads.

        Without truncation after upload, the S3 object accumulates duplicate
        lines and grows O(N^2).  The correct behavior is that each line appears
        in S3 exactly once.
        """
        local_log = self.subject.base_log_folder / "1.log"
        local_log.parent.mkdir(parents=True, exist_ok=True)

        for cycle in range(1, 4):
            with open(local_log, "a") as f:
                f.write(f"cycle {cycle}\n")
            self.subject.upload(local_log, self.ti)

        body = boto3.resource("s3").Object("bucket", self.remote_log_key).get()["Body"].read()
        assert body == b"cycle 1\ncycle 2\ncycle 3\n"

    @pytest.mark.parametrize("delete_local_copy", [True, False])
    def test_upload_retries_after_crash_without_duplicating_exact_content(self, delete_local_copy):
        subject = S3RemoteLogIO(
            remote_base=self.remote_log_base,
            base_log_folder=self.local_log_location,
            delete_local_copy=delete_local_copy,
        )
        local_log = subject.base_log_folder / "1.log"
        local_log.parent.mkdir(parents=True, exist_ok=True)
        content = "line 1\nline 2\n"
        local_log.write_text(content)
        subject.upload(local_log, self.ti)

        # Simulate triggerer killed after S3 PUT succeeded but before local cleanup finished.
        local_log.write_text(content)
        conn = subject.hook.get_conn()
        with mock.patch.object(
            conn, "put_object", autospec=True, side_effect=conn.put_object
        ) as mock_put_object:
            subject.upload(local_log, self.ti)

        body = boto3.resource("s3").Object("bucket", self.remote_log_key).get()["Body"].read()
        assert body == content.encode("utf-8")
        mock_put_object.assert_not_called()
        if delete_local_copy:
            assert not local_log.exists()
        else:
            assert local_log.exists()
            assert local_log.read_text() == ""

    @pytest.mark.parametrize("delete_local_copy", [True, False])
    def test_upload_skips_when_remote_already_ends_with_local_content(self, delete_local_copy):
        subject = S3RemoteLogIO(
            remote_base=self.remote_log_base,
            base_log_folder=self.local_log_location,
            delete_local_copy=delete_local_copy,
        )
        existing = "earlier line\nline 1\nline 2\n"
        self.conn.put_object(Bucket="bucket", Key=self.remote_log_key, Body=existing.encode("utf-8"))
        local_log = subject.base_log_folder / "1.log"
        local_log.parent.mkdir(parents=True, exist_ok=True)
        local_log.write_text("line 1\nline 2\n")

        conn = subject.hook.get_conn()
        with mock.patch.object(
            conn, "put_object", autospec=True, side_effect=conn.put_object
        ) as mock_put_object:
            subject.upload(local_log, self.ti)

        body = boto3.resource("s3").Object("bucket", self.remote_log_key).get()["Body"].read()
        assert body == existing.encode("utf-8")
        mock_put_object.assert_not_called()
        if delete_local_copy:
            assert not local_log.exists()
        else:
            assert local_log.exists()
            assert local_log.read_text() == ""

    def test_upload_skips_duplicate_after_no_trailing_newline_boundary(self):
        self.conn.put_object(Bucket="bucket", Key=self.remote_log_key, Body=b"earlier line")
        local_log = self.subject.base_log_folder / "1.log"
        local_log.parent.mkdir(parents=True, exist_ok=True)
        local_log.write_text("line 1")
        self.subject.upload(local_log, self.ti)

        body = boto3.resource("s3").Object("bucket", self.remote_log_key).get()["Body"].read()
        assert body == b"earlier line\nline 1"

        local_log.write_text("line 1")
        conn = self.subject.hook.get_conn()
        with mock.patch.object(
            conn, "put_object", autospec=True, side_effect=conn.put_object
        ) as mock_put_object:
            self.subject.upload(local_log, self.ti)

        body = boto3.resource("s3").Object("bucket", self.remote_log_key).get()["Body"].read()
        assert body == b"earlier line\nline 1"
        mock_put_object.assert_not_called()
        assert local_log.read_text() == ""

    def test_upload_appends_when_suffix_matches_mid_line(self):
        self.conn.put_object(Bucket="bucket", Key=self.remote_log_key, Body=b"foobar\n")
        local_log = self.subject.base_log_folder / "1.log"
        local_log.parent.mkdir(parents=True, exist_ok=True)
        local_log.write_text("bar\n")

        self.subject.upload(local_log, self.ti)

        body = boto3.resource("s3").Object("bucket", self.remote_log_key).get()["Body"].read()
        assert body == b"foobar\nbar\n"
        assert local_log.read_text() == ""

    def test_upload_empty_local_file_leaves_existing_remote_unchanged(self):
        self.conn.put_object(Bucket="bucket", Key=self.remote_log_key, Body=b"existing line\n")
        local_log = self.subject.base_log_folder / "1.log"
        local_log.parent.mkdir(parents=True, exist_ok=True)
        local_log.write_text("")

        self.subject.upload(local_log, self.ti)

        body = boto3.resource("s3").Object("bucket", self.remote_log_key).get()["Body"].read()
        assert body == b"existing line\n"
        assert local_log.exists()
        assert local_log.read_text() == ""

    def test_upload_non_duplicate_append_reads_existing_remote_once(self):
        self.conn.put_object(Bucket="bucket", Key=self.remote_log_key, Body=b"line 1\n")
        local_log = self.subject.base_log_folder / "1.log"
        local_log.parent.mkdir(parents=True, exist_ok=True)
        local_log.write_text("line 2\n")

        with mock.patch.object(
            self.subject.hook, "read_key", autospec=True, side_effect=self.subject.hook.read_key
        ) as mock_read_key:
            self.subject.upload(local_log, self.ti)

        body = boto3.resource("s3").Object("bucket", self.remote_log_key).get()["Body"].read()
        assert body == b"line 1\nline 2\n"
        mock_read_key.assert_called_once_with(self.remote_log_location)
        assert local_log.read_text() == ""

    def test_write_raises(self, caplog):
        url = "s3://nonexistentbucket/foo"
        with caplog.at_level(logging.ERROR):
            self.subject.write("text", url)
        assert len(caplog.records) == 1
        rec = caplog.records[0]
        assert rec.levelno == logging.ERROR
        assert rec.message == f"Could not write logs to {url}"
        assert rec.exc_info is not None


@pytest.mark.db_test
class TestS3TaskHandler:
    def clear_db(self):
        clear_db_dags()
        clear_db_runs()
        if AIRFLOW_V_3_0_PLUS:
            clear_db_dag_bundles()

    @pytest.fixture(autouse=True)
    def setup_tests(self, create_log_template, tmp_path_factory, session, testing_dag_bundle):
        with conf_vars({("logging", "remote_log_conn_id"): "aws_default"}):
            self.remote_log_base = "s3://bucket/remote/log/location"
            self.remote_log_location = "s3://bucket/remote/log/location/1.log"
            self.remote_log_key = "remote/log/location/1.log"
            self.local_log_location = str(tmp_path_factory.mktemp("local-s3-log-location"))
            create_log_template("{try_number}.log")
            self.s3_task_handler = S3TaskHandler(self.local_log_location, self.remote_log_base)
            # Verify the hook now with the config override
            assert self.s3_task_handler.io.hook is not None

        date = timezone.datetime(2016, 1, 1)
        self.dag = DAG("dag_for_testing_s3_task_handler", schedule=None, start_date=date)
        task = EmptyOperator(task_id="task_for_testing_s3_log_handler", dag=self.dag)
        if AIRFLOW_V_3_0_PLUS:
            scheduler_dag = sync_dag_to_db(self.dag)
            dag_run = DagRun(
                dag_id=self.dag.dag_id,
                logical_date=date,
                run_id="test",
                run_type="manual",
            )
        else:
            scheduler_dag = self.dag
            dag_run = DagRun(
                dag_id=self.dag.dag_id,
                execution_date=date,
                run_id="test",
                run_type="manual",
            )
        session.add(dag_run)
        session.commit()
        session.refresh(dag_run)
        if AIRFLOW_V_3_0_PLUS:
            from airflow.models.dag_version import DagVersion

            dag_version = DagVersion.get_latest_version(self.dag.dag_id)
            self.ti = create_task_instance(task=task, run_id=dag_run.run_id, dag_version_id=dag_version.id)
        else:
            self.ti = TaskInstance(task=task, run_id=dag_run.run_id)
        self.ti.dag_run = dag_run
        self.ti.try_number = 1
        self.ti.state = State.RUNNING
        session.add(self.ti)
        session.commit()

        self.conn = boto3.client("s3")
        self.conn.create_bucket(Bucket="bucket")
        yield

        scheduler_dag.clear()

        self.clear_db()
        if self.s3_task_handler.handler:
            with contextlib.suppress(Exception):
                os.remove(self.s3_task_handler.handler.baseFilename)

    def test_set_context_raw(self):
        self.ti.raw = True
        mock_open = mock.mock_open()
        with mock.patch("airflow.providers.amazon.aws.log.s3_task_handler.open", mock_open):
            self.s3_task_handler.set_context(self.ti)

        assert not self.s3_task_handler.upload_on_close
        mock_open.assert_not_called()

    # TODO: Remove when we stop testing for 2.11 compatibility
    @conf_vars({("core", "use_historical_filename_templates"): "True"})
    def test_set_context_not_raw(self):
        mock_open = mock.mock_open()
        with mock.patch("airflow.providers.amazon.aws.log.s3_task_handler.open", mock_open):
            self.s3_task_handler.set_context(self.ti)

        assert self.s3_task_handler.upload_on_close
        mock_open.assert_called_once_with(os.path.join(self.local_log_location, "1.log"), "w")
        mock_open().write.assert_not_called()

    # TODO: Remove when we stop testing for 2.11 compatibility
    @conf_vars({("core", "use_historical_filename_templates"): "True"})
    def test_read(self):
        # Test what happens when we have two log files to read
        self.conn.put_object(Bucket="bucket", Key=self.remote_log_key, Body=b"Log line\nLine 2\n")
        self.conn.put_object(
            Bucket="bucket", Key=self.remote_log_key + ".trigger.log", Body=b"Log line 3\nLine 4\n"
        )
        ti = copy.copy(self.ti)
        ti.state = TaskInstanceState.SUCCESS
        log, metadata = self.s3_task_handler.read(ti)

        expected_s3_uri = f"s3://bucket/{self.remote_log_key}"

        if AIRFLOW_V_3_2_2_PLUS:
            log = list(log)
            assert log[0].event == "::group::Log message source details"
            assert expected_s3_uri in log[1].event
            assert log[3].event == "::endgroup::"
            assert log[4].event == "Log line"
            assert log[5].event == "Line 2"
            assert log[6].event == "Log line 3"
            assert log[7].event == "Line 4"
            assert metadata["end_of_log"] is True
        elif AIRFLOW_V_3_0_PLUS:
            log = list(log)
            assert log[0].event == "::group::Log message source details"
            assert expected_s3_uri in log[0].sources
            assert log[1].event == "::endgroup::"
            assert log[2].event == "Log line"
            assert log[3].event == "Line 2"
            assert log[4].event == "Log line 3"
            assert log[5].event == "Line 4"
            assert metadata == {"end_of_log": True, "log_pos": 4}
        else:
            actual = log[0][0][-1]
            assert f"*** Found logs in s3:\n***   * {expected_s3_uri}\n" in actual
            assert actual.endswith("Line 4")
            assert metadata == [{"end_of_log": True, "log_pos": 33}]

    def test_read_when_s3_log_missing(self):
        ti = copy.copy(self.ti)
        ti.state = TaskInstanceState.SUCCESS
        with mock.patch.object(
            self.s3_task_handler, "_read_from_logs_server", autospec=True, return_value=([], [])
        ):
            log, metadata = self.s3_task_handler.read(ti)
        if AIRFLOW_V_3_0_PLUS:
            log = list(log)
            assert len(log) == 2
            assert metadata["end_of_log"] is True
        else:
            assert len(log) == 1
            assert len(log) == len(metadata)
            actual = log[0][0][-1]
            expected = "*** No logs found on s3 for ti=<TaskInstance: dag_for_testing_s3_task_handler.task_for_testing_s3_log_handler test [success]>\n"
            assert expected in actual
            assert metadata[0] == {"end_of_log": True, "log_pos": 0}

    # TODO: Remove when we stop testing for 2.11 compatibility
    @conf_vars({("core", "use_historical_filename_templates"): "True"})
    def test_close(self):
        self.s3_task_handler.set_context(self.ti)
        assert self.s3_task_handler.upload_on_close

        self.s3_task_handler.close()
        # Should not raise
        boto3.resource("s3").Object("bucket", self.remote_log_key).get()

    def test_close_no_upload(self):
        self.ti.raw = True
        self.s3_task_handler.set_context(self.ti)
        assert not self.s3_task_handler.upload_on_close
        self.s3_task_handler.close()

        with pytest.raises(ClientError):
            boto3.resource("s3").Object("bucket", self.remote_log_key).get()

    @pytest.mark.parametrize(
        ("delete_local_copy", "expected_existence_of_local_copy"),
        [(True, False), (False, True)],
    )
    def test_close_with_delete_local_logs_conf(self, delete_local_copy, expected_existence_of_local_copy):
        with conf_vars({("logging", "delete_local_logs"): str(delete_local_copy)}):
            handler = S3TaskHandler(self.local_log_location, self.remote_log_base)

        handler.log.info("test")
        handler.set_context(self.ti)
        assert handler.upload_on_close

        handler.close()
        assert os.path.exists(handler.handler.baseFilename) == expected_existence_of_local_copy

    def test_filename_template_for_backward_compatibility(self):
        # filename_template arg support for running the latest provider on airflow 2
        S3TaskHandler(self.local_log_location, self.remote_log_base, filename_template=None)


def test_upload_skips_path_outside_base_log_folder(tmp_path, caplog):
    """A traversing log path is refused before the file is read or its parent removed.

    ``base_log_folder.joinpath(path)`` is purely lexical, so a ``..``-bearing relative path
    escapes the log folder. Without the containment check the file would be uploaded to the
    remote log store and, with ``delete_local_copy``, its parent directory deleted.
    """
    base = tmp_path / "logs"
    base.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    secret = outside / "secret.log"
    secret.write_text("sensitive")

    subject = S3RemoteLogIO(remote_base="s3://bucket/remote", base_log_folder=base, delete_local_copy=True)
    with caplog.at_level(logging.WARNING):
        subject.upload(os.path.join("..", "outside", "secret.log"))

    assert secret.exists()
    assert outside.exists()
    assert "outside base_log_folder" in caplog.text


def test_upload_delete_local_copy_preserves_sibling_attempt_logs(tmp_path):
    """Uploading attempt=1.log with delete_local_copy=True must not delete sibling attempt=2.log."""
    attempt_dir = tmp_path / "dag" / "run" / "task"
    attempt_dir.mkdir(parents=True)
    attempt1 = attempt_dir / "attempt=1.log"
    attempt2 = attempt_dir / "attempt=2.log"
    attempt1.write_text("try 1")
    attempt2.write_text("try 2")

    subject = S3RemoteLogIO(
        remote_base="s3://bucket/remote",
        base_log_folder=tmp_path,
        delete_local_copy=True,
    )
    with mock.patch.object(S3RemoteLogIO, "write", autospec=True, return_value=True):
        subject.upload(attempt1)

    assert not attempt1.exists()
    assert attempt2.exists()
    assert attempt2.read_text() == "try 2"


def test_upload_delete_local_copy_removes_empty_parent_and_keeps_base_folder(tmp_path):
    """Empty nested attempt dirs are removed, while base_log_folder itself is never removed."""
    attempt_dir = tmp_path / "dag" / "run" / "task"
    attempt_dir.mkdir(parents=True)
    nested_log = attempt_dir / "attempt=1.log"
    nested_log.write_text("nested try 1")

    root_log = tmp_path / "attempt=1.log"
    root_log.write_text("root try 1")

    subject = S3RemoteLogIO(
        remote_base="s3://bucket/remote",
        base_log_folder=tmp_path,
        delete_local_copy=True,
    )
    with mock.patch.object(S3RemoteLogIO, "write", autospec=True, return_value=True):
        subject.upload(nested_log)
        assert not nested_log.exists()
        assert not attempt_dir.exists()

        subject.upload(root_log)
        assert not root_log.exists()
        assert tmp_path.exists()
