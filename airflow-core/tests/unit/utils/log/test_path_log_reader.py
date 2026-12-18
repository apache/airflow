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

from unittest.mock import patch

import pytest

from airflow.utils.log.path_log_reader import read_logs_at_path, validate_log_path_component

from tests_common.test_utils.config import conf_vars

PATH = "executor_callbacks/dag1/run1/cb1"


class TestValidateLogPathComponent:
    @pytest.mark.parametrize("component", ["my_dag", "manual__2024-01-01T00:00:00+00:00", "abc.123~x@y"])
    def test_valid_components_pass(self, component):
        assert validate_log_path_component(component) == component

    @pytest.mark.parametrize("component", ["..", ".", "a/b", "a\\b", "", "a b", "../etc"])
    def test_unsafe_components_raise(self, component):
        with pytest.raises(ValueError, match="Invalid log path component"):
            validate_log_path_component(component)


class TestReadLogsAtPath:
    @pytest.fixture(autouse=True)
    def log_folder(self, tmp_path):
        with conf_vars({("logging", "base_log_folder"): str(tmp_path / "logs")}):
            yield tmp_path / "logs"

    def test_no_logs_found_yields_message(self):
        assert [m.event for m in read_logs_at_path(PATH)] == ["No logs found."]

    def test_reads_local_logs(self, log_folder):
        log_dir = log_folder / "executor_callbacks" / "dag1" / "run1"
        log_dir.mkdir(parents=True)
        (log_dir / "cb1").write_text("local line\n")

        assert "local line" in [m.event for m in read_logs_at_path(PATH)]

    def test_symlink_escaping_log_folder_is_skipped(self, log_folder, tmp_path):
        secret = tmp_path / "secret"
        secret.write_text("secret data\n")
        log_dir = log_folder / "executor_callbacks" / "dag1" / "run1"
        log_dir.mkdir(parents=True)
        (log_dir / "cb1").symlink_to(secret)

        assert [m.event for m in read_logs_at_path(PATH)] == ["No logs found."]

    def test_a_path_ending_in_a_slash_reads_every_file_under_it_once(self, log_folder, tmp_path):
        callback_dir = log_folder / "triggerer_callbacks" / "dag1" / "run1"
        for path, line in [
            ("cb1/callback.log", "before upgrade"),
            # Read with callback.log too, as its name starts with that one's.
            ("cb1/callback.log.1", "rotated"),
            ("cb1/triggerer_job_id=3/callback.log", "on job 3"),
            ("cb1/triggerer_job_id=4/callback.log", "on job 4"),
            ("cb10/callback.log", "other callback"),
        ]:
            (callback_dir / path).parent.mkdir(parents=True, exist_ok=True)
            (callback_dir / path).write_text(f"{line}\n")
        outside = tmp_path / "outside"
        outside.mkdir()
        (outside / "callback.log").write_text("secret data\n")
        (callback_dir / "cb1" / "triggerer_job_id=5").symlink_to(outside)

        messages = read_logs_at_path("triggerer_callbacks/dag1/run1/cb1/")

        events = [m.event for m in messages if not m.event.startswith("::")]
        assert sorted(events) == ["before upgrade", "on job 3", "on job 4", "rotated"]

    def test_remote_logs_used_when_available(self):
        def one_stream():
            yield '{"event": "remote line"}\n'

        with patch(
            "airflow.utils.log.path_log_reader._read_remote_logs",
            return_value=(["s3://bucket/log"], [one_stream()]),
        ):
            msgs = list(read_logs_at_path(PATH))

        assert any(m.event == "remote line" for m in msgs)
