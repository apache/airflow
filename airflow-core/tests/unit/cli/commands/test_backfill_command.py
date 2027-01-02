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

import argparse
import os
from datetime import datetime
from unittest import mock

import pendulum
import pytest
from sqlalchemy import select

import airflow.cli.commands.backfill_command
from airflow._shared.timezones import timezone
from airflow.cli import cli_parser
from airflow.exceptions import DagNotFound, DagRunTypeNotAllowed
from airflow.models.backfill import (
    AlreadyRunningBackfill,
    DagNonPeriodicScheduleException,
    InvalidBackfillConf,
    InvalidBackfillDate,
    InvalidBackfillDateRange,
    InvalidBackfillDirection,
    InvalidReprocessBehavior,
    ReprocessBehavior,
)

from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.db import clear_db_backfills, clear_db_dags, clear_db_runs, parse_and_sync_to_db

DEFAULT_DATE = timezone.make_aware(datetime(2015, 1, 1), timezone=timezone.utc)
if pendulum.__version__.startswith("3"):
    DEFAULT_DATE_REPR = DEFAULT_DATE.isoformat(sep=" ")
else:
    DEFAULT_DATE_REPR = DEFAULT_DATE.isoformat()

# TODO: Check if tests needs side effects - locally there's missing DAG

pytestmark = pytest.mark.db_test


class TestCliBackfill:
    parser: argparse.ArgumentParser

    @classmethod
    def setup_class(cls):
        with conf_vars({("core", "load_examples"): "True"}):
            parse_and_sync_to_db(os.devnull)
        cls.parser = cli_parser.get_parser()

    @classmethod
    def teardown_class(cls) -> None:
        clear_db_runs()
        clear_db_dags()
        clear_db_backfills()

    @pytest.fixture(autouse=True)
    def _mock_user(self, mocker):
        mocker.patch("airflow.cli.commands.backfill_command.getuser", autospec=True, return_value="test_user")

    def setup_method(self):
        clear_db_runs()  # clean-up all dag run before start each test
        clear_db_dags()
        clear_db_backfills()

    @mock.patch("airflow.cli.commands.backfill_command._create_backfill")
    @pytest.mark.parametrize(
        ("repro", "expected_repro"),
        [
            (None, None),
            ("none", ReprocessBehavior.NONE),
            ("completed", ReprocessBehavior.COMPLETED),
            ("failed", ReprocessBehavior.FAILED),
        ],
    )
    def test_backfill(self, mock_create, repro, expected_repro):
        args = [
            "backfill",
            "create",
            "--dag-id",
            "example_bash_operator",
            "--from-date",
            DEFAULT_DATE.isoformat(),
            "--to-date",
            DEFAULT_DATE.isoformat(),
        ]
        if repro is not None:
            args.extend(
                [
                    "--reprocess-behavior",
                    repro,
                ]
            )
        # When --run-on-latest-version is not passed, the resolver kicks in.
        # With no DAG config and no global config set, the backfill fallback=True applies,
        # preserving the historical default.
        airflow.cli.commands.backfill_command.create_backfill(self.parser.parse_args(args))

        mock_create.assert_called_once_with(
            dag_id="example_bash_operator",
            from_date=DEFAULT_DATE,
            to_date=DEFAULT_DATE,
            max_active_runs=None,
            reverse=False,
            dag_run_conf=None,
            reprocess_behavior=expected_repro,
            triggering_user_name="test_user",
            run_on_latest_version=True,
        )

    @mock.patch("airflow.cli.commands.backfill_command._create_backfill")
    def test_backfill_with_run_on_latest_version(self, mock_create):
        args = [
            "backfill",
            "create",
            "--dag-id",
            "example_bash_operator",
            "--from-date",
            DEFAULT_DATE.isoformat(),
            "--to-date",
            DEFAULT_DATE.isoformat(),
            "--run-on-latest-version",
        ]
        airflow.cli.commands.backfill_command.create_backfill(self.parser.parse_args(args))

        mock_create.assert_called_once_with(
            dag_id="example_bash_operator",
            from_date=DEFAULT_DATE,
            to_date=DEFAULT_DATE,
            max_active_runs=None,
            reverse=False,
            dag_run_conf=None,
            reprocess_behavior=None,
            run_on_latest_version=True,
            triggering_user_name="test_user",
        )

    @mock.patch("airflow.cli.commands.backfill_command._do_dry_run")
    @pytest.mark.parametrize(
        "reverse",
        [False, True],
    )
    def test_backfill_dry_run(self, mock_dry_run, reverse):
        args = [
            "backfill",
            "create",
            "--dag-id",
            "example_bash_operator",
            "--from-date",
            DEFAULT_DATE.isoformat(),
            "--to-date",
            DEFAULT_DATE.isoformat(),
            "--dry-run",
            "--reprocess-behavior",
            "none",
        ]
        if reverse:
            args.append("--run-backwards")
        airflow.cli.commands.backfill_command.create_backfill(self.parser.parse_args(args))

        mock_dry_run.assert_called_once_with(
            dag_id="example_bash_operator",
            from_date=DEFAULT_DATE.replace(tzinfo=timezone.utc),
            to_date=DEFAULT_DATE.replace(tzinfo=timezone.utc),
            reverse=reverse,
            reprocess_behavior=ReprocessBehavior.NONE,
            dag_run_conf=None,
            session=mock.ANY,
        )

    @mock.patch("airflow.cli.commands.backfill_command._create_backfill")
    def test_backfill_with_dag_run_conf(self, mock_create):
        """Test that dag_run_conf is properly parsed from JSON string."""
        args = [
            "backfill",
            "create",
            "--dag-id",
            "example_bash_operator",
            "--from-date",
            DEFAULT_DATE.isoformat(),
            "--to-date",
            DEFAULT_DATE.isoformat(),
            "--dag-run-conf",
            '{"example_key": "example_value"}',
        ]
        airflow.cli.commands.backfill_command.create_backfill(self.parser.parse_args(args))

        mock_create.assert_called_once_with(
            dag_id="example_bash_operator",
            from_date=DEFAULT_DATE,
            to_date=DEFAULT_DATE,
            max_active_runs=None,
            reverse=False,
            dag_run_conf={"example_key": "example_value"},
            reprocess_behavior=None,
            triggering_user_name="test_user",
            run_on_latest_version=True,
        )

    def test_backfill_with_invalid_dag_run_conf(self):
        """Test that invalid JSON in dag_run_conf exits with a message instead of a traceback."""
        args = [
            "backfill",
            "create",
            "--dag-id",
            "example_bash_operator",
            "--from-date",
            DEFAULT_DATE.isoformat(),
            "--to-date",
            DEFAULT_DATE.isoformat(),
            "--dag-run-conf",
            '{"invalid": json}',  # Invalid JSON
        ]
        with pytest.raises(SystemExit, match="Invalid JSON in --dag-run-conf"):
            airflow.cli.commands.backfill_command.create_backfill(self.parser.parse_args(args))

    def test_backfill_create_missing_from_date_raises(self):
        """Test that omitting --from-date causes argparse to exit with an error."""
        args = [
            "backfill",
            "create",
            "--dag-id",
            "example_bash_operator",
            "--to-date",
            DEFAULT_DATE.isoformat(),
        ]
        with pytest.raises(SystemExit):
            self.parser.parse_args(args)

    def test_backfill_create_missing_to_date_raises(self):
        """Test that omitting --to-date causes argparse to exit with an error."""
        args = [
            "backfill",
            "create",
            "--dag-id",
            "example_bash_operator",
            "--from-date",
            DEFAULT_DATE.isoformat(),
        ]
        with pytest.raises(SystemExit):
            self.parser.parse_args(args)

    @mock.patch("airflow.cli.commands.backfill_command._create_backfill")
    def test_backfill_with_empty_dag_run_conf(self, mock_create):
        """Test that empty dag_run_conf ({}) is parsed as an empty dict, not None."""
        args = [
            "backfill",
            "create",
            "--dag-id",
            "example_bash_operator",
            "--from-date",
            DEFAULT_DATE.isoformat(),
            "--to-date",
            DEFAULT_DATE.isoformat(),
            "--dag-run-conf",
            "{}",
        ]
        airflow.cli.commands.backfill_command.create_backfill(self.parser.parse_args(args))

        mock_create.assert_called_once_with(
            dag_id="example_bash_operator",
            from_date=DEFAULT_DATE,
            to_date=DEFAULT_DATE,
            max_active_runs=None,
            reverse=False,
            dag_run_conf={},
            reprocess_behavior=None,
            triggering_user_name="test_user",
            run_on_latest_version=True,
        )

    @mock.patch("airflow.cli.commands.backfill_command._do_dry_run", autospec=True)
    def test_backfill_dry_run_passes_dag_run_conf(self, mock_dry_run):
        """dry-run path forwards parsed dag_run_conf dict (not raw string) to _do_dry_run."""
        mock_dry_run.return_value = iter([])
        args = [
            "backfill",
            "create",
            "--dag-id",
            "example_bash_operator",
            "--from-date",
            DEFAULT_DATE.isoformat(),
            "--to-date",
            DEFAULT_DATE.isoformat(),
            "--dry-run",
            "--reprocess-behavior",
            "failed",
            "--dag-run-conf",
            '{"key": "val"}',
        ]
        airflow.cli.commands.backfill_command.create_backfill(self.parser.parse_args(args))

        mock_dry_run.assert_called_once_with(
            dag_id="example_bash_operator",
            from_date=DEFAULT_DATE.replace(tzinfo=timezone.utc),
            to_date=DEFAULT_DATE.replace(tzinfo=timezone.utc),
            reverse=False,
            reprocess_behavior=ReprocessBehavior.FAILED,
            dag_run_conf={"key": "val"},
            session=mock.ANY,
        )

    @mock.patch("airflow.cli.commands.backfill_command._create_backfill", autospec=True)
    def test_backfill_empty_window_shows_friendly_message(self, mock_create):
        """Empty-window backfill exits with code 1 and prints a message, no traceback."""
        from airflow.models.backfill import NoBackfillRunsToCreate

        mock_create.side_effect = NoBackfillRunsToCreate("No runs to create for Dag example_bash_operator")
        args = [
            "backfill",
            "create",
            "--dag-id",
            "example_bash_operator",
            "--from-date",
            DEFAULT_DATE.isoformat(),
            "--to-date",
            DEFAULT_DATE.isoformat(),
        ]
        with pytest.raises(SystemExit) as exc_info:
            airflow.cli.commands.backfill_command.create_backfill(self.parser.parse_args(args))
        assert exc_info.value.code == 1

    @pytest.mark.parametrize("dry_run", [False, True])
    def test_backfill_unknown_dag_exits_with_message(self, dry_run):
        args = [
            "backfill",
            "create",
            "--dag-id",
            "does_not_exist",
            "--from-date",
            DEFAULT_DATE.isoformat(),
            "--to-date",
            DEFAULT_DATE.isoformat(),
        ]
        if dry_run:
            args.append("--dry-run")
        with pytest.raises(SystemExit, match="does_not_exist"):
            airflow.cli.commands.backfill_command.create_backfill(self.parser.parse_args(args))

    @mock.patch("airflow.cli.commands.backfill_command._do_dry_run", autospec=True)
    @mock.patch("airflow.cli.commands.backfill_command._create_backfill", autospec=True)
    @pytest.mark.parametrize("dry_run", [False, True])
    @pytest.mark.parametrize(
        "exc_class",
        [
            AlreadyRunningBackfill,
            DagNonPeriodicScheduleException,
            DagNotFound,
            DagRunTypeNotAllowed,
            InvalidBackfillConf,
            InvalidBackfillDate,
            InvalidBackfillDateRange,
            InvalidBackfillDirection,
            InvalidReprocessBehavior,
        ],
    )
    def test_backfill_request_error_exits_with_message(self, mock_create, mock_dry_run, exc_class, dry_run):
        # _do_dry_run is a generator, so it raises when iterated, not when called.
        def raise_when_iterated(**kwargs):
            yield from ()
            raise exc_class("backfill rejected")

        mock_create.side_effect = exc_class("backfill rejected")
        mock_dry_run.side_effect = raise_when_iterated
        args = [
            "backfill",
            "create",
            "--dag-id",
            "example_bash_operator",
            "--from-date",
            DEFAULT_DATE.isoformat(),
            "--to-date",
            DEFAULT_DATE.isoformat(),
        ]
        if dry_run:
            args.append("--dry-run")
        with pytest.raises(SystemExit) as exc_info:
            airflow.cli.commands.backfill_command.create_backfill(self.parser.parse_args(args))
        assert exc_info.value.code == "backfill rejected"

    @mock.patch("airflow.cli.commands.backfill_command._do_dry_run", autospec=True)
    def test_backfill_dry_run_leaves_no_open_transaction(self, mock_dry_run):
        sessions = []

        def query_when_iterated(*, session, **kwargs):
            session.execute(select(1))
            sessions.append(session)
            yield from ()

        mock_dry_run.side_effect = query_when_iterated
        args = [
            "backfill",
            "create",
            "--dag-id",
            "example_bash_operator",
            "--from-date",
            DEFAULT_DATE.isoformat(),
            "--to-date",
            DEFAULT_DATE.isoformat(),
            "--dry-run",
        ]
        airflow.cli.commands.backfill_command.create_backfill(self.parser.parse_args(args))

        assert not sessions[0].in_transaction()
