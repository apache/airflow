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
"""The options of a local Dag run, as ``airflow run`` and a Dag file run as a script take them."""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from airflow.sdk.exceptions import LocalRunUsageError

# The options airflow run takes after the file, but --dag-id. airflow-core defines its own copies, so that
# every CLI command does not import the Task SDK; a test there keeps them the same as these.
CONF_ARGUMENT: tuple[tuple[str, ...], dict[str, Any]] = (
    ("-c", "--conf"),
    {"help": "JSON string that gets pickled into the DagRun's conf attribute"},
)

# Each as (flags, argparse keyword arguments).
RUN_ARGUMENTS: tuple[tuple[tuple[str, ...], dict[str, Any]], ...] = (
    (
        ("--debug",),
        {
            "action": "store_true",
            "help": (
                "Run every task try inside the run's process instead of a process of its own, so that a "
                "terminal debugger such as pdb reads the terminal at breakpoint()"
            ),
        },
    ),
    (
        ("--no-history",),
        {
            "dest": "keep_history",
            "action": "store_false",
            "help": (
                "Run against a database of the run's own, deleted when it ends, instead of the project's history"
            ),
        },
    ),
    (
        ("--no-retries",),
        {
            "dest": "retries",
            "action": "store_false",
            "help": "Give each task one attempt, whatever its retries say",
        },
    ),
)

# The options as run_dag_file() takes them, with its defaults: an option at its default is not given.
RUN_OPTION_DEFAULTS: dict[str, Any] = {
    "run_conf": None,
    "debug": False,
    "keep_history": True,
    "retries": True,
}

# How the command line names each option.
RUN_OPTION_FLAGS = {
    "run_conf": "--conf",
    "debug": "--debug",
    "keep_history": "--no-history",
    "retries": "--no-retries",
}


def build_run_parser(prog: str) -> argparse.ArgumentParser:
    """Return a parser for the options of a Dag file run as a script: those ``airflow run`` takes after the file."""
    parser = argparse.ArgumentParser(
        prog=prog,
        description=(
            "(Experimental) These options may change until they have stayed the same for two minor releases. "
            "Run this file's Dag in the project's local Airflow environment. The options are those of airflow "
            "run, and of the Dag's run() call."
        ),
    )
    for flags, kwargs in (CONF_ARGUMENT, *RUN_ARGUMENTS):
        parser.add_argument(*flags, **kwargs)
    return parser


def options_from_args(args: argparse.Namespace) -> dict[str, Any]:
    """Return the run_dag_file() options that parsed command-line arguments give, refusing malformed values."""
    return {
        "run_conf": parse_conf(args.conf),
        "debug": args.debug,
        "keep_history": args.keep_history,
        "retries": args.retries,
    }


def parse_conf(value: str | None) -> dict[str, Any] | None:
    """Read ``--conf``, a JSON object."""
    if value is None:
        return None
    try:
        conf = json.loads(value)
    except json.JSONDecodeError as e:
        raise LocalRunUsageError(f"--conf is not valid JSON: {e.msg}") from None
    if not isinstance(conf, dict):
        raise LocalRunUsageError("--conf must be a JSON object")
    return conf


def read_script_options(dag_file: str) -> dict[str, Any]:
    """
    Return the options given on the command line when ``dag_file`` is the script being run, and none otherwise.

    So a test, an import or a notebook that calls the Dag's run() is not affected by its own process's arguments.
    """
    if not sys.argv or Path(sys.argv[0]).resolve() != Path(dag_file).resolve():
        return {}
    args = build_run_parser(prog=Path(sys.argv[0]).name).parse_args(sys.argv[1:])
    return {
        name: value for name, value in options_from_args(args).items() if value != RUN_OPTION_DEFAULTS[name]
    }


def merge_run_options(given: Mapping[str, Any], command_line: Mapping[str, Any]) -> dict[str, Any]:
    """
    Return the run_dag_file() options from DAG.run()'s keyword arguments and the script's command line.

    Each option may come from either; one given both ways must have the same value. ``given`` holds the keyword
    arguments that differ from their defaults.
    """
    conflicts = [
        f"{RUN_OPTION_FLAGS[name]} on the command line gives {command_line[name]!r}, but run() gives "
        f"{name}={given[name]!r}"
        for name in RUN_OPTION_DEFAULTS
        if name in given and name in command_line and given[name] != command_line[name]
    ]
    if conflicts:
        raise LocalRunUsageError("; ".join(conflicts) + ". Give each in one place.")
    return {**RUN_OPTION_DEFAULTS, **given, **command_line}
