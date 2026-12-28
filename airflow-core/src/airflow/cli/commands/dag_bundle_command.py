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
"""Dag bundle subcommands."""

from __future__ import annotations

import sys
import traceback
from contextlib import contextmanager
from typing import NoReturn

from airflow._shared.module_loading import import_string
from airflow.cli.simple_table import AirflowConsole
from airflow.dag_processing.bundles.base import (
    BaseDagBundle,
    DagBundlePublishCleanupError,
    DagBundlePublishFailedError,
    DagBundlePublishResult,
    DagBundlePublishUnconfirmedError,
    PublishableDagBundle,
)
from airflow.dag_processing.bundles.manager import get_configured_bundle_config
from airflow.exceptions import AirflowConfigException
from airflow.utils.cli import suppress_logs_and_warning

# Exit statuses of ``dag-bundles publish``, documented in dag-bundles.rst. 2 is left to argparse,
# which uses it for usage errors.
EXIT_PUBLISH_FAILED = 1
EXIT_PUBLISH_UNCONFIRMED = 3
EXIT_PUBLISH_CLEANUP_FAILED = 4


def _exit(args, status: int, message: str, error: BaseException | None = None) -> NoReturn:
    """Print ``message`` on stderr, after the traceback of ``error`` with ``--verbose``, and exit."""
    if args.verbose and error is not None:
        traceback.print_exception(error)
    print(message, file=sys.stderr)
    raise SystemExit(status)


@contextmanager
def _exit_on_error(args, message: str, *error_types: type[Exception]):
    """Turn an expected failure into a one-line error that exits with ``EXIT_PUBLISH_FAILED``."""
    try:
        yield
    except error_types as e:
        _exit(args, EXIT_PUBLISH_FAILED, f"{message}: {e}", e)


def _print_publish_result(result: DagBundlePublishResult, output: str) -> None:
    row = {"bundle_name": result.bundle_name, "version": result.version, **result.details}
    # No colour: FORCE_COLOR, often set in CI, would otherwise put ANSI codes into JSON output.
    console = AirflowConsole(color_system=None)
    # print_as would stringify every value and wrap the row in a list.
    if output == "json":
        console.print_as_json(row)
    elif output == "yaml":
        console.print_as_yaml(row)
    else:
        console.print_as(data=[row], output=output)


# Not wrapped in action_cli: its audit-log hook writes to the metadata database, which a
# deployment pipeline publishing from CI usually cannot reach.
@suppress_logs_and_warning
def dag_bundle_publish(args) -> None:
    """Publish a new release of a Dag bundle whose class implements ``PublishableDagBundle``."""
    name = args.bundle_name
    load_error = f"Cannot load Dag bundle {name!r}"
    # Import only the named bundle's class: the publishing host need not have the packages of
    # the other configured bundles installed.
    with _exit_on_error(args, load_error, AirflowConfigException, ImportError, ValueError):
        bundle_config = get_configured_bundle_config(name)
        bundle_class = import_string(bundle_config.classpath)
    # Checked before construction, which can fail for other bundle types, e.g. on a missing connection.
    if not (
        isinstance(bundle_class, type)
        and issubclass(bundle_class, BaseDagBundle)
        and issubclass(bundle_class, PublishableDagBundle)
    ):
        _exit(
            args,
            EXIT_PUBLISH_FAILED,
            f"Dag bundle {name!r} is configured with {bundle_config.classpath}, which is not a Dag "
            "bundle implementing PublishableDagBundle, so it cannot be published with this command.",
        )
    with _exit_on_error(args, load_error, TypeError):
        bundle = bundle_class(name=name, version=None, **bundle_config.kwargs)

    try:
        result = bundle.publish(args.source, expected_current_version=args.expected_current_version)
    except DagBundlePublishFailedError as e:
        _exit(args, EXIT_PUBLISH_FAILED, f"Failed to publish Dag bundle {name!r}: {e}", e)
    except DagBundlePublishUnconfirmedError as e:
        _exit(args, EXIT_PUBLISH_UNCONFIRMED, f"Cannot confirm publication of Dag bundle {name!r}: {e}", e)
    except DagBundlePublishCleanupError as e:
        # The release is committed: give scripts its result, as for a clean publication.
        _print_publish_result(e.result, args.output)
        _exit(args, EXIT_PUBLISH_CLEANUP_FAILED, f"Published Dag bundle {name!r}, but cleanup failed: {e}", e)
    _print_publish_result(result, args.output)
