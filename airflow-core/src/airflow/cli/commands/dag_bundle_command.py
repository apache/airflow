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

from contextlib import contextmanager

from airflow._shared.module_loading import import_string
from airflow.cli.simple_table import AirflowConsole
from airflow.dag_processing.bundles.artifact_store import BundleManifestRefDurabilityError
from airflow.dag_processing.bundles.base import BaseDagBundle, PublishableDagBundle
from airflow.dag_processing.bundles.manager import get_configured_bundle_config
from airflow.dag_processing.bundles.manifest import BundleManifestError
from airflow.dag_processing.bundles.manifest_bundle import BundlePublishCleanupError
from airflow.exceptions import AirflowConfigException
from airflow.utils.cli import suppress_logs_and_warning


@contextmanager
def _exit_on_error(args, message: str, *error_types: type[Exception]):
    """Turn an expected failure into a one-line error, or keep its traceback with ``--verbose``."""
    try:
        yield
    except error_types as e:
        if args.verbose:
            raise
        raise SystemExit(f"{message}: {e}")


# Not wrapped in action_cli: its audit-log hook writes to the metadata database, which a
# deployment pipeline publishing from CI usually cannot reach.
@suppress_logs_and_warning
def dag_bundle_publish(args) -> None:
    """Publish a new release of a Dag bundle whose class implements ``PublishableDagBundle``."""
    load_error = f"Cannot load Dag bundle {args.bundle_name!r}"
    # Import only the named bundle's class: the publishing host need not have the packages of
    # the other configured bundles installed.
    with _exit_on_error(args, load_error, AirflowConfigException, ImportError, ValueError):
        bundle_config = get_configured_bundle_config(args.bundle_name)
        bundle_class = import_string(bundle_config.classpath)
    # Checked before construction, which can fail for other bundle types, e.g. on a missing connection.
    if not (
        isinstance(bundle_class, type)
        and issubclass(bundle_class, BaseDagBundle)
        and issubclass(bundle_class, PublishableDagBundle)
    ):
        raise SystemExit(
            f"Dag bundle {args.bundle_name!r} is configured with {bundle_config.classpath}, which is "
            "not a Dag bundle implementing PublishableDagBundle, so it cannot be published with this "
            "command."
        )
    with _exit_on_error(args, load_error, TypeError):
        bundle = bundle_class(name=args.bundle_name, version=None, **bundle_config.kwargs)

    # Nested so that durability and cleanup errors, also BundleManifestErrors, keep their own messages.
    with (
        _exit_on_error(
            args,
            f"Failed to publish Dag bundle {args.bundle_name!r}",
            BundleManifestError,
            OSError,
            ValueError,
        ),
        _exit_on_error(
            args,
            f"Cannot confirm publication of Dag bundle {args.bundle_name!r}",
            BundleManifestRefDurabilityError,
        ),
        _exit_on_error(
            args,
            f"Published Dag bundle {args.bundle_name!r}, but cleanup failed",
            BundlePublishCleanupError,
        ),
    ):
        result = bundle.publish(args.source, expected_current_version=args.expected_current_version)

    row = {"bundle_name": result.bundle_name, "version": result.version, **result.details}
    # No colour: FORCE_COLOR, often set in CI, would otherwise put ANSI codes into JSON output.
    console = AirflowConsole(color_system=None)
    # print_as would stringify every value and wrap the row in a list.
    if args.output == "json":
        console.print_as_json(row)
    elif args.output == "yaml":
        console.print_as_yaml(row)
    else:
        console.print_as(data=[row], output=args.output)
