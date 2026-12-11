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
"""DagProcessor command."""

from __future__ import annotations

import logging
from typing import Any

from sqlalchemy import select

from airflow.cli.commands.daemon_utils import run_command_with_daemon_option
from airflow.configuration import conf
from airflow.dag_processing.bundles.manager import (
    DagBundlesManager,
    get_configured_bundle_names,
    get_configured_bundle_team_names,
)
from airflow.dag_processing.health import check_processor_health
from airflow.dag_processing.manager import DagBundleLoadError, DagFileProcessorManager
from airflow.exceptions import AirflowConfigException
from airflow.executors.base_executor import get_execution_api_server_url
from airflow.jobs.dag_processor_job_runner import DagProcessorJobRunner
from airflow.jobs.job import Job
from airflow.models.dagbundle import DagBundleModel
from airflow.utils import cli as cli_utils
from airflow.utils.memray_utils import MemrayTraceComponents, enable_memray_trace
from airflow.utils.net import get_hostname
from airflow.utils.process_utils import set_component_mp_start_method
from airflow.utils.providers_configuration_loader import providers_configuration_loaded
from airflow.utils.session import create_session

log = logging.getLogger(__name__)


def _get_team_names(bundle_names: list[str] | None) -> list[str]:
    """
    Return the teams this Dag processor serves, sorted and de-duplicated.

    Resolve teams using the configuration available before the Job registers.

    A processor started without ``--bundle-name`` parses every configured bundle, so it serves
    every configured team. A bundle mapped to no team contributes no team, so a processor parsing
    only team-less (or unknown) bundles is not team-scoped and serves the empty list. Outside
    multi-team mode team scoping is disabled entirely, matching ``DagFileProcessorManager``.
    """
    if not conf.getboolean("core", "multi_team"):
        return []

    configured = get_configured_bundle_team_names()
    names = bundle_names or list(configured)
    return sorted({team for name in names if (team := configured.get(name)) is not None})


@enable_memray_trace(component=MemrayTraceComponents.dag_processor)
def _run_dag_processor_job(args: Any) -> None:
    # The API client owns a connection pool and must be constructed after any daemon or hot-reload fork.
    from airflow.dag_processing.api_client import DagProcessorAPIClient

    token_file = _get_execution_api_token_file()
    job = Job(bundle_names=args.bundle_name, team_names=_get_team_names(args.bundle_name))
    with DagProcessorAPIClient(
        base_url=get_execution_api_server_url(),
        token_file=token_file,
        hostname=get_hostname(),
        unixname=job.unixname,
        bundle_names=args.bundle_name or sorted(get_configured_bundle_names()),
    ) as client:
        processor = DagFileProcessorManager(
            max_runs=args.num_runs, bundle_names_to_parse=args.bundle_name, api_client=client
        )
        try:
            DagProcessorJobRunner(job=job, processor=processor).run()
        except DagBundleLoadError as error:
            raise SystemExit(str(error)) from None


def _get_execution_api_token_file() -> str:
    token_file = conf.get("dag_processor", "execution_api_token_file", fallback=None)
    if not token_file:
        raise AirflowConfigException(
            "Configure [dag_processor] execution_api_token_file with the session credential from airflow dag-processor-token"
        )
    return token_file


@providers_configuration_loaded
def dag_processor(args):
    """Start Airflow Dag Processor Job."""
    if args.check_health or args.check_ready:
        return check_processor_health(readiness=args.check_ready)
    _get_execution_api_token_file()
    if args.verbose:
        cli_utils.set_verbose_logging()
    return _start_dag_processor(args)


@cli_utils.action_cli
@providers_configuration_loaded
def dag_processor_sync_bundles(args) -> None:
    """Provision the bundle catalog from a trusted host with database access."""
    # The catalog host may run an image without the bundle classes installed for processors.
    manager = DagBundlesManager(allow_unimportable_bundles=True)
    manager.sync_bundles_to_db(deactivate_missing=not args.keep_unconfigured_bundles)
    try:
        manager.reassign_dags_with_unconfigured_bundles()
    except Exception:
        # Legacy rows also acquire their configured bundle on the next successful parse.
        log.exception("Failed to reassign Dags with unconfigured bundles")
    with create_session() as session:
        provisioned = set(session.scalars(select(DagBundleModel.name).where(DagBundleModel.active.is_(True))))
    # The sync logs and skips a new bundle whose class imports but cannot be constructed; processors then
    # refuse to start without it.
    if missing := get_configured_bundle_names() - provisioned:
        raise SystemExit(f"Could not provision Dag bundles: {', '.join(sorted(missing))}")


def _start_dag_processor(args):
    set_component_mp_start_method("dag_processor")
    if args.bundle_name:
        cli_utils.validate_dag_bundle_arg(args.bundle_name, known_bundles=get_configured_bundle_names())
    if cli_utils.should_enable_hot_reload(args):
        from airflow.cli.hot_reload import run_with_reloader

        run_with_reloader(
            lambda: _run_dag_processor_job(args),
            process_name="dag-processor",
        )
        return

    run_command_with_daemon_option(
        args=args,
        process_name="dag-processor",
        callback=lambda: _run_dag_processor_job(args),
        should_setup_logging=True,
    )
