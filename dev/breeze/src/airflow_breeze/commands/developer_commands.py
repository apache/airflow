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
import os
import platform
import re
import shlex
import shutil
import sys
import threading
from collections.abc import Callable
from pathlib import Path
from signal import SIGTERM
from time import sleep

import click

from airflow_breeze.branch_defaults import DEFAULT_AIRFLOW_CONSTRAINTS_BRANCH
from airflow_breeze.commands.ci_image_commands import build_ci_image_if_needed
from airflow_breeze.commands.common_image_options import option_use_pinned_os_deps_images
from airflow_breeze.commands.common_options import (
    argument_doc_packages,
    option_airflow_extras,
    option_all_integration,
    option_allow_pre_releases,
    option_answer,
    option_auth_manager,
    option_backend,
    option_builder,
    option_clean_airflow_installation,
    option_custom_db_url,
    option_db_reset,
    option_debug_components,
    option_debugger,
    option_docker_host,
    option_downgrade_pendulum,
    option_downgrade_sqlalchemy,
    option_dry_run,
    option_excluded_providers,
    option_force_lowest_dependencies,
    option_forward_credentials,
    option_forward_ports,
    option_github_repository,
    option_include_not_ready_providers,
    option_include_removed_providers,
    option_install_airflow_with_constraints_default_true,
    option_installation_distribution_format,
    option_keep_env_variables,
    option_max_time,
    option_mount_sources,
    option_mount_ui_dist,
    option_mysql_version,
    option_no_db_cleanup,
    option_platform_single,
    option_postgres_version,
    option_project_name,
    option_python,
    option_run_db_tests_only,
    option_sdk,
    option_skip_db_tests,
    option_standalone_dag_processor,
    option_terminal_multiplexer,
    option_tty,
    option_upgrade_boto,
    option_upgrade_sqlalchemy,
    option_use_airflow_version,
    option_use_uv,
    option_verbose,
)
from airflow_breeze.commands.common_package_installation_options import (
    option_airflow_constraints_location,
    option_airflow_constraints_mode_ci,
    option_airflow_constraints_reference,
    option_install_selected_providers,
    option_providers_constraints_location,
    option_providers_constraints_mode_ci,
    option_providers_constraints_reference,
    option_providers_skip_constraints,
    option_use_distributions_from_dist,
)
from airflow_breeze.commands.main_command import cleanup, main
from airflow_breeze.commands.testing_commands import option_test_type
from airflow_breeze.global_constants import (
    ALLOWED_CELERY_BROKERS,
    ALLOWED_CELERY_EXECUTORS,
    ALLOWED_EXECUTORS,
    ALLOWED_SDKS,
    DEFAULT_ALLOWED_EXECUTOR,
    DEFAULT_CELERY_BROKER,
    DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
    DOCS_AUTOBUILD_HOST_PORT,
    EDGE_EXECUTOR,
    FAB_AUTH_MANAGER,
    GITHUB_REPO_BRANCH_PATTERN,
    JAVA_SDK,
    MOUNT_ALL,
    START_AIRFLOW_ALLOWED_EXECUTORS,
    START_AIRFLOW_DEFAULT_ALLOWED_EXECUTOR,
    TYPESCRIPT_SDK,
    TYPESCRIPT_SDK_NODE_VERSION,
    get_java_sdk_version,
    get_ts_sdk_version,
)
from airflow_breeze.params.build_ci_params import BuildCiParams
from airflow_breeze.params.doc_build_params import DocBuildParams
from airflow_breeze.params.shell_params import ShellParams
from airflow_breeze.utils.confirm import Answer, user_confirm
from airflow_breeze.utils.console import console_print
from airflow_breeze.utils.docker_command_utils import (
    bring_compose_project_down,
    bring_compose_projects_down,
    check_docker_resources,
    enter_shell,
    execute_command_in_shell,
    find_other_worktree_projects,
    fix_ownership_using_docker,
    perform_environment_checks,
)
from airflow_breeze.utils.packages import expand_all_provider_distributions
from airflow_breeze.utils.path_utils import (
    AIRFLOW_ROOT_PATH,
    COMMON_AI_PLUGIN_PREK_HOOK,
    EDGE_PLUGIN_PREK_HOOK,
    FAB_AUTH_MANAGER_WWW_PREK_HOOK,
    PYCACHE_VOLUME_NAME,
    cleanup_python_generated_files,
    get_main_git_dir_for_worktree,
)
from airflow_breeze.utils.platforms import get_normalized_platform
from airflow_breeze.utils.reproduce_ci import SKIP_LOCAL_REPRODUCTION
from airflow_breeze.utils.run_utils import (
    assert_prek_installed,
    run_command,
    run_compile_ui_assets,
)
from airflow_breeze.utils.shared_options import get_dry_run, get_verbose, set_forced_answer

CELERY_INTEGRATION = "celery"


def is_wsl() -> bool:
    """Detect if we are running inside WSL."""
    if platform.system().lower() != "linux":
        return False
    try:
        with open("/proc/version") as f:
            version_info = f.read().lower()
            return "microsoft" in version_info or "wsl" in version_info
    except FileNotFoundError:
        return False


def _determine_constraint_branch_used(airflow_constraints_reference: str, use_airflow_version: str | None):
    """
    Determine which constraints reference to use.

    When use-airflow-version is branch or version, we derive the constraints branch from it, unless
    someone specified the constraints branch explicitly.

    :param airflow_constraints_reference: the constraint reference specified (or default)
    :param use_airflow_version: which airflow version we are installing
    :return: the actual constraints reference to use
    """
    if use_airflow_version and airflow_constraints_reference == DEFAULT_AIRFLOW_CONSTRAINTS_BRANCH:
        match_exact_version = re.match(r"^[0-9]+\.[0-9]+\.[0-9]+[0-9a-z.]*$", use_airflow_version)
        if match_exact_version:
            # If we are using an exact version, we use the constraints for that version
            console_print(f"[info]Using constraints for {use_airflow_version} - exact version specified.")
            return f"constraints-{use_airflow_version}"
        match_repo_branch = re.match(GITHUB_REPO_BRANCH_PATTERN, use_airflow_version)
        if match_repo_branch:
            branch = match_repo_branch.group(3)
            match_v_x_y_branch = re.match(r"v([0-9]+-[0-9]+)-(test|stable)", branch)
            if match_v_x_y_branch:
                branch_version = match_v_x_y_branch.group(1)
                console_print(f"[info]Using constraints for {branch_version} branch.")
                return f"constraints-{branch_version}"
            if branch == "main":
                console_print("[info]Using constraints for main branch - no specific version specified.")
                return DEFAULT_AIRFLOW_CONSTRAINTS_BRANCH
            console_print(
                f"[warning]Could not determine branch automatically from {use_airflow_version}. "
                f"using {DEFAULT_AIRFLOW_CONSTRAINTS_BRANCH} but you can specify constraints by using "
                "--airflow-constraints-reference flag in breeze command."
            )
            return DEFAULT_AIRFLOW_CONSTRAINTS_BRANCH
    return airflow_constraints_reference


class TimerThread(threading.Thread):
    def __init__(self, max_time: int):
        super().__init__(daemon=True)
        self.max_time = max_time

    def run(self):
        console_print(f"[info]Setting timer to fail after {self.max_time} s.")
        sleep(self.max_time)
        console_print(f"[error]The command took longer than {self.max_time} s. Failing!")
        os.killpg(os.getpgid(0), SIGTERM)


# !!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!
# Make sure that whatever you add here as an option is also
# Added in the "main" command in breeze.py. The min command above
# Is used for a shorthand of shell and except the extra
# Args it should have the same parameters.
# !!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!

option_celery_broker = click.option(
    "--celery-broker",
    type=click.Choice(ALLOWED_CELERY_BROKERS, case_sensitive=False),
    help="Specify the celery message broker",
    default=DEFAULT_CELERY_BROKER,
    show_default=True,
)
option_celery_flower = click.option("--celery-flower", help="Start celery flower", is_flag=True)
option_executor_shell = click.option(
    "--executor",
    type=click.Choice(ALLOWED_EXECUTORS, case_sensitive=False),
    help="Specify the executor to use with shell command.",
    default=DEFAULT_ALLOWED_EXECUTOR,
    show_default=True,
)
option_force_build = click.option(
    "--force-build", help="Force image build no matter if it is determined as needed.", is_flag=True
)
option_include_mypy_volume = click.option(
    "--include-mypy-volume",
    help="Whether to include mounting of the mypy volume (useful for debugging mypy).",
    is_flag=True,
    envvar="INCLUDE_MYPY_VOLUME",
)
option_restart = click.option(
    "--restart",
    "--remove-orphans",
    help="Restart all containers before entering shell (also removes orphan containers).",
    is_flag=True,
    envvar="RESTART",
)
option_skip_environment_initialization = click.option(
    "--skip-environment-initialization",
    help="Skip running breeze entrypoint initialization - no user output, no db checks.",
    is_flag=True,
    envvar="SKIP_ENVIRONMENT_INITIALIZATION",
)
option_skip_image_upgrade_check = click.option(
    "--skip-image-upgrade-check",
    help="Skip checking if the CI image is up to date.",
    is_flag=True,
    envvar="SKIP_IMAGE_UPGRADE_CHECK",
)
option_warn_image_upgrade_needed = click.option(
    "--warn-image-upgrade-needed",
    help="Warn when image upgrade is needed even if --skip-upgrade-check is used.",
    is_flag=True,
    envvar="WARN_IMAGE_UPGRADE_NEEDED",
)
option_install_airflow_python_client = click.option(
    "--install-airflow-python-client",
    is_flag=True,
    help="Install airflow python client packages (--distribution-format determines type) from 'dist' folder "
    "when entering breeze.",
    envvar="INSTALL_AIRFLOW_PYTHON_CLIENT",
)

option_start_api_server_with_examples = click.option(
    "--start-api-server-with-examples",
    is_flag=True,
    help="Start minimal airflow api-server with examples (for testing purposes) when entering breeze.",
    envvar="START_API_SERVER_WITH_EXAMPLES",
)

option_load_example_dags = click.option(
    "-e",
    "--load-example-dags",
    help="Enable configuration to load example DAGs when starting Airflow.",
    is_flag=True,
    envvar="LOAD_EXAMPLES",
)

option_load_default_connections = click.option(
    "-c",
    "--load-default-connections",
    help="Enable configuration to load default connections when starting Airflow.",
    is_flag=True,
    envvar="LOAD_DEFAULT_CONNECTIONS",
)


@main.command()
@click.argument("extra-args", nargs=-1, type=click.UNPROCESSED)
@click.option("--quiet", is_flag=True, envvar="QUIET", help="Suppress initialization output when starting.")
@option_tty
@click.option(
    "--verbose-commands",
    help="Show details of commands executed.",
    is_flag=True,
    envvar="VERBOSE_COMMANDS",
)
@option_install_airflow_python_client
@option_start_api_server_with_examples
@option_airflow_constraints_location
@option_airflow_constraints_mode_ci
@option_airflow_constraints_reference
@option_airflow_extras
@option_answer
@option_auth_manager
@option_backend
@option_custom_db_url
@option_builder
@option_celery_broker
@option_celery_flower
@option_clean_airflow_installation
@option_db_reset
@option_docker_host
@option_downgrade_sqlalchemy
@option_downgrade_pendulum
@option_dry_run
@option_executor_shell
@option_excluded_providers
@option_force_build
@option_force_lowest_dependencies
@option_forward_credentials
@option_github_repository
@option_include_mypy_volume
@option_install_airflow_with_constraints_default_true
@option_install_selected_providers
@option_installation_distribution_format
@option_load_example_dags
@option_load_default_connections
@option_all_integration
@option_keep_env_variables
@option_max_time
@option_mount_sources
@option_mount_ui_dist
@option_mysql_version
@option_no_db_cleanup
@option_platform_single
@option_postgres_version
@option_project_name
@option_providers_constraints_location
@option_providers_constraints_mode_ci
@option_providers_constraints_reference
@option_providers_skip_constraints
@option_python
@option_restart
@option_run_db_tests_only
@option_skip_db_tests
@option_skip_environment_initialization
@option_skip_image_upgrade_check
@option_test_type
@option_warn_image_upgrade_needed
@option_standalone_dag_processor
@option_upgrade_boto
@option_upgrade_sqlalchemy
@option_use_airflow_version
@option_use_pinned_os_deps_images
@option_allow_pre_releases
@option_use_distributions_from_dist
@option_use_uv
@option_verbose
def shell(
    airflow_constraints_location: str,
    airflow_constraints_mode: str,
    airflow_constraints_reference: str,
    airflow_extras: str,
    auth_manager: str,
    backend: str,
    builder: str,
    celery_broker: str,
    celery_flower: bool,
    clean_airflow_installation: bool,
    custom_db_url: str | None,
    db_reset: bool,
    downgrade_sqlalchemy: bool,
    downgrade_pendulum: bool,
    docker_host: str | None,
    executor: str,
    extra_args: tuple,
    excluded_providers: str,
    force_build: bool,
    force_lowest_dependencies: bool,
    forward_credentials: bool,
    github_repository: str,
    include_mypy_volume: bool,
    install_selected_providers: str,
    install_airflow_with_constraints: bool,
    install_airflow_python_client: bool,
    integration: tuple[str, ...],
    keep_env_variables: bool,
    load_example_dags: bool,
    load_default_connections: bool,
    max_time: int | None,
    mount_sources: str,
    mount_ui_dist: bool,
    mysql_version: str,
    no_db_cleanup: bool,
    distribution_format: str,
    platform: str | None,
    postgres_version: str,
    project_name: str,
    providers_constraints_location: str,
    providers_constraints_mode: str,
    providers_constraints_reference: str,
    providers_skip_constraints: bool,
    python: str,
    quiet: bool,
    restart: bool,
    run_db_tests_only: bool,
    skip_environment_initialization: bool,
    skip_db_tests: bool,
    skip_image_upgrade_check: bool,
    standalone_dag_processor: bool,
    start_api_server_with_examples: bool,
    test_type: str | None,
    tty: str,
    upgrade_boto: bool,
    upgrade_sqlalchemy: bool,
    use_airflow_version: str | None,
    use_pinned_os_deps_images: bool,
    allow_pre_releases: bool,
    use_distributions_from_dist: bool,
    use_uv: bool,
    verbose_commands: bool,
    warn_image_upgrade_needed: bool,
):
    """Enter breeze environment. this is the default command use when no other is selected."""
    if get_verbose() or get_dry_run() and not quiet:
        console_print("\n[success]Welcome to breeze.py[/]\n")
        console_print(f"\n[success]Root of Airflow Sources = {AIRFLOW_ROOT_PATH}[/]\n")
    if max_time:
        TimerThread(max_time=max_time).start()
        set_forced_answer("yes")
    airflow_constraints_reference = _determine_constraint_branch_used(
        airflow_constraints_reference, use_airflow_version
    )
    platform = get_normalized_platform(platform)
    shell_params = ShellParams(
        airflow_constraints_location=airflow_constraints_location,
        airflow_constraints_mode=airflow_constraints_mode,
        airflow_constraints_reference=airflow_constraints_reference,
        airflow_extras=airflow_extras,
        allow_pre_releases=allow_pre_releases,
        auth_manager=auth_manager,
        backend=backend,
        builder=builder,
        celery_broker=celery_broker,
        celery_flower=celery_flower,
        clean_airflow_installation=clean_airflow_installation,
        custom_db_url=custom_db_url or "",
        db_reset=db_reset,
        downgrade_sqlalchemy=downgrade_sqlalchemy,
        downgrade_pendulum=downgrade_pendulum,
        docker_host=docker_host,
        excluded_providers=excluded_providers,
        executor=executor,
        extra_args=extra_args if not max_time else ["exit"],
        force_build=force_build,
        force_lowest_dependencies=force_lowest_dependencies,
        forward_credentials=forward_credentials,
        github_repository=github_repository,
        include_mypy_volume=include_mypy_volume,
        include_pycache_volume=True,
        install_airflow_with_constraints=install_airflow_with_constraints,
        install_airflow_python_client=install_airflow_python_client,
        install_selected_providers=install_selected_providers,
        integration=integration,
        keep_env_variables=keep_env_variables,
        load_example_dags=load_example_dags,
        load_default_connections=load_default_connections,
        mount_sources=mount_sources,
        mount_ui_dist=mount_ui_dist,
        mysql_version=mysql_version,
        no_db_cleanup=no_db_cleanup,
        distribution_format=distribution_format,
        platform=platform,
        postgres_version=postgres_version,
        project_name=project_name,
        providers_constraints_location=providers_constraints_location,
        providers_constraints_mode=providers_constraints_mode,
        providers_constraints_reference=providers_constraints_reference,
        providers_skip_constraints=providers_skip_constraints,
        python=python,
        quiet=quiet,
        restart=restart,
        run_db_tests_only=run_db_tests_only,
        skip_db_tests=skip_db_tests,
        skip_image_upgrade_check=skip_image_upgrade_check,
        skip_environment_initialization=skip_environment_initialization,
        standalone_dag_processor=standalone_dag_processor,
        start_api_server_with_examples=start_api_server_with_examples,
        test_type=test_type,
        tty=tty,
        upgrade_boto=upgrade_boto,
        upgrade_sqlalchemy=upgrade_sqlalchemy,
        use_airflow_version=use_airflow_version,
        use_pinned_os_deps_images=use_pinned_os_deps_images,
        use_distributions_from_dist=use_distributions_from_dist,
        use_uv=use_uv,
        verbose_commands=verbose_commands,
        warn_image_upgrade_needed=warn_image_upgrade_needed,
    )
    perform_environment_checks(quiet=shell_params.quiet)
    build_ci_image_if_needed(command_params=shell_params)
    result = enter_shell(shell_params=shell_params)
    fix_ownership_using_docker()
    sys.exit(result.returncode)


option_executor_start_airflow = click.option(
    "--executor",
    type=click.Choice(START_AIRFLOW_ALLOWED_EXECUTORS, case_sensitive=False),
    help="Specify the executor to use with start-airflow (defaults to LocalExecutor "
    "or CeleryExecutor depending on the integration used).",
)


@main.command(name="start-airflow")
@click.option(
    "--skip-assets-compilation",
    help="Skips compilation of assets when starting airflow even if the content of www changed "
    "(mutually exclusive with --dev-mode).",
    is_flag=True,
    envvar="SKIP_ASSETS_COMPILATION",
)
@click.option(
    "--dev-mode",
    help="Starts api-server in dev mode (assets are always recompiled in this case when starting) "
    "(mutually exclusive with --skip-assets-compilation and --use-airflow-version).",
    is_flag=True,
)
@click.option(
    "--create-all-roles",
    help="Creates all user roles for testing with FabAuthManager (viewer, user, op, admin). "
    "SimpleAuthManager always has all roles available.",
    is_flag=True,
)
@click.argument("extra-args", nargs=-1, type=click.UNPROCESSED)
@option_airflow_constraints_location
@option_airflow_constraints_mode_ci
@option_airflow_constraints_reference
@option_airflow_extras
@option_auth_manager
@option_answer
@option_backend
@option_custom_db_url
@option_builder
@option_clean_airflow_installation
@option_celery_broker
@option_celery_flower
@option_db_reset
@option_debug_components
@option_debugger
@option_docker_host
@option_dry_run
@option_executor_start_airflow
@option_force_build
@option_forward_credentials
@option_github_repository
@option_installation_distribution_format
@option_install_selected_providers
@option_install_airflow_with_constraints_default_true
@option_all_integration
@option_load_default_connections
@option_load_example_dags
@option_mount_sources
@option_mount_ui_dist
@option_mysql_version
@option_platform_single
@option_postgres_version
@option_project_name
@option_providers_constraints_location
@option_providers_constraints_mode_ci
@option_providers_constraints_reference
@option_providers_skip_constraints
@option_python
@option_restart
@option_standalone_dag_processor
@option_terminal_multiplexer
@option_use_uv
@option_use_airflow_version
@option_allow_pre_releases
@option_use_distributions_from_dist
@option_verbose
def start_airflow(
    airflow_constraints_mode: str,
    airflow_constraints_location: str,
    airflow_constraints_reference: str,
    airflow_extras: str,
    install_airflow_with_constraints: bool,
    allow_pre_releases: bool,
    auth_manager: str,
    backend: str,
    builder: str,
    celery_broker: str,
    celery_flower: bool,
    clean_airflow_installation: bool,
    custom_db_url: str | None,
    db_reset: bool,
    debug_components: tuple[str, ...],
    debugger: str,
    dev_mode: bool,
    create_all_roles: bool,
    docker_host: str | None,
    executor: str | None,
    extra_args: tuple,
    force_build: bool,
    forward_credentials: bool,
    github_repository: str,
    integration: tuple[str, ...],
    install_selected_providers: str,
    load_default_connections: bool,
    load_example_dags: bool,
    mount_sources: str,
    mount_ui_dist: bool,
    mysql_version: str,
    distribution_format: str,
    platform: str | None,
    postgres_version: str,
    project_name: str,
    providers_constraints_location: str,
    providers_constraints_mode: str,
    providers_constraints_reference: str,
    providers_skip_constraints: bool,
    python: str,
    restart: bool,
    skip_assets_compilation: bool,
    standalone_dag_processor: bool,
    terminal_multiplexer: str,
    use_airflow_version: str | None,
    use_distributions_from_dist: bool,
    use_uv: bool,
):
    """
    Enter breeze environment and starts all Airflow components in terminal multiplexer session.
    Compile assets if contents of www directory changed.
    """
    if dev_mode and skip_assets_compilation:
        console_print("[warning]You cannot skip asset compilation in dev mode! Assets will be compiled!")
        skip_assets_compilation = True

    if dev_mode and use_airflow_version:
        console_print(
            "[error]You cannot set Airflow version in dev mode! Consider switching to the respective "
            "version branch if you need to use --dev-mode on a different Airflow version! \nExiting!!"
        )

        sys.exit(1)

    # Automatically enable file polling for hot reloading under WSL
    if dev_mode and is_wsl():
        os.environ["CHOKIDAR_USEPOLLING"] = "true"
        console_print(
            "[info]Detected WSL environment. Automatically enabled CHOKIDAR_USEPOLLING for hot reloading."
        )

    perform_environment_checks(quiet=False)
    if use_airflow_version is None and not skip_assets_compilation:
        assert_prek_installed()
        # Compile provider assets if needed
        additional_assets = [COMMON_AI_PLUGIN_PREK_HOOK]
        if executor and EDGE_EXECUTOR in executor:
            additional_assets.append(EDGE_PLUGIN_PREK_HOOK)
        if auth_manager == FAB_AUTH_MANAGER:
            additional_assets.append(FAB_AUTH_MANAGER_WWW_PREK_HOOK)
        # Now with the /ui project, lets only do a static build of /www and focus on the /ui
        run_compile_ui_assets(
            dev=dev_mode, run_in_background=True, force_clean=False, additional_ui_hooks=additional_assets
        )
    airflow_constraints_reference = _determine_constraint_branch_used(
        airflow_constraints_reference, use_airflow_version
    )

    if not executor:
        if CELERY_INTEGRATION in integration:
            # Default to a celery executor if that's the integration being used
            executor = ALLOWED_CELERY_EXECUTORS[0]
        else:
            # Otherwise default to LocalExecutor
            executor = START_AIRFLOW_DEFAULT_ALLOWED_EXECUTOR

    console_print(f"[info]Airflow will be using: {executor} to execute the tasks.")

    platform = get_normalized_platform(platform)
    shell_params = ShellParams(
        airflow_constraints_location=airflow_constraints_location,
        airflow_constraints_mode=airflow_constraints_mode,
        airflow_constraints_reference=airflow_constraints_reference,
        airflow_extras=airflow_extras,
        allow_pre_releases=allow_pre_releases,
        auth_manager=auth_manager,
        backend=backend,
        builder=builder,
        celery_broker=celery_broker,
        celery_flower=celery_flower,
        clean_airflow_installation=clean_airflow_installation,
        custom_db_url=custom_db_url or "",
        debug_components=debug_components,
        debugger=debugger,
        db_reset=db_reset,
        dev_mode=dev_mode,
        create_all_roles=create_all_roles,
        docker_host=docker_host,
        executor=executor,
        extra_args=extra_args,
        force_build=force_build,
        forward_credentials=forward_credentials,
        github_repository=github_repository,
        include_pycache_volume=True,
        integration=integration,
        install_selected_providers=install_selected_providers,
        install_airflow_with_constraints=install_airflow_with_constraints,
        load_default_connections=load_default_connections,
        load_example_dags=load_example_dags,
        mount_sources=mount_sources,
        mount_ui_dist=mount_ui_dist,
        mysql_version=mysql_version,
        distribution_format=distribution_format,
        platform=platform,
        postgres_version=postgres_version,
        project_name=project_name,
        providers_constraints_location=providers_constraints_location,
        providers_constraints_mode=providers_constraints_mode,
        providers_constraints_reference=providers_constraints_reference,
        providers_skip_constraints=providers_skip_constraints,
        python=python,
        restart=restart,
        skip_assets_compilation=skip_assets_compilation,
        standalone_dag_processor=standalone_dag_processor,
        start_airflow=True,
        terminal_multiplexer=terminal_multiplexer,
        use_airflow_version=use_airflow_version,
        use_distributions_from_dist=use_distributions_from_dist,
        use_uv=use_uv,
    )
    build_ci_image_if_needed(command_params=shell_params)
    result = enter_shell(shell_params=shell_params)
    fix_ownership_using_docker()
    if CELERY_INTEGRATION in integration and executor not in ALLOWED_CELERY_EXECUTORS:
        console_print(
            "[warning]A non-Celery executor was used with start-airflow in combination with the Celery "
            "integration, this will lead to some processes failing to start (e.g.  celery worker)\n"
        )

    sys.exit(result.returncode)


def _stage_sdk_docs(*, generated_path: Path, package_name: str, src: Path, version: str) -> None:
    """Stage a natively-built SDK doc tree for the publish pipeline.

    The destination is replaced rather than merged: the SDK doc generators name pages
    after the symbols they document, so a renamed or deleted export would otherwise
    leave an orphaned page behind from an earlier build and publish it.

    The ``stable.txt`` written alongside makes ``breeze release-management publish-docs``
    treat the package as versioned and place it at ``docs-archive/{package_name}/{version}/``.
    """
    package_dir = generated_path / "_build" / "docs" / package_name
    dst = package_dir / "stable"
    console_print(f"[info]Staging {package_name} docs: {src} -> {dst}")
    shutil.rmtree(dst, ignore_errors=True)
    shutil.copytree(src, dst)
    (package_dir / "stable.txt").write_text(version + "\n")
    console_print(f"[success]{package_name} docs staged at {dst}  (version: {version})")


def _build_java_sdk_docs(generated_path: Path) -> int:
    """Run Dokka for the Java SDK and stage its output for the publish pipeline.

    Runs ``./gradlew :sdk:dokkaGeneratePublicationHtml`` inside a container of
    ``eclipse-temurin:11-jdk`` so no local JDK installation is required. The
    resulting HTML tree is placed at::

        generated/_build/docs/java-sdk/stable/

    and a ``stable.txt`` file (containing the Java SDK version from
    ``java-sdk/gradle.properties``) is written alongside it so that
    ``breeze release-management publish-docs`` places the docs at
    ``docs-archive/java-sdk/{version}/``.
    """
    java_sdk_root = AIRFLOW_ROOT_PATH / "java-sdk"
    console_print("[info]Building Java SDK Javadoc with Dokka (eclipse-temurin:11-jdk)...")
    result = run_command(
        [
            "docker",
            "run",
            "--rm",
            "--user",
            f"{os.getuid()}:{os.getgid()}",
            # Persist the Gradle wrapper distribution and dependency cache between runs.
            "-e",
            "GRADLE_USER_HOME=/repo/java-sdk/.gradle",
            "-v",
            f"{AIRFLOW_ROOT_PATH}:/repo",
            "-w",
            "/repo/java-sdk",
            "eclipse-temurin:11-jdk",
            "./gradlew",
            ":sdk:dokkaGeneratePublicationHtml",
            "--no-daemon",
        ],
        check=False,
    )
    if result.returncode != 0:
        console_print("[error]Dokka build failed.")
        return result.returncode

    _stage_sdk_docs(
        generated_path=generated_path,
        package_name="java-sdk",
        src=java_sdk_root / "sdk" / "build" / "dokka" / "html",
        version=get_java_sdk_version(),
    )
    return 0


def _build_ts_sdk_docs(generated_path: Path) -> int:
    """Run TypeDoc for the TypeScript SDK and stage its output for the publish pipeline.

    Runs the docs toolchain pinned in ``ts-sdk/docs/package.json`` inside a
    ``node:{TYPESCRIPT_SDK_NODE_VERSION}`` container so no local Node installation is
    required. The resulting HTML tree is placed at::

        generated/_build/docs/ts-sdk/stable/

    and a ``stable.txt`` file (containing the version from ``ts-sdk/package.json``) is
    written alongside it so that ``breeze release-management publish-docs`` places the
    docs at ``docs-archive/ts-sdk/{version}/``.
    """
    ts_sdk_docs_root = AIRFLOW_ROOT_PATH / "ts-sdk" / "docs"
    console_print(
        f"[info]Building TypeScript SDK API reference with TypeDoc (node:{TYPESCRIPT_SDK_NODE_VERSION})..."
    )
    result = run_command(
        [
            "docker",
            "run",
            "--rm",
            "--user",
            f"{os.getuid()}:{os.getgid()}",
            # npm needs a writable HOME for its cache; /repo is bind-mounted and writable.
            "-e",
            "HOME=/repo/ts-sdk/docs/.npm-home",
            "-v",
            f"{AIRFLOW_ROOT_PATH}:/repo",
            "-w",
            "/repo/ts-sdk/docs",
            f"node:{TYPESCRIPT_SDK_NODE_VERSION}-bookworm-slim",
            "sh",
            "-c",
            # `npm ci` keeps the lock file authoritative; `npm test` covers the postbuild
            # checks; `npm run build` strips the ASF header from the landing page, runs
            # TypeDoc, then checks the generated HTML is publishable.
            "npm ci --no-audit --no-fund && npm test && npm run build",
        ],
        check=False,
    )
    if result.returncode != 0:
        console_print("[error]TypeScript SDK docs build failed.")
        return result.returncode

    _stage_sdk_docs(
        generated_path=generated_path,
        package_name="ts-sdk",
        src=ts_sdk_docs_root / "_build" / "html",
        version=get_ts_sdk_version(),
    )
    return 0


# Language SDKs whose API reference is produced by the language's own toolchain rather
# than Sphinx. Keep in sync with ALLOWED_SDKS.
SDK_DOCS_BUILDERS: dict[str, Callable[..., int]] = {
    JAVA_SDK: _build_java_sdk_docs,
    TYPESCRIPT_SDK: _build_ts_sdk_docs,
}


def _build_python_docs(
    *,
    generated_path: Path,
    builder: str,
    clean_build: bool,
    clean_inventory_cache: bool,
    refresh_airflow_inventories: bool,
    fail_on_missing_third_party_inventories: bool,
    github_repository: str,
    include_not_ready_providers: bool,
    include_removed_providers: bool,
    include_commits: bool,
    one_pass_only: bool,
    autobuild: bool,
    package_filter: tuple[str, ...],
    distributions_list: str,
    doc_packages: tuple[str, ...],
    sphinx_airflow_theme_path: str,
):
    # Docs are always built on the default Python. The Sphinx configuration mocks third-party
    # modules, and what that mocking does depends on the interpreter - on 3.12 functools copies
    # __type_params__, for which a mock returns another mock rather than a tuple, so providers
    # decorating methods with functools.wraps over a mocked callable fail to import. Letting a
    # caller pick the interpreter here silently changes what the docs build can document.
    build_params = BuildCiParams(
        github_repository=github_repository,
        python=DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
        builder=builder,
    )
    build_ci_image_if_needed(command_params=build_params)
    if clean_build:
        directories_to_clean = ["_build", "_doctrees", "apis"]
    else:
        directories_to_clean = ["apis"]
    for dir_name in directories_to_clean:
        console_print("Removing all generated dirs.")
        for directory in generated_path.rglob(dir_name):
            console_print(f"[info]Removing {directory}")
            shutil.rmtree(directory, ignore_errors=True)
    if clean_inventory_cache:
        inventory_cache_dir = generated_path / "_inventory_cache"
        if inventory_cache_dir.exists():
            console_print(f"[info]Removing inventory cache: {inventory_cache_dir}")
            shutil.rmtree(inventory_cache_dir, ignore_errors=True)
    if refresh_airflow_inventories and not clean_build:
        console_print("Removing airflow inventories.")
        package_globs = ["helm-chart", "docker-stack", "apache-airflow*"]
        for package_glob in package_globs:
            for directory in (generated_path / "_inventory_cache").rglob(package_glob):
                console_print(f"[info]Removing {directory}")
                shutil.rmtree(directory, ignore_errors=True)

    docs_list_as_tuple: tuple[str, ...] = ()
    if distributions_list and len(distributions_list):
        console_print(f"\n[info]Populating provider list from DISTRIBUTIONS_LIST env as {distributions_list}")
        docs_list_as_tuple = tuple(distributions_list.split(" "))
    if doc_packages and docs_list_as_tuple:
        console_print(
            f"[warning]Both package arguments and --distributions-list / DISTRIBUTIONS_LIST passed. "
            f"Overriding to {docs_list_as_tuple}"
        )
    doc_packages = docs_list_as_tuple or doc_packages
    doc_builder = DocBuildParams(
        package_filter=package_filter,
        autobuild=autobuild,
        one_pass_only=one_pass_only,
        include_commits=include_commits,
        fail_on_missing_third_party_inventories=fail_on_missing_third_party_inventories,
        clean_inventory_cache=clean_inventory_cache,
        short_doc_packages=expand_all_provider_distributions(
            short_doc_packages=doc_packages,
            include_removed=include_removed_providers,
            include_not_ready=include_not_ready_providers,
        ),
    )
    cmd = "/opt/airflow/scripts/in_container/run_docs_build.sh " + " ".join(
        shlex.quote(arg) for arg in doc_builder.args_doc_builder
    )
    shell_params = ShellParams(
        github_repository=github_repository,
        python=DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
        mount_sources=MOUNT_ALL,
        sphinx_airflow_theme_path=sphinx_airflow_theme_path,
        forward_docs_autobuild_port=autobuild,
    )
    if autobuild:
        console_print(
            f"Docs will be served at http://localhost:{DOCS_AUTOBUILD_HOST_PORT} "
            "(rebuilds when docs or the mounted sphinx_airflow_theme change)"
        )
    result = execute_command_in_shell(shell_params, project_name="breeze-docs", command=cmd)
    fix_ownership_using_docker()
    sphinx_returncode = result.returncode
    if sphinx_returncode == 0 and not autobuild:
        console_print(
            "Run ./docs/start_doc_server.sh for a lighter resource option and view "
            "the built docs at http://localhost:8000"
        )
    return sphinx_returncode


def _validate_sphinx_airflow_theme_path(ctx: click.Context, param: click.Parameter, value: str | None):
    if value and not Path(value, "sphinx_airflow_theme/static/_gen").is_dir():
        raise click.BadParameter(
            f"{value} has no sphinx_airflow_theme/static/_gen. It must be the `sphinx_airflow_theme` "
            "sub-folder of an airflow-site checkout (not the repository root), "
            "after `./site.sh build-landing-pages && ./site.sh prepare-theme`."
        )
    return value


@main.command(name="build-docs")
@option_builder
@click.option(
    "--clean-build",
    is_flag=True,
    help="Cleans the build directory before building the documentation. "
    "Does not delete inventory cache (use --clean-inventory-cache for that).",
)
@click.option(
    "--clean-inventory-cache",
    is_flag=True,
    help="Cleans the inventory cache before fetching inventories.",
)
@click.option(
    "--refresh-airflow-inventories",
    is_flag=True,
    help="When set, only airflow package inventories will be refreshed, regardless "
    "if they are already downloaded. With `--clean-build` - everything is cleaned.",
)
@click.option(
    "--fail-on-missing-third-party-inventories",
    is_flag=True,
    help="Fail the build if any third-party inventory cannot be downloaded. "
    "By default, missing third-party inventories are warned about but do not fail the build.",
)
@click.option(
    "--include-commits", help="Include commits in the documentation.", is_flag=True, envvar="INCLUDE_COMMITS"
)
@option_dry_run
@option_github_repository
@option_include_not_ready_providers
@option_include_removed_providers
@click.option(
    "--autobuild",
    help="Build documentation and start a server that rebuilds and refreshes docs when files change.",
    is_flag=True,
)
@click.option(
    "--one-pass-only",
    help="Builds documentation in one pass only. This is useful for debugging sphinx errors.",
    is_flag=True,
)
@click.option(
    "--package-filter",
    help="Filter(s) to use more than one can be specified. You can use glob pattern matching the "
    "full package name, for example `apache-airflow-providers-*`. Useful when you want to select"
    "several similarly named packages together.",
    type=str,
    multiple=True,
)
@click.option(
    "--distributions-list",
    envvar="DISTRIBUTIONS_LIST",
    type=str,
    help="Optional, contains space separated list of package ids that are processed for documentation "
    "building, and document publishing. It is an easier alternative to adding individual packages as"
    " arguments to every command. This overrides the packages passed as arguments.",
)
@option_sdk
@click.option(
    "--sdk-docs-only",
    is_flag=True,
    help="Only build SDK docs. Requires at least one --sdk value to be useful.",
)
@click.option(
    "--sphinx-airflow-theme-path",
    type=click.Path(exists=True, file_okay=False, resolve_path=True),
    callback=_validate_sphinx_airflow_theme_path,
    help="Build the docs with the `sphinx_airflow_theme` sub-folder of an airflow-site checkout "
    "(e.g. `../airflow-site/sphinx_airflow_theme`, not the repository root), after "
    "`./site.sh build-landing-pages && ./site.sh prepare-theme`, instead of the published theme.",
)
@option_verbose
@option_answer
@argument_doc_packages
def build_docs(
    builder: str,
    clean_build: bool,
    clean_inventory_cache: bool,
    refresh_airflow_inventories: bool,
    fail_on_missing_third_party_inventories: bool,
    github_repository: str,
    include_not_ready_providers: bool,
    include_removed_providers: bool,
    include_commits: bool,
    autobuild: bool,
    one_pass_only: bool,
    package_filter: tuple[str, ...],
    distributions_list: str,
    sdk: tuple[str, ...],
    sdk_docs_only: bool,
    sphinx_airflow_theme_path: str | None,
    doc_packages: tuple[str, ...],
):
    """
    Build documents.
    """
    if sdk_docs_only and sphinx_airflow_theme_path:
        raise click.UsageError(
            "--sphinx-airflow-theme-path cannot be used with --sdk-docs-only: "
            "the SDK docs do not use the Sphinx theme."
        )
    perform_environment_checks()
    fix_ownership_using_docker()
    cleanup_python_generated_files()
    generated_path = AIRFLOW_ROOT_PATH / "generated"

    returncode = 0
    if not sdk_docs_only:
        returncode = _build_python_docs(
            generated_path=generated_path,
            builder=builder,
            clean_build=clean_build,
            clean_inventory_cache=clean_inventory_cache,
            refresh_airflow_inventories=refresh_airflow_inventories,
            fail_on_missing_third_party_inventories=fail_on_missing_third_party_inventories,
            github_repository=github_repository,
            include_not_ready_providers=include_not_ready_providers,
            include_removed_providers=include_removed_providers,
            include_commits=include_commits,
            one_pass_only=one_pass_only,
            autobuild=autobuild,
            package_filter=package_filter,
            distributions_list=distributions_list,
            doc_packages=doc_packages,
            sphinx_airflow_theme_path=sphinx_airflow_theme_path or "",
        )
    # Every requested SDK is built even if an earlier one failed, so a single run reports
    # all the broken toolchains rather than only the first.
    for sdk_name in ALLOWED_SDKS:
        if sdk_name in sdk:
            sdk_returncode = SDK_DOCS_BUILDERS[sdk_name](generated_path=generated_path)
            returncode = returncode or sdk_returncode

    sys.exit(returncode)


@main.command(
    name="down",
    help=(
        "Stop Breeze projects with no worktree, in this checkout, or belonging to deleted worktrees. "
        "Removes containers, networks and volumes, except the build cache volume. "
        "Local files and images are not changed. "
        "Use --all-worktrees to include other checkouts, or --project-name for one exact project."
    ),
)
@click.option(
    "-p",
    "--preserve-volumes",
    help="Keep all volumes, including those belonging to deleted worktrees.",
    is_flag=True,
)
@click.option(
    "-c",
    "--cleanup-mypy-cache",
    help="Additionally cleanup MyPy cache.",
    is_flag=True,
)
@click.option(
    "--cleanup-pycache",
    help="Additionally cleanup the Python bytecode cache volume used by Breeze shells.",
    is_flag=True,
)
@click.option(
    "-b",
    "--cleanup-build-cache",
    help="Also remove the build (pip/uv) cache volumes of the projects being brought down "
    "(this checkout unless --all-worktrees or --project-name is used).",
    is_flag=True,
)
@click.option(
    "--all-worktrees",
    help=(
        "Remove Breeze-owned resources across all checkouts, including leftover volumes. "
        "Unrelated Docker projects are left alone."
    ),
    is_flag=True,
)
@click.option(
    "--project-name",
    help=("Restrict removal to this exact Compose project, without cleaning up other stale worktrees."),
    default=None,
)
@option_verbose
@option_dry_run
def down(
    preserve_volumes: bool,
    cleanup_mypy_cache: bool,
    cleanup_pycache: bool,
    cleanup_build_cache: bool,
    all_worktrees: bool,
    project_name: str | None,
):
    if all_worktrees and project_name:
        raise click.UsageError("--all-worktrees and --project-name cannot be used together.")
    perform_environment_checks(cleanup_stale_worktrees=False)
    # Resources keep this worktree's label when isolation is disabled later, so select them either way.
    current_worktree = str(AIRFLOW_ROOT_PATH.resolve()) if get_main_git_dir_for_worktree() else ""
    brought_down = bring_compose_projects_down(
        preserve_volumes=preserve_volumes,
        cleanup_build_cache=cleanup_build_cache,
        all_worktrees=all_worktrees,
        only_project=project_name,
        current_worktree=current_worktree,
    )
    if brought_down:
        action = "Would remove" if get_dry_run() else "Removed"
        console_print(
            f"[success]{action} resources from {len(brought_down)} compose project(s): {brought_down}[/]"
        )
    else:
        console_print("[info]No matching Docker resources to remove.[/]")
    if not all_worktrees and not project_name:
        other_worktrees = find_other_worktree_projects(current_worktree)
        if other_worktrees:
            console_print("[warning]Other worktrees still have Breeze containers or volumes:[/]")
            for other_worktree, projects in other_worktrees.items():
                console_print(f"[warning]  {other_worktree}: {', '.join(projects)}[/]")
            console_print(
                "[warning]Run `breeze down` in those worktrees, or `breeze down --all-worktrees` "
                "to remove them all.[/]"
            )
    if cleanup_mypy_cache:
        command_to_execute = ["docker", "volume", "rm", "--force", "mypy-cache-volume"]
        run_command(command_to_execute)
        local_mypy_cache = AIRFLOW_ROOT_PATH / ".mypy_cache"
        if local_mypy_cache.exists():
            console_print(f"\n[info]Removing local mypy cache: {local_mypy_cache}\n")
            shutil.rmtree(local_mypy_cache)
        for subdir in ("mypy-venvs", "mypy-caches"):
            hook_dir = AIRFLOW_ROOT_PATH / ".build" / subdir
            if hook_dir.exists():
                console_print(f"\n[info]Removing dedicated mypy {subdir}: {hook_dir}\n")
                shutil.rmtree(hook_dir)
    if cleanup_pycache:
        run_command(["docker", "volume", "rm", "--force", PYCACHE_VOLUME_NAME])


@main.command(name="exec", help="Opens a shell in the running airflow container, or runs a command in it.")
@option_project_name
@option_verbose
@option_dry_run
@click.argument("exec_args", nargs=-1, type=click.UNPROCESSED)
@click.pass_context
def exec(ctx: click.Context, exec_args: tuple, project_name: str):
    ctx.meta[SKIP_LOCAL_REPRODUCTION] = True
    docker_exec_flag = "-it" if sys.stdin.isatty() and sys.stdout.isatty() else "-i"
    with contextlib.redirect_stdout(sys.stderr):
        perform_environment_checks()
        container_id = find_airflow_container(project_name)
        if not container_id:
            console_print(f"[error]No airflow container is running in the {project_name} compose project[/]")
            sys.exit(1)
        process = run_command(
            [
                "docker",
                "exec",
                docker_exec_flag,
                container_id,
                "/opt/airflow/scripts/docker/entrypoint_exec.sh",
                *exec_args,
            ],
            check=False,
        )
    sys.exit(process.returncode)


def stop_exec_on_error(returncode: int):
    console_print("\n[error]ERROR in finding the airflow docker-compose process id[/]\n")
    sys.exit(returncode)


def find_airflow_container(project_name: str) -> str | None:
    shell_params = ShellParams(project_name=project_name)
    cmd = [
        "docker",
        "compose",
        "--project-name",
        shell_params.project_name,
        "ps",
        "--all",
        "--quiet",
        "--filter",
        "status=running",
        "airflow",
    ]
    docker_compose_ps_command = run_command(
        cmd, text=True, capture_output=True, check=False, env=shell_params.env_variables_for_docker_commands
    )
    if get_dry_run():
        return "CONTAINER_ID"
    if docker_compose_ps_command.returncode != 0:
        if get_verbose():
            console_print(docker_compose_ps_command.stdout)
            console_print(docker_compose_ps_command.stderr)
        stop_exec_on_error(docker_compose_ps_command.returncode)
        return None

    container_ids = docker_compose_ps_command.stdout.split()
    return container_ids[-1] if container_ids else None


@main.command(
    name="generate-migration-file", help="Autogenerate the alembic migration file for the ORM changes."
)
@option_builder
@option_github_repository
@click.option(
    "-m",
    "--message",
    help="Message to use for the migration",
    default="Empty message",
    show_default=True,
)
def autogenerate(
    builder: str,
    github_repository: str,
    message: str,
):
    """Autogenerate the alembic migration file."""
    perform_environment_checks()
    fix_ownership_using_docker()
    build_params = BuildCiParams(
        github_repository=github_repository, python=DEFAULT_PYTHON_MAJOR_MINOR_VERSION, builder=builder
    )
    build_ci_image_if_needed(command_params=build_params)
    shell_params = ShellParams(
        github_repository=github_repository,
        python=DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
    )
    cmd = f"/opt/airflow/scripts/in_container/run_generate_migration.sh '{message}'"
    execute_command_in_shell(shell_params, project_name="breeze-db", command=cmd)
    fix_ownership_using_docker()


@main.command(name="doctor", help="Auto-healing of breeze")
@option_answer
@option_verbose
@option_dry_run
@click.pass_context
def doctor(ctx):
    shell_params = ShellParams()
    check_docker_resources(shell_params.airflow_image_name)
    shell_params.print_badge_info()

    perform_environment_checks()
    fix_ownership_using_docker(quiet=False)

    given_answer = user_confirm("Are you sure with the removal of temporary Python files and Python cache?")
    if not get_dry_run() and given_answer == Answer.YES:
        cleanup_python_generated_files()

    given_answer = user_confirm(
        "Are you sure with the removal of mypy cache, build cache volumes and build cache dir?"
    )
    if given_answer == Answer.QUIT:
        sys.exit(0)
    cleanup_caches = given_answer == Answer.YES
    bring_compose_projects_down(all_worktrees=True, cleanup_build_cache=cleanup_caches)

    if cleanup_caches:
        console_print("\n[info]Cleaning mypy cache...\n")
        command_to_execute = ["docker", "volume", "rm", "--force", "mypy-cache-volume"]
        run_command(command_to_execute)
        local_mypy_cache = AIRFLOW_ROOT_PATH / ".mypy_cache"
        if local_mypy_cache.exists():
            console_print(f"\n[info]Removing local mypy cache: {local_mypy_cache}\n")
            shutil.rmtree(local_mypy_cache)

        console_print("\n[info]Deleting .build cache dir...\n")
        dirpath = Path(".build")
        if not get_dry_run() and dirpath.exists() and dirpath.is_dir():
            shutil.rmtree(dirpath)

    given_answer = user_confirm(
        "Proceed with breeze cleanup to remove unused breeze containers, images, networks and volumes?"
    )
    if given_answer == Answer.YES:
        console_print("\n[info]Executing breeze cleanup...\n")
        ctx.forward(cleanup)
    elif given_answer == Answer.QUIT:
        sys.exit(0)


@main.command(
    name="run",
    help="Run a command in the Breeze environment without entering the interactive shell.",
    context_settings={"ignore_unknown_options": True, "allow_extra_args": True},
)
@click.argument("command", required=True)
@click.argument("command_args", nargs=-1, type=click.UNPROCESSED)
@option_answer
@option_backend
@option_custom_db_url
@option_builder
@option_docker_host
@option_dry_run
@option_force_build
@option_forward_credentials
@option_forward_ports
@option_github_repository
@option_include_mypy_volume
@option_mysql_version
@option_platform_single
@option_postgres_version
@option_project_name
@option_python
@option_skip_image_upgrade_check
@option_tty
@option_use_uv
@option_verbose
def run(
    command: str,
    command_args: tuple,
    backend: str,
    builder: str,
    custom_db_url: str | None,
    docker_host: str | None,
    force_build: bool,
    forward_credentials: bool,
    forward_ports: bool,
    github_repository: str,
    include_mypy_volume: bool,
    mysql_version: str,
    platform: str | None,
    postgres_version: str,
    project_name: str,
    python: str,
    skip_image_upgrade_check: bool,
    tty: str,
    use_uv: bool,
):
    """
    Run a command in the Breeze environment without entering the interactive shell.

    This is useful for automated testing, CI workflows, and one-off command execution.
    The command will be executed in a fresh container that is automatically cleaned up.
    Each run uses a unique project name to avoid conflicts with other instances.

    Examples:
        # Run a specific test
        breeze run pytest providers/google/tests/unit/google/cloud/operators/test_dataflow.py -v

        # Check version compatibility
        breeze run python -c "from airflow.providers.google.version_compat import AIRFLOW_V_3_0_PLUS; print(AIRFLOW_V_3_0_PLUS)"

        # Run bash commands
        breeze run bash -c "cd /opt/airflow && python -m pytest providers/google/tests/"

        # Run with different Python version
        breeze run --python 3.11 pytest providers/standard/tests/unit/operators/test_bash.py

        # Run with PostgreSQL backend
        breeze run --backend postgres pytest providers/postgres/tests/
    """
    import uuid

    from airflow_breeze.commands.ci_image_commands import build_ci_image_if_needed
    from airflow_breeze.params.shell_params import ShellParams
    from airflow_breeze.utils.ci_group import ci_group
    from airflow_breeze.utils.docker_command_utils import (
        execute_command_in_shell,
        fix_ownership_using_docker,
        remove_docker_networks,
    )
    from airflow_breeze.utils.platforms import get_normalized_platform

    # Generate a unique project name to avoid conflicts with other running instances
    unique_project_name = f"breeze-{project_name}-run-{uuid.uuid4().hex[:8]}"

    # Build the full command string with proper escaping
    import shlex

    if command_args:
        # Use shlex.join to properly escape arguments
        full_command = f"{command} {shlex.join(command_args)}"
    else:
        full_command = command

    platform = get_normalized_platform(platform)

    # Create shell parameters optimized for non-interactive command execution
    shell_params = ShellParams(
        backend=backend,
        builder=builder,
        custom_db_url=custom_db_url or "",
        docker_host=docker_host,
        force_build=force_build,
        forward_credentials=forward_credentials,
        github_repository=github_repository,
        include_mypy_volume=include_mypy_volume,
        mysql_version=mysql_version,
        platform=platform,
        postgres_version=postgres_version,
        project_name=unique_project_name,
        python=python,
        skip_image_upgrade_check=skip_image_upgrade_check,
        use_uv=use_uv,
        # Optimizations for non-interactive execution
        quiet=True,
        skip_environment_initialization=True,
        tty=tty,
        # Set extra_args to empty tuple since we'll pass the command directly
        extra_args=(),
    )

    if get_verbose():
        console_print(f"[info]Running command in Breeze: {full_command}[/]")
        console_print(f"[info]Using project name: {unique_project_name}[/]")

    build_ci_image_if_needed(command_params=shell_params)

    # Execute the command in the shell, cleaning up Docker resources afterward
    try:
        with ci_group(f"Running command: {command}"):
            result = execute_command_in_shell(
                shell_params=shell_params,
                project_name=unique_project_name,
                command=full_command,
                # Always preserve the backend specified by user (or resolved from default)
                preserve_backend=True,
                forward_ports=forward_ports,
            )
    finally:
        # Clean up ownership, the unique compose project and its network
        bring_compose_project_down(preserve_volumes=False, shell_params=shell_params)
        remove_docker_networks([f"{unique_project_name}_default"])
        fix_ownership_using_docker()

    # Exit with the same code as the command
    sys.exit(result.returncode)
