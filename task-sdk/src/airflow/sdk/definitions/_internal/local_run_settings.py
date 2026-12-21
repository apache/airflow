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
"""
The Airflow settings of a local run: the project's, and the caller's that the run inherits.

A local run's process is configured through its environment before it imports Airflow, as a deployment's
components are. The project decides where the run keeps its history, finds its Dags, reaches the Execution API
and looks up secrets, so those settings never come from the caller's environment, which may be a deployment's.
Every other setting the caller's environment holds is inherited, and an option in ``[tool.airflow]`` of the
project's ``pyproject.toml`` takes precedence over the inherited value.

This module needs only the standard library: every Dag file imports it through ``airflow.sdk``.
"""

from __future__ import annotations

import base64
import contextlib
import json
import os
import secrets
import tempfile
import tomllib
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from airflow.sdk.exceptions import LocalRunConfigError

ENV_PREFIX = "AIRFLOW__"
# Airflow's per-key settings for the ``[secrets] backend`` arguments, e.g. ``..._KWARG__ROLE_ID``.
_SECRETS_BACKEND_KWARG_PREFIX = "AIRFLOW__SECRETS__BACKEND_KWARG__"
PROJECT_SECRETS_BACKEND = "airflow.local_run.secrets_backend.LocalRunSecretsBackend"
# The default of ``[core] allowed_deserialization_classes``, which a project's classes are added to.
_AIRFLOW_DESERIALIZATION_CLASSES = "airflow.*"

# The ``[tool.airflow]`` key that is not a table of one config section's options.
_DESERIALIZATION_CLASSES_KEY = "allowed_deserialization_classes"

# Environment variables that name Airflow's home and its configuration file; a run has its own.
_DROPPED_ENV_NAMES = frozenset({"AIRFLOW_HOME", "AIRFLOW_CONFIG"})
# Airflow's own markers between its processes, which describe the process that set them, not the caller's setup.
_DROPPED_ENV_PREFIXES = ("_AIRFLOW", "__AIRFLOW")

# The settings the project controls, by config section: the options, or None for the whole section.
# An inherited value is dropped, and ``[tool.airflow]`` cannot set it.
PROJECT_CONTROLLED_OPTIONS: Mapping[str, frozenset[str] | None] = {
    # Dag discovery: the Dags are the project's files, and examples are off.
    "core": frozenset(
        {
            "dags_folder",
            "load_examples",
            # The metadata database: the project's own history, encrypted with the project's key.
            "sql_alchemy_conn",
            "fernet_key",
            # The Execution API: the run serves its own.
            "execution_api_server_url",
            # A structural edit of a Dag within the default 30 seconds would be recorded against its previous
            # version, which a rerun must not do.
            "min_serialized_dag_update_interval",
        }
    ),
    "dag_processor": frozenset({"dag_bundle_config_list", "dag_bundle_storage_path", "dag_importer_configs"}),
    "database": None,
    "execution_api": None,
    "api_auth": None,
    # The secrets backend: the project names its own in ``[tool.airflow.secrets]``.
    "workers": frozenset({"execution_api_server_url", "secrets_backend", "secrets_backend_kwargs"}),
    "secrets": frozenset({"backend", "backend_kwargs"}),
    # Task logs are part of the project's history in ``.airflow/``, and are not shipped to a deployment's store.
    "logging": frozenset({"base_log_folder", "remote_logging"}),
}


def is_project_controlled(section: str, option: str) -> bool:
    """Whether the project controls the config option ``[section] option``."""
    controlled = PROJECT_CONTROLLED_OPTIONS.get(section, frozenset())
    return controlled is None or option in controlled


def parse_setting_name(name: str) -> tuple[str, str] | None:
    """
    Return the ``(section, option)`` an ``AIRFLOW__SECTION__OPTION`` variable sets, in lower case.

    The ``_CMD`` and ``_SECRET`` variants set the same option. ``None`` for any other variable.
    """
    if not name.startswith(ENV_PREFIX):
        return None
    section, separator, option = name.removeprefix(ENV_PREFIX).partition("__")
    if not separator or not section or not option:
        return None
    for suffix in ("_CMD", "_SECRET"):
        option = option.removesuffix(suffix)
    return section.lower(), option.lower()


def inherit_environment(base: Mapping[str, str], *, keep_backend_kwargs: bool) -> dict[str, str]:
    """
    Return the caller's environment without the settings the project controls.

    ``AIRFLOW_CONN_*``, ``AIRFLOW_VAR_*`` and the settings of other sections are kept: they are how a local
    run receives connections and variables, and what a run inherits. So are the per-key arguments of the
    secrets backend the project names, with ``keep_backend_kwargs``, which keep its credentials out of
    ``pyproject.toml``.
    """
    env = {}
    for name, value in base.items():
        if name in _DROPPED_ENV_NAMES or name.startswith(_DROPPED_ENV_PREFIXES):
            continue
        if name.startswith(_SECRETS_BACKEND_KWARG_PREFIX):
            if keep_backend_kwargs:
                env[name] = value
            continue
        if (setting := parse_setting_name(name)) is not None and is_project_controlled(*setting):
            continue
        env[name] = value
    return env


def read_or_create_fernet_key(home: Path) -> str:
    """Return the project's Fernet key, creating it atomically so concurrent first runs agree."""
    key_file = home / "fernet.key"
    if not key_file.exists():
        fd, tmp_name = tempfile.mkstemp(dir=home, prefix=".fernet-")
        try:
            os.write(fd, base64.urlsafe_b64encode(os.urandom(32)))
            os.close(fd)
            with contextlib.suppress(FileExistsError):
                os.link(tmp_name, key_file)
        finally:
            os.unlink(tmp_name)
    return key_file.read_text().strip()


def read_project_settings(root: Path) -> dict[str, Any]:
    """
    Return the ``[tool.airflow]`` table of the project's ``pyproject.toml``, empty when there is none.

    :raises LocalRunConfigError: the file is not valid TOML, or the table is not made of what a run takes.
    """
    pyproject = root / "pyproject.toml"
    if not pyproject.is_file():
        return {}
    try:
        with pyproject.open("rb") as file:
            table = tomllib.load(file).get("tool", {}).get("airflow", {})
    except tomllib.TOMLDecodeError as e:
        raise LocalRunConfigError(f"{pyproject} is not valid TOML: {e}") from None
    if not isinstance(table, dict):
        raise LocalRunConfigError(f"[tool.airflow] in {pyproject} must be a table")
    for name, value in table.items():
        if name == _DESERIALIZATION_CLASSES_KEY:
            continue
        if not isinstance(value, dict):
            raise LocalRunConfigError(
                f"{name} in [tool.airflow] of {pyproject} must be a table of the options of the Airflow "
                f"config section [{name}], e.g. [tool.airflow.{name}]; only {_DESERIALIZATION_CLASSES_KEY} "
                "takes a list"
            )
    return table


def read_project_deserialization_classes(root: Path) -> list[str]:
    """Return the class name patterns that ``allowed_deserialization_classes`` in ``[tool.airflow]`` adds."""
    classes = read_project_settings(root).get(_DESERIALIZATION_CLASSES_KEY, [])
    if not isinstance(classes, list) or not all(isinstance(pattern, str) for pattern in classes):
        raise LocalRunConfigError(
            f"{_DESERIALIZATION_CLASSES_KEY} in [tool.airflow] of {root / 'pyproject.toml'} takes a list of "
            'class names, which can be glob patterns, e.g. ["my_project.models.*"]'
        )
    return classes


def read_project_secrets_backend(root: Path) -> dict[str, Any] | None:
    """Return the ``backend`` and ``backend_kwargs`` of ``[tool.airflow.secrets]``, if the project names a backend."""
    table = read_project_settings(root).get("secrets")
    if table is None:
        return None
    backend = table.get("backend")
    if backend is None and "backend_kwargs" not in table:
        return None
    if not isinstance(backend, str) or not isinstance(table.get("backend_kwargs", {}), dict):
        raise LocalRunConfigError(
            f'[tool.airflow.secrets] in {root / "pyproject.toml"} takes backend = "module.Class" and, '
            "optionally, a backend_kwargs table of the arguments to create it with"
        )
    return {key: table[key] for key in ("backend", "backend_kwargs") if key in table}


def read_project_options(root: Path) -> dict[tuple[str, str], str]:
    """
    Return the Airflow options that tables of ``[tool.airflow]`` set, by ``(section, option)``, as text.

    ``[tool.airflow.secrets]`` is read by :func:`read_project_secrets_backend`, for the two options it names.

    :raises LocalRunConfigError: a table sets an option that the project controls.
    """
    options: dict[tuple[str, str], str] = {}
    for section, table in read_project_settings(root).items():
        if section == _DESERIALIZATION_CLASSES_KEY:
            continue
        for option, value in table.items():
            setting = parse_setting_name(f"{ENV_PREFIX}{section.upper()}__{option.upper()}")
            if setting is not None and is_project_controlled(*setting):
                if section == "secrets":
                    continue
                raise LocalRunConfigError(
                    f"{option} in [tool.airflow.{section}] of {root / 'pyproject.toml'} cannot be set: a local "
                    f"run controls [{section}] {option} itself"
                )
            options[section, option] = format_setting_value(value)
    return options


def format_setting_value(value: Any) -> str:
    """Return ``value`` as Airflow reads it from an environment variable; tables and lists as JSON."""
    if isinstance(value, bool):
        return str(value)
    if isinstance(value, (dict, list)):
        return json.dumps(value)
    return str(value)


def build_child_environment(
    base: Mapping[str, str],
    *,
    home: Path,
    root: Path,
    connections_file: Path | None = None,
    variables_file: Path | None = None,
) -> dict[str, str]:
    """
    Build the environment of the run's process: the caller's, with the project's settings in place of its own.

    The project controls its home, database, Dag discovery, Execution API, secrets backend and task logs:
    whatever the caller's environment says about them is dropped, so that a deployment's settings in the shell
    never point a run at a deployment. Other settings are inherited, and the options of ``[tool.airflow]`` in the project's
    ``pyproject.toml`` replace them. ``AIRFLOW_CONN_*`` and ``AIRFLOW_VAR_*`` are kept, as is every setting of
    another section.

    The secrets backend the project names, and the run's connections and variables files, are one backend that
    looks in the project's backend, then in the environment, then in the files; see
    :class:`airflow.local_run.secrets_backend.LocalRunSecretsBackend`. The per-key arguments of the project's
    backend in the caller's environment are kept, as they keep its credentials out of ``pyproject.toml``. The
    classes ``[tool.airflow]`` allows tasks to deserialize are allowed on top of those the caller's environment
    allows, or Airflow's own.

    :raises LocalRunConfigError: the project's settings are not valid, or the path of its database has a "?".
    """
    database = home / "airflow.db"
    # SQLAlchemy ends the database part of a SQLite URL at the first "?", and a "%3F" stays as typed, so the
    # history of a project whose path has one would be a file outside ``.airflow`` that other projects share.
    if "?" in str(database):
        raise LocalRunConfigError(
            f"The run's database would be {database}, and a database URL cannot hold a '?' in a path. "
            "Run the project from a folder whose path has none."
        )
    project_backend = read_project_secrets_backend(root)
    classes = read_project_deserialization_classes(root)
    options = read_project_options(root)
    env = inherit_environment(base, keep_backend_kwargs=project_backend is not None)
    for (section, option), value in options.items():
        name = f"{ENV_PREFIX}{section.upper()}__{option.upper()}"
        env.pop(f"{name}_CMD", None)
        env.pop(f"{name}_SECRET", None)
        env[name] = value
    if classes:
        inherited = base.get(
            "AIRFLOW__CORE__ALLOWED_DESERIALIZATION_CLASSES", _AIRFLOW_DESERIALIZATION_CLASSES
        )
        env["AIRFLOW__CORE__ALLOWED_DESERIALIZATION_CLASSES"] = " ".join([inherited, *classes])
    # The default getfqdn() can block for seconds on macOS resolvers; a local run only needs a label.
    env.setdefault("AIRFLOW__CORE__HOSTNAME_CALLABLE", "socket.gethostname")
    env.update(
        {
            "AIRFLOW_HOME": str(home),
            # Unsetting AIRFLOW_CONFIG would still load an existing AIRFLOW_HOME/airflow.cfg.
            "AIRFLOW_CONFIG": os.devnull,
            "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN": f"sqlite:///{database}",
            "AIRFLOW__CORE__DAGS_FOLDER": str(root),
            "AIRFLOW__CORE__LOAD_EXAMPLES": "False",
            "AIRFLOW__CORE__MIN_SERIALIZED_DAG_UPDATE_INTERVAL": "0",
            "AIRFLOW__CORE__FERNET_KEY": read_or_create_fernet_key(home),
            "AIRFLOW__LOGGING__BASE_LOG_FOLDER": str(home / "logs"),
            "AIRFLOW__LOGGING__REMOTE_LOGGING": "False",
            "AIRFLOW__API_AUTH__JWT_SECRET": secrets.token_urlsafe(64),
        }
    )
    backend_kwargs: dict[str, Any] = dict(project_backend or {})
    if connections_file:
        backend_kwargs["connections_file_path"] = str(connections_file)
    if variables_file:
        backend_kwargs["variables_file_path"] = str(variables_file)
    if backend_kwargs:
        env["AIRFLOW__SECRETS__BACKEND"] = PROJECT_SECRETS_BACKEND
        env["AIRFLOW__SECRETS__BACKEND_KWARGS"] = json.dumps(backend_kwargs)
    return env
