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
"""Objects relating to retrieving connections and variables from local file."""

from __future__ import annotations

import json
import logging
from collections import defaultdict
from inspect import signature
from json import JSONDecodeError
from pathlib import Path
from typing import TYPE_CHECKING, Any

from airflow.configuration import conf
from airflow.exceptions import (
    AirflowException,
    AirflowFileParseException,
    AirflowUnsupportedFileTypeException,
    ConnectionNotUnique,
    FileSyntaxError,
    VariableNotUnique,
)
from airflow.secrets.base_secrets import BaseSecretsBackend
from airflow.secrets.environment_variables import TEAM_SEP
from airflow.utils import yaml
from airflow.utils.file import COMMENT_PATTERN
from airflow.utils.log.logging_mixin import LoggingMixin

log = logging.getLogger(__name__)

if TYPE_CHECKING:
    from airflow.models.connection import Connection


def get_connection_parameter_names() -> set[str]:
    """Return :class:`airflow.models.connection.Connection` constructor parameters."""
    from airflow.models.connection import Connection

    return {k for k in signature(Connection.__init__).parameters.keys() if k != "self"}


def _parse_env_file(file_path: str) -> tuple[dict[str, list[str]], list[FileSyntaxError]]:
    """
    Parse a file in the ``.env`` format.

    .. code-block:: text

        MY_CONN_ID=my-conn-type://my-login:my-pa%2Fssword@my-host:5432/my-schema?param1=val1&param2=val2

    :param file_path: The location of the file that will be processed.
    :return: Tuple with mapping of key and list of values and list of syntax errors
    :raises FileSyntaxError: If the file has syntax errors.
    """
    with open(file_path) as f:
        content = f.read()

    secrets: dict[str, list[str]] = defaultdict(list)
    errors: list[FileSyntaxError] = []
    for line_no, line in enumerate(content.splitlines(), 1):
        if not line:
            # Ignore empty line
            continue

        if COMMENT_PATTERN.match(line):
            # Ignore comments
            continue

        key, sep, value = line.partition("=")
        if not sep:
            errors.append(
                FileSyntaxError(
                    line_no=line_no,
                    message='Invalid line format. The line should contain at least one equal sign ("=").',
                )
            )
            continue

        if not key:
            errors.append(
                FileSyntaxError(
                    line_no=line_no,
                    message="Invalid line format. Key is empty.",
                )
            )
            continue
        if not value:
            errors.append(
                FileSyntaxError(
                    line_no=line_no,
                    message="Invalid line format. Value is empty.",
                )
            )
            continue
        secrets[key].append(value)
    return secrets, errors


def _parse_yaml_file(file_path: str) -> tuple[dict[str, list[str]], list[FileSyntaxError]]:
    """
    Parse a file in the YAML format.

    :param file_path: The location of the file that will be processed.
    :return: Tuple with mapping of key and list of values and list of syntax errors
    """
    with open(file_path) as f:
        content = f.read()

    if not content:
        return {}, [FileSyntaxError(line_no=1, message="The file is empty.")]
    try:
        secrets = yaml.safe_load(content)
    except yaml.MarkedYAMLError as e:
        err_line_no = e.problem_mark.line if e.problem_mark else -1
        return {}, [FileSyntaxError(line_no=err_line_no, message=str(e))]
    if not isinstance(secrets, dict):
        return {}, [FileSyntaxError(line_no=1, message="The file should contain the object.")]

    return secrets, []


def _parse_json_file(file_path: str) -> tuple[dict[str, Any], list[FileSyntaxError]]:
    """
    Parse a file in the JSON format.

    :param file_path: The location of the file that will be processed.
    :return: Tuple with mapping of key and list of values and list of syntax errors
    """
    with open(file_path) as f:
        content = f.read()

    if not content:
        return {}, [FileSyntaxError(line_no=1, message="The file is empty.")]
    try:
        secrets = json.loads(content)
    except JSONDecodeError as e:
        return {}, [FileSyntaxError(line_no=int(e.lineno), message=e.msg)]
    if not isinstance(secrets, dict):
        return {}, [FileSyntaxError(line_no=1, message="The file should contain the object.")]

    return secrets, []


FILE_PARSERS = {
    "env": _parse_env_file,
    "json": _parse_json_file,
    "yaml": _parse_yaml_file,
    "yml": _parse_yaml_file,
}


def _parse_secret_file(file_path: str) -> dict[str, Any]:
    """
    Based on the file extension format, selects a parser, and parses the file.

    :param file_path: The location of the file that will be processed.
    :return: Map of secret key (e.g. connection ID) and value.
    :raises AirflowUnsupportedFileTypeException: If the file type is not supported.
    :raises AirflowFileParseException: If the file has syntax errors.
    """
    log.debug("Parsing file: %s", file_path)

    ext = Path(file_path).suffix.lstrip(".").lower()

    if ext not in FILE_PARSERS:
        extensions = " ".join([f".{ext}" for ext in sorted(FILE_PARSERS.keys())])
        raise AirflowUnsupportedFileTypeException(
            f"Unsupported file format. The file must have one of the following extensions: {extensions}"
        )

    secrets, parse_errors = FILE_PARSERS[ext](file_path)

    log.debug("Parsed file: len(parse_errors)=%d, len(secrets)=%d", len(parse_errors), len(secrets))

    if parse_errors:
        raise AirflowFileParseException(
            "Failed to load the secret file.", file_path=file_path, parse_errors=parse_errors
        )

    return secrets


def _create_connection(conn_id: str, value: Any):
    """Create a connection based on a URL or JSON object."""
    from airflow.models.connection import Connection

    if isinstance(value, str):
        return Connection(conn_id=conn_id, uri=value)
    if isinstance(value, dict):
        connection_parameter_names = get_connection_parameter_names() | {"extra_dejson"}
        current_keys = set(value.keys())
        if not current_keys.issubset(connection_parameter_names):
            illegal_keys = current_keys - connection_parameter_names
            illegal_keys_list = ", ".join(illegal_keys)
            raise AirflowException(
                f"The object have illegal keys: {illegal_keys_list}. "
                f"The dictionary can only contain the following keys: {connection_parameter_names}"
            )
        if "extra" in value and "extra_dejson" in value:
            raise AirflowException(
                "The extra and extra_dejson parameters are mutually exclusive. "
                "Please provide only one parameter."
            )
        if "extra_dejson" in value:
            value["extra"] = json.dumps(value["extra_dejson"])
            del value["extra_dejson"]

        if "conn_id" in current_keys and conn_id != value["conn_id"]:
            raise AirflowException(
                f"Mismatch conn_id. "
                f"The dictionary key has the value: {value['conn_id']}. "
                f"The item has the value: {conn_id}."
            )
        value["conn_id"] = conn_id
        return Connection(**value)
    raise AirflowException(
        f"Unexpected value type: {type(value)}. The connection can only be defined using a string or object."
    )


def load_variables(file_path: str) -> dict[str, Any]:
    """
    Load variables from a text file.

    ``JSON``, `YAML` and ``.env`` files are supported.

    :param file_path: The location of the file that will be processed.
    """
    log.debug("Loading variables from a text file")

    ext = Path(file_path).suffix.lstrip(".").lower()
    secrets = _parse_secret_file(file_path)

    if ext == "env":
        invalid_keys = [
            key for key, values in secrets.items() if isinstance(values, list) and len(values) != 1
        ]
        if invalid_keys:
            raise VariableNotUnique(
                f'The "{file_path}" file contains multiple values for keys: {invalid_keys}'
            )
        variables = {key: values[0] for key, values in secrets.items()}
    else:
        variables = dict(secrets)

    log.debug("Loaded %d variables: ", len(variables))
    return variables


def load_connections_dict(file_path: str, *, team_scoped: bool = False) -> dict[str, Any]:
    """
    Load connection from text file.

    ``JSON``, `YAML` and ``.env`` files are supported.

    :param file_path: The location of the file that will be processed.
    :param team_scoped: Whether to use only the ``<conn_id>`` part of ``<team_name>___<conn_id>`` keys
        as the connection ID. The returned dictionary keeps the full keys.
    :return: A dictionary where the key contains a connection ID and the value contains the connection.
    """
    log.debug("Loading connection")

    secrets: dict[str, Any] = _parse_secret_file(file_path)
    connection_by_conn_id = {}
    for key, secret_values in list(secrets.items()):
        conn_id = key
        if team_scoped and isinstance(key, str) and key.count(TEAM_SEP) == 1:
            conn_id = key.split(TEAM_SEP)[1]
        if isinstance(secret_values, list):
            if len(secret_values) > 1:
                raise ConnectionNotUnique(f"Found multiple values for {key} in {file_path}.")

            for secret_value in secret_values:
                connection_by_conn_id[key] = _create_connection(conn_id, secret_value)
        else:
            connection_by_conn_id[key] = _create_connection(conn_id, secret_values)

    num_conn = len(connection_by_conn_id)
    log.debug("Loaded %d connections", num_conn)

    return connection_by_conn_id


def load_configs_dict(file_path: str) -> dict[str, str]:
    """
    Load configs from a text file.

    ``JSON``, `YAML` and ``.env`` files are supported.

    :param file_path: The location of the file that will be processed.
    :return: A dictionary where the key contains a config name and the value contains the config value.
    """
    log.debug("Loading configs from text file %s", file_path)

    secrets = _parse_secret_file(file_path)
    invalid_keys = [key for key, values in secrets.items() if isinstance(values, list) and len(values) != 1]
    if invalid_keys:
        raise VariableNotUnique(f'The "{file_path}" file contains multiple values for keys: {invalid_keys}')
    configs = {key: values[0] if isinstance(values, list) else values for key, values in secrets.items()}
    log.debug("Loaded %d configs: ", len(configs))
    return configs


class LocalFilesystemBackend(BaseSecretsBackend, LoggingMixin):
    """
    Retrieves Connection objects and Variables from local files.

    ``JSON``, `YAML` and ``.env`` files are supported.

    :param variables_file_path: File location with variables data.
    :param connections_file_path: File location with connection data.
    :param configs_file_path: File location with configuration data.
    """

    def __init__(
        self,
        variables_file_path: str | None = None,
        connections_file_path: str | None = None,
        configs_file_path: str | None = None,
    ):
        super().__init__()
        self.variables_file = variables_file_path
        self.connections_file = connections_file_path
        self.configs_file = configs_file_path

    @property
    def _local_variables(self) -> dict[str, str]:
        if not self.variables_file:
            self.log.debug("The file for variables is not specified. Skipping")
            # The user may not specify any file.
            return {}
        secrets = load_variables(self.variables_file)
        return secrets

    @property
    def _local_connections(self) -> dict[str, Connection]:
        if not self.connections_file:
            self.log.debug("The file for connection is not specified. Skipping")
            # The user may not specify any file.
            return {}
        return load_connections_dict(self.connections_file, team_scoped=self._multi_team)

    @property
    def _local_configs(self) -> dict[str, str]:
        if not self.configs_file:
            self.log.debug("The file for configs is not specified. Skipping")
            # The user may not specify any file.
            return {}
        return load_configs_dict(self.configs_file)

    @property
    def _multi_team(self) -> bool:
        return conf.getboolean("core", "multi_team", fallback=False)

    def _lookup_keys(self, secret_id: str, team_name: str | None) -> list[str]:
        """Return the file keys that may hold ``secret_id``, in order of precedence; empty if refused."""
        if not self._multi_team:
            return [secret_id]
        if TEAM_SEP in secret_id:
            self.log.warning(
                "Refusing to look up %r: IDs containing %r are reserved for team-specific secrets "
                "in multi-team mode.",
                secret_id,
                TEAM_SEP,
            )
            return []
        if team_name is None:
            return [secret_id]
        if not team_name.strip() or TEAM_SEP in team_name:
            self.log.warning("Refusing to look up %r: invalid team name %r.", secret_id, team_name)
            return []
        if team_name.endswith("_"):
            # Otherwise "team_a_" + "x" and "team_a" + "_x" would both resolve "team_a____x".
            self.log.warning(
                "Skipping the team-specific lookup of %r for team %r: team name ends with '_', "
                "which is ambiguous around %r. Only the global entry is used.",
                secret_id,
                team_name,
                TEAM_SEP,
            )
            return [secret_id]
        return [f"{team_name}{TEAM_SEP}{secret_id}", secret_id]

    def get_connection(self, conn_id: str, team_name: str | None = None) -> Connection | None:
        keys = self._lookup_keys(conn_id, team_name)
        if not keys:
            return None
        connections = self._local_connections
        return next((connections[key] for key in keys if key in connections), None)

    def get_variable(self, key: str, team_name: str | None = None) -> str | None:
        keys = self._lookup_keys(key, team_name)
        if not keys:
            return None
        variables = self._local_variables
        return next((variables[k] for k in keys if k in variables), None)

    def get_config(self, key: str) -> str | None:
        return self._local_configs.get(key)
