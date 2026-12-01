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
"""Variable subcommands."""

from __future__ import annotations

import json
import os
from typing import TYPE_CHECKING

from sqlalchemy import select

from airflow.cli.simple_table import AirflowConsole
from airflow.cli.utils import (
    SENSITIVE_PLACEHOLDER,
    deprecated_for_airflowctl,
    get_hidden_entries_warning,
    print_export_output,
)
from airflow.exceptions import (
    AirflowFileParseException,
    AirflowUnsupportedFileTypeException,
    VariableNotUnique,
)
from airflow.models import Variable
from airflow.secrets.environment_variables import VAR_ENV_PREFIX
from airflow.secrets.local_filesystem import load_variables
from airflow.utils import cli as cli_utils
from airflow.utils.cli import suppress_logs_and_warning
from airflow.utils.providers_configuration_loader import providers_configuration_loaded
from airflow.utils.session import NEW_SESSION, create_session, provide_session

if TYPE_CHECKING:
    from sqlalchemy.orm.session import Session


class VariableDisplayMapper:
    """Mapper class for formatting variable data for CLI display."""

    @staticmethod
    def keys_only(var) -> dict[str, str]:
        """Return only variable keys. Accepts Variable model or dict with 'key'."""
        key = var.key if hasattr(var, "key") else var["key"]
        return {"key": key}

    @staticmethod
    def with_values(var, hide_sensitive: bool = False) -> dict[str, str]:
        """Return variable with value, optionally masked."""
        key = var.key if hasattr(var, "key") else var["key"]
        raw = var.val if hasattr(var, "val") else var.get("val", var.get("_val"))
        val = "" if raw is None else str(raw)
        if hide_sensitive:
            val = SENSITIVE_PLACEHOLDER
        return {"key": key, "val": val}


@deprecated_for_airflowctl("airflowctl variables list")
@suppress_logs_and_warning
@providers_configuration_loaded
def variables_list(args):
    """
    Display all the variables.

    By default only variable keys are shown. Use --show-values to display
    values; use --hide-sensitive to mask all variable values (since individual
    variables cannot be automatically classified as sensitive or not).
    """
    show_values = getattr(args, "show_values", False)
    hide_sensitive = getattr(args, "hide_sensitive", False)

    if hide_sensitive and not show_values:
        raise SystemExit("--hide-sensitive can only be used with --show-values")

    def _mapper(var):
        return VariableDisplayMapper.with_values(var, hide_sensitive)

    if warning := get_hidden_entries_warning("variables", VAR_ENV_PREFIX):
        AirflowConsole(stderr=True).print(f"[bold yellow]Warning:[/bold yellow] {warning}\n")

    with create_session() as session:
        if show_values:
            variables = session.scalars(select(Variable)).all()
            AirflowConsole().print_as(data=variables, output=args.output, mapper=_mapper)
        else:
            keys = session.scalars(select(Variable.key).distinct()).all()
            variables = [{"key": key} for key in keys]
            AirflowConsole().print_as(data=variables, output=args.output, mapper=None)


@deprecated_for_airflowctl("airflowctl variables get")
@suppress_logs_and_warning
@providers_configuration_loaded
def variables_get(args):
    """Display variable by a given name."""
    try:
        if args.default is None:
            var = Variable.get(args.key, deserialize_json=args.json)
            print(var)
        else:
            var = Variable.get(args.key, deserialize_json=args.json, default_var=args.default)
            print(var)
    except (ValueError, KeyError) as e:
        raise SystemExit(str(e).strip("'\""))


@cli_utils.action_cli
@deprecated_for_airflowctl("airflowctl variables create")
@providers_configuration_loaded
def variables_set(args):
    """Create new variable with a given name, value and description."""
    Variable.set(args.key, args.value, args.description, serialize_json=args.json)
    print(f"Variable {args.key} created")


@cli_utils.action_cli
@deprecated_for_airflowctl("airflowctl variables delete")
@providers_configuration_loaded
def variables_delete(args):
    """Delete variable by a given name."""
    Variable.delete(args.key)
    print(f"Variable {args.key} deleted")


@cli_utils.action_cli
@deprecated_for_airflowctl("airflowctl variables import")
@providers_configuration_loaded
@provide_session
def variables_import(args, *, session: Session = NEW_SESSION):
    """Import variables from a given file."""
    if not os.path.exists(args.file):
        raise SystemExit("Missing variables file.")

    try:
        var_json = load_variables(args.file)
    except (AirflowUnsupportedFileTypeException, AirflowFileParseException, VariableNotUnique) as e:
        raise SystemExit(str(e))
    except FileNotFoundError:
        raise SystemExit("Missing variables file.")
    except Exception as e:
        raise SystemExit(f"Failed to load variables file: {e}")

    suc_count = fail_count = 0
    skipped = set()
    action_on_existing = args.action_on_existing_key
    existing_keys = set()
    if action_on_existing != "overwrite":
        existing_keys = set(session.scalars(select(Variable.key).where(Variable.key.in_(var_json))))
    if action_on_existing == "fail" and existing_keys:
        raise SystemExit(f"Failed. These keys: {sorted(existing_keys)} already exists.")
    for k, v in var_json.items():
        if action_on_existing == "skip" and k in existing_keys:
            skipped.add(k)
            continue
        try:
            value = v
            description = None
            if isinstance(v, dict) and "value" in v:  # verify that var configuration has value
                value, description = v["value"], v.get("description")
            Variable.set(k, value, description, serialize_json=not isinstance(value, str))
        except Exception as e:
            print(f"Variable import failed: {e!r}")
            fail_count += 1
        else:
            suc_count += 1
    print(f"{suc_count} of {len(var_json)} variables successfully updated.")
    if fail_count:
        print(f"{fail_count} variable(s) failed to be updated.")
    if skipped:
        print(
            f"The variables with these keys: {list(sorted(skipped))} were skipped because they already exists"
        )


@providers_configuration_loaded
def variables_export(args):
    """Export all the variables to the file."""
    var_dict = {}
    with create_session() as session:
        qry = session.scalars(select(Variable))

        data = json.JSONDecoder()
        for var in qry:
            # Mirror variables_import's reconstruction so export/import round-trips.
            try:
                val = data.decode(var.val)
            except Exception:
                val = var.val
            if isinstance(val, str):
                val = var.val
            if var.description or (isinstance(val, dict) and "value" in val):
                var_dict[var.key] = {
                    "value": val,
                    "description": var.description,
                }
            else:
                var_dict[var.key] = val

    with (args.file if hasattr(args.file, "write") else open(args.file, "w", encoding="UTF-8")) as varfile:
        json.dump(var_dict, varfile, sort_keys=True, indent=4)
        print_export_output("Variables", var_dict, varfile)
