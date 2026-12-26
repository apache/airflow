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

import json
import os
import sys

import rich
from pydantic import ValidationError
from rich.console import Console
from rich.markup import escape

from airflowctl.api.client import NEW_API_CLIENT, ClientKind, provide_api_client
from airflowctl.api.datamodels.generated import (
    BulkActionOnExistence,
    BulkBodyVariableBody,
    BulkCreateActionVariableBody,
    VariableBody,
)
from airflowctl.ctl.utils.validation import split_validation_errors


def _print_file_error(message: str, file_path: str) -> None:
    Console().print(f"[red]{message}: {escape(file_path)}[/red]", soft_wrap=True)


@provide_api_client(kind=ClientKind.CLI)
def import_(args, api_client=NEW_API_CLIENT) -> list[str]:
    """Import variables from a given file."""
    if not os.path.exists(args.file):
        _print_file_error("Missing variable file", args.file)
        sys.exit(1)
    with open(args.file) as var_file:
        try:
            var_json = json.load(var_file)
        except json.JSONDecodeError:
            _print_file_error("Invalid variable file", args.file)
            sys.exit(1)

    if not isinstance(var_json, dict):
        _print_file_error("Invalid variable file", args.file)
        sys.exit(1)

    action_on_existence = BulkActionOnExistence(args.action_on_existing_key)
    vars_to_update = []
    for k, v in var_json.items():
        value, optional_fields = v, {}
        if isinstance(v, dict) and "value" in v:
            # Passed only when the file sets it, so an overwrite keeps the stored description otherwise.
            value = v["value"]
            optional_fields = {"description": v["description"]} if "description" in v else {}

        try:
            vars_to_update.append(VariableBody(key=k, value=value, **optional_fields))
        except ValidationError as e:
            _, invalid = split_validation_errors(VariableBody, e, str)
            Console().print(
                f"[red]Invalid variable {escape(repr(k))} in {escape(args.file)}: {escape('; '.join(invalid))}",
                soft_wrap=True,
            )
            sys.exit(1)

    bulk_body = BulkBodyVariableBody(
        actions=[
            BulkCreateActionVariableBody(
                action="create",
                entities=vars_to_update,
                action_on_existence=action_on_existence,
            )
        ]
    )
    result = api_client.variables.bulk(variables=bulk_body)
    if result.create.errors:
        rich.print(f"[red]Import failed! errors: {escape(str(result.create.errors))}[/red]")
        sys.exit(1)

    rich.print(f"[green]Import successful! success: {escape(str(result.create.success))}[/green]")
    return result.create.success
