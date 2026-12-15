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
"""Resolve the params of a language SDK task on the worker, before its runtime starts."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from airflow.sdk.api.datamodels._generated import TaskParam
from airflow.sdk.definitions._internal.types import NOTSET
from airflow.sdk.definitions.param import Param, ParamsDict, merge_conf_and_validate_params


def resolve_task_params(
    params: Mapping[str, TaskParam], dagrun_conf: dict[str, Any] | None
) -> dict[str, TaskParam]:
    """
    Merge the Dag run conf into *params*, validate them, and return each one with its resolved value.

    This does what ``process_params`` does for a Python task, so the conf only applies when this worker's
    ``[core] dag_run_conf_overrides_params`` is on. A key that only the conf has is kept, with no schema.

    :raises airflow.sdk.exceptions.ParamValidationError: A required param has no value, or a value does
        not match its schema.
    """
    declared = ParamsDict(
        {
            name: Param(
                NOTSET if param.required else param.value,
                param.description,
                source=param.source.value if param.source else None,
                schema=param.json_schema or {},
            )
            for name, param in params.items()
        }
    )
    merge_conf_and_validate_params(declared, dagrun_conf)
    return {
        name: TaskParam(
            value=param.value,
            required=False,
            description=param.description,
            json_schema=param.schema,
            source=param.source,
        )
        for name, param in declared.items()
    }
