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

from jsonschema.exceptions import SchemaError
from referencing import Registry
from referencing.exceptions import Unresolvable

from airflow.sdk.api.datamodels._generated import TaskParam
from airflow.sdk.definitions._internal.types import NOTSET, is_arg_set
from airflow.sdk.definitions.param import Param, ParamsDict, merge_conf_and_validate_params
from airflow.sdk.exceptions import ParamValidationError


class InvalidTaskParamError(Exception):
    """A param of a language SDK task does not resolve. The message names the param, never its value."""

    def __init__(self, name: str, problem: str) -> None:
        super().__init__(f"param {name!r} {problem}")
        self.name = name
        self.problem = problem


class _NamedParam(Param):
    """
    A :class:`Param` that raises :class:`InvalidTaskParamError`, so a failure carries its name.

    A ``$ref`` resolves only within the param's own schema: the supervisor validates before the task
    starts, where nothing could stop a remote fetch that hangs.
    """

    _schema_registry = Registry()

    def __init__(self, name: str, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self._name = name

    def __copy__(self) -> _NamedParam:
        return _NamedParam(self._name, self.value, self.description, schema=self.schema, source=self.source)

    def resolve(self, value: Any = NOTSET, suppress_exception: bool = False) -> Any:
        """
        Resolve like :meth:`Param.resolve`, raising :class:`InvalidTaskParamError` instead.

        With ``suppress_exception``, this still raises wherever :meth:`Param.resolve` does: for a value
        that is not JSON, a schema that is not valid, or a ``$ref`` that cannot be resolved.
        """
        try:
            return super().resolve(value, suppress_exception)
        except ParamValidationError as e:
            if e.validator is not None:
                problem = f"failed {e.validator!r}"
            elif not is_arg_set(self.value if value is NOTSET else value):
                problem = "has no value"
            else:
                problem = "is not valid"
            raise InvalidTaskParamError(self._name, problem) from None
        except SchemaError as e:
            raise InvalidTaskParamError(self._name, f"has an invalid schema: {e.message}") from None
        except Unresolvable:
            raise InvalidTaskParamError(self._name, "has a $ref that cannot be resolved") from None
        except Exception as e:
            raise InvalidTaskParamError(self._name, "could not be validated") from e


def runtime_receives_params(schema_version: str | None) -> bool:
    """
    Whether a runtime on supervisor schema *schema_version* is sent ``params``.

    ``None`` means the runtime is on the head schema. An older runtime never reads params, so its stub
    tasks run as they did before params were sent.
    """
    if schema_version is None:
        return True
    from airflow.sdk.execution_time.schema.versions import get_bundle
    from airflow.sdk.execution_time.schema.versions.v2027_02_28 import AddParamsToSupervisorTIRunContext

    added_in = next(v.value for v in get_bundle().versions if AddParamsToSupervisorTIRunContext in v.changes)
    # Versions are YYYY-MM-DD dates, so they order as strings.
    return schema_version >= added_in


def resolve_task_params(
    params: Mapping[str, TaskParam], dagrun_conf: dict[str, Any] | None
) -> dict[str, TaskParam]:
    """
    Merge the Dag run conf into *params*, validate them, and return each one with its resolved value.

    This does what ``process_params`` does for a Python task, so the conf only applies when this worker's
    ``[core] dag_run_conf_overrides_params`` is on. A key that only the conf has is kept, with no schema.

    :raises InvalidTaskParamError: A required param has no value, a value does not match its schema, the
        schema itself is not valid, or a ``$ref`` points outside the param's own schema.
    """
    declared = ParamsDict(
        {
            name: _NamedParam(
                name,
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
