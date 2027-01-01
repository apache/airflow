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

import ast
import inspect
import textwrap
import warnings
from collections.abc import Callable
from typing import TYPE_CHECKING, Any, cast

from airflow.providers.common.compat.sdk import (
    DecoratedOperator,
    TaskDecorator,
    task_decorator_factory,
)

if TYPE_CHECKING:
    from airflow.providers.common.compat.sdk import Context


def _check_empty_body(python_source: str) -> None:
    module = ast.parse(python_source)

    if len(module.body) != 1:
        raise RuntimeError("Expected a single statement")
    fn = module.body[0]
    if not isinstance(fn, ast.FunctionDef):
        raise RuntimeError("Expected a single sync function")
    for stmt in fn.body:
        if isinstance(stmt, ast.Pass):
            continue
        if isinstance(stmt, ast.Expr):
            if isinstance(stmt.value, ast.Constant) and isinstance(stmt.value.value, (str, type(...))):
                continue

        raise ValueError(
            f"Functions passed to @task.stub must be an empty function (`pass`, or `...` only) (got {stmt})"
        )


# The arguments Lang SDK ADR-0020 takes away from a stub task.
_UNSUPPORTED_ARGS = (
    "email",
    "on_execute_callback",
    "on_failure_callback",
    "on_retry_callback",
    "on_skipped_callback",
    "on_success_callback",
)
_UNSUPPORTED_REASON = (
    "stub tasks execute on a lang-sdk runtime, which runs no Python task callback and sends no email"
)


def _reject_unsupported_args(kwargs: dict[str, Any]) -> None:
    if rejected := [f"`{name}`" for name in _UNSUPPORTED_ARGS if kwargs.get(name)]:
        raise ValueError(f"@task.stub does not support {', '.join(rejected)}: {_UNSUPPORTED_REASON}.")


class _StubOperator(DecoratedOperator):
    custom_operator_name: str = "@task.stub"

    # Read by core Dag serialization to materialize the TaskFlow arg-binding spec.
    is_stub: bool = True

    def __init__(
        self,
        *,
        python_callable: Callable,
        task_id: str,
        **kwargs,
    ) -> None:
        # Unmapping passes what a mapped stub inherited from default_args as its own arguments.
        if not getattr(self, "_BaseOperator__from_mapped", False):
            _reject_unsupported_args(kwargs)
            default_args = kwargs.get("default_args") or {}
            dropped = [name for name in _UNSUPPORTED_ARGS if name not in kwargs and default_args.get(name)]
            if dropped:
                names = ", ".join(f"`{name}`" for name in dropped)
                warnings.warn(
                    f"@task.stub task {task_id!r} drops {names} set in `default_args`: {_UNSUPPORTED_REASON}. "
                    "Pass `None` for them to @task.stub to silence this warning.",
                    UserWarning,
                    stacklevel=3,
                )
                # An explicit None keeps BaseOperator from filling them from default_args.
                kwargs.update(dict.fromkeys(dropped))
        super().__init__(
            python_callable=python_callable,
            task_id=task_id,
            **kwargs,
        )
        # A retry_policy is user Python evaluated in-process by the task runner. Stub tasks
        # execute on a remote/native worker via the Task Execution Interface and never run the
        # Python task runner, so the policy would silently never fire. Reject it up front.
        # (retries is fine -- the server computes retry eligibility regardless of runtime.)
        if getattr(self, "retry_policy", None) is not None:
            raise ValueError(
                "@task.stub does not support `retry_policy`: it runs Python in-process, but stub "
                "tasks execute on a lang-sdk runtime and never evaluate the policy. Use `retries` "
                "instead."
            )
        _check_empty_body(self.get_python_source())

    def execute(self, context: Context) -> Any:
        raise RuntimeError(
            "@task.stub should not be executed directly -- we expected this to go to a remote worker. "
            "Check your pool and worker configs"
        )


def stub(
    python_callable: Callable | None = None,
    queue: str | None = None,
    executor: str | None = None,
    **kwargs,
) -> TaskDecorator:
    """
    Define a stub task in the DAG.

    Stub tasks exist in the Dag graph only, but the execution must happen in an external
    environment via the Task Execution Interface.

    """
    # A mapped stub never runs the operator's constructor while the Dag is parsed, so check the
    # arguments and the body here to make a bad one an import error for mapped stubs too.
    _reject_unsupported_args(kwargs)
    if python_callable is not None:
        if callable(python_callable):
            _check_empty_body(_get_source(python_callable))
        return task_decorator_factory(
            decorated_operator_class=_StubOperator,
            python_callable=python_callable,
            queue=queue,
            executor=executor,
            **kwargs,
        )

    # One factory for every function, so a reused decorator names its tasks as ``@task`` does.
    factory = task_decorator_factory(
        decorated_operator_class=_StubOperator,
        queue=queue,
        executor=executor,
        **kwargs,
    )

    def decorate(fn: Callable) -> Any:
        if callable(fn):
            _check_empty_body(_get_source(fn))
        return factory(fn)

    return cast("TaskDecorator", decorate)


def _get_source(fn: Callable) -> str:
    lines = [line for line in inspect.getsource(fn).splitlines() if not line.strip().startswith("#")]
    return textwrap.dedent("\n".join(lines))
