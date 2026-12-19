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
from __future__ import annotations

import sys
from collections import deque
from contextvars import ContextVar
from types import ModuleType
from typing import TYPE_CHECKING, Any, Generic, TypeVar

from airflow.sdk.definitions.dag import DAG
from airflow.sdk.definitions.taskgroup import TaskGroup

if TYPE_CHECKING:
    from airflow.sdk.definitions.context import Context

T = TypeVar("T")

__all__ = ["DagContext", "TaskGroupContext"]

# This is a global variable that stores the current Task context.
# It is used to push the Context dictionary when Task starts execution
# and it is used to retrieve the current context in PythonOperator or Taskflow API via
# the `get_current_context` function.
_CURRENT_CONTEXT: list[Context] = []
# A shared task host needs one stack per task, including its async context copies.
_thread_context: ContextVar[list[Context] | None] = ContextVar("thread_context", default=None)


def _get_context_stack() -> list[Context]:
    stack = _thread_context.get()
    return _CURRENT_CONTEXT if stack is None else stack


# The contexts of the iterations of an iterated task, pushed on top of the task's own context.
# Iterations run concurrently in one process, in worker threads and asyncio tasks, so each one's
# context lives in a ContextVar and is seen by its own execution only. The task's context stays in
# the module-level list above, where any thread of the process finds it, including one the task
# started itself, whose ContextVars start out empty.
_INDEXED_CONTEXT: ContextVar[tuple[Context, ...]] = ContextVar("_indexed_context", default=())


def _get_current_context() -> Context:
    if indexed := _INDEXED_CONTEXT.get():
        return indexed[-1]
    if not (stack := _get_context_stack()):
        raise RuntimeError(
            "Current context was requested but no context was found! Are you running within an Airflow task?"
        )
    return stack[-1]


# In order to add a `@classproperty`-like thing we need to define a property on a metaclass.
class ContextStackMeta(type):
    _context: deque

    # TODO: Task-SDK:
    # share_parent_context can go away once the Dag and TaskContext manager in airflow.models are removed and
    # everything uses sdk fully for definition/parsing
    def __new__(cls, name, bases, namespace, share_parent_context: bool = False, **kwargs: Any):
        if not share_parent_context:
            namespace["_context"] = deque()

        new_cls = super().__new__(cls, name, bases, namespace, **kwargs)

        return new_cls

    @property
    def active(self) -> bool:
        """The active property says if any object is currently in scope."""
        return bool(self._context)


class ContextStack(Generic[T], metaclass=ContextStackMeta):
    _context: deque[T]

    @classmethod
    def push(cls, obj: T):
        cls._context.appendleft(obj)

    @classmethod
    def pop(cls) -> T | None:
        return cls._context.popleft()

    @classmethod
    def get_current(cls) -> T | None:
        try:
            return cls._context[0]
        except IndexError:
            return None


class DagContext(ContextStack[DAG]):
    """
    Dag context is used to keep the current Dag when Dag is used as ContextManager.

    You can use Dag as context:

    .. code-block:: python

        with DAG(
            dag_id="example_dag",
            default_args=default_args,
            schedule="0 0 * * *",
            dagrun_timeout=timedelta(minutes=60),
        ) as dag:
            ...

    If you do this the context stores the Dag and whenever new task is created, it will use
    such stored Dag as the parent Dag.

    """

    autoregistered_dags: set[tuple[DAG, ModuleType]] = set()
    current_autoregister_module_name: str | None = None

    @classmethod
    def pop(cls) -> DAG | None:
        dag = super().pop()
        # In a few cases around serialization we explicitly push None in to the stack
        if cls.current_autoregister_module_name is not None and dag and getattr(dag, "auto_register", True):
            mod = sys.modules[cls.current_autoregister_module_name]
            cls.autoregistered_dags.add((dag, mod))
        return dag

    @classmethod
    def get_current_dag(cls) -> DAG | None:
        return cls.get_current()


class TaskGroupContext(ContextStack[TaskGroup]):
    """TaskGroup context is used to keep the current TaskGroup when TaskGroup is used as ContextManager."""

    @classmethod
    def get_current(cls, dag: DAG | None = None) -> TaskGroup | None:
        if current := super().get_current():
            return current
        if dag := dag or DagContext.get_current():
            # If there's currently a DAG but no TaskGroup, return the root TaskGroup of the dag.
            return dag.task_group
        return None
