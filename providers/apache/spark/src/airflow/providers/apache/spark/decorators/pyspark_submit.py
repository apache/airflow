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

import inspect
import json
import os
from collections.abc import Callable, Sequence
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING, Any

from airflow.providers.apache.spark.operators.spark_pyspark import SPARK_CONTEXT_KEYS
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.providers.common.compat.sdk import (
    DecoratedOperator,
    TaskDecorator,
    task_decorator_factory,
)

if TYPE_CHECKING:
    from airflow.providers.common.compat.sdk import Context

_SCRIPT_MAIN = """

if __name__ == "__main__":
    import json

    from pyspark.sql import SparkSession

    spark = SparkSession.builder.getOrCreate()
    try:
        args = json.loads({args!r})
        kwargs = json.loads({kwargs!r})
        {inject}{function}(*args, **kwargs)
    finally:
        spark.stop()
"""


class _PySparkSubmitDecoratedOperator(DecoratedOperator, SparkSubmitOperator):
    """
    Submit a decorated Python callable as a PySpark application with ``spark-submit``.

    The callable is written to a temporary script that runs where Spark runs the driver, which may
    be a cluster without Airflow, so the arguments must be JSON serializable and the return value
    is not pushed to XCom.
    """

    custom_operator_name = "@task.pyspark_submit"

    template_fields: Sequence[str] = (
        *SparkSubmitOperator.template_fields,
        "op_args",
        "op_kwargs",
    )

    def __init__(
        self,
        *,
        python_callable: Callable,
        op_args: Sequence | None = None,
        op_kwargs: dict | None = None,
        **kwargs,
    ) -> None:
        for name in ("application", "application_args"):
            if name in kwargs:
                raise ValueError(
                    f"{self.custom_operator_name} does not accept {name!r}: the decorated function is "
                    "the application, and its arguments are passed when the function is called."
                )
        signature = inspect.signature(python_callable)
        try:
            bound = signature.bind_partial(*(op_args or ()), **(op_kwargs or {})).arguments
        except TypeError:
            # DecoratedOperator raises the binding error, with its hints, below.
            bound = dict(op_kwargs or {})
        passed_context = [key for key in SPARK_CONTEXT_KEYS if key in bound]
        if passed_context:
            raise ValueError(
                f"{self.custom_operator_name} injects {passed_context[0]!r}, so do not pass it, and pass "
                "the other arguments of the function by keyword."
            )

        # Give spark and sc a None default so that calls without them bind, and give a None default to
        # the positional parameters after them too, because a parameter without a default cannot follow
        # one with a default. The check after super().__init__ requires them again.
        positional_kinds = (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)
        parameters = []
        after_default = False
        for param in signature.parameters.values():
            needs_default = param.name in SPARK_CONTEXT_KEYS or (
                after_default and param.kind in positional_kinds and param.default is param.empty
            )
            parameters.append(param.replace(default=None) if needs_default else param)
            after_default = after_default or (
                param.kind in positional_kinds and (needs_default or param.default is not param.empty)
            )
        # Only DecoratedOperator's binding check needs the defaults, so the callable gets its own
        # signature back afterwards; a later call of the decorated function starts from it again.
        own_signature = vars(python_callable).get("__signature__")
        python_callable.__signature__ = signature.replace(parameters=parameters)  # type: ignore[attr-defined]
        try:
            super().__init__(
                python_callable=python_callable,
                op_args=op_args,
                op_kwargs=op_kwargs,
                **kwargs,
            )
        finally:
            python_callable.__signature__ = own_signature  # type: ignore[attr-defined]

        # The callable runs on the Spark driver, where nothing fills in a missing argument, including
        # the Airflow context parameters that DecoratedOperator would pass when it runs the callable.
        if not kwargs.get("_airflow_mapped_validation_only"):
            unbound = [
                name
                for name, param in signature.parameters.items()
                if name not in SPARK_CONTEXT_KEYS
                and name not in bound
                and param.default is param.empty
                and param.kind not in (param.VAR_POSITIONAL, param.VAR_KEYWORD)
            ]
            if unbound:
                raise ValueError(
                    f"Pass {unbound[0]!r} when calling the function: {self.custom_operator_name} runs it on "
                    "the Spark driver, which has no Airflow context to fill it in. Use a templated value "
                    'for a context value, for example ds="{{ ds }}".'
                )

    def execute(self, context: Context) -> None:
        try:
            args = json.dumps(list(self.op_args))
            kwargs = json.dumps(dict(self.op_kwargs))
        except TypeError as err:
            raise TypeError(
                f"The arguments of a {self.custom_operator_name} task must be JSON serializable, because "
                f"they are passed to the Spark driver in the script: {err}"
            ) from err

        parameters = inspect.signature(self.python_callable).parameters
        inject = "".join(
            f'kwargs["{key}"] = {value}\n        '
            for key, value in (("spark", "spark"), ("sc", "spark.sparkContext"))
            if key in parameters
        )
        script = (
            "from __future__ import annotations\n\n"
            + self.get_python_source()
            + _SCRIPT_MAIN.format(
                args=args, kwargs=kwargs, inject=inject, function=self.python_callable.__name__
            )
        )

        with TemporaryDirectory(prefix="pyspark_submit") as tmp_dir:
            self.application = os.path.join(tmp_dir, f"{self.python_callable.__name__}.py")
            with open(self.application, "w") as script_file:
                script_file.write(script)
            super().execute(context)


def pyspark_submit_task(
    python_callable: Callable | None = None,
    multiple_outputs: bool | None = None,
    **kwargs: Any,
) -> TaskDecorator:
    """
    Wrap a function into a task that submits it as a PySpark application with ``spark-submit``.

    Accepts the arguments of :class:`~airflow.providers.apache.spark.operators.spark_submit.SparkSubmitOperator`
    except ``application`` and ``application_args``.

    :param python_callable: Function to submit. It is injected with ``spark`` (a SparkSession) and
        ``sc`` (its SparkContext) when it declares those parameters.
    :param multiple_outputs: Not supported: the function runs on the Spark driver, so its return value
        is not pushed to XCom.
    """
    if multiple_outputs:
        raise ValueError(
            "@task.pyspark_submit does not support multiple_outputs: the function runs on the Spark "
            "driver, so its return value is not pushed to XCom."
        )
    return task_decorator_factory(
        python_callable=python_callable,
        # Disables inferring multiple_outputs from a Mapping return annotation.
        multiple_outputs=False,
        decorated_operator_class=_PySparkSubmitDecoratedOperator,
        **kwargs,
    )
