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
import functools
import importlib.util
import sys
import textwrap
import tokenize
from pathlib import Path

import pytest

from airflow.sdk import DAG, TaskGroup, TriggerRule, task, teardown
from airflow.sdk.bases.decorator import (
    KNOWN_CONTEXT_KEYS,
    DecoratedOperator,
    Task,
    _strip_comment_lines_and_dedent,
    _TaskDecorator,
    is_async_callable,
)
from airflow.sdk.definitions.iterableoperator import IterableOperator

RAW_CODE = """
from airflow.sdk import task

@task.kubernetes(
    namespace="airflow",
    image="python:3.12",
)
def a_task():
##################
    return "success A"
"""


class DummyK8sDecoratedOperator(DecoratedOperator):
    custom_operator_name = "@task.kubernetes"


class TestBaseDecorator:
    @pytest.mark.parametrize("newline", ["\n", "\r\n"], ids=["lf", "crlf"])
    def test_dedent_with_bracketed_continuation_left_of_def(self, newline):
        source = (
            "    def render(topic):\n"
            "        return (\n"
            '  f"""Header\n'
            "    {f'## {topic}'}\n"
            '    # preserved"""\n'
            "        )\n"
        )
        cleaned = _strip_comment_lines_and_dedent(source.replace("\n", newline))

        assert "\r" not in cleaned
        namespace: dict = {}
        exec(compile(cleaned, "<extracted>", "exec"), namespace)
        assert namespace["render"]("Airflow") == "Header\n    ## Airflow\n    # preserved"

    @pytest.mark.parametrize(
        ("source", "error"),
        [
            ('def render():\n    return """unterminated\n# preserved', tokenize.TokenError),
            ("def render():\n    x = 1\n  return x\n", IndentationError),
        ],
    )
    def test_dedent_propagates_tokenization_errors(self, source, error):
        with pytest.raises(error):
            _strip_comment_lines_and_dedent(source)

    def test_get_python_source_strips_decorator_and_comment(self, tmp_path: Path):
        module_path = tmp_path / "tmp_mod.py"
        module_path.write_text(textwrap.dedent(RAW_CODE))

        spec = importlib.util.spec_from_file_location("tmp_mod", module_path)
        assert spec is not None
        assert spec.loader is not None
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)

        a_task_callable = module.a_task

        op = DummyK8sDecoratedOperator(task_id="t", python_callable=a_task_callable)
        cleaned = op.get_python_source()

        # Decorator & comment should be gone
        assert "@task.kubernetes" not in cleaned
        assert "##################" not in cleaned

        # Returned source must be valid Python
        ast.parse(cleaned)
        assert cleaned.lstrip().splitlines()[0].startswith("def a_task")

    def test_get_python_source_preserves_hash_lines_in_multiline_fstring(self, tmp_path: Path):
        code = textwrap.dedent(
            '''
            from airflow.sdk import task

            @task.kubernetes(image="python:3.12")
            def render(topic: str) -> str:
                # real comment should be stripped
                return f"""Write a short article.
            ## Topic
            {topic}
            ## Required section
            Return JSON only."""
            '''
        )
        module_path = tmp_path / "fstring_mod.py"
        module_path.write_text(code)

        spec = importlib.util.spec_from_file_location("fstring_mod", module_path)
        assert spec is not None
        assert spec.loader is not None
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)

        op = DummyK8sDecoratedOperator(task_id="t", python_callable=module.render, op_args=("Airflow",))
        cleaned = op.get_python_source()

        assert "@task.kubernetes" not in cleaned
        assert "# real comment should be stripped" not in cleaned
        assert "## Topic" in cleaned
        assert "## Required section" in cleaned

        namespace: dict = {}
        exec(compile(cleaned, "<extracted>", "exec"), namespace)
        assert namespace["render"]("Airflow") == module.render.function("Airflow")

    def test_get_python_source_preserves_hash_lines_in_triple_quoted_strings_and_inline_comments(
        self, tmp_path: Path
    ):
        code = textwrap.dedent(
            '''
            from airflow.sdk import task

            @task.kubernetes(image="python:3.12")
            def build_prompt() -> tuple[str, str, int]:
                """Docstring
                # preserved inside docstring
                """
            # column-0 comment should be stripped
                a = """line 1
            # col-0 hash inside double-quoted string
                # indented hash inside double-quoted string
            """
                b = \'\'\'
            # col-0 hash inside single-quoted string
                \'\'\'
                count = 1  # inline comment stays
                return a, b, count
            '''
        )
        module_path = tmp_path / "strings_mod.py"
        module_path.write_text(code)

        spec = importlib.util.spec_from_file_location("strings_mod", module_path)
        assert spec is not None
        assert spec.loader is not None
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)

        op = DummyK8sDecoratedOperator(task_id="t", python_callable=module.build_prompt)
        cleaned = op.get_python_source()

        assert "# column-0 comment should be stripped" not in cleaned
        assert "# preserved inside docstring" in cleaned
        assert "# col-0 hash inside double-quoted string" in cleaned
        assert "    # indented hash inside double-quoted string" in cleaned
        assert "# col-0 hash inside single-quoted string" in cleaned
        assert "count = 1  # inline comment stays" in cleaned

        namespace: dict = {}
        exec(compile(cleaned, "<extracted>", "exec"), namespace)
        assert namespace["build_prompt"]() == module.build_prompt.function()

    def test_get_python_source_indented_function_with_col0_comment_and_fstring(self, tmp_path: Path):
        code = textwrap.dedent(
            '''
            from airflow.sdk import task

            def make_callable():
                @task.kubernetes(image="python:3.12")
                def render(topic: str) -> str:
            # column-0 comment inside indented function
                    return f"""Header
            ## Section
                # indented inside string
            {topic}
            """
                return render
            '''
        )
        module_path = tmp_path / "nested_mod.py"
        module_path.write_text(code)

        spec = importlib.util.spec_from_file_location("nested_mod", module_path)
        assert spec is not None
        assert spec.loader is not None
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)

        fn = module.make_callable()
        op = DummyK8sDecoratedOperator(task_id="t", python_callable=fn, op_args=("Airflow",))
        cleaned = op.get_python_source()

        assert "@task.kubernetes" not in cleaned
        assert "# column-0 comment inside indented function" not in cleaned
        assert cleaned.lstrip().startswith("def render(")
        assert "## Section" in cleaned
        assert "    # indented inside string" in cleaned

        namespace: dict = {}
        exec(compile(cleaned, "<extracted>", "exec"), namespace)
        assert namespace["render"]("Airflow") == fn.function("Airflow")

    def test_get_python_source_handles_comment_after_closing_quotes_and_unicode_sep(self, tmp_path: Path):
        code = (
            "from airflow.sdk import task\n\n"
            "def make_callable():\n"
            '    @task.kubernetes(image="python:3.12")\n'
            "    def emit() -> str:\n"
            '        x = """a\u2028b\n'
            "# keep hash\n"
            '"""  # comment after closing quotes\n'
            "        # drop standalone comment after unicode line sep\n"
            "        return x\n"
            "    return emit\n"
        )
        module_path = tmp_path / "edge_mod.py"
        module_path.write_text(code, encoding="utf-8")

        spec = importlib.util.spec_from_file_location("edge_mod", module_path)
        assert spec is not None
        assert spec.loader is not None
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)

        fn = module.make_callable()
        op = DummyK8sDecoratedOperator(task_id="t", python_callable=fn)
        cleaned = op.get_python_source()

        assert "# keep hash" in cleaned
        assert "# comment after closing quotes" in cleaned
        assert "# drop standalone comment after unicode line sep" not in cleaned
        assert "return x" in cleaned

        namespace: dict = {}
        exec(compile(cleaned, "<extracted>", "exec"), namespace)
        assert namespace["emit"]() == fn.function()

    @pytest.mark.skipif(sys.version_info < (3, 14), reason="t-strings require Python 3.14+")
    def test_get_python_source_preserves_hash_lines_in_multiline_tstring(self, tmp_path: Path):
        code = textwrap.dedent(
            '''
            from airflow.sdk import task

            def make_callable():
                @task.kubernetes(image="python:3.12")
                def render(topic: str):
                    # comment to strip
                    return t"""Header
            ## Heading
            {topic}
            """
                return render
            '''
        )
        module_path = tmp_path / "tstring_mod.py"
        module_path.write_text(code, encoding="utf-8")

        spec = importlib.util.spec_from_file_location("tstring_mod", module_path)
        assert spec is not None
        assert spec.loader is not None
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)

        fn = module.make_callable()
        op = DummyK8sDecoratedOperator(task_id="t", python_callable=fn, op_args=("Airflow",))
        cleaned = op.get_python_source()

        assert "@task.kubernetes" not in cleaned
        assert "# comment to strip" not in cleaned
        assert "## Heading" in cleaned
        assert cleaned.lstrip().startswith("def render(")
        ast.parse(cleaned)

    def test_docstring_used_as_doc_md_is_dedented(self):
        @task
        def my_task():
            """Summary line.

            Body line indented under the function.
            """

        op = my_task().operator

        assert op.doc_md == "Summary line.\n\nBody line indented under the function."

    @pytest.mark.parametrize("use_task_group", [False, True], ids=["task_id", "task_group"])
    def test_unique_task_id_escapes_regex_metacharacters(self, use_task_group):
        with DAG("test_dag"):

            @task(task_id="processXdata__99")
            def unrelated_task():
                pass

            unrelated_task()

            if use_task_group:
                with TaskGroup("process"):

                    @task(task_id="data")
                    def process_data():
                        pass

                    first = process_data()
                    second = process_data()
                    third = process_data()
            else:

                @task(task_id="process.data")
                def process_data():
                    pass

                first = process_data()
                second = process_data()
                third = process_data()

        assert first.operator.task_id == "process.data"
        assert second.operator.task_id == "process.data__1"
        assert third.operator.task_id == "process.data__2"


class DummyDecoratedOperator(DecoratedOperator):
    custom_operator_name = "@task.dummy"

    def execute(self, context):
        return self.python_callable(*self.op_args, **self.op_kwargs)


class TestDefaultFillingLogic:
    @pytest.mark.parametrize(
        ("func", "kwargs", "args"),
        [
            pytest.param(
                lambda: 42,
                {},
                [],
                id="no_params",
            ),
            pytest.param(
                lambda x, y=99: (x, y),
                {"x": 1},
                [],
                id="param_after_first_default_is_given_none",
            ),
            pytest.param(
                lambda a, b=5, c=None: (a, b, c),
                {"a": 1},
                [],
                id="all_params_after_first_default_already_have_defaults",
            ),
            pytest.param(
                lambda a, b, c=99: (a, b, c),
                {},
                [1, 2],
                id="single_trailing_optional",
            ),
        ],
    )
    def test_construction_succeeds(self, func, kwargs, args):
        op = make_op(func, op_kwargs=kwargs, op_args=args)
        assert op is not None

    def test_construction_succeeds_with_context_key_params(self):
        def foo(ds, my_data):
            return my_data

        assert make_op(foo, op_args=[None, None]) is not None

    def test_context_key_default_none_does_not_raise(self):
        ctx_key = next(iter(sorted(KNOWN_CONTEXT_KEYS)))
        f = _make_func(f"def dummy_task(x, {ctx_key}=None): return x")
        assert make_op(f, op_kwargs={"x": 1}) is not None

    def test_context_key_with_non_none_default_raises(self):
        ctx_key = next(iter(sorted(KNOWN_CONTEXT_KEYS)))
        f = _make_func(f"def dummy_task(x, {ctx_key}='bad_default'): return x")
        with pytest.raises(ValueError, match="can't have a default other than None"):
            make_op(f, op_kwargs={"x": 1})

    @pytest.mark.parametrize(
        ("func_src", "op_kwargs"),
        [
            pytest.param(
                "def dummy_task({ctx0}, x, y=10): return (x, y)",
                {"x": 1},
                id="context_key_before_first_default_shifts_boundary",
            ),
            pytest.param(
                "def dummy_task(x, y=5, {ctx0}=None): return (x, y)",
                {"x": 1},
                id="context_key_after_regular_default",
            ),
            pytest.param(
                "def dummy_task(a, {ctx0}=None, b=7, {ctx1}=None): return (a, b)",
                {"a": 1},
                id="multiple_context_keys_mixed_with_regular_defaults",
            ),
            pytest.param(
                "def dummy_task({ctx0}, x, y=10): return (x, y)",
                {"x": 42},
                id="required_param_between_context_key_and_regular_default_gets_none",
            ),
            pytest.param(
                "def dummy_task({ctx0}=None, {ctx1}=None, {ctx2}=None): return True",
                {},
                id="context_key_only_signature",
            ),
        ],
    )
    def test_context_key_construction_succeeds(self, func_src, op_kwargs):
        """All context-key signature shapes must construct without raising."""

        ctx_keys = sorted(KNOWN_CONTEXT_KEYS)
        src = func_src.format(
            ctx0=ctx_keys[0],
            ctx1=ctx_keys[1] if len(ctx_keys) > 1 else ctx_keys[0],
            ctx2=ctx_keys[2] if len(ctx_keys) > 2 else ctx_keys[0],
        )
        op = make_op(_make_func(src), op_kwargs=op_kwargs)
        assert op is not None

    def test_non_context_param_after_context_key_gets_none_injected(self):
        ctx_key = next(iter(sorted(KNOWN_CONTEXT_KEYS)))
        f = _make_func(f"def dummy_task({ctx_key}, a): ...")
        assert make_op(f, op_kwargs={"a": "2024-01-01"}) is not None

    def test_non_context_param_after_context_key_without_value_raises(self):
        ctx_key = next(iter(sorted(KNOWN_CONTEXT_KEYS)))
        f = _make_func(f"def dummy_task({ctx_key}, a): ...")
        with pytest.raises(TypeError, match="missing required argument"):
            make_op(f)

    @pytest.mark.parametrize("name", ["deadline", "callback"])
    def test_callback_only_context_key_is_a_regular_task_argument(self, name):
        """Only callbacks have these keys in their context, so tasks can map over and require them."""

        def takes_deadline(deadline):
            return deadline

        def takes_callback(callback):
            return callback

        f = task({"deadline": takes_deadline, "callback": takes_callback}[name])

        assert name not in KNOWN_CONTEXT_KEYS
        with DAG(f"{name}_arg"):
            f.expand(**{name: [1, 2]})
            f.partial().expand(**{name: [1, 2]})
            with pytest.raises(TypeError, match=name):
                f()

    def test_bind_validation_fails_for_missing_required_args(self):
        """Truly required args with no supplied value must still cause a bind failure."""

        def dummy_task(required_arg):
            return required_arg

        with pytest.raises(TypeError):
            make_op(dummy_task)

    def test_bind_validation_hints_for_accidental_task_decorator_call(self):
        @task
        def sleep():
            sleep(3600)

        with pytest.raises(
            TypeError,
            match="too many positional arguments.*@task-decorated function shadows another callable",
        ):
            sleep.function()

    def test_bind_validation_plain_arity_error_has_no_accidental_call_hint(self):
        @task
        def dummy_task(required_arg):
            return required_arg

        with pytest.raises(TypeError) as ctx:
            dummy_task(1, 2)

        assert "@task-decorated function shadows another callable" not in str(ctx.value)

    def test_bind_validation_missing_required_args_has_no_accidental_call_hint(self):
        def dummy_task(required_arg):
            return required_arg

        with pytest.raises(TypeError) as ctx:
            make_op(dummy_task)

        assert "@task-decorated function shadows another callable" not in str(ctx.value)

    def test_variadic_and_keyword_only_params_are_not_assigned_defaults(self):
        """Construction succeeds when variadic and keyword-only params are present."""

        def dummy_task(a, b=1, *args, kw_required, **kwargs):
            return a, b, args, kw_required, kwargs

        assert make_op(dummy_task, op_kwargs={"a": 1, "kw_required": "x"}) is not None

    @pytest.mark.parametrize(
        ("kwargs", "match"),
        [
            pytest.param(
                {"task_id": "fetch_{}".format},
                "Expected 'task_id' to be .*, got builtin_function_or_method",
                id="task_id_bound_method",
            ),
            pytest.param(
                {"retries": "three"},
                "Expected 'retries' to be .*, got str",
                id="retries_string",
            ),
            pytest.param(
                {"queue": 42},
                "Expected 'queue' to be .*, got int",
                id="queue_int",
            ),
            pytest.param(
                {"priority_weight": 1.5},
                "Expected 'priority_weight' to be .*, got float",
                id="priority_weight_float",
            ),
        ],
    )
    def test_wrong_arg_type_raises_type_error_at_decoration_time(self, kwargs, match):
        """Non-matching types for operator kwargs raise TypeError at decoration time."""
        with pytest.raises(TypeError, match=match):

            @task(**kwargs)
            def my_task():
                return 1


def make_op(func, op_args=None, op_kwargs=None, **kwargs):
    return DummyDecoratedOperator(
        task_id="test_task",
        python_callable=func,
        op_args=op_args or [],
        op_kwargs=op_kwargs or {},
        **kwargs,
    )


def _make_func(src: str):
    ns: dict = {}
    exec(src, ns)
    return next(v for v in ns.values() if callable(v))


def simple_decorator(fn):
    @functools.wraps(fn)
    def wrapper(*args, **kwargs):
        return fn(*args, **kwargs)

    return wrapper


def decorator_without_wraps(fn):
    def wrapper(*args, **kwargs):
        return fn(*args, **kwargs)

    return wrapper


async def async_fn():
    return 42


def sync_fn():
    return 42


@simple_decorator
async def wrapped_async_fn():
    return 42


@simple_decorator
def wrapped_sync_fn():
    return 42


@decorator_without_wraps
async def wrapped_async_fn_no_wraps():
    return 42


@simple_decorator
@simple_decorator
async def multi_wrapped_async_fn():
    return 42


async def async_with_args(x, y):
    return x + y


def sync_with_args(x, y):
    return x + y


class AsyncCallable:
    async def __call__(self):
        return 42


class SyncCallable:
    def __call__(self):
        return 42


class WrappedAsyncCallable:
    @simple_decorator
    async def __call__(self):
        return 42


class TestAsyncCallable:
    def test_plain_async_function(self):
        assert is_async_callable(async_fn)

    def test_plain_sync_function(self):
        assert not is_async_callable(sync_fn)

    def test_wrapped_async_function_with_wraps(self):
        assert is_async_callable(wrapped_async_fn)

    def test_wrapped_sync_function_with_wraps(self):
        assert not is_async_callable(wrapped_sync_fn)

    def test_wrapped_async_function_without_wraps(self):
        """
        Without functools.wraps, inspect.unwrap cannot recover the coroutine.
        This documents expected behavior.
        """
        assert not is_async_callable(wrapped_async_fn_no_wraps)

    def test_multi_wrapped_async_function(self):
        assert is_async_callable(multi_wrapped_async_fn)

    def test_partial_async_function(self):
        fn = functools.partial(async_with_args, 1)
        assert is_async_callable(fn)

    def test_partial_sync_function(self):
        fn = functools.partial(sync_with_args, 1)
        assert not is_async_callable(fn)

    def test_nested_partial_async_function(self):
        fn = functools.partial(
            functools.partial(async_with_args, 1),
            2,
        )
        assert is_async_callable(fn)

    def test_async_callable_class(self):
        assert is_async_callable(AsyncCallable())

    def test_sync_callable_class(self):
        assert not is_async_callable(SyncCallable())

    def test_wrapped_async_callable_class(self):
        assert is_async_callable(WrappedAsyncCallable())

    def test_partial_callable_class(self):
        fn = functools.partial(AsyncCallable())
        assert is_async_callable(fn)

    @pytest.mark.parametrize("value", [None, 42, "string", object()])
    def test_non_callable(self, value):
        assert not is_async_callable(value)

    def test_task_decorator_async_function(self):
        @task
        async def async_task_fn():
            return 42

        assert is_async_callable(async_task_fn)

    def test_task_decorator_sync_function(self):
        @task
        def sync_task_fn():
            return 42

        assert not is_async_callable(sync_task_fn)


class TestTaskDecoratorIterationConcurrency:
    """iteration_concurrency only has meaning for Dynamic Task Iteration (as the indexed task thread count
    consumed by IterableOperator via .iterate()/.iterate_kwargs()). A plain
    .expand()/.expand_kwargs() on a @task-decorated function never reaches that code path, so it
    must be rejected instead of silently accepted as a dead value -- mirroring OperatorPartial."""

    def test_direct_call_rejects_iteration_concurrency(self):
        """Calling a @task-decorated function directly (no .expand()/.iterate()) constructs the
        operator right away via BaseOperator.__init__, so iteration_concurrency must be rejected."""
        with DAG("test_dag"):

            @task(iteration_concurrency=2)
            def add_one(x):
                return x + 1

            with pytest.raises(TypeError, match=r"only accepted by \.iterate\(\)"):
                add_one(1)

    def test_expand_rejects_iteration_concurrency(self):
        with DAG("test_dag"):

            @task(iteration_concurrency=2)
            def add_one(x):
                return x + 1

            with pytest.raises(TypeError, match=r"only accepted by \.iterate\(\)"):
                add_one.expand(x=[1, 2, 3])

    def test_expand_kwargs_rejects_iteration_concurrency(self):
        with DAG("test_dag"):

            @task(iteration_concurrency=2)
            def add_one(x):
                return x + 1

            with pytest.raises(TypeError, match=r"only accepted by \.iterate\(\)"):
                add_one.expand_kwargs([{"x": 1}, {"x": 2}])

    def test_iterate_accepts_iteration_concurrency(self):
        """.iterate() is the one entry point where iteration_concurrency is meaningful: it produces an
        IterableOperator, which reads iteration_concurrency out of partial_kwargs as max_workers rather
        than forwarding it to BaseOperator.__init__."""

        with DAG("test_dag"):

            @task(iteration_concurrency=2)
            def add_one(x):
                return x + 1

            xcom_arg = add_one.iterate(x=[1, 2, 3])

            assert isinstance(xcom_arg.operator, IterableOperator)
            assert xcom_arg.operator.max_workers == 2

    def test_iterate_kwargs_accepts_iteration_concurrency(self):
        """.iterate_kwargs() is the list-of-dicts counterpart to .iterate() and must accept
        iteration_concurrency the same way."""

        with DAG("test_dag"):

            @task(iteration_concurrency=2)
            def add_one(x):
                return x + 1

            xcom_arg = add_one.iterate_kwargs([{"x": 1}, {"x": 2}])

            assert isinstance(xcom_arg.operator, IterableOperator)
            assert xcom_arg.operator.max_workers == 2


def test_iterate_without_arguments_names_iterate_in_the_error():
    with DAG("test_dag"):

        @task
        def add_one(x):
            return x + 1

        with pytest.raises(TypeError, match="no arguments to iterate against"):
            add_one.iterate()


@pytest.mark.parametrize(("method", "noun"), [("expand", "mapping"), ("iterate", "iterating")])
def test_expand_and_iterate_refuse_upstream_input_under_trigger_rule_always(method, noun):
    """``expand()`` and ``iterate()`` share their checks: each names itself in the message."""
    with DAG("test_dag"):

        @task
        def numbers():
            return [1, 2]

        @task(trigger_rule="always")
        def add_one(x):
            return x + 1

        with pytest.raises(ValueError, match=f"Task-generated {noun} within a task using '{method}'"):
            getattr(add_one, method)(x=numbers())


@pytest.mark.parametrize(("method", "noun"), [("expand_kwargs", "mapping"), ("iterate_kwargs", "iterating")])
def test_expand_kwargs_and_iterate_kwargs_share_their_checks(method, noun):
    with DAG("test_dag"):

        @task
        def number():
            return 1

        @task
        def add_one(x):
            return x + 1

        @task(trigger_rule="always")
        def add_one_always(x):
            return x + 1

        with pytest.raises(TypeError, match="expected XComArg or list\\[dict\\], not list"):
            getattr(add_one, method)([1])
        with pytest.raises(ValueError, match=f"Task-generated {noun} within a task using '{method}'"):
            getattr(add_one_always, method)([{"x": number()}])


def test_iterate_gives_a_teardown_task_the_teardown_trigger_rule():
    """The teardown rule ``expand()`` applies holds for ``iterate()`` too."""

    with DAG("test_dag"):

        @teardown
        def clean_up(x):
            return x

        xcom_arg = clean_up.iterate(x=[1, 2])

    assert xcom_arg.operator.trigger_rule == TriggerRule.ALL_DONE_SETUP_SUCCESS


def test_iterate_ignores_multiple_outputs_inferred_from_return_annotation():
    with DAG("test_dag"):

        @task
        def to_dict(x) -> dict:
            return {"x": x}

        assert to_dict.multiple_outputs is True
        xcom_arg = to_dict.iterate(x=[1, 2, 3])

        assert xcom_arg.operator.multiple_outputs is False


def test_task_protocol_declares_every_method_of_a_decorated_callable():
    """
    ``@task`` is typed as returning ``Task``, so a public method ``_TaskDecorator`` has and ``Task``
    does not declare, such as ``.iterate()``, is an attribute error under a type checker.
    """

    def public_methods(cls):
        return {name for name, value in vars(cls).items() if not name.startswith("_") and callable(value)}

    assert public_methods(_TaskDecorator) <= public_methods(Task)


@pytest.mark.parametrize("kwargs", [pytest.param(5, id="int"), pytest.param([1, 2], id="list-of-ints")])
@pytest.mark.parametrize("trigger_rule", [TriggerRule.ALL_SUCCESS, TriggerRule.ALWAYS])
def test_expand_kwargs_rejects_a_value_that_is_not_xcomarg_or_list_of_dicts(kwargs, trigger_rule):
    @task(trigger_rule=trigger_rule)
    def f(x): ...

    with DAG("d"), pytest.raises(TypeError, match="expected XComArg or list\\[dict\\]"):
        f.expand_kwargs(kwargs)
