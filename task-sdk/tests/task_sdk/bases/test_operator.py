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

import asyncio
import copy
import logging
import os
import uuid
import warnings
from datetime import UTC, date, datetime, timedelta
from typing import Any, NamedTuple
from unittest import mock

import jinja2
import pytest
import structlog

from airflow.sdk import DAG, Label, TaskGroup, task as task_decorator
from airflow.sdk._shared.secrets_masker import _secrets_masker, mask_secret
from airflow.sdk.bases.operator import (
    BaseAsyncOperator,
    BaseOperator,
    BaseOperatorMeta,
    ExecutorSafeguard,
    chain,
    chain_linear,
    cross_downstream,
    event_loop,
)
from airflow.sdk.definitions.param import ParamsDict
from airflow.sdk.definitions.template import literal
from airflow.triggers.base import StartTriggerArgs

DEFAULT_DATE = datetime(2016, 1, 1, tzinfo=UTC)


class ClassWithCustomAttributes:
    """Class for testing purpose: allows to create objects with custom attributes in one single statement."""

    def __init__(self, **kwargs):
        for key, value in kwargs.items():
            setattr(self, key, value)

    def __str__(self):
        return f"{ClassWithCustomAttributes.__name__}({str(self.__dict__)})"

    def __repr__(self):
        return self.__str__()

    def __eq__(self, other):
        return self.__dict__ == other.__dict__

    def __hash__(self):
        return hash(self.__dict__)

    def __ne__(self, other):
        return not self.__eq__(other)


# Objects with circular references (for testing purpose)
object1 = ClassWithCustomAttributes(attr="{{ foo }}_1", template_fields=["ref"])
object2 = ClassWithCustomAttributes(attr="{{ foo }}_2", ref=object1, template_fields=["ref"])
setattr(object1, "ref", object2)


class MockNamedTuple(NamedTuple):
    var1: str
    var2: str


# Essentially similar to airflow.models.baseoperator.BaseOperator
class FakeOperator(metaclass=BaseOperatorMeta):
    def __init__(self, test_param, params=None, default_args=None):
        self.test_param = test_param

    def _set_xcomargs_dependencies(self): ...


class FakeSubClass(FakeOperator):
    def __init__(self, test_sub_param, test_param, **kwargs):
        super().__init__(test_param=test_param, **kwargs)
        self.test_sub_param = test_sub_param


class DeprecatedOperator(BaseOperator):
    def __init__(self, **kwargs):
        warnings.warn("This operator is deprecated.", DeprecationWarning, stacklevel=2)
        super().__init__(**kwargs)


class MockOperator(BaseOperator):
    """Operator for testing purposes."""

    template_fields = ("arg1", "arg2")

    def __init__(self, arg1: str = "", arg2: str = "", **kwargs):
        super().__init__(**kwargs)
        self.arg1 = arg1
        self.arg2 = arg2
        if self.start_from_trigger:
            self.start_trigger_args = StartTriggerArgs(
                trigger_cls="trigger_cls",
                next_method="next_method",
                trigger_kwargs={"arg1": arg1, "arg2": arg2},
            )


class TestBaseOperator:
    def setup_method(self, method):
        MockOperator.start_from_trigger = False

    # Since we have a custom metaclass, lets double check the behaviour of
    # passing args in the wrong way (args etc)
    def test_kwargs_only(self):
        with pytest.raises(TypeError, match="keyword arguments"):
            BaseOperator("task_id")

    def test_missing_kwarg(self):
        with pytest.raises(TypeError, match="missing keyword argument"):
            FakeOperator(task_id="task_id")

    def test_missing_kwargs(self):
        with pytest.raises(TypeError, match="missing keyword arguments"):
            FakeSubClass(task_id="task_id")

    def test_baseoperator_raises_exception_when_task_id_plus_taskgroup_id_exceeds_250_chars(self):
        with DAG(dag_id="foo"), TaskGroup("A"):
            with pytest.raises(ValueError, match="The key has to be less than 250 characters"):
                BaseOperator(task_id="1" * 249)

    def test_baseoperator_with_task_id_and_taskgroup_id_less_than_250_chars(self):
        with DAG(dag_id="foo", schedule=None), TaskGroup("A" * 10):
            BaseOperator(task_id="1" * 239)

    def test_baseoperator_with_task_id_less_than_250_chars(self):
        """Test exception is not raised when operator task id  < 250 chars."""
        with DAG(dag_id="foo"):
            op = BaseOperator(task_id="1" * 249)
        assert op.task_id == "1" * 249

    def test_task_naive_datetime(self):
        naive_datetime = DEFAULT_DATE.replace(tzinfo=None)
        op_no_dag = BaseOperator(
            task_id="test_task_naive_datetime", start_date=naive_datetime, end_date=naive_datetime
        )
        assert op_no_dag.start_date.tzinfo
        assert op_no_dag.end_date.tzinfo

    def test_hash(self):
        """Two operators created equally should hash equaylly"""
        # Include a "non-hashable" type too
        assert hash(MockOperator(task_id="one", retries=1024 * 1024, arg1="abcef", params={"a": 1})) == hash(
            MockOperator(task_id="one", retries=1024 * 1024, arg1="abcef", params={"a": 2})
        )

    def test_expand(self):
        op = FakeOperator(test_param=True)
        assert op.test_param

        with pytest.raises(TypeError, match="missing keyword argument 'test_param'"):
            FakeSubClass(test_sub_param=True)

    def test_default_args(self):
        default_args = {"test_param": True}
        op = FakeOperator(default_args=default_args)
        assert op.test_param

        default_args = {"test_param": True, "test_sub_param": True}
        op = FakeSubClass(default_args=default_args)
        assert op.test_param
        assert op.test_sub_param

        default_args = {"test_param": True}
        op = FakeSubClass(default_args=default_args, test_sub_param=True)
        assert op.test_param
        assert op.test_sub_param

        with pytest.raises(TypeError, match="missing keyword argument 'test_sub_param'"):
            FakeSubClass(default_args=default_args)

    def test_execution_timeout_type(self):
        with pytest.raises(
            ValueError, match="execution_timeout must be timedelta object but passed as type: <class 'str'>"
        ):
            BaseOperator(task_id="test", execution_timeout="1")

        with pytest.raises(
            ValueError, match="execution_timeout must be timedelta object but passed as type: <class 'int'>"
        ):
            BaseOperator(task_id="test", execution_timeout=1)

    def test_default_resources(self):
        task = BaseOperator(task_id="default-resources")
        assert task.resources is None

    def test_custom_resources(self):
        task = BaseOperator(task_id="custom-resources", resources={"cpus": 1, "ram": 1024})
        assert task.resources.cpus.qty == 1
        assert task.resources.ram.qty == 1024

    def test_default_email_on_actions(self):
        test_task = BaseOperator(task_id="test_default_email_on_actions")
        assert test_task.email_on_retry is True
        assert test_task.email_on_failure is True

    def test_email_on_actions(self):
        test_task = BaseOperator(
            task_id="test_default_email_on_actions", email_on_retry=False, email_on_failure=True
        )
        assert test_task.email_on_retry is False
        assert test_task.email_on_failure is True

    def test_incorrect_default_args(self):
        default_args = {"test_param": True, "extra_param": True}
        op = FakeOperator(default_args=default_args)
        assert op.test_param

        default_args = {"random_params": True}
        with pytest.raises(TypeError, match="missing keyword argument 'test_param'"):
            FakeOperator(default_args=default_args)

    def test_incorrect_priority_weight(self):
        error_msg = "'priority_weight' for task 'test_op' expects <class 'int'>, got <class 'str'>"
        with pytest.raises(TypeError, match=error_msg):
            BaseOperator(task_id="test_op", priority_weight="2")

    def test_illegal_args_forbidden(self):
        """
        Tests that operators raise exceptions on illegal arguments when
        illegal arguments are not allowed.
        """
        msg = r"Invalid arguments were passed to BaseOperator \(task_id: test_illegal_args\)"
        with pytest.raises(TypeError, match=msg):
            BaseOperator(
                task_id="test_illegal_args",
                illegal_argument_1234="hello?",
            )

    @mock.patch("airflow.sdk.bases.operator.redact")
    def test_illegal_args_with_secrets(self, mock_redact):
        """
        Tests that operators on illegal arguments with secrets are correctly masked.
        """
        secret = "secretP4ssw0rd!"
        mock_redact.side_effect = ["***"]

        msg = r"Invalid arguments were passed to BaseOperator"
        with pytest.raises(TypeError, match=msg) as exc_info:
            BaseOperator(
                task_id="test_illegal_args",
                secret_argument=secret,
            )
        assert "***" in str(exc_info.value)
        assert secret not in str(exc_info.value)

    def test_invalid_type_for_default_arg(self):
        error_msg = "'max_active_tis_per_dag' for task 'test' expects <class 'int'>, got <class 'str'> with value 'not_an_int'"
        with pytest.raises(TypeError, match=error_msg):
            BaseOperator(task_id="test", default_args={"max_active_tis_per_dag": "not_an_int"})

    def test_invalid_type_for_operator_arg(self):
        error_msg = "'max_active_tis_per_dag' for task 'test' expects <class 'int'>, got <class 'str'> with value 'not_an_int'"
        with pytest.raises(TypeError, match=error_msg):
            BaseOperator(task_id="test", max_active_tis_per_dag="not_an_int")

    def test_weight_rule_default(self):
        op = BaseOperator(task_id="test_task")
        assert op.weight_rule == "downstream"

    def test_weight_rule_override(self):
        whatever_value = object()
        op = BaseOperator(task_id="test_task", weight_rule=whatever_value)
        assert op.weight_rule is whatever_value

    def test_db_safe_priority(self):
        """Test the db_safe_priority function."""
        from airflow.sdk.bases.operator import DB_SAFE_MAXIMUM, DB_SAFE_MINIMUM, db_safe_priority

        assert db_safe_priority(1) == 1
        assert db_safe_priority(-1) == -1
        assert db_safe_priority(9999999999) == DB_SAFE_MAXIMUM
        assert db_safe_priority(-9999999999) == DB_SAFE_MINIMUM

    def test_db_safe_constants(self):
        """Test the database safe constants."""
        from airflow.sdk.bases.operator import DB_SAFE_MAXIMUM, DB_SAFE_MINIMUM

        assert DB_SAFE_MINIMUM == -2147483648
        assert DB_SAFE_MAXIMUM == 2147483647

    def test_warnings_are_properly_propagated(self):
        with pytest.warns(DeprecationWarning, match="deprecated") as warnings:
            DeprecatedOperator(task_id="test")
        assert len(warnings) == 1
        warning = warnings[0]
        # Here we check that the trace points to the place
        # where the deprecated class was used
        assert warning.filename == __file__

    def test_setattr_performs_no_custom_action_at_execute_time(self, spy_agency):
        op = MockOperator(task_id="test_task")

        op_copy = op.prepare_for_execution()
        spy_agency.spy_on(op._set_xcomargs_dependency, call_original=False)
        op_copy.arg1 = "b"
        assert op._set_xcomargs_dependency.called is False

    def test_upstream_is_set_when_template_field_is_xcomarg(self):
        with DAG("xcomargs_test", schedule=None):
            op1 = BaseOperator(task_id="op1")
            op2 = MockOperator(task_id="op2", arg1=op1.output)

        assert op1.task_id in op2.upstream_task_ids
        assert op2.task_id in op1.downstream_task_ids

    def test_cross_downstream(self):
        """Test if all dependencies between tasks are all set correctly."""
        dag = DAG(dag_id="test_dag", schedule=None, start_date=datetime.now())
        start_tasks = [BaseOperator(task_id=f"t{i}", dag=dag) for i in range(1, 4)]
        end_tasks = [BaseOperator(task_id=f"t{i}", dag=dag) for i in range(4, 7)]
        cross_downstream(from_tasks=start_tasks, to_tasks=end_tasks)

        for start_task in start_tasks:
            assert set(start_task.get_direct_relatives(upstream=False)) == set(end_tasks)

        # Begin test for `XComArgs`
        xstart_tasks = [
            task_decorator(task_id=f"xcomarg_task{i}", python_callable=lambda: None, dag=dag)()
            for i in range(1, 4)
        ]
        xend_tasks = [
            task_decorator(task_id=f"xcomarg_task{i}", python_callable=lambda: None, dag=dag)()
            for i in range(4, 7)
        ]
        cross_downstream(from_tasks=xstart_tasks, to_tasks=xend_tasks)

        for xstart_task in xstart_tasks:
            assert set(xstart_task.operator.get_direct_relatives(upstream=False)) == {
                xend_task.operator for xend_task in xend_tasks
            }

    def test_chain(self):
        dag = DAG(dag_id="test_chain", schedule=None, start_date=datetime.now())

        # Begin test for classic operators with `EdgeModifiers`
        [label1, label2] = [Label(label=f"label{i}") for i in range(1, 3)]
        [op1, op2, op3, op4, op5, op6] = [BaseOperator(task_id=f"t{i}", dag=dag) for i in range(1, 7)]
        chain(op1, [label1, label2], [op2, op3], [op4, op5], op6)

        assert {op2, op3} == set(op1.get_direct_relatives(upstream=False))
        assert [op4] == op2.get_direct_relatives(upstream=False)
        assert [op5] == op3.get_direct_relatives(upstream=False)
        assert {op4, op5} == set(op6.get_direct_relatives(upstream=True))

        assert dag.get_edge_info(upstream_task_id=op1.task_id, downstream_task_id=op2.task_id) == {
            "label": "label1"
        }
        assert dag.get_edge_info(upstream_task_id=op1.task_id, downstream_task_id=op3.task_id) == {
            "label": "label2"
        }

        # Begin test for `XComArgs` with `EdgeModifiers`
        [xlabel1, xlabel2] = [Label(label=f"xcomarg_label{i}") for i in range(1, 3)]
        [xop1, xop2, xop3, xop4, xop5, xop6] = [
            task_decorator(task_id=f"xcomarg_task{i}", python_callable=lambda: None, dag=dag)()
            for i in range(1, 7)
        ]
        chain(xop1, [xlabel1, xlabel2], [xop2, xop3], [xop4, xop5], xop6)

        assert {xop2.operator, xop3.operator} == set(xop1.operator.get_direct_relatives(upstream=False))
        assert [xop4.operator] == xop2.operator.get_direct_relatives(upstream=False)
        assert [xop5.operator] == xop3.operator.get_direct_relatives(upstream=False)
        assert {xop4.operator, xop5.operator} == set(xop6.operator.get_direct_relatives(upstream=True))

        assert dag.get_edge_info(
            upstream_task_id=xop1.operator.task_id, downstream_task_id=xop2.operator.task_id
        ) == {"label": "xcomarg_label1"}
        assert dag.get_edge_info(
            upstream_task_id=xop1.operator.task_id, downstream_task_id=xop3.operator.task_id
        ) == {"label": "xcomarg_label2"}

        # Begin test for `TaskGroups`
        [tg1, tg2] = [TaskGroup(group_id=f"tg{i}", dag=dag) for i in range(1, 3)]
        [op1, op2] = [BaseOperator(task_id=f"task{i}", dag=dag) for i in range(1, 3)]
        [tgop1, tgop2] = [
            BaseOperator(task_id=f"task_group_task{i}", task_group=tg1, dag=dag) for i in range(1, 3)
        ]
        [tgop3, tgop4] = [
            BaseOperator(task_id=f"task_group_task{i}", task_group=tg2, dag=dag) for i in range(1, 3)
        ]
        chain(op1, tg1, tg2, op2)

        assert {tgop1, tgop2} == set(op1.get_direct_relatives(upstream=False))
        assert {tgop3, tgop4} == set(tgop1.get_direct_relatives(upstream=False))
        assert {tgop3, tgop4} == set(tgop2.get_direct_relatives(upstream=False))
        assert [op2] == tgop3.get_direct_relatives(upstream=False)
        assert [op2] == tgop4.get_direct_relatives(upstream=False)

    def test_chain_linear(self):
        dag = DAG(dag_id="test_chain_linear", schedule=None, start_date=datetime.now())

        t1, t2, t3, t4, t5, t6, t7 = (BaseOperator(task_id=f"t{i}", dag=dag) for i in range(1, 8))
        chain_linear(t1, [t2, t3, t4], [t5, t6], t7)

        assert set(t1.get_direct_relatives(upstream=False)) == {t2, t3, t4}
        assert set(t2.get_direct_relatives(upstream=False)) == {t5, t6}
        assert set(t3.get_direct_relatives(upstream=False)) == {t5, t6}
        assert set(t7.get_direct_relatives(upstream=True)) == {t5, t6}

        t1, t2, t3, t4, t5, t6 = (
            task_decorator(task_id=f"xcomarg_task{i}", python_callable=lambda: None, dag=dag)()
            for i in range(1, 7)
        )
        chain_linear(t1, [t2, t3], [t4, t5], t6)

        assert set(t1.operator.get_direct_relatives(upstream=False)) == {t2.operator, t3.operator}
        assert set(t2.operator.get_direct_relatives(upstream=False)) == {t4.operator, t5.operator}
        assert set(t3.operator.get_direct_relatives(upstream=False)) == {t4.operator, t5.operator}
        assert set(t6.operator.get_direct_relatives(upstream=True)) == {t4.operator, t5.operator}

        # Begin test for `TaskGroups`
        tg1, tg2 = (TaskGroup(group_id=f"tg{i}", dag=dag) for i in range(1, 3))
        op1, op2 = (BaseOperator(task_id=f"task{i}", dag=dag) for i in range(1, 3))
        tgop1, tgop2 = (
            BaseOperator(task_id=f"task_group_task{i}", task_group=tg1, dag=dag) for i in range(1, 3)
        )
        tgop3, tgop4 = (
            BaseOperator(task_id=f"task_group_task{i}", task_group=tg2, dag=dag) for i in range(1, 3)
        )
        chain_linear(op1, tg1, tg2, op2)

        assert set(op1.get_direct_relatives(upstream=False)) == {tgop1, tgop2}
        assert set(tgop1.get_direct_relatives(upstream=False)) == {tgop3, tgop4}
        assert set(tgop2.get_direct_relatives(upstream=False)) == {tgop3, tgop4}
        assert set(tgop3.get_direct_relatives(upstream=False)) == {op2}
        assert set(tgop4.get_direct_relatives(upstream=False)) == {op2}

        t1, t2 = (BaseOperator(task_id=f"t-{i}", dag=dag) for i in range(1, 3))
        with pytest.raises(ValueError, match="Labels are not supported"):
            chain_linear(t1, Label("hi"), t2)

        with pytest.raises(ValueError, match="nothing to do"):
            chain_linear()

        with pytest.raises(ValueError, match="Did you forget to expand"):
            chain_linear(t1)

    def test_chain_not_support_type(self):
        dag = DAG(dag_id="test_chain", schedule=None, start_date=datetime.now())
        [op1, op2] = [BaseOperator(task_id=f"t{i}", dag=dag) for i in range(1, 3)]
        with pytest.raises(TypeError):
            chain([op1, op2], 1)

        # Begin test for `XComArgs`
        [xop1, xop2] = [
            task_decorator(task_id=f"xcomarg_task{i}", python_callable=lambda: None, dag=dag)()
            for i in range(1, 3)
        ]

        with pytest.raises(TypeError):
            chain([xop1, xop2], 1)

        # Begin test for `EdgeModifiers`
        with pytest.raises(TypeError):
            chain([Label("labe1"), Label("label2")], 1)

        # Begin test for `TaskGroups`
        [tg1, tg2] = [TaskGroup(group_id=f"tg{i}", dag=dag) for i in range(1, 3)]

        with pytest.raises(TypeError):
            chain([tg1, tg2], 1)

    def test_chain_different_length_iterable(self):
        dag = DAG(dag_id="test_chain", schedule=None, start_date=datetime.now())
        [label1, label2] = [Label(label=f"label{i}") for i in range(1, 3)]
        [op1, op2, op3, op4, op5] = [BaseOperator(task_id=f"t{i}", dag=dag) for i in range(1, 6)]

        CHAIN_NOT_SUPPORTED = "Chain not supported for different length Iterable. Got {} and {}."

        with pytest.raises(ValueError, match=CHAIN_NOT_SUPPORTED.format(2, 3)):
            chain([op1, op2], [op3, op4, op5])

        with pytest.raises(ValueError, match=CHAIN_NOT_SUPPORTED.format(3, 2)):
            chain([op1, op2, op3], [label1, label2])

        # Begin test for `XComArgs` with `EdgeModifiers`
        [label3, label4] = [Label(label=f"xcomarg_label{i}") for i in range(1, 3)]
        [xop1, xop2, xop3, xop4, xop5] = [
            task_decorator(task_id=f"xcomarg_task{i}", python_callable=lambda: None, dag=dag)()
            for i in range(1, 6)
        ]

        with pytest.raises(ValueError, match=CHAIN_NOT_SUPPORTED.format(2, 3)):
            chain([xop1, xop2], [xop3, xop4, xop5])

        with pytest.raises(ValueError, match=CHAIN_NOT_SUPPORTED.format(3, 2)):
            chain([xop1, xop2, xop3], [label1, label2])

        # Begin test for `TaskGroups`
        [tg1, tg2, tg3, tg4, tg5] = [TaskGroup(group_id=f"tg{i}", dag=dag) for i in range(1, 6)]

        with pytest.raises(ValueError, match=CHAIN_NOT_SUPPORTED.format(2, 3)):
            chain([tg1, tg2], [tg3, tg4, tg5])

    def test_set_xcomargs_dependencies_works_recursively(self):
        with DAG("xcomargs_test", schedule=None):
            op1 = BaseOperator(task_id="op1")
            op2 = BaseOperator(task_id="op2")
            op3 = MockOperator(task_id="op3", arg1=[op1.output, op2.output])
            op4 = MockOperator(task_id="op4", arg1={"op1": op1.output, "op2": op2.output})

        assert op1.task_id in op3.upstream_task_ids
        assert op2.task_id in op3.upstream_task_ids
        assert op1.task_id in op4.upstream_task_ids
        assert op2.task_id in op4.upstream_task_ids

    def test_set_xcomargs_dependencies_works_when_set_after_init(self):
        with DAG(dag_id="xcomargs_test", schedule=None):
            op1 = BaseOperator(task_id="op1")
            op2 = MockOperator(task_id="op2")
            op2.arg1 = op1.output  # value is set after init

        assert op1.task_id in op2.upstream_task_ids

    def test_set_xcomargs_dependencies_error_when_outside_dag(self):
        op1 = BaseOperator(task_id="op1")
        with pytest.raises(
            ValueError,
            match=r"Tried to create relationships between tasks that don't have Dags yet. Set the Dag for at least one task and try again: \[<Task\(MockOperator\): op2>, <Task\(BaseOperator\): op1>\]",
        ):
            MockOperator(task_id="op2", arg1=op1.output)

    def test_cannot_change_dag(self):
        with DAG(dag_id="dag1", schedule=None):
            op1 = BaseOperator(task_id="op1")
        with pytest.raises(ValueError, match="can not be changed"):
            op1.dag = DAG(dag_id="dag2")

    def test_invalid_trigger_rule(self):
        with pytest.raises(
            ValueError,
            match=(r"The trigger_rule must be one of .*,'\.op1'; received 'some_rule'\."),
        ):
            BaseOperator(task_id="op1", trigger_rule="some_rule")

    def test_trigger_rule_validation(self):
        from airflow.sdk.definitions._internal.abstractoperator import DEFAULT_TRIGGER_RULE

        # An operator with default trigger rule and a fail-stop dag should be allowed.
        with DAG(
            dag_id="test_dag_trigger_rule_validation",
            schedule=None,
            start_date=DEFAULT_DATE,
            fail_fast=True,
        ):
            BaseOperator(task_id="test_valid_trigger_rule", trigger_rule=DEFAULT_TRIGGER_RULE)

        # An operator with non default trigger rule and a non fail-stop dag should be allowed.
        with DAG(
            dag_id="test_dag_trigger_rule_validation",
            schedule=None,
            start_date=DEFAULT_DATE,
            fail_fast=False,
        ):
            BaseOperator(task_id="test_valid_trigger_rule", trigger_rule="always")

    @pytest.mark.parametrize(
        ("content", "context", "expected_output"),
        [
            ("{{ foo }}", {"foo": "bar"}, "bar"),
            (["{{ foo }}_1", "{{ foo }}_2"], {"foo": "bar"}, ["bar_1", "bar_2"]),
            (("{{ foo }}_1", "{{ foo }}_2"), {"foo": "bar"}, ("bar_1", "bar_2")),
            (
                {"key1": "{{ foo }}_1", "key2": "{{ foo }}_2"},
                {"foo": "bar"},
                {"key1": "bar_1", "key2": "bar_2"},
            ),
            (
                {"key_{{ foo }}_1": 1, "key_2": "{{ foo }}_2"},
                {"foo": "bar"},
                {"key_{{ foo }}_1": 1, "key_2": "bar_2"},
            ),
            (date(2018, 12, 6), {"foo": "bar"}, date(2018, 12, 6)),
            (datetime(2018, 12, 6, 10, 55), {"foo": "bar"}, datetime(2018, 12, 6, 10, 55)),
            (MockNamedTuple("{{ foo }}_1", "{{ foo }}_2"), {"foo": "bar"}, MockNamedTuple("bar_1", "bar_2")),
            ({"{{ foo }}_1", "{{ foo }}_2"}, {"foo": "bar"}, {"bar_1", "bar_2"}),
            (None, {}, None),
            ([], {}, []),
            ({}, {}, {}),
            (
                # check nested fields can be templated
                ClassWithCustomAttributes(att1="{{ foo }}_1", att2="{{ foo }}_2", template_fields=["att1"]),
                {"foo": "bar"},
                ClassWithCustomAttributes(att1="bar_1", att2="{{ foo }}_2", template_fields=["att1"]),
            ),
            (
                # check deep nested fields can be templated
                ClassWithCustomAttributes(
                    nested1=ClassWithCustomAttributes(
                        att1="{{ foo }}_1", att2="{{ foo }}_2", template_fields=["att1"]
                    ),
                    nested2=ClassWithCustomAttributes(
                        att3="{{ foo }}_3", att4="{{ foo }}_4", template_fields=["att3"]
                    ),
                    template_fields=["nested1"],
                ),
                {"foo": "bar"},
                ClassWithCustomAttributes(
                    nested1=ClassWithCustomAttributes(
                        att1="bar_1", att2="{{ foo }}_2", template_fields=["att1"]
                    ),
                    nested2=ClassWithCustomAttributes(
                        att3="{{ foo }}_3", att4="{{ foo }}_4", template_fields=["att3"]
                    ),
                    template_fields=["nested1"],
                ),
            ),
            (
                # check null value on nested template field
                ClassWithCustomAttributes(att1=None, template_fields=["att1"]),
                {},
                ClassWithCustomAttributes(att1=None, template_fields=["att1"]),
            ),
            (
                # check there is no RecursionError on circular references
                object1,
                {"foo": "bar"},
                object1,
            ),
            # By default, Jinja2 drops one (single) trailing newline
            ("{{ foo }}\n\n", {"foo": "bar"}, "bar\n"),
            (literal("{{ foo }}"), {"foo": "bar"}, "{{ foo }}"),
            (literal(["{{ foo }}_1", "{{ foo }}_2"]), {"foo": "bar"}, ["{{ foo }}_1", "{{ foo }}_2"]),
            (literal(("{{ foo }}_1", "{{ foo }}_2")), {"foo": "bar"}, ("{{ foo }}_1", "{{ foo }}_2")),
        ],
    )
    def test_render_template(self, content, context, expected_output):
        """Test render_template given various input types."""
        task = BaseOperator(task_id="op1")

        result = task.render_template(content, context)
        assert result == expected_output

    @pytest.mark.parametrize(
        ("content", "context", "expected_output"),
        [
            ("{{ foo }}", {"foo": "bar"}, "bar"),
            ("{{ foo }}", {"foo": ["bar1", "bar2"]}, ["bar1", "bar2"]),
            (["{{ foo }}", "{{ foo | length}}"], {"foo": ["bar1", "bar2"]}, [["bar1", "bar2"], 2]),
            (("{{ foo }}_1", "{{ foo }}_2"), {"foo": "bar"}, ("bar_1", "bar_2")),
            ("{{ ds }}", {"ds": date(2018, 12, 6)}, date(2018, 12, 6)),
            (datetime(2018, 12, 6, 10, 55), {"foo": "bar"}, datetime(2018, 12, 6, 10, 55)),
            ("{{ ds }}", {"ds": datetime(2018, 12, 6, 10, 55)}, datetime(2018, 12, 6, 10, 55)),
            (MockNamedTuple("{{ foo }}_1", "{{ foo }}_2"), {"foo": "bar"}, MockNamedTuple("bar_1", "bar_2")),
            (
                ("{{ foo }}", "{{ foo.isoformat() }}"),
                {"foo": datetime(2018, 12, 6, 10, 55)},
                (datetime(2018, 12, 6, 10, 55), "2018-12-06T10:55:00"),
            ),
            (None, {}, None),
            ([], {}, []),
            ({}, {}, {}),
        ],
    )
    def test_render_template_with_native_envs(self, content, context, expected_output):
        """Test render_template given various input types with Native Python types"""
        with DAG("test-dag", schedule=None, start_date=DEFAULT_DATE, render_template_as_native_obj=True):
            task = BaseOperator(task_id="op1")

        result = task.render_template(content, context)
        assert result == expected_output

    @pytest.mark.parametrize(
        ("dag_native", "op_native", "content", "context", "expected_result", "expected_type"),
        [
            # Operator overrides DAG
            (False, True, "{{ foo }}", {"foo": ["bar1", "bar2"]}, ["bar1", "bar2"], list),
            (True, False, "{{ foo }}", {"foo": ["bar1", "bar2"]}, "['bar1', 'bar2']", str),
            # Operator inherits from DAG (None = inherit)
            (True, None, "{{ foo }}", {"foo": ["bar1", "bar2"]}, ["bar1", "bar2"], list),
            (False, None, "{{ foo }}", {"foo": ["bar1", "bar2"]}, "['bar1', 'bar2']", str),
            # No DAG context
            (None, None, "{{ foo }}", {"foo": ["bar1", "bar2"]}, "['bar1', 'bar2']", str),
            (None, True, "{{ foo }}", {"foo": ["bar1", "bar2"]}, ["bar1", "bar2"], list),
            # Native rendering preserves various types
            (None, True, "{{ foo }}", {"foo": 42}, 42, int),
            (None, True, "{{ foo }}", {"foo": {"key": "value"}}, {"key": "value"}, dict),
            (None, True, "{{ foo }}", {"foo": True}, True, bool),
            (None, True, "{{ ds }}", {"ds": date(2018, 12, 6)}, date(2018, 12, 6), date),
        ],
    )
    def test_operator_render_template_as_native_obj(
        self, dag_native, op_native, content, context, expected_result, expected_type
    ):
        """Test operator render_template_as_native_obj overrides DAG settings and preserves types."""
        if dag_native is not None:
            with DAG(
                "test-dag", schedule=None, start_date=DEFAULT_DATE, render_template_as_native_obj=dag_native
            ):
                task = BaseOperator(task_id="op1", render_template_as_native_obj=op_native)
        else:
            task = BaseOperator(task_id="op1", render_template_as_native_obj=op_native)

        result = task.render_template(content, context)
        assert result == expected_result
        assert isinstance(result, expected_type)

    def test_render_template_fields(self):
        """Verify if operator attributes are correctly templated."""
        task = MockOperator(task_id="op1", arg1="{{ foo }}", arg2="{{ bar }}")

        # Assert nothing is templated yet
        assert task.arg1 == "{{ foo }}"
        assert task.arg2 == "{{ bar }}"

        # Trigger templating and verify if attributes are templated correctly
        task.render_template_fields(context={"foo": "footemplated", "bar": "bartemplated"})
        assert task.arg1 == "footemplated"
        assert task.arg2 == "bartemplated"

    def test_render_template_fields_func_using_context(self):
        """Verify if operator attributes are correctly templated."""

        def fn_to_template(context, jinja_env):
            tmp = context["task"].render_template("{{ bar }}", context, jinja_env)
            return "foo_" + tmp

        task = MockOperator(task_id="op1", arg2=fn_to_template)

        # Trigger templating and verify if attributes are templated correctly
        task.render_template_fields(context={"bar": "bartemplated", "task": task})
        assert task.arg2 == "foo_bartemplated"

    def test_render_template_fields_simple_func(self):
        """Verify if operator attributes are correctly templated."""

        def fn_to_template(**kwargs):
            a = "foo_" + ("bar" * 3)
            return a

        task = MockOperator(task_id="op1", arg2=fn_to_template)
        task.render_template_fields({})
        assert task.arg2 == "foo_barbarbar"

    @pytest.mark.parametrize("content", [object(), uuid.uuid4()])
    def test_render_template_fields_no_change(self, content):
        """Tests if non-templatable types remain unchanged."""
        task = BaseOperator(task_id="op1")

        result = task.render_template(content, {"foo": "bar"})
        assert content is result

    def test_nested_template_fields_declared_must_exist(self):
        """Test render_template when a nested template field is missing."""
        task = BaseOperator(task_id="op1")

        error_message = (
            "'missing_field' is configured as a template field but ClassWithCustomAttributes does not have "
            "this attribute."
        )
        with pytest.raises(AttributeError, match=error_message):
            task.render_template(
                ClassWithCustomAttributes(
                    template_fields=["missing_field"], task_type="ClassWithCustomAttributes"
                ),
                {},
            )

    def test_string_template_field_attr_is_converted_to_list(self):
        """Verify template_fields attribute is converted to a list if declared as a string."""

        class StringTemplateFieldsOperator(BaseOperator):
            template_fields = "a_string"

        warning_message = (
            "The `template_fields` value for StringTemplateFieldsOperator is a string but should be a "
            "list or tuple of string. Wrapping it in a list for execution. Please update "
            "StringTemplateFieldsOperator accordingly."
        )
        with pytest.warns(UserWarning, match=warning_message) as warnings:
            task = StringTemplateFieldsOperator(task_id="op1")

        assert len(warnings) == 1
        assert isinstance(task.template_fields, list)

    def test_template_fields_extra_class_level_merges_into_template_fields(self):
        """Extras declared on the class appear in ``template_fields`` after init."""

        class ExtraTemplateOperator(BaseOperator):
            template_fields = ("arg1",)
            template_fields_extra = ("arg2", "arg3")

            def __init__(self, arg1: str = "", arg2: str = "", arg3: str = "", **kwargs):
                super().__init__(**kwargs)
                self.arg1 = arg1
                self.arg2 = arg2
                self.arg3 = arg3

        task = ExtraTemplateOperator(task_id="op1", arg1="{{ x }}", arg2="{{ y }}", arg3="{{ z }}")

        rendered = sorted(task.template_fields)
        assert rendered == ["arg1", "arg2", "arg3"]

    def test_template_fields_extra_renders_extra_string_fields(self):
        """Jinja rendering picks up ``template_fields_extra`` as well."""

        class ExtraTemplateOperator(BaseOperator):
            template_fields = ("arg1",)
            template_fields_extra = ("arg2",)

            def __init__(self, arg1: str = "", arg2: str = "", **kwargs):
                super().__init__(**kwargs)
                self.arg1 = arg1
                self.arg2 = arg2

        task = ExtraTemplateOperator(task_id="op1", arg1="{{ foo }}", arg2="{{ foo }}-extra")

        task.render_template_fields(context={"foo": "rendered"})

        assert task.arg1 == "rendered"
        assert task.arg2 == "rendered-extra"

    def test_template_fields_extra_creates_xcomarg_upstream_dependency(self):
        """XComArg in an extra field wires up an upstream relationship."""

        class ExtraTemplateOperator(BaseOperator):
            template_fields = ("arg1",)
            template_fields_extra = ("arg2",)

            def __init__(self, arg1: str = "", arg2: Any = "", **kwargs):
                super().__init__(**kwargs)
                self.arg1 = arg1
                self.arg2 = arg2

        with DAG(dag_id="extra_xcomarg", schedule=None):
            upstream = BaseOperator(task_id="upstream")
            downstream = ExtraTemplateOperator(task_id="downstream", arg1="static", arg2=upstream.output)

        assert upstream.task_id in downstream.upstream_task_ids

    def test_template_fields_extra_default_is_empty_sequence(self):
        """``template_fields_extra`` defaults to an empty sequence (a tuple)."""
        assert BaseOperator.template_fields_extra == ()
        # And it must be a sequence, not a frozenset, so the order contract is
        # preserved across processes regardless of ``PYTHONHASHSEED``.
        from collections.abc import Sequence

        assert isinstance(BaseOperator.template_fields_extra, Sequence)

    @pytest.mark.parametrize(
        ("fields", "extras", "expected"),
        [
            pytest.param(
                ("arg1", "arg2"),
                ("arg2", "arg3"),
                ["arg1", "arg2", "arg3"],
                id="extras-partly-overlap-template_fields",
            ),
            pytest.param(
                ("arg1", "arg2"),
                ("arg1", "arg2", "arg3"),
                ["arg1", "arg2", "arg3"],
                id="extras-fully-overlap-template_fields",
            ),
            pytest.param(
                ("arg3", "arg1", "arg2"),
                ("arg2", "arg1"),
                ["arg3", "arg1", "arg2"],
                id="extras-and-template_fields-reverse-order",
            ),
            pytest.param(
                ("arg1", "arg2"),
                (),
                ["arg1", "arg2"],
                id="extras-empty",
            ),
        ],
    )
    def test_template_fields_extra_preserves_order_and_deduplicates(self, fields, extras, expected):
        """Extras merged into ``template_fields`` keep first-seen order and drop duplicates."""

        class ExtraTemplateOperator(BaseOperator):
            template_fields = fields
            template_fields_extra = extras

        task = ExtraTemplateOperator(task_id="op1")

        assert list(task.template_fields) == expected

    def test_template_fields_extra_preserves_order_and_deduplicates_through_mapped_operator(self):
        """The mapped-operator path applies the same merge, so the mapped task sees the same list."""

        class ExtraTemplateOperator(BaseOperator):
            template_fields = ("arg1", "arg2")
            template_fields_extra = ("arg2", "arg3")

            def __init__(self, arg1: str = "", arg2: str = "", arg3: str = "", **kwargs):
                super().__init__(**kwargs)
                self.arg1 = arg1
                self.arg2 = arg2
                self.arg3 = arg3

        with DAG(dag_id="mapped_extra_order", schedule=None):
            mapped = ExtraTemplateOperator.partial(task_id="m").expand(arg1=["a", "b"])

        assert list(mapped.template_fields) == ["arg1", "arg2", "arg3"]

    def test_template_fields_extra_propagates_through_mapped_operator(self):
        """``partial().expand()`` carries ``template_fields_extra`` and merges into ``template_fields``."""

        class ExtraTemplateOperator(BaseOperator):
            template_fields = ("arg1",)
            template_fields_extra = ("arg2",)

            def __init__(self, arg1: str = "", arg2: str = "", **kwargs):
                super().__init__(**kwargs)
                self.arg1 = arg1
                self.arg2 = arg2

        with DAG(dag_id="mapped_extra", schedule=None):
            mapped = ExtraTemplateOperator.partial(task_id="m").expand(arg1=["a", "b"])

        assert mapped.template_fields_extra == ("arg2",)
        assert list(mapped.template_fields) == ["arg1", "arg2"]

        unmapped = mapped.unmap({"arg1": "{{ x }}-{{ y }}", "arg2": "{{ y }}-extra"})
        unmapped.render_template_fields(context={"x": "xval", "y": "yval"})
        assert unmapped.arg1 == "xval-yval"
        assert unmapped.arg2 == "yval-extra"

    def test_template_fields_extra_order_is_stable_across_processes(self, tmp_path):
        """A subprocess started with a fresh ``PYTHONHASHSEED`` still sees the declared order.

        This guards against regressions where ``template_fields_extra`` (or any
        downstream materialisation of it) iterates a set / frozenset, since
        string hashes in CPython are randomized per process and ``frozenset``
        iteration order follows hash-table order.
        """
        import subprocess
        import sys
        import textwrap

        # Pick a field-name ordering that is highly likely to flip if a
        # ``frozenset`` ever sneaks back in: with the right seed, "a" hashes
        # larger than "m", so ``frozenset({"a", "m"})`` can iterate as
        # ``("m", "a")`` even though the source order is ``("a", "m")``.
        script = textwrap.dedent(
            """
            from airflow.sdk.bases.operator import BaseOperator

            class ExtrasOrderOperator(BaseOperator):
                template_fields = ("a", "b", "c", "d", "e", "f", "g", "h", "i",
                                   "j", "k", "l", "m", "n", "o")
                template_fields_extra = ("a", "m")

            task = ExtrasOrderOperator(task_id="op")
            print(",".join(task.template_fields))
            """
        )
        script_path = tmp_path / "extras_order_probe.py"
        script_path.write_text(script)

        env = dict(__import__("os").environ)
        env.pop("PYTHONHASHSEED", None)

        outputs = set()
        # Three runs with a fresh interpreter each — the default
        # ``PYTHONHASHSEED=random`` exposes any hash-order dependency.
        for _ in range(3):
            result = subprocess.run(
                [sys.executable, str(script_path)],
                env=env,
                check=True,
                capture_output=True,
                text=True,
            )
            outputs.add(result.stdout.strip())

        assert outputs == {
            "a,b,c,d,e,f,g,h,i,j,k,l,m,n,o",
        }, f"template_fields order drifted across processes: {outputs}"

    def test_jinja_invalid_expression_is_just_propagated(self):
        """Test render_template propagates Jinja invalid expression errors."""
        task = BaseOperator(task_id="op1")

        with pytest.raises(jinja2.exceptions.TemplateSyntaxError):
            task.render_template("{{ invalid expression }}", {})

    @mock.patch("airflow.sdk.definitions._internal.templater.SandboxedEnvironment", autospec=True)
    def test_jinja_env_creation(self, mock_jinja_env):
        """Verify if a Jinja environment is created only once when templating."""
        task = MockOperator(task_id="op1", arg1="{{ foo }}", arg2="{{ bar }}")

        task.render_template_fields(context={"foo": "whatever", "bar": "whatever"})
        assert mock_jinja_env.call_count == 1

    def test_validate_start_from_trigger_kwargs(self):
        MockOperator.start_from_trigger = True

        with pytest.raises(
            ValueError,
            match="MockOperator with task_id 'one' has a callable in trigger kwargs named "
            "'arg2', which is not allowed when start_from_trigger is enabled.",
        ):
            MockOperator(task_id="one", arg1="{{ foo }}", arg2=lambda context, jinja_env: "bar")

    def test_params_source(self):
        # Test bug when copying an operator attached to a Dag
        with DAG(
            "dag0",
            params=ParamsDict(
                {
                    "param from Dag": "value1",
                    "overwritten by task": "value 2",
                }
            ),
            schedule=None,
            start_date=DEFAULT_DATE,
        ):
            op1 = MockOperator(
                task_id="task1",
                params=ParamsDict(
                    {
                        "overwritten by task": "value 3",
                        "param from task": "value 4",
                    }
                ),
            )

        for key, expected_source in (
            ("param from Dag", "dag"),
            ("overwritten by task", "task"),
            ("param from task", "task"),
        ):
            assert op1.params.get_param(key).source == expected_source

    def test_deepcopy(self):
        # Test bug when copying an operator attached to a Dag
        with DAG("dag0", schedule=None, start_date=DEFAULT_DATE) as dag:

            @dag.task
            def task0():
                pass

            MockOperator(task_id="task1", arg1=task0())

        copy.deepcopy(dag)

    def test_mro(self):
        from airflow.providers.common.sql.operators import sql

        class Mixin(sql.BaseSQLOperator):
            pass

        class Branch(Mixin, sql.BranchSQLOperator):
            pass

        # The following throws an exception if metaclass breaks MRO:
        #   airflow.sdk.exceptions.AirflowException: Invalid arguments were passed to Branch (task_id: test). Invalid arguments were:
        #   **kwargs: {'sql': 'sql', 'follow_task_ids_if_true': ['x'], 'follow_task_ids_if_false': ['y']}
        op = Branch(
            task_id="test",
            conn_id="abc",
            sql="sql",
            follow_task_ids_if_true=["x"],
            follow_task_ids_if_false=["y"],
        )
        assert isinstance(op, Branch)


def test_init_subclass_args():
    class InitSubclassOp(BaseOperator):
        class_arg = None

        def __init_subclass__(cls, class_arg=None, **kwargs) -> None:
            cls.class_arg = class_arg
            super().__init_subclass__()

    class_arg = "foo"

    class ConcreteSubclassOp(InitSubclassOp, class_arg=class_arg):
        pass

    task = ConcreteSubclassOp(task_id="op1")

    assert task.class_arg == class_arg


class CustomInt(int):
    def __int__(self):
        raise ValueError("Cannot cast to int")


@pytest.mark.parametrize(
    ("retries", "expected"),
    [
        pytest.param("foo", "'retries' type must be int, not str", id="string"),
        pytest.param(CustomInt(10), "'retries' type must be int, not CustomInt", id="custom int"),
    ],
)
def test_operator_retries_invalid(dag_maker, retries, expected):
    with pytest.raises(TypeError) as ctx:
        BaseOperator(task_id="test_illegal_args", retries=retries)
    assert str(ctx.value) == expected


@pytest.mark.parametrize(
    ("retries", "expected"),
    [
        pytest.param(None, 0, id="None"),
        pytest.param("5", 5, id="str"),
        pytest.param(1, 1, id="int"),
    ],
)
def test_operator_retries_conversion(retries, expected):
    op = BaseOperator(
        task_id="test_illegal_args",
        retries=retries,
    )
    assert op.retries == expected


def test_default_retry_delay():
    task1 = BaseOperator(task_id="test_no_explicit_retry_delay")

    assert task1.retry_delay == timedelta(seconds=300)


def test_dag_level_retry_delay():
    with DAG(dag_id="test_dag_level_retry_delay", default_args={"retry_delay": timedelta(seconds=100)}):
        task1 = BaseOperator(task_id="test_no_explicit_retry_delay")

        assert task1.retry_delay == timedelta(seconds=100)


@pytest.mark.parametrize(
    ("task", "context", "expected_exception", "expected_rendering", "expected_log", "not_expected_log"),
    [
        # Simple success case.
        (
            MockOperator(task_id="op1", arg1="{{ foo }}"),
            dict(foo="footemplated"),
            None,
            dict(arg1="footemplated"),
            None,
            "Exception rendering Jinja template",
        ),
        # Jinja syntax error.
        (
            MockOperator(task_id="op1", arg1="{{ foo"),
            dict(),
            jinja2.TemplateSyntaxError,
            None,
            "Exception rendering Jinja template for task 'op1', field 'arg1'. Template: '{{ foo'",
            None,
        ),
        # Type error
        (
            MockOperator(task_id="op1", arg1="{{ foo + 1 }}"),
            dict(foo="footemplated"),
            TypeError,
            None,
            "Exception rendering Jinja template for task 'op1', field 'arg1'. Template: '{{ foo + 1 }}'",
            None,
        ),
    ],
)
def test_render_template_fields_logging(
    caplog, task, context, expected_exception, expected_rendering, expected_log, not_expected_log
):
    """Verify if operator attributes are correctly templated."""

    # Trigger templating and verify results
    def _do_render():
        task.render_template_fields(context=context)

    if expected_exception:
        with (
            pytest.raises(expected_exception),
            caplog.at_level(logging.ERROR, logger="airflow.sdk.definitions.templater"),
        ):
            _do_render()
    else:
        _do_render()
        for k, v in expected_rendering.items():
            assert getattr(task, k) == v
    if expected_log:
        assert expected_log in caplog.text
    if not_expected_log:
        assert not_expected_log not in caplog.text


@pytest.mark.enable_redact
def test_render_template_fields_secret_masking(caplog):
    """Test that sensitive values are masked in Jinja template rendering exceptions."""
    masker = _secrets_masker()
    masker.reset_masker()

    masker.sensitive_variables_fields = ["password", "secret", "token"]

    mask_secret("mysecretpassword", "password")

    task = MockOperator(task_id="op1", arg1="{{ password + 1 }}")
    context = {"password": "mysecretpassword"}

    with (
        pytest.raises(TypeError),
        caplog.at_level(logging.ERROR, logger="airflow.sdk.definitions.templater"),
    ):
        task.render_template_fields(context=context)

    assert "mysecretpassword" not in caplog.text
    assert "Template: '{{ password + 1 }}'" in caplog.text
    assert "Exception rendering Jinja template for task 'op1', field 'arg1'" in caplog.text


class HelloWorldOperator(BaseOperator):
    log = structlog.get_logger(__name__)

    def execute(self, context):
        return f"Hello {self.owner}!"


class ExtendedHelloWorldOperator(HelloWorldOperator):
    def execute(self, context):
        return super().execute(context)


class TestExecutorSafeguard:
    @pytest.fixture(autouse=True)
    def _disable_test_mode(self, monkeypatch):
        monkeypatch.setattr(ExecutorSafeguard, "test_mode", False)

    def test_execute_not_allow_nested_ops(self):
        with DAG("d1"):
            op = ExtendedHelloWorldOperator(task_id="hello_operator", allow_nested_operators=False)

        with pytest.raises(RuntimeError):
            op.execute(context={})

    def test_execute_subclassed_op_warns_once(self, captured_logs):
        with DAG("d1"):
            op = ExtendedHelloWorldOperator(task_id="hello_operator")

        op.execute(context={})
        assert captured_logs == [
            {
                "event": "ExtendedHelloWorldOperator.execute cannot be called outside of the Task Runner!",
                "level": "warning",
                "timestamp": mock.ANY,
                "logger": "tests.task_sdk.bases.test_operator",
                "loc": mock.ANY,
            },
        ]

    def test_decorated_operators(self, caplog):
        with DAG("d1") as dag:

            @dag.task(task_id="task_id", dag=dag)
            def say_hello(**context):
                operator = HelloWorldOperator(task_id="hello_operator")
                return operator.execute(context=context)

            op = say_hello()

        op.operator.execute(context={})
        assert {
            "event": "HelloWorldOperator.execute cannot be called outside of the Task Runner!",
            "log_level": "warning",
        } in caplog

    @pytest.mark.log_level(logging.WARNING)
    def test_python_op(self, caplog):
        from airflow.providers.standard.operators.python import PythonOperator

        with DAG("d1"):

            def say_hello(**context):
                operator = HelloWorldOperator(task_id="hello_operator")
                return operator.execute(context=context)

            op = PythonOperator(
                task_id="say_hello",
                python_callable=say_hello,
            )
        op.execute(context={}, PythonOperator__sentinel=ExecutorSafeguard.sentinel_value)
        assert {
            "event": "HelloWorldOperator.execute cannot be called outside of the Task Runner!",
            "log_level": "warning",
        } in caplog


def test_partial_default_args():
    class MockOperator(BaseOperator):
        def __init__(self, arg1, arg2, arg3, **kwargs):
            self.arg1 = arg1
            self.arg2 = arg2
            self.arg3 = arg3
            self.kwargs = kwargs
            super().__init__(**kwargs)

    with DAG(
        dag_id="test_partial_default_args",
        default_args={"queue": "THIS", "arg1": 1, "arg2": 2, "arg3": 3, "arg4": 4},
    ):
        t1 = BaseOperator(task_id="t1")
        t2 = MockOperator.partial(task_id="t2", arg2="b").expand(arg1=t1.output)

    # Only default_args recognized by BaseOperator are applied.
    assert t2.partial_kwargs["queue"] == "THIS"
    assert "arg1" not in t2.partial_kwargs
    assert t2.partial_kwargs["arg2"] == "b"
    assert "arg3" not in t2.partial_kwargs
    assert "arg4" not in t2.partial_kwargs

    # Simulate resolving mapped operator. This should apply all default_args.
    op = t2.unmap({"arg1": "a"})
    assert isinstance(op, MockOperator)
    assert "arg4" not in op.kwargs  # Not recognized by any class; never passed.
    assert op.arg1 == "a"
    assert op.arg2 == "b"
    assert op.arg3 == 3
    assert op.queue == "THIS"


@pytest.fixture
def fresh_process_loop_state():
    """
    Mimic a freshly started task-runner process: no loop set and ``set_event_loop()`` never called.

    In that state ``asyncio.get_event_loop()`` emits ``DeprecationWarning: There is no current event
    loop`` when it has to create a loop (Python 3.12+) or raises (Python 3.14+).
    """
    with warnings.catch_warnings():
        # The policy API is deprecated on Python 3.14; it is still the only way to reset this state.
        warnings.simplefilter("ignore", DeprecationWarning)
        previous = asyncio.get_event_loop_policy()
        asyncio.set_event_loop_policy(asyncio.DefaultEventLoopPolicy())
        try:
            yield
        finally:
            asyncio.set_event_loop_policy(previous)


def _deprecation_warnings(caught: list[warnings.WarningMessage]) -> list[str]:
    return [str(w.message) for w in caught if issubclass(w.category, DeprecationWarning)]


class TestBaseAsyncOperator:
    class AsyncOperator(BaseAsyncOperator):
        async def aexecute(self, context):
            await asyncio.sleep(0)
            return "done"

    def test_is_async(self):
        assert self.AsyncOperator(task_id="async_op").is_async is True

    def test_execute_requires_aexecute(self):
        with pytest.raises(NotImplementedError):
            BaseAsyncOperator(task_id="async_op").execute({})

    @pytest.mark.usefixtures("fresh_process_loop_state")
    @pytest.mark.parametrize("execution_timeout", [None, timedelta(seconds=5)], ids=["no-timeout", "timeout"])
    def test_execute_runs_aexecute_without_deprecation_warning(self, execution_timeout):
        op = self.AsyncOperator(task_id="async_op", execution_timeout=execution_timeout)

        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            assert op.execute({}) == "done"

        assert _deprecation_warnings(caught) == []
        # The loop execute() ran on is closed and not left behind as the thread's current loop.
        with pytest.raises(RuntimeError):
            asyncio.get_event_loop()

    def test_execute_enforces_execution_timeout(self):
        class SlowOperator(BaseAsyncOperator):
            async def aexecute(self, context):
                await asyncio.sleep(60)

        op = SlowOperator(task_id="slow_op", execution_timeout=timedelta(milliseconds=50))

        with pytest.raises(asyncio.TimeoutError):
            op.execute({})


class TestEventLoop:
    """``event_loop()`` hands synchronous code a loop it owns, through ``asyncio.Runner``."""

    @pytest.mark.usefixtures("fresh_process_loop_state")
    def test_creates_and_closes_own_loop_without_deprecation_warning(self):
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            with event_loop() as loop:
                assert not loop.is_closed()
                assert loop.run_until_complete(asyncio.sleep(0, result="ran")) == "ran"

        assert _deprecation_warnings(caught) == []
        assert loop.is_closed()
        # Nothing is left behind as the thread's current loop.
        with pytest.raises(RuntimeError):
            asyncio.get_event_loop()

    @pytest.mark.usefixtures("fresh_process_loop_state")
    def test_second_use_after_cleanup_still_works(self):
        with event_loop() as first:
            pass
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            with event_loop() as second:
                assert second.run_until_complete(asyncio.sleep(0, result="ran")) == "ran"

        assert _deprecation_warnings(caught) == []
        assert first.is_closed()
        assert second.is_closed()

    def test_loop_outlives_run_until_complete_calls(self):
        """Unlike ``asyncio.run()``, work scheduled in one run is still there for the next."""
        with event_loop() as loop:
            release = asyncio.Event()

            async def wait_for_release():
                await release.wait()
                return "released"

            pending = loop.create_task(wait_for_release())
            assert loop.run_until_complete(asyncio.sleep(0, result="first run")) == "first run"
            assert not pending.done()

            release.set()
            assert loop.run_until_complete(pending) == "released"

    def test_pending_tasks_are_cancelled_on_exit(self):
        cleaned_up = False

        async def never_finishes():
            nonlocal cleaned_up
            try:
                await asyncio.sleep(3600)
            except asyncio.CancelledError:
                cleaned_up = True
                raise

        with event_loop() as loop:
            pending = loop.create_task(never_finishes())
            # Let the task start so cancellation reaches its body.
            loop.run_until_complete(asyncio.sleep(0))

        assert pending.cancelled()
        assert cleaned_up
        assert loop.is_closed()

    def test_leaves_loop_already_set_open_but_does_not_reuse_it(self):
        existing = asyncio.new_event_loop()
        asyncio.set_event_loop(existing)
        try:
            with event_loop() as loop:
                assert loop is not existing
                assert loop.run_until_complete(asyncio.sleep(0, result="ran")) == "ran"
            assert loop.is_closed()
            assert not existing.is_closed()
        finally:
            existing.close()
            asyncio.set_event_loop(None)

    @pytest.mark.asyncio
    async def test_refuses_running_loop(self):
        running = asyncio.get_running_loop()

        with pytest.raises(RuntimeError, match="running event loop"):
            with event_loop():
                pass

        assert not running.is_closed()


class TestIterationConcurrency:
    """
    ``iteration_concurrency`` is read by ``.iterate()`` only and rejected when passed anywhere else.

    ``default_args`` never set it: every task of the Dag that is not iterated would then reject it.
    """

    @pytest.fixture
    def dag_default_args(self):
        return {"iteration_concurrency": 1}

    def test_direct_instantiation_rejects_it(self):
        with DAG("test_dag"):
            with pytest.raises(TypeError, match=r"only accepted by \.iterate\(\)"):
                MockOperator(task_id="op", iteration_concurrency=2)

    def test_expand_rejects_it(self):
        with DAG("test_dag"):
            with pytest.raises(TypeError, match=r"only accepted by \.iterate\(\)"):
                MockOperator.partial(task_id="op", iteration_concurrency=2).expand(arg1=["a", "b"])

    def test_expand_kwargs_rejects_it(self):
        with DAG("test_dag"):
            with pytest.raises(TypeError, match=r"only accepted by \.iterate\(\)"):
                MockOperator.partial(task_id="op", iteration_concurrency=2).expand_kwargs([{"arg1": "a"}])

    def test_iterate_reads_it(self):
        with DAG("test_dag"):
            iterated = MockOperator.partial(task_id="op", iteration_concurrency=2).iterate(arg1=["a", "b"])

        assert iterated.max_workers == 2

    def test_iterate_kwargs_reads_it(self):
        with DAG("test_dag"):
            iterated = MockOperator.partial(task_id="op", iteration_concurrency=2).iterate_kwargs(
                [{"arg1": "a"}, {"arg1": "b"}]
            )

        assert iterated.max_workers == 2

    def test_dag_default_args_do_not_reject_an_operator(self, dag_default_args):
        with DAG("test_dag", default_args=dag_default_args):
            op = MockOperator(task_id="op")

        assert "iteration_concurrency" not in op._BaseOperator__init_kwargs

    def test_task_default_args_do_not_reject_an_operator(self, dag_default_args):
        with DAG("test_dag"):
            MockOperator(task_id="op", default_args=dag_default_args)

    def test_dag_default_args_do_not_reject_a_task_call(self, dag_default_args):
        with DAG("test_dag", default_args=dag_default_args):

            @task_decorator
            def add_one(x):
                return x + 1

            add_one(1)

    def test_dag_default_args_do_not_reject_expand(self, dag_default_args):
        with DAG("test_dag", default_args=dag_default_args):
            mapped = MockOperator.partial(task_id="op").expand(arg1=["a", "b"])

        assert "iteration_concurrency" not in mapped.partial_kwargs

    def test_dag_default_args_do_not_set_it_for_iterate(self, dag_default_args):
        with DAG("test_dag", default_args=dag_default_args):
            iterated = MockOperator.partial(task_id="op").iterate(arg1=["a", "b"])

        assert iterated.max_workers == (os.cpu_count() or 1)

    def test_iterate_rejects_the_airflow_2_task_concurrency(self):
        """``task_concurrency`` stays the removed Airflow 2 option, which ``.partial()`` rejects as before."""
        with DAG("test_dag"):
            with pytest.raises(TypeError, match="unexpected keyword argument 'task_concurrency'"):
                MockOperator.partial(task_id="op", task_concurrency=2).iterate(arg1=["a", "b"])

    def test_iterate_does_not_take_it_as_an_iterated_argument(self):
        with DAG("test_dag"):
            with pytest.raises(TypeError, match="unexpected keyword argument 'iteration_concurrency'"):
                MockOperator.partial(task_id="op").iterate(arg1=["a"], iteration_concurrency=[1, 2])


class _DeclaringOperator(BaseOperator):
    deserialization_allowed_class_fields = ("output_type", "other_type")

    def __init__(self, *, output_type=None, **kwargs):
        super().__init__(**kwargs)
        self.output_type = output_type


class TestDeserializationAllowedValues:
    def test_returns_the_values_of_the_declared_fields(self):
        """A declared field the operator never set reads as None, as on one rebuilt without __init__."""
        assert _DeclaringOperator(task_id="op", output_type=int).deserialization_allowed_values() == [
            int,
            None,
        ]

    def test_an_operator_declaring_nothing_returns_nothing(self):
        assert BaseOperator(task_id="op").deserialization_allowed_values() == []
