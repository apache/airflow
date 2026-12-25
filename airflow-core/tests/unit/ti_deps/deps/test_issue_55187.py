import pytest

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import BranchPythonOperator
from airflow.utils.state import State
from airflow.utils.types import DagRunType

from tests_common.test_utils.taskinstance import run_task_instance

pytestmark = pytest.mark.db_test


def test_issue_55187(session, dag_maker):
    with dag_maker("issue_55187", session=session):
        branch1 = BranchPythonOperator(task_id="branch1", python_callable=lambda: "branch2")
        branch2 = BranchPythonOperator(task_id="branch2", python_callable=lambda: "deadend")
        deadend = EmptyOperator(task_id="deadend")
        dummy = EmptyOperator(task_id="dummy")
        problematic = EmptyOperator(task_id="problematic", trigger_rule="none_failed_min_one_success")
        branch1 >> [problematic, branch2]
        branch2 >> [deadend, dummy]
        dummy >> problematic

    dr = dag_maker.create_dagrun(run_type=DagRunType.MANUAL, state=State.RUNNING)
    tis = {ti.task_id: ti for ti in dr.task_instances}
    for op in (branch1, branch2):
        run_task_instance(tis[op.task_id], op)

    decision = dr.task_instance_scheduling_decisions(session=session)
    assert "problematic" not in [ti.task_id for ti in decision.schedulable_tis]
