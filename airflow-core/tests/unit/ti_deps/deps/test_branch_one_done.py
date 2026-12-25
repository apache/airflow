import pytest

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import BranchPythonOperator
from airflow.utils.state import State
from airflow.utils.types import DagRunType

from tests_common.test_utils.taskinstance import run_task_instance

pytestmark = pytest.mark.db_test


def test_one_done_waits_for_chosen_path(session, dag_maker):
    with dag_maker("branch_one_done", session=session):
        branch = BranchPythonOperator(task_id="branch", python_callable=lambda: "a")
        a = EmptyOperator(task_id="a")
        join = EmptyOperator(task_id="join", trigger_rule="one_done")
        branch >> [a, join]
        a >> join

    dr = dag_maker.create_dagrun(run_type=DagRunType.MANUAL, state=State.RUNNING)
    tis = {ti.task_id: ti for ti in dr.task_instances}
    run_task_instance(tis["branch"], branch)

    decision = dr.task_instance_scheduling_decisions(session=session)
    assert "join" not in [ti.task_id for ti in decision.schedulable_tis]

    tis["a"].state = State.SUCCESS
    session.merge(tis["a"])
    session.flush()

    decision = dr.task_instance_scheduling_decisions(session=session)
    assert "join" in [ti.task_id for ti in decision.schedulable_tis]
