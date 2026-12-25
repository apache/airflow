import pytest

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import BranchPythonOperator
from airflow.utils.state import State
from airflow.utils.types import DagRunType

from tests_common.test_utils.taskinstance import run_task_instance

pytestmark = pytest.mark.db_test


@pytest.mark.parametrize(
    ("a_state", "join_runs"),
    [(State.SKIPPED, False), (State.SUCCESS, True)],
)
def test_join_after_two_branches(session, dag_maker, a_state, join_runs):
    with dag_maker("two_branches", session=session):
        branch1 = BranchPythonOperator(task_id="branch1", python_callable=lambda: "a")
        branch2 = BranchPythonOperator(task_id="branch2", python_callable=lambda: "b")
        a = EmptyOperator(task_id="a")
        b = EmptyOperator(task_id="b")
        join = EmptyOperator(task_id="join", trigger_rule="none_failed_min_one_success")
        branch1 >> [a, join]
        branch2 >> [b, join]
        [a, b] >> join

    dr = dag_maker.create_dagrun(run_type=DagRunType.MANUAL, state=State.RUNNING)
    tis = {ti.task_id: ti for ti in dr.task_instances}
    for op in (branch1, branch2):
        run_task_instance(tis[op.task_id], op)

    tis["a"].state = a_state
    tis["b"].state = State.SKIPPED
    session.merge(tis["a"])
    session.merge(tis["b"])
    session.flush()

    decision = dr.task_instance_scheduling_decisions(session=session)
    assert ("join" in [ti.task_id for ti in decision.schedulable_tis]) is join_runs
