 .. Licensed to the Apache Software Foundation (ASF) under one
    or more contributor license agreements.  See the NOTICE file
    distributed with this work for additional information
    regarding copyright ownership.  The ASF licenses this file
    to you under the Apache License, Version 2.0 (the
    "License"); you may not use this file except in compliance
    with the License.  You may obtain a copy of the License at

 ..   http://www.apache.org/licenses/LICENSE-2.0

 .. Unless required by applicable law or agreed to in writing,
    software distributed under the License is distributed on an
    "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
    KIND, either express or implied.  See the License for the
    specific language governing permissions and limitations
    under the License.



Callbacks
=========

A valuable component of logging and monitoring is the use of task callbacks to act upon changes in state of a given Dag or task, or across all tasks in a given Dag.
For example, you may wish to alert when certain tasks have failed, or invoke a callback when your Dag succeeds.

There are three different places where callbacks can be defined.

- Callbacks set in the Dag definition will be applied at the Dag level.
- Using ``default_args``, callbacks can be set for each task in a Dag.
- Individual callbacks can be set for a task by setting that callback within the task definition itself.

Each callback argument also accepts a list of callback functions, allowing you to specify multiple functions to be executed on the desired event.
Simply pass a list of callback functions to the callback argument when defining your Dag or task callbacks,
e.g. ``on_failure_callback=[callback_func_1, callback_func_2]``.

.. note::

    Callback functions are only invoked when the Dag or task state changes due to execution by a worker.
    As such, Dag and task changes set by the command line interface (:doc:`CLI <../../howto/usage-cli>`) or user interface (:doc:`UI <../../ui>`) do not
    execute callback functions.

.. warning::

    Callback functions are executed after tasks are completed.
    For callbacks that run in a Dag processor, errors appear in the Dag processor logs.
    By default, those logs can be found in
    ``$AIRFLOW_HOME/logs/dag_processor/latest/dags-folder/<the_path_for_your_dag>/DAG_FILE.py.log``

.. note::
    Dag callbacks, and the task failure and retry callbacks and emails that a task cannot run itself (for example
    after it was killed externally or stopped sending heartbeats), run in a Dag processor by default. Set
    :ref:`callbacks.route_dag_processor_callbacks <config:callbacks__route_dag_processor_callbacks>` to ``True`` to
    run them on executors instead. A started task's callbacks use its executor, queue, and ``executor_config``
    where supported by the executor. Dag callbacks and callbacks of tasks that never started use the default
    executor and queue of the Dag's team. Workers on that queue must be able to import the Dag file,
    including any modules it imports from providers or other packages. If an import fails, the callback
    is marked failed before the callback function runs. The scheduler does not retry that failure.
    Routed callback logs are written under ``$AIRFLOW_HOME/logs/executor_callbacks/<dag_id>/<run_id>/``.

    Every executor must be able to run callbacks and remove queued ones, or the scheduler doesn't start.
    Upgrade the executor providers on the schedulers and the SDK on the workers before enabling routing.
    Custom executors declare ``supports_routed_callbacks = True`` once they preserve the launch settings,
    implement ``revoke_callback``, and handle duplicate deliveries. For container executors, exit code 75
    (``os.EX_TEMPFAIL``) from the callback command means that the Execution API refused this delivery because
    the callback already started or was settled. Discard the delivery without retrying it or reporting a
    terminal callback state. The admitted worker reports its own outcome.

    A routed callback still queued after
    :ref:`scheduler.task_queued_timeout <config:scheduler__task_queued_timeout>`, or failed by its executor before
    it started, is marked failed and replaced by a new callback, up to three tries in all. The scheduler fails a
    started callback whose worker does not report a result within
    :ref:`callbacks.routed_callback_execution_timeout <config:callbacks__routed_callback_execution_timeout>`
    plus a grace period. Turning routing off returns callbacks not yet routed to the Dag processor; callbacks
    already routed stay with their executors.

    Each scheduler limits new callbacks in a loop to half its free slots across executors and half the free slots
    on each executor, rounded down with a minimum of one when a slot is free.
    :ref:`callbacks.max_routed_callbacks_per_loop <config:callbacks__max_routed_callbacks_per_loop>` also caps
    admissions in each loop. These limits apply to each scheduler's own executor instances. Shared workers can
    still be occupied entirely by callbacks, including callbacks admitted by several schedulers or over
    successive scheduler loops.


Callback Types
--------------

There are five types of callbacks triggered on specific events:

=========================================== ======================================================================= =================
Name                                        Description                                                             Availability
=========================================== ======================================================================= =================
``on_success_callback``                     Invoked when the :ref:`Dag succeeds <dag-run:dag-run-status>`           Dag or Task
                                            or :ref:`task succeeds <concepts:task-instances>`.
``on_failure_callback``                     Invoked when the :ref:`Dag fails <dag-run:dag-run-status>`              Dag or Task
                                            or task :ref:`fails <concepts:task-instances>`.
``on_retry_callback``                       Invoked when the task is :ref:`up for retry <concepts:task-instances>`. Task
``on_execute_callback``                     Invoked right before the task begins executing.                         Task
``on_skipped_callback``                     Invoked when the task is :ref:`running <concepts:task-instances>`       Task
                                            and AirflowSkipException raised. Explicitly it is NOT called if a task
                                            is not started to be executed because of a preceding branching
                                            decision in the Dag or a trigger rule which causes execution
                                            to skip so that the task execution is never scheduled.
=========================================== ======================================================================= =================


Context Mapping
---------------

A context mapping that contains runtime information about a task instance is passed to every callback.
Full list of variables available in ``context`` are in :doc:`docs <../../templates-ref>` and `code <https://github.com/apache/airflow/blob/main/task-sdk/src/airflow/sdk/definitions/context.py>`_.

Every callback context also includes a ``callback`` key whose ``source`` field tells you whether the callback ran at the Dag level or the task level.


Dag Callbacks
^^^^^^^^^^^^^

As the context mapping describes execution of a task instance, contexts passed to Dag callbacks will also contain task instance variables,
and the task selected depends on the state of a Dag:

#. On regular failure, the latest failed task is selected.
#. On Dag run timeout, the latest started but not finished task is passed.
#. If tasks are deadlocked, a task that should have run next but couldn't is passed.
#. On success, the latest succeeded task is passed.

It's not recommended to rely on task instance variables in Dag callbacks except for human analysis, as they reflect only partial information about the Dag's state.
For example, a timeout may be caused by a number of stalling tasks, but only one will eventually be selected for context.

.. note::
    Before Airflow 3.2.0, the rules above did not apply and the task instance passed to Dag callback was not related to Dag state, rather being selected as the latest task in the Dag
    lexicographically.


Examples
--------

Using Custom Callback Methods
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

In the following example, failures in ``task1`` call the ``task_failure_alert`` function, and success at Dag level calls the ``dag_success_alert`` function.
Before each task begins to execute, the ``task_execute_callback`` function will be called:

.. code-block:: python

    from airflow.sdk import DAG
    from airflow.providers.standard.operators.empty import EmptyOperator


    def task_execute_callback(context):
        print(f"Task has begun execution, task_instance_key_str: {context['task_instance_key_str']}")


    def task_failure_alert(context):
        print(f"Task has failed, task_instance_key_str: {context['task_instance_key_str']}")


    def dag_success_alert(context):
        print(f"Dag has succeeded, run_id: {context['run_id']}")


    with DAG(
        dag_id="example_callback",
        on_success_callback=dag_success_alert,
        default_args={"on_execute_callback": task_execute_callback},
    ):
        task1 = EmptyOperator(task_id="task1", on_failure_callback=[task_failure_alert])
        task2 = EmptyOperator(task_id="task2")
        task3 = EmptyOperator(task_id="task3")
        task1 >> task2 >> task3


Using Notifiers
^^^^^^^^^^^^^^^

You can use Notifiers in your Dag definition by passing it as an argument to the ``on_*_callbacks``.
For example, you can use it with ``on_success_callback`` or ``on_failure_callback`` to send notifications based
on the status of a task or a Dag run.

Here's an example of using a custom notifier:

.. code-block:: python

    from airflow.sdk import DAG
    from airflow.providers.standard.operators.bash import BashOperator

    from myprovider.notifier import MyNotifier

    with DAG(
        dag_id="example_notifier",
        on_success_callback=MyNotifier(message="Success!"),
        on_failure_callback=MyNotifier(message="Failure!"),
    ):
        task = BashOperator(
            task_id="example_task",
            bash_command="exit 1",
            on_success_callback=MyNotifier(message="Task Succeeded!"),
        )

For a list of community-managed Notifiers, see :doc:`apache-airflow-providers:core-extensions/notifications`.
For more information on writing a custom Notifier, see the :doc:`Notifiers <../../howto/notifications>` how-to page.

Deadline Alert Callbacks
^^^^^^^^^^^^^^^^^^^^^^^^

In addition to the Dag/task lifecycle callbacks above, Airflow supports **Deadline Alert** callbacks which
trigger when a Dag run exceeds a configured time threshold. Deadline Alert callbacks use
:class:`~airflow.sdk.AsyncCallback` (runs in the Triggerer) or :class:`~airflow.sdk.SyncCallback`
(runs in the executor) and are configured on the Dag via the ``deadline`` parameter.

For full details, see :doc:`/howto/deadline-alerts`.
