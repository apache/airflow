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

Tasks
=====

A Task is the basic unit of execution in Airflow. Tasks are arranged into :doc:`dags`, and then have upstream and downstream dependencies set between them in order to express the order they should run in.

There are three basic kinds of Task:

* :doc:`operators`, predefined task templates that you can string together quickly to build most parts of your Dags.

* :doc:`sensors`, a special subclass of Operators which are entirely about waiting for an external event to happen.

* A :doc:`taskflow`-decorated ``@task``, which is a custom Python function packaged up as a Task.

Internally, these are all actually subclasses of Airflow's ``BaseOperator``, and the concepts of Task and Operator are somewhat interchangeable, but it's useful to think of them as separate concepts - essentially, Operators and Sensors are *templates*, and when you call one in a Dag file, you're making a Task.


Relationships
-------------

The key part of using Tasks is defining how they relate to each other - their *dependencies*, or as we say in Airflow, their *upstream* and *downstream* tasks. You declare your Tasks first, and then you declare their dependencies second.

.. note::

    We call the *upstream* task the one that is directly preceding the other task. We used to call it a parent task before.
    Be aware that this concept does not describe the tasks that are higher in the tasks hierarchy (i.e. they are not a direct parents of the task).
    Same definition applies to *downstream* task, which needs to be a direct child of the other task.

There are two ways of declaring dependencies - using the ``>>`` and ``<<`` (bitshift) operators::

    first_task >> second_task >> [third_task, fourth_task]

Or the more explicit ``set_upstream`` and ``set_downstream`` methods::

    first_task.set_downstream(second_task)
    third_task.set_upstream(second_task)

These both do exactly the same thing, but in general we recommend you use the bitshift operators, as they are easier to read in most cases.

By default, a Task will run when all of its upstream (parent) tasks have succeeded, but there are many ways of modifying this behaviour to add branching, to only wait for some upstream tasks, or to change behaviour based on where the current run is in history. For more, see :ref:`concepts-control-flow`.

Tasks don't pass information to each other by default, and run entirely independently. If you want to pass information from one Task to another, you should use :doc:`xcoms`.


.. _concepts:task-instances:

Task Instances
--------------

Much in the same way that a Dag is instantiated into a :ref:`Dag Run <concepts-dag-run>` each time it runs, the tasks under a Dag are instantiated into *Task Instances*.

An instance of a Task is a specific run of that task for a given Dag (and thus for a given data interval). They are also the representation of a Task that has *state*, representing what stage of the lifecycle it is in.

.. _concepts:task-states:

The possible states for a Task Instance are:

* ``none``: The Task has not yet been queued for execution (its dependencies are not yet met)
* ``scheduled``: The scheduler has determined the Task's dependencies are met and it should run
* ``queued``: The task has been assigned to an Executor and is awaiting a worker
* ``running``: The task is running on a worker (or on a local/synchronous executor)
* ``success``: The task finished running without errors
* ``restarting``: The task was externally requested to restart when it was running
* ``failed``: The task had an error during execution and failed to run
* ``skipped``: The task was skipped due to branching, LatestOnly, or similar, or was :ref:`marked as skipped manually <concepts:task-mark-as-skipped>`.
* ``upstream_failed``: An upstream task failed and the :ref:`Trigger Rule <concepts:trigger-rules>` says we needed it
* ``up_for_retry``: The task failed, but has retry attempts left and will be rescheduled.
* ``up_for_reschedule``: The task is a :doc:`Sensor <sensors>` in ``reschedule`` mode, or its :ref:`retry policy rescheduled it <concepts:retry-policies-reschedule>`, and will run again later
* ``deferred``: The task has been :doc:`deferred to a trigger <../authoring-and-scheduling/deferring>`
* ``awaiting_input``: The task is a :doc:`Human-in-the-loop <../tutorial/hitl>` task waiting for a human response. It is managed by the scheduler and uses neither a worker slot nor the triggerer.
* ``removed``: The task has vanished from the Dag since the run started

.. _concepts:task-lifecycle:

How a Task Instance moves between states
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Ideally, a task should flow from ``none``, to ``scheduled``, to ``queued``, to ``running``, and finally to ``success``.
The scheduler makes every decision before a task runs and hands it to the executor, a worker runs it, and the
triggerer watches deferred tasks. The diagrams below show the main path, deferred tasks, the other ways a task can
wait without holding a worker slot, and what clearing a task does. The colours match the task states in the UI.

.. mermaid::
   :config: {"themeVariables": {"edgeLabelBackground": "#ffffff"}}
   :alt: Main path. none goes to scheduled when its dependencies are met, then queued, then running. A running task
         ends in success, failed or skipped, or goes to up_for_retry and back to scheduled. Before it runs, a task
         can also become upstream_failed, skipped or removed, and a removed task goes back to none when it is added
         back to the Dag. A running task can also wait without a worker in deferred, awaiting_input or
         up_for_reschedule; the diagrams below show where each of them goes next.

   stateDiagram-v2
       direction TB
       [*] --> none
       none --> scheduled: dependencies met
       scheduled --> queued: sent to the executor
       queued --> running: a worker starts it
       running --> success: finished
       running --> failed: error, no retry
       running --> up_for_retry: error, will retry
       up_for_retry --> scheduled: retry delay passed
       running --> skipped: skipped itself
       none --> skipped: branch or trigger rule
       none --> upstream_failed: upstream failed
       none --> removed: removed from the Dag
       removed --> none: added back
       state "deferred, awaiting_input<br>or up_for_reschedule<br>(see below)" as waiting
       running --> waiting: waits

       %% Colours match the task states in the UI.
       classDef none fill:#f3f4f6,stroke:#6b7280
       classDef scheduled fill:#f4f4f5,stroke:#52525b
       classDef queued fill:#f5f5f4,stroke:#78716c
       classDef running fill:#cffafe,stroke:#0891b2
       classDef success fill:#dcfce7,stroke:#16a34a
       classDef failed fill:#fee2e2,stroke:#dc2626
       classDef up_for_retry fill:#fef9c3,stroke:#ca8a04
       classDef skipped fill:#fce7f3,stroke:#db2777
       classDef upstream_failed fill:#fef3c7,stroke:#d97706
       classDef removed fill:#f1f5f9,stroke:#475569
       classDef waiting fill:#f3e8ff,stroke:#9333ea,stroke-dasharray:4 3
       class none none
       class scheduled scheduled
       class queued queued
       class running running
       class success success
       class failed failed
       class up_for_retry up_for_retry
       class skipped skipped
       class upstream_failed upstream_failed
       class removed removed
       class waiting waiting

``success``, ``failed``, ``skipped``, ``upstream_failed`` and ``removed`` are final states. A task in one of them runs
again only when it is cleared or, for ``removed``, when the task is added back to the Dag. Its state can still change
without a run, for example when it is marked by hand or when the task is removed from the Dag. A ``scheduled`` task
waits for a free slot before it is queued. A ``queued`` task that no worker starts in time goes back to ``scheduled``,
and fails if that keeps happening (see :ref:`troubleshooting-task-stuck-queued`). A task with nothing to run, such as a
bare ``EmptyOperator``, goes straight from ``none`` to ``success``. Each time a task comes back to the scheduler, for
example after a retry delay, the scheduler makes the same decisions as for a new task, so it can still end up
``upstream_failed``, ``skipped`` or ``removed``.

A :doc:`deferred <../authoring-and-scheduling/deferring>` task waits for a trigger in the triggerer and holds no worker
slot. When the trigger fires, errors or times out, the task resumes on a worker, unless the trigger
:ref:`ends the task itself <deferring/exiting_from_trigger>`. A task that starts in the triggerer
(``start_from_trigger``) is deferred by the scheduler before it runs on a worker, and again after each retry delay or
reschedule.

.. mermaid::
   :config: {"state": {"useMaxWidth": false}, "themeVariables": {"edgeLabelBackground": "#ffffff"}}
   :alt: Deferred tasks. none goes to deferred when the task starts in the triggerer, and running goes to deferred
         when the task defers. A deferred task goes to scheduled when the trigger fires, errors or times out, or the
         trigger ends it as success, failed, up_for_retry or skipped.

   stateDiagram-v2
       direction LR
       none --> deferred: starts in the triggerer
       running --> deferred: task defers to a trigger
       deferred --> scheduled: trigger fired, errored or timed out, resumes on a worker
       deferred --> success: the trigger ends the task
       deferred --> failed: the trigger fails the task
       deferred --> up_for_retry: the trigger fails it, retries left
       deferred --> skipped: the trigger skips the task

       %% Colours match the task states in the UI.
       classDef none fill:#f3f4f6,stroke:#6b7280
       classDef running fill:#cffafe,stroke:#0891b2
       classDef deferred fill:#f3e8ff,stroke:#9333ea
       classDef scheduled fill:#f4f4f5,stroke:#52525b
       classDef success fill:#dcfce7,stroke:#16a34a
       classDef failed fill:#fee2e2,stroke:#dc2626
       classDef up_for_retry fill:#fef9c3,stroke:#ca8a04
       classDef skipped fill:#fce7f3,stroke:#db2777
       class none none
       class running running
       class deferred deferred
       class scheduled scheduled
       class success success
       class failed failed
       class up_for_retry up_for_retry
       class skipped skipped

Two other states also wait without holding a worker slot: a :doc:`Human-in-the-loop <../tutorial/hitl>` task waiting
for a person to answer, and a task that will run again later, such as a :doc:`sensor <sensors>` in ``reschedule``
mode or a task whose :ref:`retry policy reschedules it <concepts:retry-policies-reschedule>`.

.. mermaid::
   :config: {"state": {"useMaxWidth": false}, "themeVariables": {"edgeLabelBackground": "#ffffff"}}
   :alt: Waiting for a person or for later. running goes to awaiting_input when the task asks a person, and back to
         scheduled when it is answered or times out. running goes to up_for_reschedule when a sensor or retry policy
         reschedules it, and back to scheduled when the reschedule time is reached.

   stateDiagram-v2
       direction LR
       running --> awaiting_input: task asks a person
       awaiting_input --> scheduled: answered, or timed out
       running --> up_for_reschedule: rescheduled by a sensor or retry policy
       up_for_reschedule --> scheduled: reschedule time reached

       %% Colours match the task states in the UI.
       classDef running fill:#cffafe,stroke:#0891b2
       classDef awaiting_input fill:#ffedd5,stroke:#ea580c
       classDef up_for_reschedule fill:#e0f2fe,stroke:#0284c7
       classDef scheduled fill:#f4f4f5,stroke:#52525b
       class running running
       class awaiting_input awaiting_input
       class up_for_reschedule up_for_reschedule
       class scheduled scheduled

Clearing a task runs it again as a new try, with its retries reset. The earlier try, with its logs, stays in the
task's history. A task that is cleared while it runs goes through ``restarting`` until that try is stopped. Clearing
a task that is waiting, such as a deferred one, also sends it back to ``none``. If the Dag run had already
finished, clearing one of its tasks puts the run back to ``queued``.

.. mermaid::
   :config: {"state": {"useMaxWidth": false}, "themeVariables": {"edgeLabelBackground": "#ffffff"}}
   :alt: Clearing. A finished task in try 1 goes to none as try 2 with its retries reset. A running task in try 1
         goes to restarting, then to none as try 2 once try 1 is stopped.

   stateDiagram-v2
       direction LR
       state "success, failed or skipped<br>(try 1)" as finished
       state "running<br>(try 1)" as running
       state "none<br>(try 2, retries reset)" as none
       finished --> none: cleared
       running --> restarting: cleared while it runs
       restarting --> none: try 1 stopped

       %% Colours match the task states in the UI.
       classDef finished fill:#dcfce7,stroke:#16a34a
       classDef running fill:#cffafe,stroke:#0891b2
       classDef restarting fill:#ede9fe,stroke:#7c3aed
       classDef none fill:#f3f4f6,stroke:#6b7280
       class finished finished
       class running running
       class restarting restarting
       class none none

You can also mark a task ``success``, ``failed`` or ``skipped`` by hand from the UI; marking a task as
skipped is described in :ref:`concepts:task-mark-as-skipped`.

.. _concepts:task-mark-as-skipped:

Marking a Task Instance as skipped
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

From the UI, an operator can mark a Task Instance as ``skipped`` to record that it was intentionally not
run for a Dag Run, for example during incident recovery when an input it waits for is known to never
arrive. Unlike marking it as ``success``, this does not suggest the task's work was done.

Keep the following in mind:

* Only Task Instances that have not started running can be marked as skipped: those with no state, or in
  the ``scheduled``, ``up_for_retry`` or ``up_for_reschedule`` state.
* Only the selected Task Instance is affected; upstream, downstream, past and future Task Instances are
  not changed.
* Marking a task as skipped does not bypass the Dag's dependencies. Downstream tasks are still evaluated
  according to their :ref:`trigger rules <concepts:trigger-rules>`. With the default ``all_success`` rule,
  the skip cascades and downstream tasks are skipped as well. For downstream tasks to still run, they need
  a trigger rule that tolerates skipped upstream tasks, such as ``none_failed`` or
  ``none_failed_min_one_success``.

When any custom Task (Operator) is running, it will get a copy of the task instance passed to it; as well as being able to inspect task metadata, it also contains methods for things like :doc:`xcoms`.


Relationship Terminology
~~~~~~~~~~~~~~~~~~~~~~~~

For any given Task Instance, there are two types of relationships it has with other instances.

Firstly, it can have *upstream* and *downstream* tasks::

    task1 >> task2 >> task3

When a Dag runs, it will create instances for each of these tasks that are upstream/downstream of each other, but which all have the same data interval.

There may also be instances of the *same task*, but for different data intervals - from other runs of the same Dag. We call these *previous* and *next* - it is a different relationship to *upstream* and *downstream*!

.. note::

    Some older Airflow documentation may still use "previous" to mean "upstream". If you find an occurrence of this, please help us fix it!


.. _concepts:timeouts:

Timeouts
--------

If you want a task to have a maximum runtime, set its ``execution_timeout`` attribute to a ``datetime.timedelta`` value
that is the maximum permissible runtime. This applies to all Airflow tasks, including sensors. ``execution_timeout`` controls the
maximum time allowed for every execution. If ``execution_timeout`` is breached, the task times out and
``AirflowTaskTimeout`` is raised. The task supervisor also enforces the timeout from outside the task process:
if the task has not stopped within ``[core] killed_task_cleanup_time`` seconds after ``execution_timeout`` elapses
(for example because it is blocked in native code), the supervisor sends it SIGTERM, and SIGKILL after the same
period again. Tasks run by a language SDK do not raise ``AirflowTaskTimeout`` and are stopped only this way.

In addition, sensors have a ``timeout`` parameter. This only matters for sensors in ``reschedule`` mode. ``timeout`` controls the maximum
time allowed for the sensor to succeed. If ``timeout`` is breached, ``AirflowSensorTimeout`` will be raised and the sensor fails immediately
without retrying.

The following ``SFTPSensor`` example illustrates this. The ``sensor`` is in ``reschedule`` mode, meaning it
is periodically executed and rescheduled until it succeeds.

- Each time the sensor pokes the SFTP server, it is allowed to take maximum 60 seconds as defined by ``execution_timeout``.
- If it takes the sensor more than 60 seconds to poke the SFTP server, ``AirflowTaskTimeout`` will be raised.
  The sensor is allowed to retry when this happens. It can retry up to 2 times as defined by ``retries``.
- From the start of the first execution, till it eventually succeeds (i.e. after the file 'root/test' appears),
  the sensor is allowed maximum 3600 seconds as defined by ``timeout``. In other words, if the file
  does not appear on the SFTP server within 3600 seconds, the sensor will raise ``AirflowSensorTimeout``.
  It will not retry when this error is raised.
- If the sensor fails due to other reasons such as network outages during the 3600 seconds interval,
  it can retry up to 2 times as defined by ``retries``. Retrying does not reset the ``timeout``. It will
  still have up to 3600 seconds in total for it to succeed.

.. code-block:: python

    sensor = SFTPSensor(
        task_id="sensor",
        path="/root/test",
        execution_timeout=timedelta(seconds=60),
        timeout=3600,
        retries=2,
        mode="reschedule",
    )


SLAs
----

The SLA feature from Airflow 2 has been removed in 3.0 and was replaced in Airflow 3.1 with :doc:`Deadlines Alerts <../howto/deadline-alerts>`.

Special Exceptions
------------------

If you want to control your task's state from within custom Task/Operator code, Airflow provides two special exceptions you can raise:

* ``AirflowSkipException`` will mark the current task as skipped
* ``AirflowFailException`` will mark the current task as failed *ignoring any remaining retry attempts*

These can be useful if your code has extra knowledge about its environment and wants to fail/skip faster - e.g., skipping when it knows there's no data available, or fast-failing when it detects its API key is invalid (as that will not be fixed by a retry).

.. _concepts:retry-policies:

Retry Policies
--------------

By default, Airflow retries failed tasks with a fixed count and delay regardless of the error type.
A **retry policy** lets you configure per-exception retry behaviour as a parameter on any task or operator,
without modifying task code.

Define a policy with rules that map exception types to actions, then apply it to a task:

.. exampleinclude:: /../src/airflow/example_dags/example_retry_policy.py
    :language: python
    :start-after: [START retry_policy_definition]
    :end-before: [END retry_policy_definition]

.. exampleinclude:: /../src/airflow/example_dags/example_retry_policy.py
    :language: python
    :start-after: [START retry_policy_on_task]
    :end-before: [END retry_policy_on_task]

How it works
~~~~~~~~~~~~

The policy runs in the **task worker process** (never the scheduler) between catching the
exception and deciding the task's next state. A decision that has a reason is logged in the
task logs as ``Retry policy decision action=<action> reason=<reason>``. A matching
``RetryRule`` always gives one (its ``reason``, or ``Matched rule for <exception type>``), and
so does ``ChainRetryPolicy``. When no rule matches, or a custom policy returns a decision
without a reason, no line is logged.

When a task fails, the policy evaluates the exception and returns one of four actions:

* **RETRY** -- retry the task, optionally with a custom delay that overrides ``retry_delay``.
  The retry is still subject to the task's ``retries`` count -- a policy can fail earlier but
  cannot extend past the configured maximum.
* **FAIL** -- fail immediately, skipping any remaining retries.
* **RESCHEDULE** -- run the task again later without using a retry, within bounds the policy
  sets. See :ref:`concepts:retry-policies-reschedule`.
* **DEFAULT** -- fall through to the standard retry logic (``retries`` count and ``retry_delay``).

Rules are evaluated in order; the first matching rule wins.
If no rule matches, the policy returns **DEFAULT** (standard retry behaviour).

Exception matching
~~~~~~~~~~~~~~~~~~

Exception types can be specified as Python classes or dotted import path strings
(e.g. ``"requests.exceptions.HTTPError"``). String paths are validated at DAG parse
time -- a path without a dot raises ``ValueError`` immediately, and unresolvable paths
produce a warning.

By default, rules use ``isinstance`` matching, so a rule for ``OSError`` also matches
``ConnectionError`` (a subclass). Set ``match_subclasses=False`` for exact type matching:

.. code-block:: python

    RetryRule(exception=OSError, match_subclasses=False)  # only OSError, not subclasses

Composition with existing parameters
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Parameter
     - Behaviour when ``retry_policy`` is set
   * - ``retries``
     - Still the maximum retry count. Policy can fail earlier but not exceed it. A
       reschedule leaves the retry count unchanged.
   * - ``retry_delay`` / ``retry_exponential_backoff`` / ``max_retry_delay``
     - Used when the policy returns DEFAULT or when ``RetryDecision.retry_delay`` is None.
       A reschedule without its own delay waits ``retry_delay``, without backoff.
   * - ``on_retry_callback``
     - Fires on retries only, including policy-driven retries.
   * - ``AirflowFailException``, ``AirflowSensorTimeout``, ``AirflowTaskTerminated``
     - Always take precedence. The task fails without consulting the policy.

.. _concepts:retry-policies-reschedule:

Rescheduling without using a retry
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

.. versionadded:: 3.4.0

Some failures mean "not yet" rather than "this went wrong": the system the task drives is
out of capacity, such as a Kubernetes namespace whose resource quota is full or a warehouse
with no free slots. Retrying spends the task's ``retries`` on waiting, so a real failure
later has none left, and ``on_retry_callback`` fires every time.

**RESCHEDULE** puts the task in ``up_for_reschedule`` instead, the same state a sensor in
``mode="reschedule"`` uses between pokes. The try number and ``retries`` stay as they are, and
it works with ``retries=0``. Like a sensor's reschedule, it counts as waiting rather than
failing, so ``on_retry_callback``, ``on_failure_callback``, the ``on_task_instance_failed``
listener hook, ``email_on_retry`` and the ``ti_failures`` and ``operator_failures`` metrics
wait until a bound is reached. The failure then goes through the standard retry logic, and
they run as they would for any retry or failure.

.. exampleinclude:: /../src/airflow/example_dags/example_retry_policy.py
    :language: python
    :start-after: [START retry_policy_reschedule]
    :end-before: [END retry_policy_reschedule]

A RESCHEDULE always has a bound, so a rule matching a broad exception cannot loop forever:

* ``max_reschedules`` -- how many times the try may be rescheduled.
* ``reschedule_timeout`` -- how long after the first reschedule the try may keep being
  rescheduled.

Set either or both; a ``RetryRule`` or ``RetryDecision`` with RESCHEDULE and neither bound
raises ``ValueError`` when it is created. For a ``RetryRule`` that is when the Dag is parsed. A
custom policy creates its decision when the task fails, so there the error is logged and the
task falls back to the standard retry logic, as it does for any policy that raises.

Both bounds count every reschedule of this try, including a sensor's pokes, so a retry starts
them afresh. Once a bound is reached, the failure goes through the standard retry logic, and
the task's ``retry_reason`` says which bound stopped it, for example
``Reschedule limit reached (reschedule_timeout=4:00:00): Warehouse busy``. A RESCHEDULE that
goes ahead writes its reason to the task log.

Use RESCHEDULE when an external system the task drives is not ready yet. The policy runs in
the worker and sees only the exception the task raised, so a disruption of the Airflow worker
itself, such as a preempted worker pod, follows the normal retry path.

Telling "out of capacity" apart from a real failure often needs more than the exception type.
A custom policy can look at the exception itself; for example, a Kubernetes API rejection for
a full namespace quota:

.. code-block:: python

    from datetime import timedelta

    from kubernetes.client.exceptions import ApiException

    from airflow.sdk import RetryDecision, RetryPolicy


    class NamespaceQuotaPolicy(RetryPolicy):
        """Wait for quota to free up instead of spending retries on it."""

        def evaluate(self, exception, try_number, max_tries, context=None):
            if (
                isinstance(exception, ApiException)
                and exception.status == 403
                and "exceeded quota" in (exception.body or "")
            ):
                return RetryDecision.reschedule(
                    timedelta(minutes=10),
                    reschedule_timeout=timedelta(hours=4),
                    reason="Namespace quota full",
                )
            return RetryDecision.default()

Reusable policies
~~~~~~~~~~~~~~~~~

Define a policy once and share it across DAGs via ``default_args`` or a shared module:

.. exampleinclude:: /../src/airflow/example_dags/example_retry_policy.py
    :language: python
    :start-after: [START retry_policy_reusable]
    :end-before: [END retry_policy_reusable]

Mapped tasks
~~~~~~~~~~~~

Policies work with task mapping. The policy applies per mapped task
instance -- if instance 2 of 10 hits FAIL, the other 9 continue independently. Using
``STANDARD_RETRY_POLICY`` from the previous example:

.. code-block:: python

    from airflow.sdk import task


    @task(retry_policy=STANDARD_RETRY_POLICY)
    def my_mapped_task(input): ...


    my_mapped_task.expand(input=[1, 2, 3])

For a classic operator, pass the policy to ``.partial()``:

.. code-block:: python

    from airflow.providers.standard.operators.bash import BashOperator

    BashOperator.partial(task_id="run", retry_policy=STANDARD_RETRY_POLICY).expand(
        bash_command=["echo 1", "echo 2", "echo 3"],
    )

The policy is set once on the task, in ``@task(...)`` or ``.partial()``; all
mapped instances share one policy. Per-index variation is not supported on
``.expand()``, but the policy's ``evaluate()`` method receives the exception,
``try_number``, and full context, so per-index branching can be done inside the
policy if needed.

Chaining policies
~~~~~~~~~~~~~~~~~

.. versionadded:: 3.4.0

``ChainRetryPolicy`` consults policies in order. The first RETRY, FAIL, or RESCHEDULE wins; a
policy that returns DEFAULT has nothing to add and the next one is asked. When every
policy returns DEFAULT, the task's own ``retries`` and ``retry_delay`` apply. Every
policy sees the original task exception.

.. exampleinclude:: /../src/airflow/example_dags/example_retry_policy.py
    :language: python
    :start-after: [START retry_policy_chain]
    :end-before: [END retry_policy_chain]

This is how to put a cheap, deterministic policy in front of a slow or costly one, or
to give a policy that can fail on its own (one that calls a model, for instance) a
deterministic floor behind it. The policies need not know about each other, and they can
come from different packages.

Two consequences of "DEFAULT means next" to keep in mind:

* A ``RetryRule`` with ``action=RetryAction.DEFAULT`` passes control on rather than
  ending the chain. Its ``retry_delay`` is dropped, as it is on any DEFAULT.
* An ``ExceptionRetryPolicy`` with ``default=RetryAction.FAIL`` fails every exception
  its rules do not match, so it ends the chain wherever it sits.

A policy that raises an ordinary exception, or returns something other than a
``RetryDecision``, is logged and treated as DEFAULT, so one broken policy does not take the
rules after it down with it. The winning decision's reason names the policy that decided and
then what the earlier ones said, for example ``HTTPStatusRetryPolicy: HTTP 404 (after
ExceptionRetryPolicy: no decision)``. A decision with no reason of its own shows its action
instead, such as ``HTTPStatusRetryPolicy: retry``. That string is the task's ``retry_reason``
on a FAIL as well as a RETRY; when no policy decided, it appears only in the task log as the
``Retry policy decision`` line.

.. _concepts:retry-policies-retry-after:

Waiting as long as the service asked
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

.. versionadded:: 3.5.0

A service that throttles a caller or is briefly unavailable often says how long to wait, for
instance in an HTTP ``Retry-After`` header. A hook or operator that raises such a failure can
keep that wait on its exception as ``retry_after``, a number of seconds.
``RetryAfterPolicy`` reads it and runs the task again once the wait has passed, so the scheduler
waits, not a worker slot:

.. exampleinclude:: /../src/airflow/example_dags/example_retry_policy.py
    :language: python
    :start-after: [START retry_policy_retry_after]
    :end-before: [END retry_policy_retry_after]

``RetryAfterPolicy`` is an ``ExceptionRetryPolicy``, and its rules are evaluated first:

* A rule that retries or reschedules waits the ``retry_after``, or its own ``retry_delay`` when
  that is longer. A RESCHEDULE keeps its bounds, so a throttled task can wait without using a
  retry. Once a bound is reached, the task's own ``retry_delay`` applies, not the ``retry_after``.
* A rule that fails or returns DEFAULT applies as it is.
* A failure no rule matches is retried after its ``retry_after``, within the task's ``retries``.
  Without one, the policy's ``default`` applies.

The policy looks for ``retry_after`` on the exception and on every exception in its chain
(``raise ... from``, an exception raised while handling another, the members of an
``ExceptionGroup``), so a throttling error wrapped by the code between the hook and the task still
counts. ``raise ... from None`` ends the chain. The first usable value wins: a non-negative, finite
``int`` or ``float``.

The wait replaces ``retry_delay``, the exponential backoff and ``max_retry_delay``, so a service
could ask for a long one. ``max_delay`` caps it, at one hour by default.

For HTTP requests, the HTTP provider's
:class:`~airflow.providers.http.policies.retry.HttpStatusRetryPolicy` also decides from the response
status, for instance to fail a ``404`` at once. ``RetryAfterPolicy`` only looks at ``retry_after``, so
it works for any hook or operator that sets one.

**For hook and operator authors:** to make a throttling failure work with this policy, raise
it with a ``retry_after`` attribute holding the seconds the service asked for, or ``None``
when it gave no wait.

Custom retry policies
~~~~~~~~~~~~~~~~~~~~~

For advanced cases, subclass :class:`~airflow.sdk.definitions.retry_policy.RetryPolicy`
and implement ``evaluate()``. Subclassing is the right choice when you need to inspect
exception *attributes* (status codes, response headers, payloads) that the declarative
``ExceptionRetryPolicy`` rules cannot capture. The method receives the exception, try
number, max tries, and the full Airflow context (``dag_run``, ``params``, etc.):

.. code-block:: python

    from datetime import timedelta

    import requests

    from airflow.sdk import RetryDecision, RetryPolicy


    class HTTPStatusRetryPolicy(RetryPolicy):
        """Route retry decisions by HTTP status code, honouring Retry-After on 429s."""

        def evaluate(self, exception, try_number, max_tries, context=None):
            if isinstance(exception, requests.HTTPError) and exception.response is not None:
                status = exception.response.status_code
                if status == 429:  # rate limited -- honour Retry-After header
                    retry_after = int(exception.response.headers.get("Retry-After", 60))
                    return RetryDecision.retry(delay=timedelta(seconds=retry_after))
                if 500 <= status < 600:  # server error -- worth retrying
                    return RetryDecision.retry()
                if 400 <= status < 500:  # client error -- not retryable
                    return RetryDecision.fail(reason=f"HTTP {status}")
            return RetryDecision.default()

For ``HttpOperator`` and the HTTP hooks, whose failures carry no ``response``, the HTTP provider ships
:class:`~airflow.providers.http.policies.retry.HttpStatusRetryPolicy`. It differs from this example: it leaves a
``5xx`` to the task's own ``retries`` and follows ``Retry-After`` on any error status.

A second pattern uses the run ``context`` to make decisions based on how the
DAG was triggered:

.. code-block:: python

    from airflow.sdk import RetryDecision, RetryPolicy


    class BackfillAwareRetryPolicy(RetryPolicy):
        """Fail fast during backfills so historical errors surface immediately."""

        def evaluate(self, exception, try_number, max_tries, context=None):
            if context and context["dag_run"].run_type == "backfill":
                return RetryDecision.fail(reason="Backfill run -- not retrying")
            return RetryDecision.default()

A retry policy only decides whether and when a task gets another attempt. It
receives the full run ``context``, so it can inspect checkpointed progress
through ``context["task_state_store"]`` when making that decision, but it
never persists or restores that progress itself -- resuming from a checkpoint
is the task's own work. For a task that also needs to resume from where it
left off, pair a retry policy with the task state store described in
:ref:`concepts-resumable-tasks-retry-policies`.

.. _concepts:task-instance-heartbeat-timeout:

Task Instance Heartbeat Timeout
-------------------------------

No system runs perfectly, and task instances are expected to die once in a while.

``TaskInstances`` may get stuck in a ``running`` state despite their associated jobs being inactive
(for example if the ``TaskInstance``'s worker ran out of memory). Such tasks were formerly known as zombie tasks. Airflow will find these
periodically, clean them up, and mark the ``TaskInstance`` as failed or retry it if it has available retries. The ``TaskInstance``'s heartbeat can timeout for
many reasons, including:

* The Airflow worker ran out of memory and was OOMKilled.
* The Airflow worker failed its liveness probe, so the system (for example, Kubernetes) restarted the worker.
* The system (for example, Kubernetes) scaled down and moved an Airflow worker from one node to another.


Reproducing task instance heartbeat timeouts locally
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

If you'd like to reproduce task instance heartbeat timeouts for development/testing processes, follow the steps below:

1. Set the below environment variables for your local Airflow setup (alternatively you could tweak the corresponding config values in airflow.cfg)

.. code-block:: bash

    export AIRFLOW__SCHEDULER__TASK_INSTANCE_HEARTBEAT_SEC=600
    export AIRFLOW__SCHEDULER__TASK_INSTANCE_HEARTBEAT_TIMEOUT=2
    export AIRFLOW__SCHEDULER__TASK_INSTANCE_HEARTBEAT_TIMEOUT_DETECTION_INTERVAL=5


2. Have a Dag with a task that takes about 10 minutes to complete(i.e. a long-running task). For example, you could use the below Dag:

.. code-block:: python

    from airflow.sdk import dag
    from airflow.providers.standard.operators.bash import BashOperator
    from datetime import datetime


    @dag(start_date=datetime(2021, 1, 1), schedule="@once", catchup=False)
    def sleep_dag():
        t1 = BashOperator(
            task_id="sleep_10_minutes",
            bash_command="sleep 600",
        )


    sleep_dag()


Run the above Dag and wait for a while. The ``TaskInstance`` will be marked failed after <task_instance_heartbeat_timeout> seconds.



Executor Configuration
----------------------

Some :doc:`Executors <executor/index>` allow optional per-task configuration - such as the ``KubernetesExecutor``, which lets you set an image to run the task on.

This is achieved via the ``executor_config`` argument to a Task or Operator. Here's an example of setting the Docker image for a task that will run on the ``KubernetesExecutor``::

    MyOperator(...,
        executor_config={
            "KubernetesExecutor":
                {"image": "myCustomDockerImage"}
        }
    )

The settings you can pass into ``executor_config`` vary by executor, so read the :doc:`individual executor documentation <executor/index>` in order to see what you can set.
