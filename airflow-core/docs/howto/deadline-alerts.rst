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


Deadline Alerts
===============

.. warning::
  Deadline Alerts are new in Airflow 3.1 and should be considered experimental. The feature may be
  subject to changes in future versions without warning based on user feedback.

|experimental|

Deadline Alerts allow you to set time thresholds for your Dag runs and tasks and automatically respond
when those thresholds are exceeded. You configure Deadline Alerts by choosing a reference point, setting an interval,
and defining a callback to execute if the deadline is missed. A reference may be one of the built-in
DeadlineReference options such as when the dagrun is queued or any custom method that returns a timestamp.
The callback can either be one of Airflow's Notifiers or a custom callback function.

Migrating from SLA
------------------

For help migrating from SLA to Deadlines, see the :doc:`migration guide </howto/sla-to-deadlines>`

Creating a Deadline Alert
-------------------------

Creating a Deadline Alert requires three mandatory parameters:

* Reference: When to start counting from
* Interval: How far before or after the reference point to trigger the alert (either a timedelta or a dynamic interval such as VariableInterval)
* Callback: A Callback object which contains a path to a callable and optional kwargs to pass to it if the deadline is exceeded

Here is how Deadlines are calculated:

::

    [Reference] ------ [Interval] ------> [Deadline]
        ^                                     ^
        |                                     |
     Start time                          Trigger point

Below is an example Dag implementation. If the Dag has not finished 15 minutes after it was queued, send a Slack message:

.. code-block:: python

    from datetime import datetime, timedelta
    from airflow.sdk import AsyncCallback, DAG, DeadlineAlert, DeadlineReference
    from airflow.providers.slack.notifications.slack_webhook import SlackWebhookNotifier
    from airflow.providers.standard.operators.empty import EmptyOperator

    with DAG(
        dag_id="deadline_alert_example",
        deadline=DeadlineAlert(
            reference=DeadlineReference.DAGRUN_QUEUED_AT,
            interval=timedelta(minutes=15),
            callback=AsyncCallback(
                SlackWebhookNotifier,
                kwargs={
                    "text": "🚨 Dag {{ dag_run.dag_id }} missed deadline at {{ deadline.deadline_time }}. DagRun: {{ dag_run }}"
                },
            ),
        ),
    ):
        EmptyOperator(task_id="example_task")

The timeline for this example would look like this:

::

    |------|-----------|---------|-----------|--------|
        Scheduled    Queued    Started    Deadline
         00:00       00:03      00:05      00:18

.. note::
    The import path for :class:`~airflow.sdk.AsyncCallback` was changed in Airflow 3.2 from
    `airflow.sdk.definitions.deadline` to `airflow.sdk`

.. _built-in-deadline-references:

Using Built-in References
-------------------------

Airflow provides several built-in reference points that you can use with DeadlineAlert:

``DeadlineReference.DAGRUN_QUEUED_AT``
    Measures time from when the Dag run was queued. Useful for monitoring resource constraints.

``DeadlineReference.DAGRUN_LOGICAL_DATE``
    References when the Dag run was scheduled to start. For example, setting an interval of
    ``timedelta(minutes=15)`` would trigger the alert if the Dag hasn't completed 15 minutes
    after it was scheduled to start, regardless of when (or if) it actually began executing.
    Useful for ensuring scheduled Dags complete before their next scheduled run.

``DeadlineReference.DAGRUN_EXECUTION_STARTED``
    Measures time from when the Dag run enters the running state. Useful for
    monitoring how long a Dag run takes to complete after starting, excluding
    its initial time in the queue. Individual tasks may still be waiting to
    execute after the Dag run starts.

``DeadlineReference.FIXED_DATETIME``
    Specifies a fixed point in time. Useful when Dags must complete by a specific time.

``DeadlineReference.AVERAGE_RUNTIME``
    Calculates deadlines based on the average runtime of previous successful Dag runs. This reference
    analyzes historical execution data to predict when the current run should complete.
    The deadline is set to the current time plus the calculated average runtime plus the interval.
    If insufficient historical data exists, no deadline is created.

    Parameters:
        * ``max_runs`` (int, optional): Maximum number of successful recent Dag runs to analyze. Defaults to 10.
        * ``min_runs`` (int, optional): Minimum number of successful recent Dag runs required to calculate average. Defaults to same value as ``max_runs``.

    Example usage:

    .. code-block:: python

        # Use default settings (analyze up to 10 runs, require 10 runs)
        DeadlineReference.AVERAGE_RUNTIME()

        # Analyze up to 20 runs but calculate with minimum 5 runs
        DeadlineReference.AVERAGE_RUNTIME(max_runs=20, min_runs=5)

        # Strict: require exactly 15 runs to calculate
        DeadlineReference.AVERAGE_RUNTIME(max_runs=15, min_runs=15)

Here's an example using average runtime:

.. code-block:: python

    with DAG(
        dag_id="average_runtime_deadline",
        deadline=DeadlineAlert(
            reference=DeadlineReference.AVERAGE_RUNTIME(max_runs=15, min_runs=5),
            interval=timedelta(minutes=30),  # Alert if 30 minutes past average runtime
            callback=AsyncCallback(
                SlackWebhookNotifier,
                kwargs={"text": "🚨 Dag {{ dag_run.dag_id }} is running longer than expected!"},
            ),
        ),
    ):
        EmptyOperator(task_id="data_processing")

If the calculated historical average was 30 minutes, the timeline for this example would look like this:

::

    |------|----------|--------------|--------------|--------|
         Queued     Start            |           Deadline
         09:00      09:05          09:35          10:05
                      |              |              |
                      |--- Average --|-- Interval --|
                           (30 min)      (30 min)


Here's an example using a fixed datetime:

.. code-block:: python

    tomorrow_at_ten = datetime.combine(datetime.now().date() + timedelta(days=1), time(10, 0))

    with DAG(
        dag_id="fixed_deadline_alert",
        deadline=DeadlineAlert(
            reference=DeadlineReference.FIXED_DATETIME(tomorrow_at_ten),
            interval=timedelta(minutes=-30),  # Alert 30 minutes before the reference.
            callback=AsyncCallback(
                SlackWebhookNotifier,
                kwargs={
                    "text": "🚨 Dag {{ dag_run.dag_id }} missed deadline at {{ deadline.deadline_time }}. DagRun: {{ dag_run }}"
                },
            ),
        ),
    ):
        EmptyOperator(task_id="example_task")

The timeline for this example would look like this:

::

    |------|----------|---------|------------|--------|
         Queued     Start    Deadline    Reference
         09:15      09:17     09:30       10:00

.. note::
    Note that since the interval is a negative value, the deadline is before the reference in this case.

Using Callbacks
---------------

When a deadline is exceeded, the callback's callable is executed with the specified kwargs. You can use an
existing :doc:`Notifier </howto/notifications>` or create a custom callable.  A callback must be either an
:class:`~airflow.sdk.AsyncCallback`, or a :class:`~airflow.sdk.SyncCallback` (SyncCallback support added in 3.2).

Using Built-in Notifiers
^^^^^^^^^^^^^^^^^^^^^^^^

Here's an example using the Slack Notifier with an **asynchronous callback** if the Dag run has not finished
within 30 minutes of it being queued. The callback runs in the Triggerer:

.. code-block:: python

    with DAG(
        dag_id="slack_deadline_alert_async",
        deadline=DeadlineAlert(
            reference=DeadlineReference.DAGRUN_QUEUED_AT,
            interval=timedelta(minutes=30),
            callback=AsyncCallback(
                SlackWebhookNotifier,
                kwargs={
                    "text": "🚨 Dag {{ dag_run.dag_id }} missed deadline at {{ deadline.deadline_time }}. DagRun: {{ dag_run }}"
                },
            ),
        ),
    ):
        EmptyOperator(task_id="example_task")

Here's the same example using a **synchronous callback**. The callback runs in the executor:

.. code-block:: python

    with DAG(
        dag_id="slack_deadline_alert_sync",
        deadline=DeadlineAlert(
            reference=DeadlineReference.DAGRUN_QUEUED_AT,
            interval=timedelta(minutes=30),
            callback=SyncCallback(
                SlackWebhookNotifier,
                kwargs={
                    "text": "🚨 Dag {{ dag_run.dag_id }} missed deadline at {{ deadline.deadline_time }}. DagRun: {{ dag_run }}"
                },
            ),
        ),
    ):
        EmptyOperator(task_id="example_task")


Creating Custom Callbacks
^^^^^^^^^^^^^^^^^^^^^^^^^

You can create custom callables for more complex handling. If ``kwargs`` are specified in the ``Callback``,
they are passed to the callback function. **Asynchronous callbacks** must be defined somewhere in the
Triggerer's system path.  **Synchronous callbacks** must be importable on the worker where they will be executed.


.. note::
    Regarding Async Custom Deadline callbacks:

    * Async callbacks are executed by the Triggerer, so users must ensure they are importable by the Triggerer.
    * One easy way to do this is to place the callable as a top-level method in a new file in the plugins folder.
      Nested callables are not currently supported.
    * The Triggerer will need to be restarted when a callback is added or changed in order to reload the file.

.. note::
    Regarding Synchronous callbacks:

    * Sync callbacks are sent to the executor and treated just like a Dag task with top priority.

.. note::
    **Airflow ``context``:** When a deadline is missed, Airflow automatically provides a ``context``
    kwarg into the callback containing information about the Dag run and the deadline, and for a task
    deadline about its task. To receive it, accept ``**kwargs`` in your callback and access
    ``kwargs["context"]``, or add a named ``context`` parameter. Callbacks that don't need the context can omit it — Airflow will only pass kwargs that
    the callable accepts. The ``context`` keyword is reserved and cannot be used in the ``kwargs``
    parameter of a ``Callback``; attempting to do so will raise a ``ValueError`` at DAG parse time.


A **custom synchronous callback** might look like this:

1. Place this method in your plugins folder (e.g. ``$AIRFLOW_HOME/plugins/deadline_callbacks.py``):

.. code-block:: python

    def custom_sync_callback(**kwargs):
        """Handle deadline violation with custom logic."""
        context = kwargs["context"]
        print(f"Deadline exceeded for Dag {context['dag_run'].dag_id}!")
        print(f"Context: {context}")
        print(f"Alert type: {kwargs.get('alert_type')}")
        # Additional custom handling here

2. Place this in a Dag file:

.. code-block:: python

    from datetime import timedelta

    from deadline_callbacks import custom_sync_callback

    from airflow.providers.standard.operators.empty import EmptyOperator
    from airflow.sdk import DAG, DeadlineAlert, DeadlineReference, SyncCallback

    with DAG(
        dag_id="custom_sync_deadline_alert",
        deadline=DeadlineAlert(
            reference=DeadlineReference.DAGRUN_QUEUED_AT,
            interval=timedelta(minutes=15),
            callback=SyncCallback(
                custom_sync_callback,
                kwargs={"alert_type": "time_exceeded"},
            ),
        ),
    ):
        EmptyOperator(task_id="example_task")

.. tip::
    ``SyncCallback`` accepts an optional ``executor`` parameter to target a specific executor.
    If not specified, the default executor is used.

    .. code-block:: python

        SyncCallback(
            my_callback,
            kwargs={"msg": "deadline missed"},
            executor="celery_executor",
        )

A **custom asynchronous callback** might look like this:

1. Place this method in your plugins folder (e.g. ``$AIRFLOW_HOME/plugins/deadline_callbacks.py``):

.. code-block:: python

    async def custom_async_callback(**kwargs):
        """Handle deadline violation with custom logic."""
        context = kwargs["context"]
        print(f"Deadline exceeded for Dag {context['dag_run'].dag_id}!")
        print(f"Context: {context}")
        print(f"Alert type: {kwargs.get('alert_type')}")
        # Additional custom handling here

2. Restart your Triggerer.
3. Place this in a Dag file:

.. code-block:: python

    from datetime import timedelta

    from deadline_callbacks import custom_async_callback

    from airflow.providers.standard.operators.empty import EmptyOperator
    from airflow.sdk import AsyncCallback, DAG, DeadlineAlert, DeadlineReference

    with DAG(
        dag_id="custom_deadline_alert",
        deadline=DeadlineAlert(
            reference=DeadlineReference.DAGRUN_QUEUED_AT,
            interval=timedelta(minutes=15),
            callback=AsyncCallback(
                custom_async_callback,
                kwargs={"alert_type": "time_exceeded"},
            ),
        ),
    ):
        EmptyOperator(task_id="example_task")

.. tip::
    ``AsyncCallback`` accepts an optional ``queue`` parameter to assign the resulting trigger to a
    specific :ref:`trigger queue <config:triggerer__queues_enabled>`. If not specified, the
    callback trigger runs on any triggerer started without the ``--queues`` option. See
    :ref:`Controlling Triggerer Host Assignment Per Trigger <deferring/triggerer_queue_assignment>`
    for details.

    .. code-block:: python

        AsyncCallback(
            my_callback,
            kwargs={"msg": "deadline missed"},
            queue="alerts",
        )

Templating and Context
^^^^^^^^^^^^^^^^^^^^^^

The context is built when the callback runs, from the Dag run as it is then. It is a task's context without the
fields that need a task instance, such as ``ti``, ``task`` or ``prev_start_date_success``: ``dag_run``,
``run_id``, ``logical_date``, ``ds``, ``ts``, ``data_interval_start``, ``params``, ``macros``, ``var``, ``conn``
and the rest. It also has ``deadline`` (``{{ deadline.id }}``, ``{{ deadline.deadline_time | ds }}``, where
``deadline_time`` is a datetime) and ``callback``, whose ``source`` is ``CallbackSource.DEADLINE``.

The ``kwargs`` of function callbacks are rendered with :ref:`concepts:jinja-templating` the way a
``PythonOperator`` renders ``op_kwargs``: every value, nested ones included, with the Dag's template environment.
A value that fails to render is passed as is, and a warning is written to the callback log. The kwargs of
callback classes are not rendered beforehand; Notifiers render their own template fields with the same context.
A Notifier returned by a synchronous function callback is sent without rendering its fields again, since they
already hold the rendered kwargs.

Asynchronous callbacks run in the triggerer with the serialized Dag, which does not keep ``user_defined_macros``,
``user_defined_filters``, ``template_undefined`` or ``jinja_environment_kwargs``, so their templates can't use
them and always use ``StrictUndefined``. Synchronous callbacks parse the Dag file, as tasks do, and have all of
them.

Synchronous callbacks can also read XComs from tasks in the same Dag run through ``context["xcom_pull"]``,
for example ``context["xcom_pull"]("extract")``, ``context["xcom_pull"]("extract", key="row_count")``, or
``{{ xcom_pull("extract") }}`` in a templated kwarg.

Deadline Calculation
^^^^^^^^^^^^^^^^^^^^

A deadline's trigger time is calculated by adding the ``interval`` to the datetime returned by
the ``reference``. For ``FIXED_DATETIME`` references, negative intervals can be particularly
useful to trigger the callback *before* the reference time.

In the following examples, ``notify_team`` is either a SyncCallback or AsyncCallback defined elsewhere:

.. code-block:: python

    next_meeting = datetime(2025, 6, 26, 9, 30)

    DeadlineAlert(
        reference=DeadlineReference.FIXED_DATETIME(next_meeting),
        interval=timedelta(hours=-2),
        callback=notify_team,
    )

This will trigger the alert 2 hours before the next meeting starts.

For ``DAGRUN_LOGICAL_DATE``, the interval is typically positive, setting a deadline relative
to when the Dag was scheduled to run. Here's an example:

.. code-block:: python

    DeadlineAlert(
        reference=DeadlineReference.DAGRUN_LOGICAL_DATE,
        interval=timedelta(hours=1),
        callback=notify_team,
    )

In this case, if a Dag is scheduled to run daily at midnight, the deadline would be triggered
if the Dag hasn't completed by 1:00 AM. This is useful for ensuring that scheduled jobs complete
within a certain timeframe after their intended start time.

To alert if a Dag run has not completed within 30 minutes of starting:

.. code-block:: python

    DeadlineAlert(
        reference=DeadlineReference.DAGRUN_EXECUTION_STARTED,
        interval=timedelta(minutes=30),
        callback=notify_team,
    )

If the Dag run is queued at 09:00 and starts running at 09:10, its deadline
is 09:40. The deadline is created when the run starts, using its
``start_date`` plus the configured interval.

The flexibility of combining different references with positive or negative intervals allows
you to create deadlines that suit a wide variety of operational requirements.

Custom References
^^^^^^^^^^^^^^^^^


The built-in references handle most common scenarios. However, you may need to create custom
references for specific integrations like calendars or other data sources. To do this, create
a class that inherits from BaseDeadlineReference, add the ``@deadline_reference`` decorator, and
implement an ``_evaluate_with()`` method.

The decorator may be used with or without parentheses. Used bare, or with empty parentheses, the
reference is evaluated when a new Dag run is created; pass a ``DeadlineReference.TYPES`` value to
choose a different time.

The class must also be registered as part of a :doc:`plugin </administration-and-deployment/plugins>`
by adding it to the plugin's ``deadline_references`` list, the same way custom timetables are
registered.  The decorator makes the reference available to your Dag file as
``DeadlineReference.<ClassName>``; the plugin registration is what lets the scheduler resolve the
class again when it deserializes the Dag.  A custom reference that is not registered in a plugin
raises ``DeadlineReferenceNotRegistered`` at deserialization time.


**Creating and Registering a Custom Reference**

Place the reference classes and the plugin that registers them in your plugins folder (e.g.
``$AIRFLOW_HOME/plugins/deadline_references.py``):

.. code-block:: python

    from sqlalchemy.orm import Session

    from airflow.plugins_manager import AirflowPlugin
    from airflow.sdk import BaseDeadlineReference, DeadlineReference, deadline_reference
    from airflow.sdk.timezone import datetime


    # By default, the evaluate_with method will be executed when the dagrun is created.
    @deadline_reference()
    class MyCustomDecoratedReference(BaseDeadlineReference):
        """A custom reference evaluated when Dag runs are created."""

        def _evaluate_with(self, *, session: Session, dagrun) -> datetime:
            my_datetime = my_business_logic(dagrun.logical_date)
            return my_datetime


    # You can specify when evaluate_with will be called by providing a DeadlineReference.TYPES value.
    @deadline_reference(DeadlineReference.TYPES.DAGRUN_QUEUED)
    class MyQueuedReference(BaseDeadlineReference):
        """A custom reference evaluated when Dag runs are queued."""

        def _evaluate_with(self, *, session: Session, dagrun) -> datetime:
            my_datetime = my_business_logic(dagrun.queued_at)
            return my_datetime


    # Register the classes so the scheduler can resolve them when it deserializes the Dag.
    class MyDeadlineReferencePlugin(AirflowPlugin):
        name = "my_deadline_reference_plugin"
        deadline_references = [MyCustomDecoratedReference, MyQueuedReference]

To evaluate a custom reference when a Dag run enters the running state, decorate
it with ``@deadline_reference(DeadlineReference.TYPES.DAGRUN_EXECUTION_STARTED)``.
The reference can use ``dagrun.start_date`` to calculate its timestamp and must
also be listed in the plugin's ``deadline_references``.


**Using a Custom Reference in a Dag**

Once the classes are decorated and registered in a plugin, use them in Dag definitions like any
other reference:

.. code-block:: python

    from datetime import timedelta
    from airflow.sdk import AsyncCallback, DAG, DeadlineAlert, DeadlineReference

    with DAG(
        dag_id="custom_reference_example",
        deadline=DeadlineAlert(
            reference=DeadlineReference.MyCustomDecoratedReference,
            interval=timedelta(hours=2),
            callback=AsyncCallback(my_callback),
        ),
    ):
        # Your tasks here
        ...

The ``DeadlineReference.<ClassName>`` shorthand hands you an instance constructed with no arguments,
so a parameterized reference gets one carrying its defaults.  You can also import the class and
instantiate it yourself.  This works for any custom reference, and it is the only way to pass values
to a parameterized one:

.. code-block:: python

    from datetime import timedelta
    from airflow.sdk import AsyncCallback, DAG, DeadlineAlert

    from deadline_references import MyQueuedReference

    with DAG(
        dag_id="custom_reference_imported_directly",
        deadline=DeadlineAlert(
            reference=MyQueuedReference(),
            interval=timedelta(hours=2),
            callback=AsyncCallback(my_callback),
        ),
    ):
        # Your tasks here
        ...

.. note::

    The shorthand only goes by class name, so if two custom references in different modules share a
    class name, neither of them gets it and a warning naming both classes is logged.  Any Dag that
    uses the shorthand for that name will fail to import with an error such as
    ``AttributeError: DeadlineReference.MyQueuedReference is claimed by more than one class``,
    followed by the names of both classes.  To fix it, import the class you want directly, as shown
    above.  Both references still work and the scheduler can resolve either one; only the shorthand
    is unavailable.

Multiple Deadline Alerts
^^^^^^^^^^^^^^^^^^^^^^^^

A Dag can have multiple Deadline Alerts. Pass a list to the ``deadline`` parameter instead of a single
``DeadlineAlert``. Each alert in the list is evaluated independently, and each may use any combination
of reference points and callback types (sync or async).

.. code-block:: python

    from datetime import timedelta
    from airflow.sdk import AsyncCallback, DAG, DeadlineAlert, DeadlineReference, SyncCallback
    from airflow.providers.slack.notifications.slack_webhook import SlackWebhookNotifier
    from airflow.providers.standard.operators.empty import EmptyOperator

    with DAG(
        dag_id="multiple_deadline_alerts",
        deadline=[
            # First alert: warn via Slack (async) if not done 30 min after queuing
            DeadlineAlert(
                reference=DeadlineReference.DAGRUN_QUEUED_AT,
                interval=timedelta(minutes=30),
                callback=AsyncCallback(
                    SlackWebhookNotifier,
                    kwargs={"text": "⚠️ Dag {{ dag_run.dag_id }} is approaching its deadline."},
                ),
            ),
            # Second alert: escalate via custom sync callback if not done 60 min after queuing
            DeadlineAlert(
                reference=DeadlineReference.DAGRUN_QUEUED_AT,
                interval=timedelta(minutes=60),
                callback=SyncCallback(
                    "my_plugins.escalation.escalate_to_oncall",
                    kwargs={"severity": "high"},
                ),
            ),
        ],
    ):
        EmptyOperator(task_id="example_task")

This pattern is useful for creating tiered alerting strategies — for example, a warning notification
followed by a more urgent escalation if the Dag is still running.

**Important Notes:**

* **Timezone Awareness**: Always return timezone-aware datetime objects.
* **No-argument Construction**: Custom references are instantiated during registration, so they must be
  constructible with no arguments. If your reference takes parameters, decorate it with ``@dataclass``
  and give every field a default value.
* **Plugin Registration**: Custom references must be listed in the ``deadline_references`` attribute
  of an ``AirflowPlugin``, so the plugins directory is the natural home for them.
* **API Server Restart**: Restart the Airflow API Server after adding or modifying custom references.
* **Dag run context**: Add a ``dagrun`` parameter to ``_evaluate_with()`` to use the Dag run being evaluated.
* **Required Parameters** *(deprecated)*: ``required_kwargs`` declares which parameters your reference
  needs. It still works but is deprecated and will be removed in Airflow 4.0 — declare the keyword-only
  parameters your ``_evaluate_with()`` needs instead.
* **Database Access**: Use the ``session`` parameter for Airflow database queries if needed.

.. _task-deadline-alerts:

Deadline Alerts on Tasks
------------------------

A task accepts the same ``deadline`` parameter as a Dag, as a single ``DeadlineAlert`` or a list. The
callback runs if the task has not finished successfully by the deadline. The task itself keeps running;
use ``execution_timeout`` if it should be stopped instead.

.. code-block:: python

    from datetime import timedelta
    from airflow.sdk import AsyncCallback, DAG, DeadlineAlert, DeadlineReference, task
    from airflow.providers.slack.notifications.slack_webhook import SlackWebhookNotifier

    with DAG(dag_id="nightly_load", schedule="@daily"):

        @task(
            deadline=DeadlineAlert(
                reference=DeadlineReference.DAGRUN_LOGICAL_DATE,
                interval=timedelta(hours=2),
                callback=AsyncCallback(
                    SlackWebhookNotifier,
                    kwargs={"text": "{{ deadline.task_id }} in {{ dag_run.dag_id }} is not done yet."},
                ),
            )
        )
        def load(): ...

        load()

Here the ``load`` task must be done two hours after the logical date of its Dag run.

A Dag run reference on a task (``DAGRUN_LOGICAL_DATE``, ``DAGRUN_QUEUED_AT``, ``FIXED_DATETIME``,
``AVERAGE_RUNTIME`` or a custom reference) is evaluated when the Dag run is created, the same way as on a
Dag; ``DAGRUN_EXECUTION_STARTED`` is evaluated when the Dag run starts. ``AVERAGE_RUNTIME`` averages the
duration of the Dag's previous runs, not of the task, so on a task it sets the deadline relative to how long
whole Dag runs take. The deadline is met when every
instance of the task in that Dag run has succeeded or been skipped by then. Otherwise the callback runs
when the deadline passes, including when the task:

* is still running, deferred, queued, or waiting for a free slot,
* is waiting for, or running, a retry,
* has not started yet because an upstream task is late,
* failed before the deadline. In that case the callback runs at the deadline, as it does for a Dag run
  that fails.

A mapped task gets one deadline that covers all of its mapped instances, so it raises at most one alert.

A task inside a loop is not finished until the loop has stopped, so its deadline is only met if the
loop stopped by then.

Clearing tasks or their Dag run moves the run's task deadlines as it moves the Dag's own: a pending
deadline measured from when the run was queued is recalculated, and each deadline measured from when its
execution started is set again when the run restarts. Deadlines that were already missed are kept as they
are, so their callbacks do not run again.

Setting ``deadline`` in ``default_args`` gives every task in the Dag its own deadline, which is the
equivalent of the task ``sla`` parameter of Airflow 2. Each task with a deadline adds one row per
alert to the metadata database for every Dag run, so prefer a Dag-level deadline when you only care
about the Dag run as a whole.

The callback context has the same entries as for a Dag, so it has no ``task_instance`` or ``ti``. In
addition, ``deadline`` includes ``task_id`` and ``map_index``, and when the deadline belongs to a single
task instance, ``deadline.task_instance`` has its ``task_id``, ``map_index``, ``state``, ``try_number``,
``start_date`` and ``end_date``, read when the callback runs. For a deadline that covers every mapped
instance of a task, ``deadline.task_instance`` is ``None``.
