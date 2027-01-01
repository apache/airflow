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

Cluster Policies
================

If you want to check or mutate Dags or Tasks on a cluster-wide level, then a Cluster Policy will let you do
it. They also let you apply cluster-wide settings to Dags based on the dag_id or other properties.

Common use-cases include:

* Checking that Dags / tasks meet a certain standard
* Setting default arguments on Dags / tasks
* Performing custom routing logic

There are three main types of cluster policy:

* ``dag_policy``: Takes a :class:`~airflow.models.dag.DAG` parameter called ``dag``. Runs at load time of the
  Dag from DagBag :class:`~airflow.models.dagbag.DagBag`.
* ``task_policy``: Takes a :class:`~airflow.models.baseoperator.BaseOperator` parameter called ``task``. The
  policy gets executed when the task is created during parsing of the task from DagBag at load time. This
  means that the whole task definition can be altered in the task policy. It does not relate to a specific
  task running in a DagRun. The ``task_policy`` defined is applied to all the task instances that will be
  executed in the future.
* ``task_instance_mutation_hook``: Takes a :class:`~airflow.models.taskinstance.TaskInstance` parameter called
  ``task_instance`` and an optional :class:`~airflow.models.dagrun.DagRun` parameter called ``dag_run``. The
  ``task_instance_mutation_hook`` applies not to a task but to the instance of a task that
  relates to a particular DagRun. It is executed scheduler-side while task instances are created or
  reconciled (not in the Dag file processor, and not on the worker). The policy is only applied to the
  currently executed run (i.e. instance) of that task. The policy can run more than once for the same task
  instance, for example when it is created or reconciled, so implementations should be idempotent. It also
  runs when a retry is scheduled, with ``task_instance.try_number`` set to the attempt about to run. The
  ``dag_run`` argument lets the policy route on run configuration (``dag_run.conf``); it may be ``None`` in
  early task-instance construction, and a hook that only declares ``task_instance`` keeps working
  unchanged. Note that ``dag_run.conf`` is only populated for manually triggered or API-triggered runs;
  scheduled runs carry an empty ``conf``.

.. warning::

    ``task_instance_mutation_hook`` runs inside a scheduler transaction that prohibits committing the
    session. Do not open a new database session or commit from within the hook -- in particular, do not
    call ``task_instance.get_dagrun()`` without passing the active session, as that raises a
    ``RuntimeError`` and the Dag run is not scheduled. Use the ``dag_run`` argument to read run
    configuration instead.

The Dag and Task cluster policies can raise the  :class:`~airflow.exceptions.AirflowClusterPolicyViolation`
exception to indicate that the Dag/task they were passed is not compliant and should not be loaded.

They can also raise the :class:`~airflow.exceptions.AirflowClusterPolicySkipDag` exception
when skipping that Dag is needed intentionally. Unlike :class:`~airflow.exceptions.AirflowClusterPolicyViolation`,
this exception is not displayed on the Airflow web UI (Internally, it's not recorded on ``import_error`` table on meta database.)

Any extra attributes set by a cluster policy take priority over those defined in your Dag file; for example,
if you set an ``sla`` on your Task in the Dag file, and then your cluster policy also sets an ``sla``, the
cluster policy's value will take precedence.

.. _administration-and-deployment:cluster-policies-define:

How to define a policy function
-------------------------------

There are two ways to configure cluster policies:

1. create an ``airflow_local_settings.py`` file somewhere in the python search path (the ``config/`` folder
   under your $AIRFLOW_HOME is a good "default" location) and then add callables to the file matching one or more
   of the cluster policy names above (e.g. ``dag_policy``).

See :ref:`Configuring local settings <set-config:configuring-local-settings>` for details on how to
configure local settings.


2. By using a
   `setuptools entrypoint <https://packaging.python.org/guides/creating-and-discovering-plugins/#using-package-metadata>`_
   in a custom module using the `Pluggy <https://pluggy.readthedocs.io/en/stable/>`_ interface.

   .. versionadded:: 2.6

   This method is more advanced and for people who are already comfortable with python packaging.

   First create your policy function in a module:

   .. code-block:: python

    from airflow.policies import hookimpl


    @hookimpl
    def task_policy(task) -> None:
        # Mutate task in place
        # ...
        print(f"Hello from {__file__}")

   And then add the entrypoint to your project specification. For example, using ``pyproject.toml`` and ``setuptools``:

   .. code-block:: toml

    [build-system]
    requires = ["setuptools", "wheel"]
    build-backend = "setuptools.build_meta"

    [project]
    name = "my-airflow-plugin"
    version = "0.0.1"
    # ...

    dependencies = ["apache-airflow>=2.6"]
    [project.entry-points.'airflow.policy']
    _ = 'my_airflow_plugin.policies'

   The entrypoint group must be ``airflow.policy``, and the name must be unique per entry, otherwise duplicate entries will be ignored by pluggy. The value should be your module (or class) decorated with the ``@hookimpl`` marker.

   Once you have done that, and you have installed your distribution into your Airflow env, the policy functions will get called by the various Airflow components. (The exact call order is undefined, so don't rely on any particular calling order if you have multiple plugins).


One important thing to note (for either means of defining policy functions) is that the argument names must
exactly match as documented below.

Available Policy Functions
--------------------------

.. autoapimodule:: airflow.policies
  :no-members:
  :members: task_policy, dag_policy, task_instance_mutation_hook, pod_mutation_hook, get_airflow_context_vars
  :member-order: bysource


Examples
--------

Dag policies
~~~~~~~~~~~~

This policy checks if each Dag has at least one tag defined:

.. literalinclude:: /../tests/unit/cluster_policies/__init__.py
      :language: python
      :start-after: [START example_dag_cluster_policy]
      :end-before: [END example_dag_cluster_policy]

.. note::

    To avoid import cycles, if you use ``DAG`` in type annotations in your cluster policy, be sure to import from ``airflow.models`` and not from ``airflow``.

.. note::

    Dag policies are applied after the Dag has been completely loaded, so overriding the ``default_args`` parameter has no effect. If you want to override the default operator settings, use task policies instead.

Task policies
~~~~~~~~~~~~~

Here's an example of enforcing a maximum timeout policy on every task:

.. literalinclude:: /../tests/unit/cluster_policies/__init__.py
        :language: python
        :start-after: [START example_task_cluster_policy]
        :end-before: [END example_task_cluster_policy]

You could also implement cluster policies to protect against common errors, rather than as technical security controls. For example, don't run tasks without Airflow owners:

.. literalinclude:: /../tests/unit/cluster_policies/__init__.py
        :language: python
        :start-after: [START example_cluster_policy_rule]
        :end-before: [END example_cluster_policy_rule]

If you have multiple checks to apply, it is best practice to curate these rules in a separate python module and have a single policy / task mutation hook that performs multiple of these custom checks and aggregates the various error messages so that a single ``AirflowClusterPolicyViolation`` can be reported in the UI (and import errors table in the database).

For example, your ``airflow_local_settings.py`` might follow this pattern:

.. literalinclude:: /../tests/unit/cluster_policies/__init__.py
        :language: python
        :start-after: [START example_list_of_cluster_policy_rules]
        :end-before: [END example_list_of_cluster_policy_rules]

See :ref:`Configuring local settings <set-config:configuring-local-settings>` for details on how to
configure local settings.


Task instance mutation
~~~~~~~~~~~~~~~~~~~~~~

Here's an example of re-routing tasks that are on their second (or greater) retry to a different queue:

.. literalinclude:: /../tests/unit/cluster_policies/__init__.py
        :language: python
        :start-after: [START example_task_mutation_hook]
        :end-before: [END example_task_mutation_hook]

Note that since priority weight is determined dynamically using weight rules, you cannot alter the ``priority_weight`` of a task instance within the mutation hook.


.. _administration-and-deployment:metadata-engine-hooks:

Metadata Engine Hooks
---------------------

In addition to cluster policies, ``airflow_local_settings.py`` can override how Airflow creates its metadata
database engines. This is useful when you need per-connection logic that cannot be expressed through static
configuration — for example, injecting short-lived JWT tokens or IAM credentials via a SQLAlchemy
``do_connect`` event handler.

Two functions can be overridden:

* ``create_metadata_engine(sql_alchemy_conn, *, engine_args, connect_args) -> Engine`` — called by
  ``configure_orm()`` to create the synchronous metadata engine.
* ``create_async_metadata_engine(sql_alchemy_conn_async, *, connect_args, engine_args) -> AsyncEngine`` — called by
  ``_configure_async_session()`` to create the asynchronous metadata engine.

The default implementations call ``sqlalchemy.create_engine`` / ``sqlalchemy.ext.asyncio.create_async_engine``
with the same arguments Airflow has always used, so there is **no behavioral change** unless you provide an
override.

Example: registering a ``do_connect`` handler that puts a fresh token in place of the password before every
new physical connection:

.. code-block:: python

    # airflow_local_settings.py
    from sqlalchemy import create_engine, event
    from sqlalchemy.engine import Engine
    from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine


    def _provide_token(dialect, conn_rec, cargs, cparams):
        """Called before every new physical connection (including after pool recycle)."""
        cparams["password"] = my_token_provider.get_token(
            user=cparams["user"], host=cparams["host"], port=cparams["port"]
        )


    def create_metadata_engine(sql_alchemy_conn, *, engine_args, connect_args) -> Engine:
        engine = create_engine(
            sql_alchemy_conn,
            connect_args=connect_args,
            **engine_args,
            future=True,
        )
        event.listen(engine, "do_connect", _provide_token)
        return engine


    def create_async_metadata_engine(sql_alchemy_conn_async, *, connect_args, engine_args) -> AsyncEngine:
        engine = create_async_engine(
            sql_alchemy_conn_async,
            connect_args=connect_args,
            **engine_args,
            future=True,
        )
        # do_connect is a sync event, so register it on the engine's sync_engine.
        event.listen(engine.sync_engine, "do_connect", _provide_token)
        return engine

A ``do_connect`` handler receives ``(dialect, conn_rec, cargs, cparams)`` and runs before the connection is
opened, so it changes the connection parameters in ``cparams`` rather than running SQL on a connection.

For a complete example that connects to Amazon RDS or Aurora PostgreSQL with IAM database authentication,
see :ref:`set-up-database:rds-iam-authentication`.
