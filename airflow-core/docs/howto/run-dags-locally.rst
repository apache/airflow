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


Run Dags locally
================

Run a Dag the way you run any Python script: there is nothing to initialize and no server to start first.
Every run is kept in the project that holds the Dag file, and you can rerun a single task of an earlier run
after you change its code.

Local runs are for developing Dags, not for production. They need macOS or Linux; on Windows, use WSL2 as
described in :doc:`/start`.

.. note::

    ``airflow run``, its options and exit codes, and ``DAG.run()`` are :ref:`experimental <experimental>`.
    They become stable after two minor releases without change; until then a release can change them.

Write a Dag file
----------------

In a project that depends on Airflow, such as one made with `uv <https://docs.astral.sh/uv/>`__ by
``uv init demo`` and ``uv add apache-airflow`` in ``demo/``, save this Dag as ``pipeline.py``:

.. code-block:: python

    from airflow.sdk import dag, task


    @task
    def numbers():
        return [1, 2, 3]


    @task
    def double(number: int):
        return number * 2


    @task
    def total(values):
        return sum(values)


    @dag(tags=["example"])
    def example():
        total(double.expand(number=numbers()))


    workflow = example()

    if __name__ == "__main__":
        result = workflow.run()
        print("total:", result.output("total"))

Keep the call to ``workflow.run()`` under ``if __name__ == "__main__":``. A run imports the file again, the
way Airflow finds Dags, and without the guard that import would start the run a second time; an unguarded
call is refused before any run starts.

Run a Dag
---------

.. code-block:: bash

    uv run pipeline.py

The run prints one line per task on stderr, then your script goes on:

.. code-block:: text

    Running Dag 'example' from pipeline.py (run manual__2026-11-06T10:00:00.000000+00:00)
      ✓ numbers
      ✓ double[0]
      ✓ double[1]
      ✓ double[2]
      ✓ total
    Succeeded in 1.3s (4.4s total). History: /path/to/demo/.airflow
    total: 12

The first time is how long the tasks took; the total also counts starting the run, from the
``workflow.run()`` call.

Log lines and warnings go to stderr too, one line each, and a task's lines start with its name:
``total | pipeline: summing 3 values``. What a task prints goes to stdout, as it would in a plain script.
Each task's log in the history keeps every line in full. The terminal's log lines mask the secrets your tasks look
up, such as connection passwords, as the task's log does, and so does the list of outputs ``airflow run`` prints;
what a task prints is shown as printed.

Run it again, with ``uv run pipeline.py`` or ``uv run airflow run pipeline.py``, and the run is added to the
same history as a second manual run of the Dag.

``workflow.run()`` returns the run's result. ``result.output("total")`` is what the ``total`` task
returned, as the object it returned; ``result.output("double", 1)`` is the second mapped ``double``.
For a task in a loop, use the iteration number, starting at 1. For a mapped task inside that loop,
use a tuple such as ``result.output("batch.process", (2, 0))`` for the first mapped item in the second
iteration. Omitting the index returns all values in iteration and map order.
``result.state`` and ``result.task_states`` hold the run's and each task's state. A run that fails raises
``DagExecutionError``, which carries the same result, and the terminal shows each failed task's error from
your own code. ``DagExecutionError`` and the other errors of a run are in ``airflow.sdk.exceptions``, and the
result's class, ``DagRunResult``, is in ``airflow.sdk.definitions.local_run``.

``workflow.run()`` takes:

* ``run_conf``: the run's ``conf``.
* ``debug``: run every task in the run's own process, so that ``pdb`` reads the terminal at a ``breakpoint()``.
  Otherwise each task try runs in a supervised process of its own, as it does on a worker.
* ``retries``: ``False`` gives each task one attempt, whatever its ``retries`` say, so a task that fails stays
  failed instead of waiting to retry.

Each try runs in a process that the run supervises, as on a worker. Ctrl-C stops the task that is running, and
the commands it started, and ends the run as failed. So does a ``SIGTERM`` or ``SIGHUP`` sent to the process that
started the run, such as ``kill``, ``timeout`` and a CI cancel do; when that process is killed outright, the run
notices within a second and stops the same way.

A task can take an object of a class of your own, such as a Pydantic model or a dataclass that the task before it
returned, only when Airflow allows the class, as ``[core] allowed_deserialization_classes`` does in a deployment.
Otherwise the task fails with an ``ImportError`` that names the class, and the run says what to add. List the
classes, or glob patterns for them, in ``pyproject.toml``:

.. code-block:: toml

    [tool.airflow]
    allowed_deserialization_classes = ["unusual_prefix_*_pipeline.Summary", "my_project.models.*"]

A local run allows them on top of Airflow's own classes, and on top of those your shell's
``AIRFLOW__CORE__ALLOWED_DESERIALIZATION_CLASSES`` names. Airflow imports a Dag file under a name made from its
path, ``unusual_prefix_<hash>_pipeline`` for ``pipeline.py``, so a class defined in the file needs the
``unusual_prefix_*_`` pattern. A deployment needs the same classes in its
``[core] allowed_deserialization_classes``, after ``airflow.*``.

To run a Dag from the command line instead, without a ``__main__`` block:

.. code-block:: bash

    uv run airflow run pipeline.py

``airflow run`` prints the same summary, then what each task returned. It leaves out the other
XComs tasks push, such as an agent's token usage: ``result.output(task_id, key=...)`` returns them in Python.
``airflow run`` takes ``--dag-id`` for a file that defines several Dags, ``--conf``, ``--debug``,
``--no-history`` and ``--no-retries``, and the options that select tasks, see
:ref:`run-dags-locally:run-one-task`.

The file run as a script takes the same options on its command line, all but ``--dag-id``, such as
``uv run pipeline.py --task total``, and ``workflow.run()`` takes each as a keyword argument:

.. list-table::
   :header-rows: 1

   * - Command line
     - ``workflow.run()``
   * - ``--conf``
     - ``run_conf``
   * - ``--task``, ``--group``
     - ``task_ids``, ``task_group_ids``
   * - ``--upstream``, ``--downstream``
     - ``include_upstream=True``, ``include_downstream=True``
   * - ``--run-id``, ``--input``, ``--keep-task-state``
     - ``run_id``, ``inputs``, ``keep_task_state=True``
   * - ``--debug``, ``--no-history``, ``--no-retries``
     - ``debug=True``, ``keep_history=False``, ``retries=False``

Each option can come from either. One given both ways must have the same value; otherwise the run is refused
before it starts, naming both, as when the file calls ``workflow.run(task_ids=["double"])`` and the command
line says ``--task total``. A keyword argument left at its default counts as not given. ``workflow.run()``
reads the command line only when its Dag's file is the script that runs, so a test or a notebook that calls it
is not affected. Every ``workflow.run()`` call in the script reads the same command line, and an option the
script parses for itself is refused as unknown.

``airflow run`` exits with 0 when the Dag run succeeds and 1 when the run fails. A successful leaf task
with the ``all_done`` trigger rule can leave the run successful after an upstream task fails.

.. list-table::
   :header-rows: 1

   * - Exit code
     - Meaning
   * - 1
     - The Dag run failed, or the child process ended without reporting a result.
   * - 2
     - The command, such as a task or Dag ID the file lacks, an option that does not go with another, or a
       ``--conf`` that breaks one of the Dag's params.
   * - 3
     - The Dag file, such as an import error or a param's invalid default.
   * - 4
     - The project's setup, such as a ``[tool.airflow]`` table it cannot use, or a history that belongs to
       another user or that cannot be used, such as a database or lock file it cannot write to.
   * - 130
     - Ctrl-C, ``SIGTERM`` or ``SIGHUP``.

In Python, ``workflow.run()`` raises ``DagExecutionError`` for a failed run and ``LocalRunError`` for a
missing result. Invalid arguments raise ``ValueError`` or ``TypeError``, including ``LocalRunUsageError``
when a run cannot proceed as requested. A bad Dag file raises ``LocalRunDagFileError`` and a project
setup problem raises ``LocalRunConfigError``.

.. _run-dags-locally:run-one-task:

Run one task
------------

After a run, you can change one task and run only that task again. The tasks before it don't run again: it
gets the outputs they returned in the earlier run.

.. code-block:: bash

    uv run airflow run pipeline.py --task total

.. code-block:: text

    Rerunning total in run manual__2026-11-06T10:00:00.000000+00:00, with the outputs of double, numbers
      ✓ total (try 2)
    Succeeded in 0.4s (2.1s total). History: /path/to/demo/.airflow
    Outputs:
      total = 12

The task runs as a new try in the latest finished run that has the outputs it needs, which can be a failed run,
the way **Clear** reruns a task in the UI: the run keeps its ID, the tries of the tasks that did not run again stay as they were, the new
try of the selected task runs the file as it is now, and the earlier try and its log stay in the history.
``uv run pipeline.py --task total`` reruns it the same way, and the file's ``__main__`` block then goes on
with the result. ``airflow run`` prints what the tasks it ran returned, the first ten outputs and how many more
there are. When one of them fails, the run is
recorded as failed and ``airflow run`` exits with 1, whatever the states of the tasks it left alone.

``--task`` takes a task ID, or one mapped try as the run prints it: ``--task 'double[1]'``. Repeat it to
select more tasks, and use ``--group`` to select every task in a task group. With a selection:

* ``--downstream`` also runs the tasks after the selected ones, and ``--upstream`` the tasks before them.
* ``--run-id`` reruns the tasks in that run instead of the latest one.
* ``--conf`` starts a new run with that conf, in which the selected tasks and the tasks before them run.
* ``--keep-task-state`` lets the tasks resume from what their earlier tries stored in their task state, instead
  of starting over; see :ref:`run-dags-locally:task-state`.

When no finished run has the outputs the selected tasks need, for example after you add a task before them,
they run in a new run too. The tasks they need run first, without you adding ``--upstream``, and the run
records the tasks it leaves out as skipped. A run that is still running is never reused, and neither is one
that finished before a task you select existed.

A run that another ``airflow run`` is using, which includes one that has just finished while its process is
still ending, is left alone: the latest run that is free is reused instead, or, when none is free, the selected tasks run in
a new run with the tasks they need, which run again. ``--run-id`` for a run in use is refused with exit code 2.

To run a task with inputs you choose instead, give what each task before it returned with ``--input``, as
JSON:

.. code-block:: bash

    uv run airflow run pipeline.py --task total --input double='[2, 4]'

.. code-block:: text

    Running total in run manual__2026-11-06T10:05:00.000000+00:00, with inputs for double
      ✓ total
    Succeeded in 0.4s (2.0s total). History: /path/to/demo/.airflow
    Outputs:
      total = 6

The selected tasks then run alone, in a new run: no task before them runs, and no earlier run's outputs are
used. Repeat ``--input`` for each task directly upstream of them whose output they take as an argument. A
missing one is refused before the run starts, naming the task, and so is an input for a task that is not
directly upstream of them; both exit with 2. Also:

* A mapped task's input is the list of what each map index returned, so ``double='[2, 4]'`` stands for two
  ``double`` tries. A selected mapped task expands over its input, as it would over the task's output:
  ``--task double --input numbers='[1, 2, 3]'`` runs three ``double`` tries.
* The input of a task with ``multiple_outputs`` is the dict it returns, and each of its keys is an output too.
  An input cannot give any other XCom key, so a task that reads one from the task before it cannot run with
  inputs. Nor can an input stand in for a task in a mapped task group or a loop.
* A task's own code can also pull an output, with ``xcom_pull``. Those pulls are not checked: give an input for
  that task too, or the pull returns ``None``.
* ``--downstream`` also runs the tasks after the selected ones, which then need inputs for what they read from
  other tasks too, and ``--conf`` sets the new run's conf. ``--upstream`` and ``--run-id`` are refused: the
  tasks before the selected ones do not run, and the run is always new.

The run records the tasks directly upstream of the selected ones as succeeded, with no start time and a note
that they did not run, so that the selected tasks' trigger rules let them run; a selected task whose trigger
rule waits for a failure, such as ``one_failed``, is skipped. The tasks you gave inputs for hold those as their
outputs. The other tasks are skipped. A later ``--task`` without inputs never takes the outputs you gave: it
reruns in a run where the tasks before it ran.

In Python, ``workflow.run()`` takes the same selection as keyword arguments:

.. code-block:: python

    if __name__ == "__main__":
        result = workflow.run(task_ids=["total"])
        print("total:", result.output("total"))

``task_ids`` takes task IDs and ``(task_id, map_index)`` tuples. The other arguments are
``task_group_ids``, ``include_upstream``, ``include_downstream``, ``run_id``, ``keep_task_state`` and
``inputs``, which takes the objects the tasks returned, by task ID:
``workflow.run(task_ids=["total"], inputs={"double": [2, 4]})``.

To test a task's code without Airflow, call its function with the arguments you choose:
``total.function([2, 4, 6])`` returns ``12``.

Debug mode
----------

``debug=True`` in ``workflow.run()``, or ``airflow run --debug``, runs every task try in the run's own
process instead, so that a terminal debugger such as ``pdb`` reads the terminal at a ``breakpoint()``. In this
mode, module state carries over from one try to the next, and a task that ends its process ends the run.

.. _run-dags-locally:history:

Where a run keeps its history
-----------------------------

A run belongs to a project. The project's root is the nearest folder above the Dag file that holds a
``pyproject.toml``, or the Dag file's own folder when none does, so a Dag file that is not in a project still
runs and keeps its history next to it.

The first run creates ``.airflow/`` in the project's root. It holds the project's history: a SQLite
database with every run, each task's logs, and a ``.gitignore`` that keeps it out of version control. Delete
it to start a new history.

The history is for its owner alone. ``.airflow/`` is created readable by its owner only, as it holds the
database, the logs, which can hold what your tasks print, and the key that encrypts the project's connections
and variables. A ``.airflow/`` that others can reach is made private again before the run uses it, and one that
belongs to another user is refused, with exit code 4.

To run without keeping anything, for example in CI or a read-only checkout, add ``--no-history`` to
``airflow run``, or ``keep_history=False`` to ``workflow.run()``. The run gets a database of its own, in a
folder only its owner can reach, that is deleted when the run ends, and leaves ``.airflow/`` alone. Its
summary ends with ``No history kept``, and the task logs go with the database. The terminal keeps your tasks'
own log lines, warnings and each failure, and the heading of each group of lines in a task's log, such as an
agent's ``Tool call: query``, but not Airflow's other informational lines. With no earlier runs to take
outputs from, ``--task`` runs the selected tasks in a new run with the tasks they need, or alone with the
outputs you give with ``--input``, and ``--run-id`` is refused.

.. _run-dags-locally:settings:

Settings of a run
-----------------

A run is configured by the project, and takes what else it can from the environment you start it in. This
lets you run a Dag in a shell that is set up for a deployment, such as a shell with
``AIRFLOW__DATABASE__SQL_ALCHEMY_CONN`` pointing at your team's database, without the run touching it.

The project decides these, and a run ignores what your shell says about them:

* ``AIRFLOW_HOME`` and ``AIRFLOW_CONFIG``: a run has no ``airflow.cfg``, and keeps its files in ``.airflow/``.
* The metadata database: the project's SQLite database in ``.airflow/``, and the Fernet key that encrypts it,
  which is created with the project. This is every option of ``[database]``, and ``[core] sql_alchemy_conn``
  and ``fernet_key``.
* Dag discovery: the Dags are the files of the project. This is ``[core] dags_folder`` and ``load_examples``,
  and ``[dag_processor] dag_bundle_config_list``, ``dag_bundle_storage_path`` and ``dag_importer_configs``.
  ``[core] min_serialized_dag_update_interval`` is set to 0, so that a change to a Dag's structure between two
  runs is recorded as a new version of the Dag.
* The Execution API: a run serves its own, and signs its tokens with a secret made for the run. This is
  ``[execution_api]``, ``[api_auth]``, ``[core] execution_api_server_url`` and
  ``[workers] execution_api_server_url``.
* The secrets backend: a run uses none, so that it never reads a deployment's secrets. A task looks up a
  connection or a variable in ``AIRFLOW_CONN_*`` and ``AIRFLOW_VAR_*`` environment variables, then in the
  project's database. This is ``[secrets] backend`` and ``backend_kwargs``, the
  ``AIRFLOW__SECRETS__BACKEND_KWARG__*`` variables, and ``[workers] secrets_backend`` and
  ``secrets_backend_kwargs``.
* The task logs: they belong to the project's history, so they are written in ``.airflow/logs/`` and never
  uploaded to a deployment's remote log store. This is ``[logging] base_log_folder`` and ``remote_logging``.

Every other setting is inherited: any other ``AIRFLOW__<SECTION>__<OPTION>`` variable, such as
``AIRFLOW__CORE__DEFAULT_TIMEZONE``, ``AIRFLOW__LOGGING__LOGGING_LEVEL`` and ``AIRFLOW__SDK__*``, and the
``AIRFLOW_CONN_*`` and ``AIRFLOW_VAR_*`` variables. A setting you want to take effect only in this project goes
in its ``pyproject.toml``, under ``[tool.airflow.<section>]``:

.. code-block:: toml

    [tool.airflow.core]
    default_task_retries = 2

    [tool.airflow.logging]
    logging_level = "DEBUG"

The option takes precedence over the same option in your shell, including its ``_CMD`` and ``_SECRET``
variants. A table is the options of one config section, written as a variable would give them: booleans, numbers
and strings as they are, and lists and tables as TOML values, which a run hands over as JSON. An option the
project controls, from the list above, is refused with exit code 4, and so is anything else in
``[tool.airflow]`` that is not a table, except ``allowed_deserialization_classes``.

.. _run-dags-locally:task-state:

Task state
----------

What tasks store with ``task_state_store``, such as a checkpoint or the ID of a job they submitted, and with
``asset_state_store``, such as an asset's watermark, is kept in the project's history and read as in a
deployment. For task state, retries resume and clearing starts over (see
:ref:`concepts-resumable-tasks-resumable`):

* A task's retries read what its earlier tries in the run stored, and so does a deferred task when it resumes.
  That is how a task carries on from a checkpoint.
* A new run starts with no task state: a run of the whole Dag, a run with ``--conf``, ``--input`` or
  ``--no-history``, and a selection that no earlier run has the outputs for.
* A rerun with ``--task`` or ``--group`` discards the task state of each task instance it runs, the ones
  ``--upstream`` and ``--downstream`` add included, as **Clear** does in the UI. The tasks start over with the
  code as it is now: an operator that resumes an external job submits a new one, rather than returning the result
  of the job its earlier try submitted before you changed it. ``--task 'double[1]'`` discards that map index's
  task state alone.
* ``--keep-task-state``, or ``keep_task_state=True`` in ``workflow.run()``, keeps it, as **Keep task state and
  resume** does in the Clear dialog: the tasks resume from what their earlier tries stored. Use it when neither
  the code nor the inputs changed and a task should carry on where it stopped. The run's first line then ends
  with ``keeping task state``. It needs an earlier run to rerun the tasks in, so it is refused, with exit code 2,
  together with ``--conf``, ``--input`` or ``--no-history``, and when no earlier run has the outputs the tasks
  need.
* Asset state belongs to the asset, not to a run: each run reads what the last one stored, and a rerun keeps
  it. To start an asset over, delete ``.airflow/``. A run with ``--no-history`` starts with none.

Limits
------

* A local run needs the Dag created at module level in a ``.py`` file, so that importing the file finds it:
  not in a notebook, and not inside the ``__main__`` block.
* A script that calls ``run()`` takes its command line as ``airflow run``'s options and refuses an argument that is
  not one of them. A script with options of its own removes them from ``sys.argv`` before it calls ``run()``.
* ``airflow run`` imports Airflow with your shell's settings before the run starts. A database URL in the shell
  whose driver the project does not have fails the command there; unset it for the command.
* A local run keeps its history in SQLite and runs each try in a supervised process of its own. To run
  Airflow for more than one person, see :doc:`/installation/index`.
* A Dag that a factory function in another module builds runs from the script that binds it to a name at
  module level. Bind each Dag you run that way to a name in the file you run: a Dag held only in a list is
  not found. If the module that created the Dag also binds it to a name, the run uses that module's file.
* Tasks awaiting human input need a response timeout. When it expires, the run uses the configured
  defaults or fails the task if there are none.
* If a failed previous run blocks a task with ``depends_on_past=True``, fix that run or use ``--no-history``
  to try the file with a fresh database.
