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

Create a project
----------------

Create a project with `uv <https://docs.astral.sh/uv/>`__:

.. code-block:: bash

    uvx --from apache-airflow-core airflow bootstrap demo
    cd demo

``airflow bootstrap`` writes a ``pyproject.toml`` that depends on Airflow, on a Python version Airflow
supports, and an example Dag in ``pipeline.py``. The first ``uv run`` installs Airflow into the project from
what ``uvx`` already downloaded. In a project that already has a ``pyproject.toml``, run
``uv add apache-airflow`` instead.

The example Dag:

.. exampleinclude:: /../src/airflow/local_run/example_dags/pipeline.py
    :language: python
    :start-after: [START run_dags_locally_pipeline]
    :end-before: [END run_dags_locally_pipeline]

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
* ``conn_file_path`` and ``variable_file_path``: connections and variables files (JSON, YAML or env); see
  :ref:`run-dags-locally:secrets`.
* ``debug``: run every task in the run's own process, so that ``pdb`` reads the terminal at a ``breakpoint()``.
  Otherwise each task try runs in a supervised process of its own, as it does on a worker. Your IDE's debugger
  needs neither: see :ref:`run-dags-locally:debug-in-your-ide`.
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

When you run the file as a script, Python runs the top of the file in your own process before ``workflow.run()``
sets anything up. A lookup there, such as ``Variable.get`` at module level, sees neither the project's secrets
backend nor the files you pass to ``workflow.run()``, and fails unless an ``AIRFLOW_VAR_*`` or
``AIRFLOW_CONN_*`` variable holds the value. Make the lookup in a task, or run the file with ``airflow run``,
which sets up the lookups before it imports the file.

To run a Dag from the command line instead, without a ``__main__`` block:

.. code-block:: bash

    uv run airflow run pipeline.py

``airflow run`` prints the same summary, then what each task returned. It leaves out the other
XComs tasks push, such as an agent's token usage: ``result.output(task_id, key=...)`` returns them in Python.
``airflow run`` takes ``--dag-id`` for a file that defines several Dags, ``--conf``, ``--connections-file``,
``--variables-file``, ``--debug``, ``--no-history`` and ``--no-retries``, and the options that select tasks, see
:ref:`run-dags-locally:run-one-task`.

The file run as a script takes the same options on its command line, all but ``--dag-id``, such as
``uv run pipeline.py --task total``, and ``workflow.run()`` takes each as a keyword argument:

.. list-table::
   :header-rows: 1

   * - Command line
     - ``workflow.run()``
   * - ``--conf``
     - ``run_conf``
   * - ``--connections-file``, ``--variables-file``
     - ``conn_file_path``, ``variable_file_path``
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
     - The project's setup, such as a ``[tool.airflow]`` table it cannot use, a secrets backend that cannot be
       created, a coordinator in ``[tool.airflow.sdk]`` that it cannot build, or a history that belongs to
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

To stop in one task with your IDE's debugger, start the file with that call under the debugger: see
:ref:`run-dags-locally:debug-in-your-ide`.

To test a task's code without Airflow, call its function with the arguments you choose:
``total.function([2, 4, 6])`` returns ``12``.

.. _run-dags-locally:debug-in-your-ide:

Debug in your IDE
-----------------

Set a breakpoint in a task and start the file under your IDE's debugger: **Run and Debug** in VS Code, or the
**Debug** button beside the ``__main__`` block in PyCharm. The debugger stops in the task, and its variables
and Debug Console show the task's values: ``get_current_context()["ti"].xcom_pull(task_ids="numbers")``
returns what ``numbers`` returned. A ``breakpoint()`` in a task stops there too. To debug one task, give the
debugger's run of the file the arguments ``--task total``, as ``"args": ["--task", "total"]`` in VS Code's
``launch.json`` or **Parameters** in PyCharm, or give the call in the ``__main__`` block its ID,
``workflow.run(task_ids=["total"])``: only that task runs, with what the tasks before it returned.

The debugger needs no flag and no change to the file. The run is the one you get without it, each task try in
a process of its own, and the debugger follows the run into those processes. While it is attached, a task's
``execution_timeout`` does not apply, so a pause does not fail the task. A try takes longer to start under the
debugger, about a second more on macOS.

The debugger has to follow subprocesses. VS Code's does unless the configuration says
``"subProcess": false``; in PyCharm, turn on **Attach to subprocess automatically while debugging** in the
Python Debugger settings. When the debugger does not follow the run, the run says so before its first task,
and the debugger does not stop in tasks.

A Dag file without a ``__main__`` block
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

To debug a Dag file that has no ``__main__`` block, run it with ``airflow run`` under the debugger. In VS
Code, add these configurations to ``.vscode/launch.json``. The first runs the file open in the editor; the
second runs only the task whose ID is selected in the editor, the function's name for a ``@task``, as
``--task`` does:

.. code-block:: json

    {
      "version": "0.2.0",
      "configurations": [
        {
          "name": "Airflow: run this Dag file",
          "type": "debugpy",
          "request": "launch",
          "module": "airflow",
          "args": ["run", "${file}"],
          "console": "integratedTerminal",
          "subProcess": true,
          "justMyCode": true
        },
        {
          "name": "Airflow: run the selected task",
          "type": "debugpy",
          "request": "launch",
          "module": "airflow",
          "args": ["run", "${file}", "--task", "${selectedText}"],
          "console": "integratedTerminal",
          "subProcess": true,
          "justMyCode": true
        }
      ]
    }

In PyCharm, add a Python run configuration with **Module name** ``airflow`` and the parameters
``run $FilePath$``, or ``run $FilePath$ --task $SelectedText$``.

A pytest test that calls ``workflow.run(task_ids=["total"], inputs={"double": [2, 4]})`` is debugged the same
way, from the IDE's **Debug Test** button.

Stop where a task fails
^^^^^^^^^^^^^^^^^^^^^^^

Airflow catches a task's error to record the task's failure, so with its default settings the debugger stops
only at the end, on the ``DagExecutionError`` that the run raises. PyCharm's default Python exception
breakpoint stops there too, as it is set to stop on termination. To stop on the line that failed, with its
local variables, turn on **User Uncaught Exceptions** in VS Code's **Breakpoints** view. In PyCharm, open
**Run** > **View Breakpoints** and turn on **On raise** and **Ignore library files** for the Python exception
breakpoint. A run under the debugger whose tasks fail ends with this reminder.

When Airflow is installed from its sources in editable mode, as when you develop Airflow itself, the debugger
treats Airflow as your own code and stops inside it too. To leave it out, add
``"rules": [{"module": "airflow", "include": false}]`` to the configuration in ``launch.json``.

Debug mode
^^^^^^^^^^

``debug=True`` in ``workflow.run()``, or ``airflow run --debug``, runs every task try in the run's own
process instead, so that a terminal debugger such as ``pdb`` reads the terminal at a ``breakpoint()``. An
IDE's debugger does not need it. In this mode, module state carries over from one try to the next, and a task
that ends its process ends the run.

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

.. _run-dags-locally:project-ui:

See the history in the UI and schedule the Dags
-----------------------------------------------

To look at the runs of your scripts in Airflow's UI, and to run the project's Dags on their schedules, start the
UI on the project's history from the project's folder, or a folder below it:

.. code-block:: bash

    uv run airflow standalone --project

It prints the address it serves and runs until you stop it with Ctrl-C:

.. code-block:: text

    Airflow UI for /path/to/demo: http://127.0.0.1:53712/  (Ctrl-C to stop)

The UI shows every run in the history, with its task states, logs and graph, whether a script, ``airflow run`` or
the schedule started it. While it serves, the summary of a run you start from a script ends with ``View it at``
and the address of the run's page.

The server also starts a scheduler, a Dag processor and a triggerer for the project, each logging to
``.airflow/logs/``, and stops them when it stops. They use the project's database and its ``LocalExecutor``, so the
Dags of the project are scheduled as they are in a deployment: a Dag is paused when it is first stored, so unpause
a Dag with a schedule in the UI, and its scheduled runs are added to the same history as the runs of your scripts.

The server is for development, for you alone, on a machine you do not share:

* It binds ``127.0.0.1`` only, on a free port unless you choose one with ``--port``, and records its address and
  process in ``.airflow/ui.json``, which it removes when it stops. A project has one server: run
  ``airflow standalone --project`` again in the project while it serves, and it prints the address of the running
  server, or says that one is starting or stopping.
* There is no sign-in: every request is the local user's, an admin. It answers only to the names ``127.0.0.1`` and
  ``localhost``, and refuses a change, such as unpausing a Dag, when it comes from a page of any other origin, so a
  web page open in your browser cannot change the project. A program that you run yourself, such as ``curl`` or
  ``airflowctl``, is not a browser and is not refused; it could open the project's database anyway. Nor is a
  program of another user of the machine, who would be the local user too and could run the project's Dags as you,
  so do not serve a project on a machine whose other users you do not trust, and do not forward its port to other
  machines. To run Airflow for more than one person, see :doc:`/installation/index`.
* The server and its components follow the settings of a run, described in :ref:`run-dags-locally:settings`, and
  answer for themselves in what a deployment's shell would otherwise set. What the shell says about the UI and the
  API, such as ``[api] theme`` and ``instance_name``, applies to the server, and what you set in
  ``[tool.airflow.api]`` wins over it. Every other setting passes through as the shell says, including
  ``[core] default_impersonation``: a scheduled task runs as that user, through ``sudo -E -H -u``, as the task of a
  script does, so a shell with that setting needs ``sudo`` to work here too.

  The server fixes what it needs to serve the project's history and run its own components. These settings are
  the project's, not a deployment's:

  * The address, ``127.0.0.1``, and an empty ``[api] base_url``: a path in the base URL of a deployment would move
    the Execution API that the components call.
  * No certificate files, which every Execution API client of a component would load and fail the task when this
    machine has none, and no cross-origin settings, which would let the pages of a deployment's sites read what
    the server gives its local user.
  * ``[triggerer] queues_enabled``, off, so that the project's triggerer takes the triggers that have no queue.
  * For the Dag processor, the log directory ``.airflow/logs/dag_processor`` (the project's home), the setting
    ``[dag_processor] use_execution_api`` off, so that it reads and writes the project's database itself, and a
    ``refresh_interval`` that looks for new Dag files each time a bundle could be refreshed.

  Options for these, from the shell or from a ``[tool.airflow]`` table, have no effect. The server logs at
  ``WARNING``, so that a line per request does not bury its address; its components log at the level the shell or
  the project gives. Whatever the shell or the project says, the server and its components use ``LocalExecutor``
  and the local-user sign-in.

  When the shell names a proxy in ``http_proxy``, ``https_proxy`` or ``all_proxy``, the components reach the
  Execution API on the loopback without it; a ``NO_PROXY`` of ``*`` already does that and is left as it is. A proxy
  that only the settings of the operating system name is not handled: behind one, set ``http_proxy`` and
  ``https_proxy`` in the shell, so that the server can add the loopback exception.

  A shell set up for a deployment can start the server and leave that deployment alone, with these exceptions,
  which a run shares: settings that name a class or send telemetry are used as the shell says, so that a class
  that cannot be imported stops the server, and an OpenLineage, OpenTelemetry or Sentry endpoint receives what the
  project's tasks report. A plugins folder the shell names is loaded as well, by the server too: a plugin of a
  deployment can add its own sign-in or other handling of requests to the server.
* The Dag processor reads the Dags from the files of the project. Before it starts, the server writes an
  ``.airflowignore`` file into the folders that hold the files of tools, such as ``.git``, ``node_modules`` and
  virtual environments, so that their Python files are not read as Dags. A virtual environment you create while
  the server serves has none: restart the server.

A scheduled run of a Dag and a run of the same Dag that a script starts can run at the same time. Each task attempt
runs once: while the process of a script is running a run, the run and its tasks belong to that process. The
project's scheduler leaves them alone, and the project's triggerer leaves alone the triggers the process
creates, which it runs itself. Everything else is the schedule's. Rerun a task of a scheduled run from its source
file with ``uv run airflow run pipeline.py --task consume``, and the run belongs to that process until it ends,
as it does for a run the script started; then the run is an ordinary run again, and clearing a task in the UI
hands it to the scheduler.

A task that waits for a response, such as an ``ApprovalOperator``, leaves the run waiting in the terminal of the
script, which says which tasks wait and where to respond: the run's page in the UI while it serves, or else the
command that starts it, to run in another terminal. Respond in the UI, and the run goes on in the script: the
project's scheduler leaves the answered task to the script's process, as it leaves the rest of the run. A run with
``--no-history`` has no project UI to answer in, and prints no such message.

If the process of a script ends before the run records how it ended, for example because it was killed, the next
run in the project, or the server within about ten seconds, records the run as failed and says so on the terminal:
``Recorded run manual__... of Dag 'example' as failed: its process ended before the run finished``. A run whose
process still runs is left alone.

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
* The secrets backend: the one the project names, see :ref:`run-dags-locally:secrets`. This is ``[secrets]
  backend`` and ``backend_kwargs``, and ``[workers] secrets_backend`` and ``secrets_backend_kwargs``.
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

    [tool.airflow.sdk]
    coordinators = { ts = { classpath = "airflow.sdk.coordinators.node.NodeCoordinator" } }

The option takes precedence over the same option in your shell, including its ``_CMD`` and ``_SECRET``
variants. A table is the options of one config section, written as a variable would give them: booleans, numbers
and strings as they are, and lists and tables as TOML values, which a run hands over as JSON. An option the
project controls, from the list above, is refused with exit code 4, and so is anything else in
``[tool.airflow]`` that is not a table, except ``allowed_deserialization_classes``.

.. _run-dags-locally:secrets:

Connections, variables and secrets
----------------------------------

A task looks up a connection or a variable in the places below, and uses the first that has it:

#. The secrets backend the project names, if it names one.
#. ``AIRFLOW_CONN_*`` and ``AIRFLOW_VAR_*`` environment variables.
#. The connections and variables files you gave the run, with ``--connections-file`` and ``--variables-file``
   (JSON, YAML or env).
#. The project's own database, which has a connection or a variable only if it was added there.

This is the order of a worker, which asks the secrets backend it is configured with before its environment
variables. So an entry in the project's backend takes precedence over the same entry in an environment
variable, and an environment variable, the value you set for this run, takes precedence over the same entry in
a file you gave it. A variable in your shell therefore cannot override, for one run, an entry that the project's
backend has. To look up connections and variables in a secrets backend, such as one that holds your development
credentials, name it in ``pyproject.toml``:

.. code-block:: toml

    [tool.airflow.secrets]
    backend = "airflow.providers.amazon.aws.secrets.secrets_manager.SecretsManagerBackend"
    backend_kwargs = { connections_prefix = "dev/airflow/connections", variables_prefix = "dev/airflow/variables" }

Install the backend's provider in the project, and give the backend its credentials the way it reads them, such
as ``AWS_PROFILE``, or as ``AIRFLOW__SECRETS__BACKEND_KWARG__<NAME>`` variables. A secrets backend configured
for a deployment in your shell is not used: ``backend`` and ``backend_kwargs`` are the project's to set, so a
run never reads a deployment's secrets by accident. The ``AIRFLOW__SECRETS__BACKEND_KWARG__*`` variables are the
exception, and only when the project names a backend, so that its credentials stay out of ``pyproject.toml``.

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

.. _run-dags-locally:typescript:

Run TypeScript
--------------

A local run runs TypeScript on Node.js, as a deployment does: a Dag written in TypeScript, and the
``@task.stub`` tasks of a Python Dag whose code is in a TypeScript bundle (see :ref:`typescript-sdk`). It
needs Node.js 22 or later on ``PATH``, or named with ``node_executable`` in the coordinator's ``kwargs``.

Send the TypeScript tasks' queue to Node.js in the project's ``pyproject.toml``, with the keys of a
deployment's ``[sdk]`` section. A project with only TypeScript in it needs a ``pyproject.toml`` for this too,
at its root, next to its ``package.json``:

.. code-block:: toml

    [tool.airflow.sdk]
    coordinators = { ts = { classpath = "airflow.sdk.coordinators.node.NodeCoordinator" } }
    queue_to_coordinator = { typescript = "ts" }

Without them, a run of a bundle stops before it starts and says what to add.

Run a Dag written in TypeScript
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Build the bundle at the project's root, then run it. For the ``ts_hello`` Dag of the TypeScript SDK's
:ref:`quick start <typescript-sdk/quick-start>`:

.. code-block:: bash

    npx airflow-ts-pack src/main.ts --outdir dist
    uv run airflow run dist/bundle.min.mjs

.. code-block:: text

    Running Dag 'ts_hello' from bundle.min.mjs (run manual__2026-11-27T10:00:00.000000+00:00)
      ✓ extract
    extracted 42 rows
      ✓ report
    Succeeded in 11.2s (20.5s total). History: /path/to/my-dags/.airflow
    Outputs:
      extract = 42

Node.js reads the Dag from the bundle, as the Dag processor has it do in a deployment, and the history keeps
the Dag's TypeScript source. Give ``--dag-id`` when the bundle declares several Dags. Before any task runs, the
run refuses a Dag with a task whose queue does not reach Node.js, and names the queue to add to
``queue_to_coordinator``; a deployment would fail that task when it starts.

A run reads the bundle, not your source, so build it again after each change. When the bundle is older than
a file it was built from, the run says so first:

.. code-block:: text

    Warning: dist/bundle.min.mjs is older than src/main.ts, which it was built from, so the run does not have the latest changes. Build it again to run them.

It checks the entrypoint and each Dag's own file, relative to the project's root, but not the modules they
import.

``--task``, ``--input``, ``--conf``, ``--no-history`` and ``--no-retries`` work as for a Python Dag (see
:ref:`run-dags-locally:run-one-task`). An input stands in for the output of an upstream task that a task
takes as an argument:

.. code-block:: bash

    uv run airflow run dist/bundle.min.mjs --task report --input extract=7

``--debug`` is refused, as it runs each task in the run's own Python process.

Run the TypeScript tasks of a Python Dag
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Run the Python Dag file as usual. A ``@task.stub`` task runs on Node.js as it does on a worker: the run looks
in the project for a bundle that declares the task's Dag, where a deployment looks when the coordinator sets
no ``task_handler_bundle_name``, so build the bundle first. ``--debug`` does not run TypeScript tasks yet.

A Dag written in Java, or in Go as an executable, runs the same way with its own coordinator, but only
TypeScript is tested.

Limits
------

* A local run of a Python Dag needs it created at module level in a ``.py`` file, so that importing the file
  finds it: not in a notebook, and not inside the ``__main__`` block.
* A script that calls ``run()`` takes its command line as ``airflow run``'s options and refuses an argument that is
  not one of them. A script with options of its own removes them from ``sys.argv`` before it calls ``run()``.
* In a file you run as a script, a ``@task`` function called outside a Dag, or a ``@dag`` function called as a
  bare statement under ``if __name__ == "__main__":``, raises ``RuntimeError`` where it used to do nothing. Call
  ``run()`` on the Dag instead.
* ``airflow run`` imports Airflow with your shell's settings before the run starts. A database URL in the shell
  whose driver the project does not have fails the command there; unset it for the command.
* A local run keeps its history in SQLite and runs each try in a supervised process of its own. To run
  Airflow for more than one person, see :doc:`/installation/index`.
* A Dag that a factory function in another module builds runs from the script that binds it to a name at
  module level. Bind each Dag you run that way to a name in the file you run: a Dag held only in a list is
  not found. If the module that created the Dag also binds it to a name, the run uses that module's file.
* With ``--no-history``, tasks awaiting human input need a response timeout because the project UI
  cannot supply an answer. When a timeout expires, the run uses the configured defaults or fails
  the task if there are none.
* If a failed previous run blocks a task with ``depends_on_past=True``, fix that run or use ``--no-history``
  to try the file with a fresh database.
