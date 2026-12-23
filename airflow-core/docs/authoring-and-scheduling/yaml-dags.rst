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

.. _yaml-dags:

Writing Dags in YAML
====================

|experimental|

.. versionadded:: 3.4.0

Airflow can build a Dag from a YAML document. One YAML document describes one
Dag, and the YAML Dag importer turns it into the same Dag structure that Airflow
runs like any other source. The tasks can be ordinary Airflow operators, or a
pointer to a task handler implemented in any language with a Task SDK, including
Python, Java, and more.

A document is declarative. Everything in it is a value, and the shape of each
value decides what it means.

The following is an example YAML file defining a Dag:

.. code-block:: yaml

    $schema: https://airflow.apache.org/schemas/dag/2027-02-28.json
    dag_id: daily_report
    schedule: "0 3 * * *"
    start_date: 2024-01-01

    tasks:
      - id: extract
        uses: airflow.providers.standard.operators.bash.BashOperator
        with:
          bash_command:
            $t: "extract.sh {{ ds }}"

      - id: publish
        uses: airflow.providers.standard.operators.bash.BashOperator
        needs: [extract]
        with:
          bash_command: "publish.sh"

This Dag runs every day at 03:00. The first task ``extract`` renders the date
into its command. The second ``publish`` waits for ``extract`` through
``needs`` and runs a fixed command.

Enabling the importer
---------------------

The YAML importer is opt-in. Register it in
:ref:`config:dag_processor__dag_importer_configs`:

.. code-block:: ini

    [dag_processor]
    dag_importer_configs = [{"classpath": "airflow.sdk.importers.yaml_importer.YamlDagImporter"}]

Set this same configuration on every component that loads Dags, including the
Dag processor, the workers, and wherever ``airflow dags`` commands run.

The importer handles ``.yaml`` and ``.yml`` files that declare a Dag ``$schema``
(see below).

A document can also be written as JSON, which the YAML importer reads as-is.
Discovery is still by file extension, so write such a document in a ``.yaml`` or
``.yml`` file, or add ``.json`` to the importer's ``extensions``:

.. code-block:: ini

    [dag_processor]
    dag_importer_configs = [
        {
          "classpath": "airflow.sdk.importers.yaml_importer.YamlDagImporter",
          "extensions": [".yaml", ".yml", ".json"]
        }
      ]

For per-bundle registration and other options, see
:doc:`../administration-and-deployment/dag-importers`.

The shape of a document
-----------------------

``$schema`` (required)
    The format version the document is written against, given as the URL of a
    published schema. The version it names selects the rules the document is
    parsed with. ``$schema`` is also how Airflow recognizes that a file contains
    Dags. By default (see :ref:`config:core__dag_discovery_safe_mode`), a file
    that does not carry the canonical ``$schema`` URL is skipped, so a mistyped
    URL makes the file disappear the same way. An editor that understands
    ``$schema`` can offer validation and completion from it. A file pinned to
    an older published version keeps working; it is migrated to the current
    format when it is loaded.

Dag-level keys
    Dag attributes sit at the top level, such as ``dag_id``, ``schedule``,
    ``params``. An unknown key is reported as an error.

    ``doc_md`` is the Dag's documentation in Markdown. A string is used as
    written, even one that ends in ``.md``; Airflow 3.4 read such a string from
    a file. You can use ``{$f: path}`` to load the Markdown in its own file (see
    `Values are literal by default`_). The path is resolved against the
    directory containing the document, and a path outside it, including an
    absolute path, is rejected:

    .. code-block:: yaml

        doc_md: {$f: README.md}

    ``$f`` here needs ``$schema`` version 2027-02-28 or later; in a document
    pinned to an older version, it is an error. No other marker is accepted
    here.

``tasks``
    A list of tasks. Each task has an ``id`` and at most one body.

Task body: ``uses`` or ``run``
    ``uses:`` names a ready-made operator by its fully-qualified Python import
    path (e.g. ``airflow.providers.standard.operators.bash.BashOperator``).
    ``run:`` holds the arguments of a code task you implement elsewhere (see
    `Code tasks`_ below). A task can have one or the other. It can even have
    neither; such task becomes an ``EmptyOperator`` by default, which is handy
    as a join or marker point.

``with``
    Operator-specific arguments. These are what you would pass to the operator's
    constructor. Read on to understand the value grammar you can use in these
    arguments.

Task-level keys
    Scheduling and common attributes sit next to the body, distinct from
    ``with:``. These include things like ``retries``, ``trigger_rule``,
    ``queue``, etc. Any key that is not a structural key (``id``, ``uses``,
    ``run``, ``with``, ``needs``, ``extends``) must be a base operator argument;
    an operator-specific argument goes under ``with:`` instead, and a key that
    is neither is an error.

``needs``
    A list of upstream tasks (referenced by ``id``) that must run before this
    one. This describes an explicit dependency edge; XCom references in
    ``with:`` or ``run:`` are discovered automatically and do not need to be
    repeated here.


Templates and extends
---------------------

Tasks often share arguments. You can define a named partial task under the
top-level ``templates:`` key, and pull it into a task with ``extends``:

.. code-block:: yaml

    templates:
      retryable:
        retries: 2
      shell:
        extends: [retryable] # a template can extend other templates
        uses: airflow.providers.standard.operators.bash.BashOperator
        with:
          cwd: /opt/airflow/scripts

    tasks:
      - id: extract
        extends: [shell] # pull the template into this task
        with:
          bash_command: "extract.sh"
      - id: load
        extends: [shell]
        with:
          bash_command: "load.sh"

Both tasks run a ``BashOperator`` with ``retries: 2`` and the shared ``cwd``,
and add only their own ``bash_command``. A template may set anything a task can,
and may itself ``extends`` other templates.

The templates named in ``extends`` are applied left to right, and the task's own
inline fields are applied last. Merging is shallow: ``with:`` and ``run:`` are
combined one key at a time, while every other field is taken as a whole rather
than deep-merged.

The assembled task is validated against the real operator, so a field the
operator does not accept is reported as an error. It is also an error if a
non-existent template is referenced.


Values are literal by default
-----------------------------

A value under ``with:`` (or ``run:``, with the restrictions in `Code tasks`_) is
taken literally, unless it is an object with a reserved ``$``-marker key. For
example, ``"echo foo.sh"`` and ``"{{ not rendered }}"`` are
taken as exactly that string, not a template, even if ``bash_command`` is listed
on the operator as a template field.

Four markers opt a value into special handling:

``{$t: "..."}`` is a template string
    A Jinja template, rendered when the task runs. This is the only way a value
    is templated: ``{$t: "{{ ds }}"}``, ``{$t: "{{ params.region }}"}``,
    ``{$t: "{{ conn.my_db.host }}"}``. The long form ``{$template: "..."}`` is
    also accepted.

``{$x: id}`` references an upstream output
    The XCom output of an upstream task. ``{$x: extract}`` references
    ``extract``'s return value, and ``{$x: extract, key: rows}`` a specific
    key (``key`` defaults to ``return_value``). Binding a value this way also
    creates the dependency edge implicitly, so a task that consumes another's
    output does not need to also list it in ``needs:``. The long form is
    ``{$xcom: ...}``.

``{$f: path}`` reads a file's contents
    The contents of a file are read and used. The path is resolved against the
    directory containing the current YAML document. A path that leaves the
    containing directory after resolution (including symlinks) is rejected.
    ``{$t: {$f: path}}`` allows reading the file and then rendering its contents
    as a template. The long form is ``{$file: path}``. A file is loaded only
    when you ask with ``$f``; it is never inferred from a filename suffix.

``{$const: value}`` is a forced literal
    This can be used to wrap contents that would otherwise carry a reserved ``$``
    meaning. For example, ``{$const: {$x: 1}}`` is the dict ``{"$x": 1}``, not
    an XCom.

``$import`` gives a Python object, and is described in `Python objects`_.

The ``$t``, ``$x`` and ``$f`` markers may only be used on a field specified by
the operator as template-able (listed in ``template_fields``), and ``$f`` also
as the Dag's ``doc_md`` (see `The shape of a document`_). Using them on any
other field causes an error. ``$const``, ``$import``, and plain values may be
used anywhere.
For an operator you write yourself, the operator decides which fields may accept
markers; see `Using your own operators`_. ``$expand`` is not limited this way;
see `Mapped tasks`_.

A marker object has exactly one ``$`` key, whose value is the marker's operand.
Any options the marker takes are plain keys beside it, like ``key`` on ``$x``.
A key that is not one of that marker's options causes a parse error.

The ``$`` prefix in mapping keys is reserved for these markers. Prefixing any
other key with ``$`` causes a parse error. To include a key that must start with
``$``, wrap the mapping in ``$const``.

Markers nest. A marker inside a list, or inside a nested mapping such as an
``env`` dict, is resolved by the same rules, so references and templates compose
through structure:

.. code-block:: yaml

    with:
      env:
        RUN_DATE:
          $t: "{{ ds }}" # rendered
        REGION: us-east-1 # literal

Dates, datetimes, and deltas
----------------------------

A :class:`~datetime.date` or :class:`~datetime.datetime` argument accepts an
ISO-8601 string or a YAML-native value, and they mean the same thing:

.. code-block:: yaml

    start_date: "2024-01-01" # ISO-8601 string
    # start_date: 2024-01-01 # or a YAML-native date (same value)
    end_date: "2024-06-01T12:00:00" # ISO-8601 datetime string
    # end_date: 2024-06-01 12:00:00 # or a YAML-native datetime (same value)

A bare date on a :class:`~datetime.datetime` argument becomes midnight. An
ISO-8601 string is parsed.

A :class:`~datetime.timedelta` or :class:`~dateutil.relativedelta.relativedelta`
argument accepts a duration string, written in a short form or as an ISO-8601
duration:

.. code-block:: yaml

    retry_delay: 5m # short form, 5 minutes
    execution_timeout: PT1H # ISO-8601 duration, 1 hour

The short form combines ``w``, ``d``, ``h``, ``m`` and ``s`` (for example
``1h30m``) and builds a ``timedelta``. The `ISO-8601 duration
<https://en.wikipedia.org/wiki/ISO_8601#Durations>`_ form (``P...``) can build a
``timedelta`` or ``relativedelta``. Only whole-number components are
accepted, so a fractional value like ``PT0.5H`` is not recognized; write
``PT30M`` instead.

Each conversion applies only to an argument whose **type annotation** names the
matching type; a value bound to any other argument keeps its original type.

Using your own operators
------------------------

``uses:`` takes any operator's fully-qualified Python import path, so your own
operator class can work exactly like a provider's.

.. code-block:: yaml

    - id: ingest
      uses: my_company.operators.IngestOperator
      trigger_rule: all_done # base arguments at the task level
      with: # your operator's own arguments
        source: s3://bucket/incoming
        cutoff: 2024-01-01

An operator takes two kinds of argument, kept in separate places. Your
operator's own constructor arguments go under ``with:``. The arguments every
operator inherits from the base operator, such as ``retries``, ``retry_delay``,
``trigger_rule``, ``queue``, ``pool``, ``priority_weight``, ``depends_on_past``,
``start_date``, and the rest of the task model go at the task level beside the
body. Placing a base argument under ``with:``, or an operator-specific one at
the task level, is an error, so each argument has a single home.

The task is constructed roughly like this:

.. code-block:: python

    IngestOperator(
        task_id="ingest",
        source="s3://bucket/incoming",
        cutoff=datetime.datetime(2024, 1, 1, 0, 0),
        trigger_rule="all_done",
    )

Templated argument rendering
~~~~~~~~~~~~~~~~~~~~~~~~~~~~

A task argument is literal by default; only a value marked with ``{$t: ...}``
is rendered as a Jinja template. As `Values are literal by default`_ notes, a
marker may be used only on a field the operator templates, so an operator you
write must list the field in its ``template_fields`` before a marker works on it.

A field left unset keeps the operator's own default, including any templating
the operator applies to that default. An operator can also derive one of its own
templated fields from the arguments you give it, and that derived field still
renders, so an unmarked value can reach a rendered field indirectly. A value is
also never read from a file because of its name or suffix (in other words,
Python's ``template_ext`` does not apply when the operator is used in YAML); a
file is loaded only where you ask with ``{$f: ...}``.

Literal values inside a rendered container
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

A literal also stays literal when it sits in the same list or mapping as a
``{$t: ...}`` or ``{$x: ...}``. The marked entry renders, and the plain entries
beside it do not. Most operators receive the finished value and never notice. An
operator whose ``__init__`` reads the individual entries of such a container may
notice edge cases, but operator authors should be aware that argument processing
in ``__init__`` is generally considered bad practice in the first place. Such
processing should generally be done in ``execute`` instead, which is always
called after template rendering has been performed.

Including template files
~~~~~~~~~~~~~~~~~~~~~~~~

A template can pull in another file with Jinja's ``{% include %}``,
``{% import %}``, or ``{% extends %}``. The file is looked up relative to the
directory containing the YAML document:

.. code-block:: yaml

    tasks:
      - id: report
        uses: airflow.providers.common.sql.operators.sql.SQLExecuteQueryOperator
        with:
          sql:
            $t: "{% include 'sql/report.sql' %}"

Accepting a date, datetime, or delta argument
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Whether a value is converted depends on how the receiving argument is annotated.
An argument annotated as a date, datetime, or delta type receives the conversion
described in `Dates, datetimes, and deltas`_; every other argument is left as
written. To let your operator take these values, annotate the arguments:

.. code-block:: python

    import datetime

    from airflow.sdk import BaseOperator


    class IngestOperator(BaseOperator):
        def __init__(
            self,
            *,
            cutoff: datetime.datetime | None = None,
            retention: datetime.timedelta | None = None,
            **kwargs,
        ):
            super().__init__(**kwargs)
            self.cutoff = cutoff
            self.retention = retention

With the annotations above, ``cutoff: 2024-01-01`` arrives as
``datetime.datetime(2024, 1, 1, 0, 0)`` and ``retention: 5d`` as
``datetime.timedelta(days=5)``. Pendulum types are also coerced automatically.

The annotation is matched by the name, so the following are all recognized
(plus other similar variants):

* ``datetime.datetime``
* ``pendulum.DateTime``
* ``datetime.date``
* ``pendulum.Date``
* ``datetime.timedelta``
* ``dateutil.relativedelta.relativedelta``
* ``pendulum.Duration``

Unions are also parsed, so things like ``datetime | None`` are recognized too.
A type imported under another alias is not.

Reserved arguments
~~~~~~~~~~~~~~~~~~

A few names are reserved and cannot be set on a task. The task id comes from
``id``, not ``task_id``; arguments ``dag``, ``task_group``, and ``default_args``
are not accepted. Use ``templates:`` and ``extends:`` for shared defaults in
place of ``default_args``. (Support for task groups is planned for a future
release.)

Scheduling
----------

``schedule:`` accepts the forms Airflow already understands, chosen by shape:

* a cron string (``"0 3 * * *"``) or a preset (``"@daily"``);
* ``null`` or an omitted key, for a Dag that is only triggered manually or
  externally;
* an object ``{uses: <timetable import path>, with: {...}}`` to construct a
  timetable, the same ``uses`` / ``with`` idea used for operators.

Values under a timetable's ``with:`` receive the same date and delta coercion as
operator arguments (see `Dates, datetimes, and deltas`_), matched against the
timetable's constructor annotations. Otherwise they are taken as written, and no
marker is interpreted there: a timetable cannot resolve ``$t``, ``$x`` or ``$f``
when a task runs, and cannot take a Python object from ``$import`` yet. A
mapping with a marker key is passed to the timetable as a plain mapping.

Support for asset-triggering is planned for a future release.

Code tasks
----------

A task can run your own code instead of a ready-made operator with ``run:``,
which holds the code's arguments directly:

.. code-block:: yaml

    - id: transform
      queue: go-workers # to route to a coordinator
      run:
        source: {$x: extract}
        factor: 2

A ``run:`` task must be accompanied by a task handler implemented by a Task SDK
that will be executed at runtime. How the handler is implemented is not named by
the YAML file; it follows the task-level ``queue:``, and then is mapped to the
appropriate coordinator through ``[sdk] queue_to_coordinator``. For more on
writing task handlers, see `Task handlers <https://airflow.apache.org/docs/task-sdk/stable/task-handler.html>`__ for Python,
and :doc:`language-sdks/index` for other languages.

Each argument in ``run:`` is either a JSON-serializable literal, or an upstream
task's output, in the ``{$x: task}`` form, which also wires the dependency.
``$f`` and ``$const`` resolve to literals. Due to restrictions imposed by the
cross-language task handler design, the ``run:`` syntax does not support
a template (``$t``), a Python object (``$import``), a ``$x`` referencing a
custom XCom key (not the return value), or an ``$x`` nested inside a larger
value.

Mapped tasks
------------

A task can run once per element of a list, as :ref:`dynamic task mapping
<dynamic-task-mapping>` does with ``.expand()`` in Python. Mark the argument
that varies with ``$expand``; every other argument is shared by all instances,
as ``.partial()`` does:

.. code-block:: yaml

    - id: list_commands
      run: {}

    # BashOperator.partial(env=...).expand(bash_command=list_commands)
    - id: run_commands
      uses: airflow.providers.standard.operators.bash.BashOperator
      with:
        env: {MODE: batch}
        bash_command: {$expand: {$x: list_commands}}

The value of ``$expand`` is the source to expand over:

* A literal list gives one instance per item. Its items are taken literally;
  a marker inside the list, such as ``$x`` or ``$import``, is an error.
* ``{$x: task}`` gives one instance per item of an upstream task's return value.
  If that task is itself mapped, each of its non-null results gives one
  instance. A custom XCom ``key`` is not allowed.
* ``{$zip: [a, b, ...]}`` pairs the items of several sources, as Python's
  ``zip()``. It is as long as its shortest source, unless ``default`` is given
  beside the ``$zip`` key (``{$zip: [...], default: null}``); it is then as long
  as its longest source, and ``default`` fills in the missing items.
* ``{$concat: [a, b, ...]}`` chains several sources, as Python's ``concat()``.

The items of ``$zip`` and ``$concat`` are upstream outputs: each is a
``{$x: task}``, or another ``$zip`` or ``$concat``. A literal list is not
allowed there.

Marking more than one argument with ``$expand`` creates one instance for every
combination of their items, as several ``.expand()`` keywords do.

``$expand`` works on any argument under ``with:``, not only on fields the
operator templates. An expanded value is never rendered as a template, even when
the field it sets is one. Task-level keys such as ``retries`` cannot be
expanded.

Expanding keyword arguments
~~~~~~~~~~~~~~~~~~~~~~~~~~~

To vary several arguments together, put ``$expand`` as a key of ``with:`` (or
``run:``) instead, as ``.expand_kwargs()`` does. Each element of the source is
one instance's arguments:

.. code-block:: yaml

    # S3CreateObjectOperator.partial(s3_bucket="reports").expand_kwargs([...])
    - id: write_reports
      uses: airflow.providers.amazon.aws.operators.s3.S3CreateObjectOperator
      with:
        s3_bucket: reports
        $expand:
          - {s3_key: {$t: "daily/{{ ds }}.txt"}, data: "daily"}
          - {s3_key: weekly.txt, data: "weekly"}

The source can be any of the forms above. A literal list's items must each be a
mapping, or a ``{$x: task}`` that returns one. Inside a literal mapping, values
are literal and markers work as they do directly under ``with:``: ``$t`` and
``$x`` are allowed only on fields the operator templates. Every other value,
including one that comes from an upstream task, is never rendered.

A task uses either this form or argument-level ``$expand``, not both.

On a ``run:`` task, the ``run:`` keys are the task handler's parameters, so they
must be listed even when each element sets them. Mark those with
``{$: expand}``:

.. code-block:: yaml

    - id: process
      queue: go-workers
      run:
        path: {$: expand}
        bucket: raw
        size: {$: expand, default: 0}
        $expand: {$x: list_files}

Each element of ``list_files``'s output sets ``path`` and ``size``, and every
instance shares ``bucket``. An element that leaves ``size`` out gets the
``default``; one that leaves out an argument without a default fails its
instance. A template may carry ``{$: expand}`` arguments, so tasks that extend
it share one handler signature; ``$expand`` itself is only allowed on a task.

Using the results of a mapped task
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

``{$x: task}`` outside ``$expand`` gives a downstream task the non-null results
of every instance of a mapped ``task``, in map-index order.

Mapped tasks in YAML do not support ``map_index_template``, and there is no
equivalent of ``.map()`` to transform each element yet. Transform the elements
in an upstream task instead.

Python objects
--------------

``{$import: path}`` gives the Python object at an import path, such as a
function, a class, or a module-level value. With ``args`` or ``kwargs`` beside
it, the object is called instead, and the result is used:

.. list-table::
    :header-rows: 1

    * - YAML
      - Python
    * - ``{$import: my_pkg.f}``
      - ``my_pkg.f``
    * - ``{$import: my_pkg.f, args: []}``
      - ``my_pkg.f()``
    * - ``{$import: my_pkg.f, args: [1]}``
      - ``my_pkg.f(1)``
    * - ``{$import: my_pkg.f, kwargs: {x: 2}}``
      - ``my_pkg.f(x=2)``
    * - ``{$import: my_pkg.f, args: [1], kwargs: {x: 2}}``
      - ``my_pkg.f(1, x=2)``

A class is a callable, so constructing an object is a call too. ``args`` and
``kwargs`` may also be null, which means the same as empty: ``{$import: f,
args:}`` calls ``f()``. ``args`` and ``kwargs`` are the only keys allowed beside
``$import``; the called object's own arguments always go under ``kwargs:``.

``$import`` needs ``$schema`` version 2027-02-28 or later. In a document pinned
to an older version, it is an error in a task's ``with:``, a callback,
``inlets`` or ``outlets``, and a plain mapping anywhere else.

The operand can itself be an ``$import``, which is evaluated first. This calls
what a call returns:

.. code-block:: yaml

    # make_handler(env="prod")()
    handler:
      $import: {$import: my_pkg.make_handler, kwargs: {env: prod}}
      args: []

An argument can be a plain value, ``$const``, ``$f``, or another ``$import``,
also nested in a list or mapping. ``$x`` and ``$expand`` cannot be passed, since
the call happens once, when the Dag is parsed, before any task runs. ``$t``
cannot be passed either. Arguments get the date, datetime and delta conversion
described in `Dates, datetimes, and deltas`_, matched against the annotations of
the called object's parameters. The result itself is passed on as it is
returned, and is not converted again for the operator's argument.

.. code-block:: yaml

    # IngestOperator(
    #     client=make_client(),
    #     target=ObjectStoragePath("s3://bucket/incoming", conn_id="aws"),
    # )
    - id: ingest
      uses: my_company.operators.IngestOperator
      with:
        client: {$import: my_company.clients.make_client, args: []}
        target:
          $import: airflow.sdk.ObjectStoragePath
          args: ["s3://bucket/incoming"]
          kwargs: {conn_id: aws}

Resolving the import path
~~~~~~~~~~~~~~~~~~~~~~~~~

The path is resolved the same way as ``uses:``: it is split at its last dot
into a module and a name, the module is imported, and the name is looked up on
it. The module is found on ``sys.path``, as an import in a Python Dag is; see
:doc:`../administration-and-deployment/modules_management` for what Airflow
adds to it. Note that the directory containing the YAML file is not
necessarily on ``sys.path``; it is only if Airflow adds it for another reason,
such as being the Dag bundle's root. An error raised while importing the module,
such as a missing dependency, is reported as it is.

Only a name defined at the top level of a module can be named. There is no
spelling for a class's method, a nested class, an attribute of a result, or a
subscript. Write a function in your bundle that returns what you need, and
import that instead.

Where ``$import`` can be used
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

``$import`` is recognized in three places:

* Under a ``uses:`` task's ``with:``, as an argument's value or nested in one,
  on any field. It does not make the field render. If the field renders because
  of a ``$t`` elsewhere in it, the object is kept as it is, and never rendered.
  In a literal row of an ``$expand`` key, it works the same way.
* On the callback keys of a Dag or a task; see `Callbacks`_.
* On a task's ``inlets`` and ``outlets``; see `Inlets and outlets`_.

Other Dag- and task-level keys, such as ``params`` or ``executor_config``, and a
timetable's ``with:``, take their values as written, so an ``$import`` mapping
there is a literal mapping. ``$import`` is an error in ``run:``.

A call must not create a task or a task group. The Dag is built inside its own
context, so creating one would add it to the Dag; this is reported as an error.
Add tasks under ``tasks:`` instead.

When ``$import`` is evaluated
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

``$import`` is evaluated when the Dag is built, every time the file is parsed.
Each occurrence is evaluated on its own, after ``extends`` is merged, so each
task that extends a template with a call gets its own object. An import or call
that fails is reported as a Dag import error.

Since the call runs on every parse, it should be quick, and should give the same
result each time; a call that reads the clock or a remote service can make the
Dag change between parses. Every object must be importable wherever the file is
parsed, such as the Dag processor and workers.

.. warning::

    ``$import`` can import and call any Python object that is importable where
    the Dag is parsed, so a YAML Dag runs code as a Python Dag does. Only let
    people who are trusted to write Python Dags write YAML Dags.

Callbacks
~~~~~~~~~

The ``on_*_callback`` keys of a Dag or a task take the same callbacks as in a
Python Dag (see :doc:`../administration-and-deployment/logging-monitoring/callbacks`).
In YAML, each is given as an ``$import``, or a list of them. Any other value is
an error; null means no callback.

.. code-block:: yaml

    dag_id: nightly
    on_failure_callback: {$import: my_pkg.alerts.page_oncall}

    tasks:
      - id: load
        uses: my_pkg.operators.LoadOperator
        # A list of callbacks
        on_failure_callback:
          - $import: my_pkg.alerts.page_oncall
          - $import: airflow.providers.slack.notifications.slack.SlackNotifier
            kwargs: {slack_conn_id: slack, channel: "#etl", text: "Load failed"}

A callback is often a notifier, which is constructed by a call, as above. On a
callback key, a call must return a callable, so a callback function written with
``args`` or ``kwargs`` by mistake is reported when the Dag is parsed; drop
``args`` and ``kwargs`` to use the function itself. The opposite mistake is not
caught: a factory that returns a callback, written without ``args`` or
``kwargs``, is itself called as the callback when the callback fires.

Task callbacks can be set in a template and shared through ``extends``, as any
task-level key. Each task gets its own callback object.

A ``run:`` task cannot have callbacks yet. It runs code in another language as
a stub task, and a stub task gets no task callbacks. A callback on a ``run:``
task is an error, including one from a template it extends; set it to null on
the task to clear it.

Inlets and outlets
~~~~~~~~~~~~~~~~~~

A task's ``inlets`` and ``outlets`` take the same objects as in a Python Dag,
usually assets (see :doc:`assets`). In YAML, each is given as an ``$import``, or
a list of them. Any other value is an error; null means none.

.. code-block:: yaml

    tasks:
      - id: load
        uses: my_pkg.operators.LoadOperator
        outlets:
          # An asset defined in a module of the bundle, shared with Python Dags
          - $import: my_pkg.assets.orders
          - $import: airflow.sdk.Asset
            kwargs: {name: orders_raw, uri: "s3://warehouse/orders/raw"}

A ``run:`` task cannot have ``inlets`` or ``outlets`` yet. Its task handler, not
the stub task, reports what the task produced, so outlets set in YAML would
emit no asset events. As with callbacks, setting either on a ``run:`` task is an
error, including from a template it extends; set it to null on the task to
clear it.

Calling a Python function
~~~~~~~~~~~~~~~~~~~~~~~~~

A ``PythonOperator`` can be given its callable with ``$import``:

.. code-block:: yaml

    - id: send
      uses: airflow.providers.standard.operators.python.PythonOperator
      with:
        python_callable: {$import: my_pkg.send}
        op_kwargs: {channel: "#etl"}

For new code, a ``run:`` task with a Python task handler is recommended instead
(see `Code tasks`_).

Migrating from DagFactory
~~~~~~~~~~~~~~~~~~~~~~~~~

A DagFactory custom object translates directly. A ``__type__`` mapping becomes
``$import``, with its other keys under ``kwargs:``, and ``__args__`` becomes
``args``. A callback written as a mapping with arguments is a call, and must
return a callable, such as a notifier; to bind arguments to a plain function,
call ``functools.partial`` with ``$import``. A ``*_check_lambda`` key becomes a
function in your bundle, named with ``$import``.

Current limitations
-------------------

Some features are not yet available when a Dag is defined in YAML. These may be
implemented in a future release.

* **Assets.** A task's ``inlets`` and ``outlets`` can only be given as Python
  objects with ``$import``, and not on a ``run:`` task (see `Inlets and
  outlets`_). A Dag cannot be scheduled on an asset (see `Scheduling`_).
* **Task groups.** Tasks cannot be nested into groups (see `Reserved
  arguments`_).
* **Arguments of a mapped code task.** A ``run:`` task can be mapped (see
  `Mapped tasks`_), but its task handler does not receive the arguments yet.
* **Python objects on other keys.** ``$import`` is recognized only under
  ``with:``, on callback keys, and on ``inlets`` and ``outlets`` (see `Python
  objects`_). A Python object cannot yet be given for other Dag- and task-level
  keys, such as ``executor_config`` or a ``Param`` in ``params``, or for a
  timetable's arguments.
* **Template search path.** ``template_searchpath`` is not accepted (see
  `Including template files`_).
* **Templates in notifier arguments.** ``$t`` cannot be passed to ``$import``,
  so a notifier's message cannot be marked as a template yet.

A rejected key is reported as an error rather than silently ignored, as is any
other argument the target operator does not accept.
