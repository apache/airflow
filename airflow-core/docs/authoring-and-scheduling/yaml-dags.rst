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
Python, Java, and more. Tasks can be organized into task groups.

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
    ``params``. Their values can use environment variables (see
    `Environment variables`_). An unknown key is reported as an error.

    ``doc_md`` is the Dag's documentation in Markdown. A string is used as
    written, even one that ends in ``.md``; Airflow 3.4 read such a string from
    a file. You can use ``{$f: path}`` to load the Markdown in its own file (see
    `Values are literal by default`_). The path is resolved against the
    directory containing the document, and a path outside it, including an
    absolute path, is rejected:

    .. code-block:: yaml

        doc_md: {$f: README.md}

    ``doc_md`` accepts a string, ``$f``, ``$envsub`` or ``$const``; any other
    marker is an error. ``$f`` here needs ``$schema`` version 2027-02-28 or
    later, and is an error in a document pinned to an older version.

``tasks``
    A list of the Dag's tasks and task groups. An item with ``id:`` is a task,
    which has at most one body. An item with ``group:`` is a task group, which
    holds a ``tasks:`` list of its own, of the same kind (see `Task groups`_).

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
    arguments. On a group, ``with:`` holds the group's arguments instead (see
    `Group arguments`_).

Task-level keys
    Scheduling and common attributes sit next to the body, distinct from
    ``with:``. These include things like ``retries``, ``trigger_rule``,
    ``queue``, etc. Any key that is not a structural key (``id``, ``uses``,
    ``run``, ``with``, ``needs``, ``extends``) must be a base operator argument;
    an operator-specific argument goes under ``with:`` instead, and a key that
    is neither is an error.

``needs``
    A list of upstream tasks or task groups that must run before this task or
    group. This describes an explicit dependency edge; XCom references in
    ``with:`` or ``run:`` are discovered automatically and do not need to be
    repeated here (see `Dependencies`_).

``extends``
    A list of templates merged into the task or group (see
    `Templates and extends`_).

Task groups
-----------

A ``group:`` item is a :ref:`task group <concepts:taskgroups>`. Its ``tasks:``
takes the same items as the Dag's, so groups nest:

.. code-block:: yaml

    tasks:
      - id: start

      - group: extract
        needs: [start] # the group runs after start
        tooltip: Extract the raw tables
        tasks:
          - id: orders # extract.orders
          - id: customers # extract.customers

      - id: join
        needs: [extract] # join runs after the whole group

A task or group inside a group gets the group's id as a prefix, so ``orders``
above is ``extract.orders`` in the Dag. Each level of nesting adds
its own prefix, and a group with ``prefix_group_id: false`` adds none. Tasks and
groups share one namespace: no two may have the same id in the Dag. A group's id
may contain letters, digits, ``_`` and ``-``, and a task id may not start with a
dot, which marks a relative reference (see `Dependencies`_).

Besides ``group``, ``tasks``, ``needs``, ``extends``, and ``with``, a group
takes display arguments, e.g. ``tooltip``, ``group_display_name``, ``doc_md``.
These and the group's id are plain values, or use ``$envsub`` or ``$const`` (see
`Environment variables`_). ``doc_md`` can also be read from a file with
``{$f: path}``. Any other marker is an error.

A group accepts no other keys, including ``default_args`` and callbacks; put
those on the group's tasks, or through a template. A group must hold at least
one task or group. A group can also be mapped, so its tasks run once per
element (see `Mapped task groups`_).

Group arguments
~~~~~~~~~~~~~~~

A group can take arguments in ``with:``, so the tasks inside can share values
given in one place. A task reads one with the ``{$arg: name}`` marker:

.. code-block:: yaml

    - id: list_tables

    - group: extract
      with:
        source: warehouse
        tables: {$x: list_tables}
      tasks:
        - id: dump
          run:
            source: {$arg: source}
            tables: {$arg: tables} # dump runs after list_tables

A group's argument may be any value a task's argument may be (see
`Values are literal by default`_), a ``$x`` included. ``$arg`` is replaced by
that value, so the value must suit the argument that reads it, as if it had been
written there. ``$arg`` is the whole value of an argument in a task's ``with:``
or ``run:``, or in a nested group's ``with:``; it cannot sit inside a list or
mapping. The innermost enclosing group that binds the name is the one read. Only
a group's ``with:`` binds names; a task's own ``with:`` does not.

To read only part of a list or mapping argument, give ``at`` a key or an index,
or a list of them to go further in. An index counts from 0, and a negative index
counts from the end:

.. code-block:: yaml

    - group: extract
      with:
        sources: [warehouse, {$x: list_tables}]
        config: {region: eu, buckets: [raw, clean]}
      tasks:
        - id: dump
          run:
            source: {$arg: sources, at: 0} # warehouse
            tables: {$arg: sources, at: 1} # dump runs after list_tables
            bucket: {$arg: config, at: [buckets, -1]} # clean

A task depends only on the ``$x`` in the part it reads, so a task that reads
``{$arg: sources, at: 0}`` above does not run after ``list_tables``. A ``$x``
read this way is a whole value, so a ``run:`` task can take it even though the
group argument holds it inside a list. ``at`` goes into a literal list or
mapping only, and not into a marker such as ``$x``, whose value is known only
when the task runs. A key or index that does not exist is an error.

Dependencies
------------

A task runs after everything in its ``needs:``, and after every task whose
output it reads with ``$x`` (see `Values are literal by default`_). Both name a
task by its id in the Dag, such as ``extract.orders`` for a task in a group.
This is the id the UI shows, and the one ``ti.xcom_pull`` takes in a ``$t``
template.

A reference that starts with a dot is relative instead. It starts from the group
holding the task or group it is written on, so ``.load`` is ``load`` in that
group, ``..load`` is ``load`` one group up, and each further dot goes up one
more. Short ids joined by dots reach further in, such as ``.checks.row_count``.
A relative reference follows the structure of the document, so it does not
depend on ``prefix_group_id``:

.. code-block:: yaml

    - group: transform
      tasks:
        - id: join # transform.join
        - group: checks # transform.checks
          prefix_group_id: false
          tasks:
            - id: row_count # row_count
              needs: [..join] # transform.join
            - id: null_check
              needs: [transform.join] # the same task, by its id in the Dag

``needs:`` may also name a group, and a group may have ``needs:`` of its own. A
task that needs group ``g`` runs after every task in ``g`` that has no
downstream task inside ``g``. A group with ``needs: [x]`` runs ``x`` before
every task in the group that has no upstream task inside it. ``$x`` names a task
only, since a group has no output of its own, and a ``$x`` across groups adds an
edge between the two tasks only.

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

Templates for groups
~~~~~~~~~~~~~~~~~~~~

A group may ``extends`` a template too, which makes it easy to repeat a group.
The template is merged into the group, not into its tasks, by the same rules,
so each group that extends it can give it its own arguments in ``with:``:

.. code-block:: yaml

    templates:
      regional_load:
        tooltip: Load one region
        tasks:
          - id: extract
            run: {region: {$arg: region}}
          - id: load
            run: {rows: {$x: .extract}}

    tasks:
      - group: eu # eu.extract, eu.load
        extends: [regional_load]
        with: {region: eu}

      - group: us # us.extract, us.load
        extends: [regional_load]
        with: {region: us}

      - id: publish
        needs: [eu, us]
        run: {eu_rows: {$x: eu.load}}

A group template is self-contained. Every ``needs:`` and ``$x`` in what it
gives is relative, and refers to one of its own tasks or groups. What it needs
from outside comes in through the ``needs:`` and ``with:`` written on the group
that extends it. A group that extends a template that gives ``tasks:`` cannot
write ``tasks:`` itself. To share defaults between a group's tasks, have each
task extend a template; a template on the group does not reach its tasks.


Values are literal by default
-----------------------------

A value under ``with:`` (or ``run:``, with the restrictions in `Code tasks`_) is
taken literally, unless it is an object with a reserved ``$``-marker key. For
example, ``"echo foo.sh"`` and ``"{{ not rendered }}"`` are
taken as exactly that string, not a template, even if ``bash_command`` is listed
on the operator as a template field.

The following markers opt a value into special handling:

``{$t: "..."}`` is a template string
    A Jinja template, rendered when the task runs. This is the only way a value
    is templated: ``{$t: "{{ ds }}"}``, ``{$t: "{{ params.region }}"}``,
    ``{$t: "{{ conn.my_db.host }}"}``. The long form ``{$template: "..."}`` is
    also accepted.

``{$x: id}`` references an upstream output
    The XCom output of an upstream task. ``{$x: extract}`` references
    ``extract``'s return value, and ``{$x: extract, key: rows}`` a specific
    key (``key`` defaults to ``return_value``). The task is named as in
    ``needs:``, by its id in the Dag or by a relative reference (see
    `Dependencies`_). Binding a value this way also creates the dependency edge
    implicitly, so a task that consumes another's output does not need to also
    list it in ``needs:``. The long form is ``{$xcom: ...}``.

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

``{$arg: name}`` reads a group argument
    The value an enclosing group binds to ``name`` in its ``with:``, used as if
    it were written in place (see `Group arguments`_).

``{$envsub: "..."}`` substitutes environment variables
    A string with the values of environment variables, such as
    ``{$envsub: "s3://${BUCKET}/raw"}``. Read `Environment variables`_ before
    using it: the values are stored with the Dag, so it is not for secrets.

``$import`` gives a Python object, and is described in `Python objects`_.

Where a marker may be used depends on the marker:

* ``$t``, ``$x`` and ``$f`` may only be used on a field specified by the
  operator as template-able (listed in ``template_fields``). Using them on any
  other field causes an error. For an operator you write yourself, the operator
  decides which fields these are; see `Using your own operators`_. ``$f`` may
  also be used for the ``doc_md`` of the Dag (see `The shape of a document`_) or
  of a group (see `Task groups`_).
* ``$const``, ``$envsub``, ``$import``, and plain values may be used on any
  field.
* ``$arg`` and ``$expand`` have rules of their own; see `Group arguments`_ and
  `Mapped tasks`_.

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
matching type; a value bound to any other argument keeps its original type. The
annotation is looked up on the class you name, then on its base classes in turn.
A class is skipped if it takes the argument through ``**kwargs``, does not
annotate it, or annotates it as ``Any``. The first annotation found is used.

Environment variables
---------------------

.. warning::

    **Do not use** ``$envsub`` **for secrets.** The variables are read when the
    Dag is parsed, and their values become part of the Dag. Assume that they are
    stored in plain text in the metadata database, kept in the Dag's version
    history, and visible in the UI and API to anyone who can view the Dag. They
    are not masked.

    Keep secrets in Connections and Variables, and read them when the task runs.
    To provide a secret through an environment variable, set it for the workers
    as an Airflow Variable, such as ``AIRFLOW_VAR_API_KEY``, and read it with a
    template, which is masked in logs:

    .. code-block:: yaml

        api_key: {$t: "{{ var.value.api_key }}"}

``{$envsub: "..."}`` gives a string with environment variables substituted. Use
it for a value that differs between deployments, such as a bucket name or the
Dag id:

.. code-block:: yaml

    dag_id: {$envsub: "etl_${ENV}"}
    tags: [etl, {$envsub: "${ENV}"}]
    tasks:
      - id: load
        uses: my_company.operators.LoadOperator
        retries: {$envsub: "${RETRIES:-2}"}
        with:
          path: {$envsub: "s3://${BUCKET}/raw"}

* ``${NAME}`` is the value of the variable ``NAME``. It is an error if the
  variable is not set.
* ``${NAME:-default}`` is the value of ``NAME``, or ``default`` if the variable
  is not set or is empty. The default is plain text without ``{`` or ``}``. It
  can be empty: ``${NAME:-}``.

Any other use of ``${`` is an error. A ``$`` that is not followed by ``{`` is
kept as it is, so ``$5`` and ``$NAME`` are not substituted. A string that
references no variable is an error too; write it as a plain string.

The variables are read every time the file is parsed, from the environment of
the process that parses it. Set the same values for every component that parses
Dags, including the Dag processor and the workers. Otherwise, a worker can build
a different Dag from the one that was scheduled, or not find its task.

``$envsub`` needs ``$schema`` version 2027-02-28 or later.

Where ``$envsub`` can be used
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

``$envsub`` can be used for any value, at any depth, with these exceptions:

* ``$schema`` and mapping keys cannot use a marker.
* Callback keys, ``inlets`` and ``outlets`` take only ``$import``. ``$envsub``
  can be used inside it.
* The name and ``at`` of an ``$arg`` must be written out.
* The source of an ``$expand`` cannot be an ``$envsub``, but an item of a
  literal list or a value in a row can.

Dag- and task-level keys (such as ``dag_id``, ``id``, ``schedule`` or
``params``), a group's id and display arguments, and a timetable's ``with:``
recognize only ``$envsub`` and ``$const``, unless this page describes another
marker for the key. To give one of them a literal mapping that has ``$envsub``
or ``$const`` as a key, wrap the mapping in ``$const``.

In another marker, ``$envsub`` can be used where a plain string can, such as the
path of ``$f``, the task id of ``$x``, or the import path of ``$import``.

The result is a literal, and is never parsed as YAML or rendered as a template.
To render it when the task runs, wrap it in ``$t``. Anything in the variable's
value that looks like a template is then rendered too:

.. code-block:: yaml

    path: {$t: {$envsub: "s3://${BUCKET}/{{ ds }}"}}

Types
~~~~~

The result is a string. When it is the whole value of an argument, it is
converted to the type named by the argument's annotation:

* a date, datetime or delta, as described in `Dates, datetimes, and deltas`_;
* ``bool``, ``int`` or ``float``, from a JSON boolean or number.

Booleans and numbers are read with JSON syntax, not YAML syntax, except that
letter case is ignored:

* ``true``, ``True`` and ``FALSE`` are booleans. ``yes``, ``on`` and ``1`` are
  not.
* ``3``, ``-0.5`` and ``1.5e-3`` are numbers. ``007``, ``+3``, ``.5``,
  ``1_000`` and ``nan`` are not.
* An ``int`` takes only a number without a decimal point or exponent, so ``3``
  but not ``3.0`` or ``1e3``. A ``float`` takes any number.

For an ``$envsub`` in a group's ``with:``, the annotation is that of the task
argument that reads it with ``$arg``. Each argument that reads it converts it
separately.

If the annotation names several types, they are tried in this order: datetime,
date, delta, ``bool``, ``int``, ``float``. The first that accepts the string is
used, so for ``timedelta | float``, ``5m`` is a delta and ``300`` is a number.
If none does, the string is kept if the annotation accepts one, and it is an
error otherwise.

The string is always kept in these cases, so check the arguments you use it on:

* The argument has no type annotation, or it is ``Any``. For example,
  ``FileSensor`` does not annotate ``recursive``, so ``false`` from a variable
  is the string ``"false"``, which counts as true.
* The annotation names none of the types above.
* The ``$envsub`` is nested in a list or mapping, such as in ``params``.
* The argument is under ``run:``. The task handler receives a string.

To convert such a value another way, pass it to a function with ``$import``:

.. code-block:: yaml

    recursive:
      $import: my_company.config.parse_bool
      args: [{$envsub: "${RECURSIVE:-false}"}]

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
place of ``default_args``, and put a task in a ``group:`` item's ``tasks:`` in
place of ``task_group`` (see `Task groups`_).

Scheduling
----------

``schedule:`` accepts the forms Airflow already understands, chosen by shape:

* a cron string (``"0 3 * * *"``) or a preset (``"@daily"``);
* ``null`` or an omitted key, for a Dag that is only triggered manually or
  externally;
* an object ``{uses: <timetable import path>, with: {...}}`` to construct a
  timetable, the same ``uses`` / ``with`` idea used for operators.

Values under a timetable's ``with:`` are literal, and can use ``$envsub`` and
``$const`` (see `Environment variables`_). They receive the same date and delta
coercion as operator arguments (see `Dates, datetimes, and deltas`_), matched
against the timetable's constructor annotations. Other markers are not
interpreted, and a mapping with one is passed to the timetable as a plain
mapping: a timetable cannot resolve ``$t``, ``$x`` or ``$f`` when a task runs,
and cannot take a Python object from ``$import`` yet.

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

Each argument in ``run:`` is either a JSON-serializable literal, which can come
from ``$f``, ``$const`` or ``$envsub``, or an upstream task's output, in the
``{$x: task}`` form, which also wires the dependency. A ``{$arg: name}`` must
read a group argument that is one of these. Due to restrictions imposed by the
cross-language task handler design, the ``run:`` syntax does not support
a template (``$t``), a Python object (``$import``), a ``$x`` referencing a
custom XCom key (not the return value), or an ``$x`` nested inside a larger
value.

Mapped tasks
------------

A task can run once per element of a list, which is called
:ref:`dynamic task mapping <dynamic-task-mapping>`. Mark the argument that
varies with ``$expand``; every other argument is shared by all instances:

.. code-block:: yaml

    - id: list_commands
      run: {}

    # One instance per command list_commands returns, all with the same env.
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
* ``{$zip: [a, b, ...]}`` pairs the items of several sources: the first item of
  each, then the second of each, and so on. It is as long as its shortest
  source, unless ``default`` is given beside the ``$zip`` key
  (``{$zip: [...], default: null}``); it is then as long as its longest source,
  and ``default`` fills in the missing items.
* ``{$concat: [a, b, ...]}`` chains several sources, one after another.

The items of ``$zip`` and ``$concat`` are upstream outputs: each is a
``{$x: task}``, or another ``$zip`` or ``$concat``. A literal list is not
allowed there.

Marking more than one argument with ``$expand`` creates one instance for every
combination of their items.

``$expand`` works on any argument under ``with:``, not only on fields the
operator templates. An expanded value is never rendered as a template, even when
the field it sets is one. Task-level keys such as ``retries`` cannot be
expanded.

Expanding keyword arguments
~~~~~~~~~~~~~~~~~~~~~~~~~~~

To vary several arguments together, put ``$expand`` as a key of ``with:`` (or
``run:``) instead. Each element of the source is one instance's arguments:

.. code-block:: yaml

    # Two instances, each writing its own key and data to the same bucket.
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
it share one handler signature; ``$expand`` itself is only allowed on a task or
a group.

Using the results of a mapped task
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

``{$x: task}`` outside ``$expand`` gives a downstream task the non-null results
of every instance of a mapped ``task``, in map-index order.

Mapped tasks in YAML do not support ``map_index_template``, and cannot
transform each element of a source before expanding over it yet. Transform the
elements in an upstream task instead.

Mapped task groups
~~~~~~~~~~~~~~~~~~

A task group can be mapped too: every task in it runs once per element, and each
instance of the group reads its own element. Mark the group's arguments in its
``with:`` exactly as a task's are marked:

.. code-block:: yaml

    - id: list_regions            # returns e.g. ["eu", "us", "apac"]
      run: {}

    - group: load_region
      with:
        bucket: raw
        region: {$expand: {$x: list_regions}}
      tasks:
        - id: extract
          run:
            bucket: {$arg: bucket}
            region: {$arg: region}
        - id: load
          run:
            rows: {$x: .extract}  # this instance's extract

    - id: summarize
      run:
        loaded: {$x: load_region.load}  # every instance's result

The tasks read the group's arguments with ``$arg`` (see `Group arguments`_).
``{$arg: region}`` reads this instance's region, and ``{$arg: bucket}`` the
value every instance shares. An argument that is mapped has its value only when
the task runs, so a task cannot read part of it with ``at``. On a ``uses:``
task, a mapped argument may only be passed to a field the operator templates.

A mapped argument's elements reach the task as written, and an ``$envsub``
gives its string. Unlike the elements of a task's own ``$expand``, they are not
converted for the field that reads them (see `Accepting a date, datetime, or
delta argument`_), since one argument may feed fields of different types. An
argument that is not mapped is converted as usual. If a field needs a date, datetime, or delta, map the task itself, or have
it accept the written form.

Inside the group, ``$x`` to another of its tasks reads that task's result in the
same instance. From outside, ``$x`` reads every instance's result, as for a
mapped task. The group runs after every task it expands over.

To set several arguments from one element, put ``$expand`` as a key of the
group's ``with:``, and mark each argument the elements set with ``{$: expand}``:

.. code-block:: yaml

    - group: copy_tables
      with:
        source: {$: expand}
        target: {$: expand}
        mode: append
        $expand: {$x: list_pairs}   # e.g. [{source: a, target: b}, ...]
      tasks:
        - id: check
          run:
            table: {$arg: source}
        - id: copy
          run:
            src: {$arg: source}
            dst: {$arg: target}
            mode: {$arg: mode}

Each element fills the group's arguments by name, and each task picks the ones
it needs. An argument is looked up in the element only when a task reads it, so
an element without a key fails only the task instances that read it, and a key
that is no argument of the group is ignored. A ``run:`` task is stricter: each
element of a literal list must have every argument it reads, or the Dag fails to
load. A group's ``{$: expand}`` cannot
have a ``default``. In a literal list of elements, the values are taken as they
are: ``$t`` and ``$x`` are not allowed inside an element. A group uses either
this form or argument-level ``$expand``, not both.

A template may give a group its ``{$: expand}`` arguments, so several groups
share one signature, but ``$expand`` itself is written on each group. A task or
group inside a mapped group cannot be mapped yet. A task with ``trigger_rule:
always`` directly in a mapped group is an error once the group is connected to
another task, including a task it expands over.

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

An argument can be a plain value, ``$const``, ``$envsub``, ``$f``, or another
``$import``, also nested in a list or mapping. ``$x`` and ``$expand`` cannot be
passed, since the call happens once, when the Dag is parsed, before any task
runs. ``$t`` can be passed only to a call that returns a templated object (see
`Templated objects`_). Arguments get the date, datetime and delta conversion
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

Templated objects
~~~~~~~~~~~~~~~~~

Some objects render their own templates, such as a notifier, which renders its
message every time it is called. Each lists the attributes it renders in
``template_fields``. An object made by an ``$import`` call follows the rule of
an operator's fields: a value renders only if it is marked with ``$t``, and
every other value is passed as written.

.. code-block:: yaml

    on_failure_callback:
      $import: airflow.providers.slack.notifications.slack.SlackNotifier
      kwargs:
        slack_conn_id: slack
        channel: "#etl"
        text: {$t: "{{ ti.task_id }} failed"}

Only ``text`` renders here. The called object may be a function that makes the notifier,
and passes some arguments on, as long as it passes a ``$t`` value on unchanged.
A string the function builds itself, such as ``f"[{team}] {text}"``, renders
as a template, and so does any text in it that came from YAML.
A path object does not stay literal either: a notifier renders an
``ObjectStoragePath`` in a template field, so one built with ``$import`` renders
its path, whether or not the text came from YAML.

``$t`` is an error if the call does not return a templated object, or if the
value does not reach one of its template fields unchanged. In both cases, remove
the ``$t``; a plain value is passed to the call as written either way. To pass a
mapping that has a ``$t`` key as the value itself, wrap it in ``$const``.

The object renders when it renders itself, such as when a notifier is called,
and not when the task that holds it starts. An ``$import`` under a task's
``with:`` is not rendered by the task, even if the field renders because of a
``$t`` elsewhere in it. Code that reads a template field of the object before it
renders sees a literal marker instead of the string.

Resolving the import path
~~~~~~~~~~~~~~~~~~~~~~~~~

The path is resolved the same way as ``uses:``. A dotted path is split at its
last dot into a module and a name, the module is imported, and the name is
looked up on it. The module is found on ``sys.path``, as an import in a Python
Dag is; see :doc:`../administration-and-deployment/modules_management` for what
Airflow adds to it. Note that the directory containing the YAML file is not
necessarily on ``sys.path``; it is only if Airflow adds it for another reason,
such as being the Dag bundle's root. An error raised while importing the module,
such as a missing dependency, is reported as it is.

A dotted path only names something defined at the top level of a module. To name
something inside that, such as a class's attribute or method, a nested class, or
an enum member, put a colon after the module. ``x.y:a.b`` means
``from x.y import a`` in Python, then ``a.b``, so ``a`` may also be a submodule
that ``x.y`` does not import itself:

.. code-block:: yaml

    with:
      # An enum member.
      region: {$import: "my_company.settings:Region.EUROPE"}
      # A call to a classmethod.
      client: {$import: "my_company.clients:ApiClient.from_env", args: []}

To name a module itself, end the path with a colon. ``"x.y:"`` means
``import x.y`` in Python, and gives the module ``x.y``.

``uses:`` accepts dotted and colon paths too. A path with a colon needs
``$schema`` version 2027-02-28 or later. Quote a path that has a colon, so that
YAML reads it as one string wherever it is written.

There is no spelling for an attribute of a call's result, or for a subscript.
Write a function in your bundle that returns what you need, and import that
instead.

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
timetable's ``with:``, do not recognize ``$import``, so an ``$import`` mapping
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

DagFactory substitutes environment variables anywhere in the file. Here, wrap
each string that uses one in ``$envsub``, and write ``$NAME`` as ``${NAME}``
(see `Environment variables`_). The result can differ from DagFactory's:

* A variable that is not set is an error. Add a default, such as ``${NAME:-}``
  for an empty string, if it is optional.
* The value is not parsed as YAML. It cannot add keys or list items, and its
  type comes from the argument's annotation.
* Leave a string as it is if its variable is meant for the task, such as
  ``$HOME`` in a ``bash_command``.

Current limitations
-------------------

Some features are not yet available when a Dag is defined in YAML. These may be
implemented in a future release.

* **Assets.** A task's ``inlets`` and ``outlets`` can only be given as Python
  objects with ``$import``, and not on a ``run:`` task (see `Inlets and
  outlets`_). A Dag cannot be scheduled on an asset (see `Scheduling`_).
* **Arguments of a mapped code task.** A ``run:`` task can be mapped (see
  `Mapped tasks`_), but its task handler does not receive the arguments yet.
* **Python objects on other keys.** ``$import`` is recognized only under
  ``with:``, on callback keys, and on ``inlets`` and ``outlets`` (see `Python
  objects`_). A Python object cannot yet be given for other Dag- and task-level
  keys, such as ``executor_config`` or a ``Param`` in ``params``, or for a
  timetable's arguments.
* **Template search path.** ``template_searchpath`` is not accepted (see
  `Including template files`_).
* **Templates in trigger arguments.** ``$t`` cannot be passed to a trigger
  made by ``$import``. A trigger gets its template fields from its task, after
  it is built, so none can be marked yet.

A rejected key is reported as an error rather than silently ignored, as is any
other argument the target operator does not accept.
