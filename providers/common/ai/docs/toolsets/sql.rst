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

SQL databases: ``SQLToolset``
=============================

Curated toolset wrapping
:class:`~airflow.providers.common.sql.hooks.sql.DbApiHook` with four tools, and a fifth,
``search_tables``, when you pass a ``search_backend``:

.. list-table::
   :header-rows: 1
   :widths: 20 50

   * - Tool
     - Description
   * - ``list_tables``
     - Lists available table names (filtered by ``allowed_tables`` if set). With a
       ``search_backend``, returns only a count once there are more than
       ``max_listed_tables`` (see :ref:`sql-toolset-table-search`)
   * - ``get_schema``
     - Returns a table's columns as JSON, with table and column comments where the
       database has them, a ``name_contains`` filter and a bounded summary on very
       wide tables (see :ref:`bounded-schema-results`). Columns that
       ``allowed_columns`` does not allow are left out, including from the summary
   * - ``search_tables``
     - Only with ``search_backend``. Finds tables by a free-text query over table names
       and comments (see :ref:`sql-toolset-table-search`)
   * - ``query``
     - Executes a SQL query and returns bounded, columnar JSON (see
       :ref:`bounded-query-results`). With ``allowed_columns``, a query that reads a column
       the table does not allow is refused (see :ref:`sql-toolset-allowed-columns`)
   * - ``check_query``
     - Validates SQL syntax without executing it, with the same statement and
       ``allowed_tables`` and ``allowed_columns`` rules as ``query``, so it accepts writes
       only when ``allow_writes=True``

.. code-block:: python

    from airflow.providers.common.ai.toolsets.sql import SQLToolset

    toolset = SQLToolset(
        db_conn_id="postgres_default",
        allowed_tables=["customers", "orders"],
        max_rows=20,
    )

The ``DbApiHook`` is resolved lazily from ``db_conn_id`` on first tool call
via ``BaseHook.get_connection(conn_id).get_hook(hook_params=...)``, with the
toolset's ``hook_params`` (see :ref:`sql-toolset-hook-params`).

In read-only mode (``allow_writes=False``, the default) the ``query`` tool also
accepts read-only metadata statements -- ``DESCRIBE``/``DESC`` and ``SHOW`` --
in addition to SELECT-family queries. Agents commonly open with ``DESCRIBE`` to
learn a table's columns, so permitting it keeps runs deterministic instead of
hard-failing on schema discovery. The toolset passes the connection's dialect to
the validator, so ``SHOW`` is recognized on databases that support it (Snowflake,
MySQL, etc.); on databases without ``SHOW`` it stays rejected. Data-modifying
statements remain blocked -- including ones hidden behind ``DESCRIBE``/``EXPLAIN``
(e.g. ``EXPLAIN DELETE ...``, ``DESCRIBE DROP TABLE ...``), which the validator
rejects by scanning the parsed statement for write operations. When
``allowed_tables`` is set it scopes these statements too: a ``DESCRIBE`` names a
table, so its target must be on the list, while ``SHOW`` enumerates objects beyond
any single table and is rejected outright (see :ref:`allowed-tables-enforcement`).

In read-only mode, and with ``allow_writes=True`` while ``allowed_tables`` is set, a
query that contains a SQL comment (``/*+ ... */`` hints included) or a Unicode-escaped
identifier or string (``U&"..."``, ``U&'...'``) is rejected: the toolset sends the SQL
as written, and the database can read those differently from the parser that checked
it. When the connection has no dialect, the SQL is also read as MySQL and PostgreSQL would
read it, so a string that ends in a backslash (``'C:\'``) is refused: MySQL reads ``\'``
as an escaped quote. Set the connection's dialect to avoid this.

The read-only check inspects statement types, not what a function does. By default
(no ``allowed_tables``) a function call inside a ``SELECT`` is not examined, so
``SELECT nextval('seq')``, ``SELECT pg_terminate_backend(pid)`` or
``SELECT dblink_exec(...)`` pass validation and run with the connection's
privileges. Setting ``allowed_tables`` turns on the function check: every function
sqlglot cannot type is rejected unless it is listed in ``allowed_functions``. The
check rejects only functions sqlglot cannot type; typed syntax such as T-SQL
``NEXT VALUE FOR seq`` or Snowflake ``seq.nextval`` still passes, so
``allowed_tables`` is not a guarantee against side-effecting functions. Either way,
point the connection at a least-privilege role and, where the database supports it,
a read-only default for that role or session (for example
``ALTER ROLE <role> SET default_transaction_read_only = on`` on PostgreSQL). The
toolset opens its own connection per call, so you cannot set a transaction from the
Dag, and a read-only setting is defense in depth: it does not stop every
side-effecting function.

.. _sql-toolset-restricted:

Restricting the agent
---------------------

Every limit can be set on one task: the toolset holds most of them, and the
operator holds the tool-call limit. This agent can query two tables, cannot write, gets
bounded results, and has a budget for both refused and successful calls:

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_sql_toolset.py
    :language: python
    :start-after: [START howto_toolset_sql_restricted]
    :end-before: [END howto_toolset_sql_restricted]

A refused query never reaches the database. The model gets the reason back as an
error it can correct, and the run carries on. Run against a Postgres warehouse that
also holds a ``secrets`` table, these queries were refused with these messages:

``SELECT token FROM secrets``
    ``The query tool failed: Query references tables that are not in the allowed
    tables list: secrets. Use list_tables to see the allowed tables.``

``SELECT pg_read_file('/etc/passwd')``
    ``The query tool failed: Query uses a data source that cannot be checked against
    allowed_tables: function(s) the parser cannot verify against allowed_tables
    (pg_read_file); if these functions are trusted, permit them via
    allowed_functions. Query the allowed tables directly: use list_tables to see
    them.``

``DELETE FROM orders``
    ``The query tool failed: Statement type 'Delete' is not allowed. Allowed types:
    Select, Union, Intersect, Except, Describe, Show``

Each message ends with the same two lines:

.. code-block:: text

    Use the list_tables and get_schema tools to inspect the database, then fix the query and try again.

    Fix the errors and try again.

This query runs, because the example lists ``json_build_object`` in
``allowed_functions``:

.. code-block:: sql

    SELECT c.region, json_build_object('revenue', sum(o.amount)) AS revenue
    FROM orders o JOIN customers c ON c.id = o.customer_id
    GROUP BY c.region ORDER BY c.region

It returns:

.. code-block:: json

    {"columns":["region","revenue"],"rows":[["AMER",{"revenue":50}],["EMEA",{"revenue":200}]],"row_count":2}

Without ``allowed_functions``, the same query is refused with the same message as
``pg_read_file``, naming ``json_build_object``.

The two budgets count different calls, and running out of either fails the task.
``max_retries`` counts refused and failed calls, and a fourth refused ``query`` call
in a row ends the run with ``UnexpectedModelBehavior``:

.. code-block:: text

    Tool 'query' exceeded max retries count of 3. Consider raising the retry limit, or see the docs on tool retries: https://pydantic.dev/docs/ai/tools-toolsets/tools-advanced/#tool-retries

``tool_calls_limit`` counts successful calls only, and fails the run with
``UsageLimitExceeded`` before any call that would take the count past 20:

.. code-block:: text

    The next tool call(s) would exceed the tool_calls_limit of 20 (tool_calls=21). Consider raising the limit, or see the docs on usage limits for budget-aware patterns: https://pydantic.dev/docs/ai/core-concepts/agent/#usage-limits

The task's own ``retries`` then decide whether it runs again, and the budgets differ
there too. ``max_retries`` starts again on each attempt. On Airflow 3.3 and later,
``usage_limits`` counts across every attempt, so a retry after ``tool_calls_limit``
ran out fails at its first tool call; see
:ref:`the usage budget <agent-usage-budget>`. ``UsageLimits`` also keeps
pydantic-ai's default ``request_limit`` of 50 model requests, which refused calls
use up too.

``allowed_tables`` works by parsing the SQL, so a query the parser reads differently
from the database, or a function listed in ``allowed_functions``, can get past it.
The connection's role is the limit that holds regardless. The example's
``warehouse_agent_reader`` connection logs in as a role created with:

.. code-block:: sql

    CREATE ROLE warehouse_agent_reader LOGIN PASSWORD '...';
    GRANT SELECT ON orders, customers TO warehouse_agent_reader;

With that role and no ``allowed_tables``, ``SELECT token FROM secrets`` reaches
Postgres, which refuses it, and the model gets ``The query tool failed: permission
denied for table secrets``. :ref:`allowed-tables-enforcement` lists what the parser
checks and where it stops.

.. _sql-toolset-allowed-columns:

Restricting columns
-------------------

``allowed_tables`` narrows the agent to tables. When several teams share one service
account, ``allowed_columns`` narrows it further, to some of the columns of those tables.
This agent can query ``customers`` but cannot read ``customers.email``; ``orders`` is
untouched:

.. code-block:: python

    SQLToolset(
        db_conn_id="postgres_default",
        allowed_tables=["customers", "orders"],
        allowed_columns={"customers": ["id", "name", "region"]},
    )

``allowed_columns`` requires ``allowed_tables``, and each key must be on that list, written
the same way (``"customers"`` or ``"public.customers"``). Matching is case-insensitive. With no
``schema`` set, ``"customers"`` and ``"public.customers"`` can be one table, so listing both in
``allowed_tables`` without giving both the same ``allowed_columns`` list raises ``ValueError``,
because the wider list would let the columns out through the other spelling. A
table with no entry keeps all its columns. An empty list, ``{"customers": []}``, allows no
column at all, so ``SELECT count(*) FROM customers`` runs and nothing else does.

A column counts as read whenever the result depends on it, not only when it is selected.
These are all refused while ``email`` is not allowed:

- the select list, and a function or ``CASE`` expression over the column
- ``WHERE``, ``HAVING``, ``JOIN ... ON`` and ``JOIN ... USING``, on either side
- ``GROUP BY``, ``ORDER BY`` and ``DISTINCT``
- a window's ``PARTITION BY`` and ``ORDER BY``
- a subquery, a CTE body and every branch of a ``UNION``
- a CTE column reached through an alias: ``WITH c AS (SELECT email AS e FROM customers)
  SELECT 1 FROM c WHERE e IS NOT NULL``

Each column is resolved to its table before the query runs. When the toolset cannot tell
which table a column belongs to, it refuses the query instead of guessing:

- A ``*`` or ``t.*`` in a query over a restricted table, wherever it sits: in the select
  list, in a function such as Snowflake ``OBJECT_CONSTRUCT(*)`` or in a filter. The only
  exception is the argument of a plain ``COUNT(*)``; ``COUNT(* EXCLUDE (...))`` and
  ``COUNT(* ILIKE ...)`` are not plain. Name the allowed columns instead. A ``t.*``
  qualifier is matched the way the dialect folds names, so ``C.*`` is ``c.*`` on PostgreSQL;
  a ``t.*`` whose qualifier names no table or subquery in the query is refused, a struct
  field's ``s.*`` (BigQuery, DuckDB) included. List the fields instead.
- A bare column name that matches no table in the query, or more than one. Qualify it with
  its table or alias.
- A quoted column identifier (``"email"``), because the allow-list is matched
  case-insensitively and a quoted name is not.
- A ``NATURAL JOIN`` and a whole-row reference such as ``row_to_json(c)``, which read columns
  without naming them.
- ``DESCRIBE`` and, with ``allow_writes=True``, any ``INSERT``, ``UPDATE`` or ``DELETE`` that
  reaches a restricted table. A write can read a column too (``UPDATE customers SET name =
  email``). Use ``get_schema`` to see the columns.

A query that reaches a restricted table may use only the SQL the check knows how to follow:
``SELECT`` and its clauses, joins, subqueries, CTEs, set operations, ``LATERAL`` subqueries,
``UNNEST`` and ``VALUES``, operators, ``CASE``, casts, literals, and a fixed list of common
functions (aggregates, window functions, and string, date, math and JSON functions). Anything
else is refused, and the refusal names it, for example ``the Pivot syntax``. A query that
reaches no restricted table is not limited this way. Among the forms refused:

- A positional column, DuckDB ``#3`` or Snowflake ``$1`` and ``t.$2``, which reads a column
  by its place whatever it is called, and any other ``$`` parameter.
- A date function that takes a date part, on every dialect but Snowflake, BigQuery, SQL Server
  and MySQL. DuckDB, PostgreSQL, Trino and Spark evaluate the date part of ``date_trunc``,
  ``date_part``, ``date_diff``, ``date_add`` and the like as an expression, so
  ``date_trunc(email, created_at)`` reads ``email`` on each row, and a date part can come from
  any argument (``date_add('epoch', INTERVAL '1 day', timezone)`` on PostgreSQL reads
  ``timezone``). So ``date_trunc('day', created_at)`` is refused there too. Only
  ``EXTRACT(year FROM created_at)``, written in exactly that form with a unit name, passes. Write
  date arithmetic without date functions instead: ``created_at >= TIMESTAMP '2024-01-01'``,
  ``created_at + INTERVAL '1 day'``. On Snowflake, BigQuery, SQL Server and MySQL, where the
  date part is a keyword, a date part must still be a known unit name.
- A column alias list on a restricted table, ``FROM customers AS t(x, y, id)``, which renames
  its columns by position, so ``id`` could be any of them. A column list on a CTE, on a
  derived table or on an unrestricted table passes.
- A string used as a name, as SQLite reads ``'c'.'email'``, and any dotted name sqlglot does
  not parse as a column, including a schema-qualified function (``pg_catalog.lower(name)``).
- DuckDB ``COLUMNS(...)``, a lambda, ``PIVOT`` and ``UNPIVOT``, ``MATCH_RECOGNIZE``,
  ``CONNECT BY``, ``LATERAL VIEW``, ``TABLESAMPLE``, a named argument (``f(a => x)``) and a
  bind placeholder (``?``, ``%s``, ``:id``).
- Syntax and functions that are not on the list, for example an array subscript
  (``tags[1]``), ``COLLATE``, ``LIKE ... ESCAPE``, ``SIMILAR TO``, ``= ANY (...)`` and
  ``translate(...)``.

Rewrite such a query with the forms above and name each column as ``alias.column``. A
function sqlglot cannot type passes only when ``allowed_functions`` lists it; a function listed
there that reads a whole row, or takes column names as text, is beyond what this check can see.

``COUNT(*)`` and ``EXISTS (SELECT 1 ...)`` read no column and pass. These legitimate shapes are
refused too, because the check cannot tell them from a read:

- ``EXISTS (SELECT * FROM customers ...)``: write ``SELECT 1`` instead.
- An output alias used anywhere but a bare ``ORDER BY``, in a query that reaches a restricted
  table: ``GROUP BY``, ``HAVING``, ``QUALIFY``, ``WHERE``, ``DISTINCT ON``, ``JOIN ... ON``, a
  window, an ``ORDER BY`` expression, a later item of the select list, or a subquery that
  refers to an alias of a query around it, as in ``SELECT count(*) AS n FROM customers GROUP BY
  id HAVING n > 1``. This holds on every dialect and at any depth, inside a derived table, a
  CTE or a ``LATERAL`` subquery too. A database may read the name as a column instead of the
  alias, so the check cannot tell the two apart. Group, filter or sort by the expression
  itself or by its position (``GROUP BY 1``, ``ORDER BY 2``), which passes on every dialect.
  The same query over tables with no ``allowed_columns`` entry passes.
- A bare ``ORDER BY`` output name (``ORDER BY n``) passes on PostgreSQL, MySQL, SQLite and
  DuckDB, which read it as the output column, and is refused on a dialect where that was not
  verified, or when the dialect is unknown. Only an unquoted name the query writes is an output
  name: an ``AS`` alias, or, except on SQLite, a column written directly in the select list
  (``SELECT c.id ... ORDER BY id``). SQLite reads such a name as a column of the tables in
  ``FROM``, so there only an ``AS`` alias counts. A column list on a CTE or derived table,
  ``WITH d(email) AS (...)``, names its columns for the query outside it only, so an
  ``ORDER BY`` inside its body cannot use those names, and neither can the ``ORDER BY`` of a set
  operation in that body. A quoted alias such as ``AS "EMAIL"`` names nothing here, because the
  database matches it case-sensitively. A literal, a ``CAST`` or any other expression without an
  alias names no output column, so ``SELECT id, 'email' FROM customers ORDER BY email`` is refused: the database
  sorts it by ``customers.email``. An ``ORDER BY`` expression such as ``lower(email)`` is
  refused everywhere, because it reads the column. The ``ORDER BY`` of a set operation
  (``... UNION ... ORDER BY n``) can only name result columns, so it is not limited by
  dialect.
- The columns of a derived table or CTE are named the same way, from the unquoted names of its
  column list or else from its unquoted ``AS`` aliases and directly written columns. A bare name is not matched to a
  column it gets from ``SELECT *`` or from an expression without an alias:
  ``SELECT (SELECT amount FROM (SELECT * FROM orders) d) FROM customers`` is refused.
  Qualify it (``d.amount``) or give the expression an alias.
- A bare column name that a restricted table at the same level, or at a level the name could
  be looked up in, does not allow, even when another table or a subquery in ``FROM`` has that
  column: ``SELECT amount FROM customers c JOIN orders o ON o.customer_id = c.id`` is refused,
  although only ``orders`` has ``amount``. Whether it passed would otherwise show whether
  ``customers`` has an ``amount`` column. Qualify it: ``o.amount``.

The columns of a restricted table that ``allowed_columns`` does not list are dropped before
the query is checked: neither sqlglot nor the check ever sees their names. Whether a query
is refused, and the sentence it gets, therefore depends only on the query, the allowed
columns and the columns of the unrestricted tables, never on which other columns a restricted
table has, except that an allowed name may have a case-sensitive spelling on that table (see
``get_schema`` below). When sqlglot cannot analyze a query that reaches a restricted table,
the refusal is one fixed sentence, ``Query could not be checked against allowed_columns``, not sqlglot's
message, which could name a column. It appears when sqlglot cannot parse or qualify a
construct, for example some ``LATERAL`` forms, the same alias used twice in one ``FROM``, or
a ``JOIN ... USING`` name that one side does not have.
Rewrite such a query with plainer SQL and give every table an alias that each column is
qualified with. The tests check that a
denied column, a name no table has and a column missing from the cached list get the same
answer for a name in the select list, ``WHERE``, ``GROUP BY`` (including ``GROUPING SETS``,
``ROLLUP`` and ``CUBE``), ``HAVING``, ``QUALIFY``, ``DISTINCT ON``, ``ORDER BY``, a window or
named window, ``JOIN ... ON``, ``JOIN ... USING``, a struct field or JSON path, an aggregate's
``FILTER``, ``WITHIN GROUP`` or ``ORDER BY``, a ``LIMIT`` subquery, a named argument,
``PIVOT``, ``UNPIVOT``, ``MATCH_RECOGNIZE``, ``CONNECT BY``, ``LATERAL VIEW``, ``UNNEST`` and a
correlated subquery, each on the dialects that have it; at the top level and inside one
derived table, CTE, ``LATERAL``, ``EXISTS``, ``IN`` or scalar subquery or ``UNION`` branch on
the PostgreSQL, MySQL, SQLite, DuckDB, Snowflake, BigQuery, Trino, Oracle, SQL Server,
Redshift and Databricks dialects and with no known dialect; and, for the references every
dialect has, inside every ordered pair of two of those wrappers on PostgreSQL, Snowflake and
with no known dialect. A name that an unrestricted table in the query also has can get a
different answer, because that table is known to the agent anyway. The only thing a refusal
adds for an output alias is a hint to write the expression or its position instead, for a
bare column in a query that reads more than one source a hint to qualify it, and for a
qualifier that names no table or subquery (``l.n`` inside the ``LATERAL`` subquery ``l``, or a
struct field ``address.city``) a note that it was checked as a column; all three depend on how
the query is written. A refusal does not hide a name the agent
supplied, and an error from the database itself is passed through (see below):

.. code-block:: text

    The query tool failed: Query reads columns that are not allowed or do not exist: customers.email. Use get_schema to see the columns you may query.

A query that reaches only unrestricted tables is checked against nothing and never touches
the database for it. The first query that reaches a restricted table reads the columns of
every table it reaches from the database, and the toolset keeps them. So ``check_query``
needs a reachable database for such a query, and reports it invalid when it is not.

``get_schema`` shows only the allowed columns of a restricted table. Its summary of a wide
table counts, groups and samples only those. On dialects other than SQLite, DuckDB and
MySQL, a name in ``allowed_columns`` that a column of the table also has in another case
(``"Email"`` beside ``email``, or on Oracle and Snowflake a column created as ``"email"``)
allows neither: ``allowed_columns`` is matched case-insensitively, so it cannot say which
one it means. Rename one of the columns, or rely on the database's own grants. On those
dialects a column whose name is case-sensitive (``"CustomerId"``) cannot be read through the
toolset at all, since a quoted identifier is refused and a bare name is folded to another
spelling, so it is not shown by ``get_schema`` even when it is listed. Table comments are
not filtered, and neither is ``search_tables``, which returns table names and table
comments only. Do not put a column's contents in a table comment.

.. warning::

    ``allowed_columns`` is an application-level guardrail of the same kind as
    ``allowed_tables`` (see :ref:`allowed-tables-enforcement`). It is as exact as the SQL
    parser, so a query the database reads differently from sqlglot is a residual gap, and
    it is no substitute for the database's own column privileges or masking policies. A
    column-level grant on PostgreSQL does hold when the parser does not::

        GRANT SELECT (id, name, region) ON customers TO warehouse_agent_reader;

    Snowflake and other warehouses offer masking policies for the same purpose. Database
    errors are passed through as they are, so an error text can still name a column. The
    column lists are read once per toolset. Any schema change after that, adding, dropping or
    renaming a column, on a restricted table or on any other table, can make the database
    resolve a query differently from the check, up to reading a denied column. Create a new
    toolset after a schema change.
    Column names are matched with Unicode case folding, which can be wider than the database's
    own rule (PostgreSQL folds only ASCII), so two columns that differ only in such a case
    count as one name.
    On dialects other than SQLite, DuckDB and MySQL, a column whose reflected name is
    case-sensitive (it has an upper-case letter, or on Oracle and Snowflake it was created
    quoted in lower case, ``"email"``) is not taken as its lower-case spelling, so a bare
    ``email`` in a subquery over such a table is looked up further out, and a restricted table
    that does not allow ``email`` refuses it. A database that matches column names
    case-insensitively on one of those dialects would read it as that column, so the query is
    refused there too. Qualify the column with its table alias (``p.Email``) instead.
    Identifiers are normalized through sqlglot's dialect; on a dialect other than
    PostgreSQL and Snowflake a query may be refused or reach the database where a different
    reading would have decided otherwise.

Multi-schema warehouses
-------------------------

When an agent's tables live in several schemas of one database -- common on
Snowflake -- list them with schema-qualified ``allowed_tables`` entries:

.. code-block:: python

    SQLToolset(
        db_conn_id="snowflake_hq",
        allowed_tables=["MODEL_ASTRO.DEPLOYMENT_IMAGE_DETAILS", "MODEL_CRM.SF_ASTRO_ORGS"],
    )

``list_tables`` then introspects each referenced schema and returns the matching
tables fully qualified (e.g. ``MODEL_ASTRO.DEPLOYMENT_IMAGE_DETAILS``), and
``get_schema`` routes each qualified name to its own schema. Without this, a
single ``schema`` only covers one namespace, and leaving ``schema`` unset made
introspection query a literal ``"None"`` schema and fail. Unqualified entries
fall back to ``schema``, and table-name matching is case-insensitive (databases
reflect identifiers in their own case).

.. _sql-toolset-hook-params:

A database other than the connection's default
----------------------------------------------

A connection names one database. When the same credentials can read another, pass
it to the hook with ``hook_params`` instead of defining a second connection that
differs in one field:

.. code-block:: python

    SQLToolset(
        db_conn_id="snowflake_default",
        hook_params={"database": "ANALYTICS"},
        allowed_tables=["SALES.ORDERS"],
    )

``hook_params`` are keyword arguments for the constructor of the connection's hook,
the same as ``hook_params`` on the SQL operators, so what they can set depends on
the hook: ``database`` on Snowflake and PostgreSQL, and on Snowflake also ``role``,
``warehouse`` and ``session_parameters``. ``list_tables``, ``get_schema`` and
``query`` all go through that one hook.

``list_tables``, ``get_schema`` and unqualified table names in a query use that one
database. ``allowed_tables`` entries stay ``TABLE`` or ``SCHEMA.TABLE``, and a query
that names a database (``RAW.SALES.ORDERS``) is refused while ``allowed_tables`` is
set, whichever database the hook uses. Without ``allowed_tables`` a query is not
checked for the database it names, so what the credentials can read is the only
boundary. For tables in two databases, give the agent two toolsets with different
``tool_prefix`` values.

.. note::

    Most hooks ignore a keyword argument they do not know, so a key the hook does not take
    (``dbname`` for ``database``) leaves the agent on the connection's default database without an
    error. A hook that does reject one fails the attempt with a
    ``SQLToolsetConnectionError`` carrying the hook's own message (inside
    :doc:`../code_mode` the model gets the error instead).

With ``hook_params`` set, the toolset's id ends in a digest of them
(``sql-snowflake_default-4ed37b2e``). :doc:`../durable_execution` and
:doc:`../tool_approval` identify a toolset by its id, so a retry does not replay
results recorded from another database, and a run paused for approval refuses to
resume against a database other than the one it paused with. For the id to be the
same in every process, the values must be JSON: strings, numbers, booleans,
``None``, lists, and dicts with string keys. Anything else raises ``TypeError``
when the toolset is created. The digest keeps the values out of the task log; it
does not protect a secret, so keep credentials on the connection and not in
``hook_params``.

.. _sql-toolset-templated-connection:

Templated connection IDs
------------------------

``db_conn_id`` is a Jinja template, rendered for each task instance just before it
runs, so one toolset definition can reach a different database depending on where
and for what the task runs:

- **Per environment.** The same Dag reads the staging warehouse in staging and the
  production one in production, with the environment name kept in a Variable:
  ``SQLToolset(db_conn_id="warehouse_{{ var.value.environment }}")``.
- **Per unit of work.** A mapped task gives each map index its own connection --
  one per customer, region, or shard -- as in the example below.

Each task instance renders its own copy of the toolset, so the object in the Dag
file keeps its template and no rendered connection carries over to another task
instance. The task log records which connection each instance got, as a
``Rendered toolset sql-warehouse_prod`` line; rendered ``hook_params`` show there
as the digest at the end of the id, not as values. A toolset wrapped with
``.prefixed()`` or ``.filtered()``, passed as a ``Toolset`` capability, or passed
in ``agent_params["toolsets"]`` is rendered the same way. A ``Toolset``
capability built from a callable is resolved when the run starts and is not
rendered. ``MCPToolset.mcp_conn_id`` and ``HookToolset``'s hook connection ID are
templated the same way (see :ref:`hook-toolset-templated-connection`).

.. warning::

    Build the connection ID from values the Dag controls -- a Variable, upstream
    task output -- not from ``params`` or ``dag_run.conf``. Whoever triggers the Dag
    controls those, and a task can read any connection it names, so a templated
    ``db_conn_id`` taken from trigger input lets the trigger pick the database.

``hook_params`` is templated the same way, values at any depth, and the warning
above applies to it too: ``hook_params={"database": "{{ params.db }}"}`` lets
whoever triggers the Dag pick the database. Nothing else is templated.
``allowed_tables`` is validated when the toolset is created, so a template in it
stays a literal table name.
``DataFusionToolset`` takes data source configs and is not templated.

One connection per customer
^^^^^^^^^^^^^^^^^^^^^^^^^^^

Customer-facing analytics must only ever read one customer's rows. The boundary
that holds is the database's own: a role or database per customer, reached
through its own Airflow connection. A mapped agent task can give each customer's
task instance that customer's connection:

.. code-block:: python

    from airflow.providers.common.ai.toolsets.sql import SQLToolset
    from airflow.sdk import dag, task


    @dag
    def customer_reports():
        @task
        def customers() -> list[str]:
            return ["acme", "globex"]

        @task.agent(
            llm_conn_id="pydanticai_default",
            toolsets=[SQLToolset(db_conn_id="analytics_{{ task.op_kwargs.customer }}")],
        )
        def report(customer: str) -> str:
            return f"Summarize this month's orders for {customer}."

        report.expand(customer=customers())


    customer_reports()

The ``acme`` task instance queries through ``analytics_acme`` and the ``globex``
one through ``analytics_globex``. Write ``{{ task.op_kwargs.customer }}``, not
``{{ customer }}``: the task's arguments are not template variables, and the
undefined name fails the task.

``AgentOperator`` mapped over prompts has no customer argument to read, so the
connection has to come from the map index. That works when the prompts are built
from the same list, in the same order, as the one the template indexes:

.. code-block:: python

    names = customers()
    AgentOperator.partial(
        task_id="report",
        llm_conn_id="pydanticai_default",
        toolsets=[SQLToolset(db_conn_id="analytics_{{ ti.xcom_pull(task_ids='customers')[ti.map_index] }}")],
    ).expand(prompt=names.map(lambda name: f"Summarize this month's orders for {name}."))

Prefer ``@task.agent`` where you can: ``task.op_kwargs`` names the customer
directly instead of relying on the two lists lining up.

Parameters
----------

- ``db_conn_id``: Airflow connection ID for the database. Templated (see
  :ref:`sql-toolset-templated-connection`).
- ``hook_params``: Keyword arguments for the connection's hook, such as
  ``{"database": "ANALYTICS"}``. Templated (see :ref:`sql-toolset-hook-params`).
- ``allowed_tables``: Restrict the agent to a fixed set of tables. Omit the
  argument (the default) to expose all tables in ``schema``. No value means
  allow-all: ``None`` and an empty list both raise ``ValueError``, so an allow-list
  built at runtime that resolves to nothing fails at import instead of silently
  exposing every table. Entries may be schema-qualified
  (``"SCHEMA.TABLE"``) to span multiple schemas; see above. Matching is
  case-insensitive. When set, the list is enforced on ``query`` and
  ``check_query`` as well as discovery -- every table a query references must be
  on it. See :ref:`allowed-tables-enforcement` for what this does and does not
  guarantee.
- ``allowed_functions``: Names of functions that sqlglot does not recognize as
  builtins but are safe to run while ``allowed_tables`` is active (e.g.
  ``["json_build_object"]`` or a project UDF). ``None`` (default) rejects every
  unrecognized function. Matching is case-insensitive. Only consulted when
  ``allowed_tables`` is set.
- ``schema``: Default schema/namespace for unqualified table listing and
  introspection. Schema-qualified ``allowed_tables`` entries override it per table.
- ``allow_writes``: Allow data-modifying SQL (INSERT, UPDATE, DELETE, etc.).
  Default ``False`` -- only SELECT-family and read-only metadata
  (``DESCRIBE``/``SHOW``) statements are permitted. To have a person approve a
  ``query`` call before it runs, wrap the toolset with ``.approval_required()`` and
  return ``tool_def.name == f"{prefix}_query"`` from its function, where ``prefix`` is
  your ``tool_prefix`` (with none set, compare against ``"query"``). The function sees
  the prefixed name, so a bare ``"query"`` comparison never matches once a prefix is
  set and writes run without approval. Compare the full name with ``==``; do not use
  ``endswith("query")``, which also matches ``check_query``. Reads and writes both go
  through ``query``, so every query pauses for a decision. On Airflow 3.3 a task
  instance can pause only once per Dag run, so there this fits an agent that runs one
  query, such as a single write; see :doc:`../tool_approval`.
- ``max_rows``: Maximum rows returned from the ``query`` tool. Default ``50``.
  Rows beyond it are not read out of a DBAPI cursor; what the driver has already
  transferred is its own call. See :ref:`bounded-query-results`.
- ``max_result_bytes``: Budget for the serialized ``query`` result, and the byte backstop
  that also triggers the ``get_schema`` summary. Default 64 KiB.
  See :ref:`bounded-query-results` and :ref:`bounded-schema-results`.
- ``max_columns``: Maximum columns ``get_schema`` returns in full. Default ``100``.
  Above it the result becomes a bounded summary. See :ref:`bounded-schema-results`.
- ``tool_prefix``: Optional prefix joined to each tool name with an underscore (e.g. ``"pg"`` produces ``"pg_query"``).
  Must be a valid Python identifier. Set it when one agent has another toolset with the
  same tool names, since duplicate tool names are rejected. A function passed to
  ``.approval_required()`` sees these prefixed names; see ``allow_writes`` above.
- ``include_table_comments``: When ``True``, ``list_tables`` returns
  ``{"name": ..., "comment": ...}`` objects instead of bare names; ``comment`` is
  present only for tables that have one. Default ``False``. ``get_schema`` returns
  comments regardless. Without a ``search_backend`` the list has no size limit: each
  comment is capped at 200 characters, but the total is not bound by ``max_result_bytes``.
  See :ref:`sql-toolset-comments`.
- ``search_backend``: Registers the ``search_tables`` tool. Default ``None``, no search
  tool. See :ref:`sql-toolset-table-search`.
- ``max_listed_tables``: With a ``search_backend``, the number of tables above which
  ``list_tables`` stops listing and points at ``search_tables``. Default ``100``. No
  effect without a ``search_backend``.
- ``max_retries``: How many times the model may correct a failed call to these
  tools. Default ``None``, the agent's ``retries``. See :ref:`toolset-retry-budget`.

.. _sql-toolset-comments:

Table and column comments
-------------------------

A column named ``amt_adj_2`` tells an agent little; the comment the database holds for
it often does. ``get_schema`` returns ``table_comment`` and a ``comment`` on each column
where the database reports one. This is what it returned for a ``customers`` table with
comments, on PostgreSQL (the ``email`` and ``country_code`` columns have comments, the
others do not):

.. code-block:: json

    {"columns":[{"name":"customer_id","type":"INTEGER"},{"name":"email","type":"TEXT","comment":"Login address, unique per customer"},{"name":"full_name","type":"TEXT"},{"name":"created_at","type":"TIMESTAMP"},{"name":"country_code","type":"CHAR(2)","comment":"ISO 3166-1 alpha-2"}],"column_count":5,"table_comment":"People who have an account in the shop."}

Comments are read through ``DbApiHook.get_table_comment`` and
``DbApiHook.get_table_columns_with_comments``. On a dialect that cannot report comments
(SQLite, for one), ``get_schema`` works as before and returns none. A failure reading the
columns fails the call. A failure reading the *table* comment, of any kind, a permission
error included, is logged at debug level and ``get_schema`` returns the columns without
``table_comment``.

Each comment is cut to 200 characters. Comments share ``max_result_bytes`` with the
columns, so a wide table with long comments can cross the budget where the same table
without them would not. When the columns fit but their comments do not, ``get_schema``
returns the full column list without the column comments and says so with ``comments_omitted``.
Only when the columns alone do not fit is the result summarized (see
:ref:`bounded-schema-results`), and the summary leaves the column comments out too. In both
cases the agent gets the comments back by asking for the columns it needs with ``name_contains``.

``include_table_comments=True`` adds the table comments to ``list_tables``, and the default
search backend reads the same comments to build its catalog. Both call the Inspector's
``get_multi_table_comment`` once per schema. When ``allowed_tables`` is set, only the allowed
tables' comments are requested. What that costs depends on the dialect. Where the dialect does
not implement ``get_multi_table_comment`` itself, SQLAlchemy's default reads the comments one
table at a time.

On PostgreSQL 14 with SQLAlchemy 2.0, one ``list_tables`` call with
``include_table_comments=True`` on a schema of ten tables issued two SQL statements, counted
with SQLAlchemy's ``before_cursor_execute`` event: one listing the table names and one
reading the comments of all the tables. Snowflake and BigQuery were not run. Reading their
SQLAlchemy dialects' source suggests they do not implement ``get_multi_table_comment``, so
there each table whose comment is read would cost one query, or one API call on BigQuery, and a
schema with many tables would make this slow. On such databases leave
``include_table_comments`` off for large schemas, or pass a custom ``search_backend`` that
builds its catalog with one dialect-specific query, for example against
``INFORMATION_SCHEMA`` (see :ref:`sql-toolset-custom-search-backend`). If the comments cannot
be read, for example because the role cannot see the comment catalog, tables are returned
without them. A lost connection is still reported as a connection error. The catalog the
search backend reads is built once per toolset instance (see
:ref:`sql-toolset-table-search`), so the default search backend will not look for comments
again.

SQLAlchemy 1.4 has no ``get_multi_table_comment``, so there ``list_tables`` returns tables without
comments rather than reading them table by table. The default search backend then has no comments
to match, and a query whose words appear only in comments returns nothing; matching on table
names still works.

.. _sql-toolset-table-search:

Finding tables in a large warehouse
-----------------------------------

Listing every table stops working once there are hundreds. Pass a ``search_backend`` and the
agent gets a ``search_tables`` tool that takes a free-text ``query`` and an optional
``limit`` (default 10, at most 50) and returns matching tables with their comments. Once
there are more than ``max_listed_tables`` tables, ``list_tables`` returns only their number
and a pointer to ``search_tables`` instead of the whole list. Without a ``search_backend``
``list_tables`` is unchanged, however many tables there are.

.. code-block:: python

    from airflow.providers.common.ai.toolsets.sql import SQLToolset
    from airflow.providers.common.ai.utils.sql_search import KeywordTableSearchBackend

    toolset = SQLToolset(
        db_conn_id="warehouse",
        schema="analytics",
        search_backend=KeywordTableSearchBackend(),
    )

The outputs below come from a run on PostgreSQL with ten tables. That run also set
``include_table_comments=True`` and ``max_listed_tables=5``, which the block above leaves at
their defaults (``False`` and 100), so with the block as written ``list_tables`` would list all
ten tables. With those two arguments set, ``list_tables`` returned:

.. code-block:: json

    {"table_count": 10, "hint": "There are 10 tables, too many to list (the limit is 5). Use search_tables to find the ones you need."}

and ``search_tables`` with the query ``parcels carrier`` returned:

.. code-block:: json

    {"tables": [{"name": "shipments", "comment": "Parcels handed to a carrier for an order."}]}

A query that matches nothing returns ``{"tables": []}``. Comments are cut to 200
characters in these results, the same as in ``list_tables``.

``KeywordTableSearchBackend`` splits the query on whitespace and matches each word,
case-insensitively, as a substring of the table name and of the table's comment. For a
``SCHEMA.TABLE`` name only the table part is matched, not the schema. Column comments are
not searched, and a word is not stemmed: a query for ``returned`` does not match a table
named ``returns``. A word found in the name counts three times a word found in the comment;
tables matching nothing are dropped and ties are ordered by name.

The toolset builds the table catalog the first time a backend asks for it and keeps it for
the lifetime of the toolset instance. This holds for any backend that calls ``get_catalog``,
the default one included, so a table created after the first search does not show up until
the toolset is built again.

When ``allowed_tables`` is set, every result is checked against it before the agent sees it,
whichever backend produced it, so a backend that knows about more tables than the agent may
use cannot widen access. When ``allowed_tables`` is unset (the default, allow-all), the
toolset filters nothing: a backend indexed with a broader role than the agent's connection can
show the agent table names and comments that connection cannot see. In that case the
:ref:`warning below <sql-toolset-search-identity>` is the only control.

.. _sql-toolset-search-identity:

.. warning::

    Introspection must run as the same identity the agent queries with, because
    ``INFORMATION_SCHEMA`` and the equivalent catalogs show a role only what that role can see.
    The default path is correct by construction: the toolset introspects through the same
    ``db_conn_id`` it queries with. A standalone backend, an external vector store for
    instance, is responsible for building its index with that identity or equivalent
    privileges. Otherwise it can surface tables the agent cannot use, or miss tables it can.

.. _sql-toolset-custom-search-backend:

Plugging in another backend
^^^^^^^^^^^^^^^^^^^^^^^^^^^

A backend is any object with a ``search_tables(query, limit, *, get_catalog)`` method
returning ``(name, comment)`` pairs, best match first (see
:class:`~airflow.providers.common.ai.utils.sql_search.SQLTableSearchBackend`). Names
must be in the form ``list_tables`` returns -- bare for the default schema,
``SCHEMA.TABLE`` otherwise. A backend with its own index, such as a vector store, a search
service or a retriever over table descriptions, ignores ``get_catalog`` and queries that
index. This provider ships no such backend; integration code is yours to write and test
against your own store.

``get_catalog`` is how the default backend reads comments, through SQLAlchemy's reflection; on a
dialect without ``get_multi_table_comment`` that costs one query per table. A backend that avoids
it has to reach the database itself. This example resolves a hook from the same ``db_conn_id``
the toolset queries with and runs one query against the PostgreSQL catalogs. The query reads
PostgreSQL's ``pg_class`` and ``pg_description``, the catalogs SQLAlchemy's PostgreSQL dialect
reads table comments from; adapt it to the catalog of your database:

.. code-block:: python

    from collections.abc import Callable, Sequence

    from airflow.providers.common.ai.toolsets.sql import SQLToolset
    from airflow.providers.common.ai.utils.sql_search import TableEntry
    from airflow.providers.common.compat.sdk import BaseHook


    class PostgresCatalogSearchBackend:
        def __init__(self, db_conn_id: str, schema: str) -> None:
            self._db_conn_id = db_conn_id
            self._schema = schema

        def search_tables(
            self, query: str, limit: int, *, get_catalog: Callable[[], Sequence[TableEntry]]
        ) -> Sequence[TableEntry]:
            hook = BaseHook.get_connection(self._db_conn_id).get_hook()
            patterns = [f"%{word}%" for word in query.casefold().split()]
            if not patterns:
                return []
            rows = hook.get_records(
                "SELECT c.relname, d.description "
                "FROM pg_catalog.pg_class c "
                "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
                "LEFT JOIN pg_catalog.pg_description d "
                "ON d.objoid = c.oid AND d.objsubid = 0 "
                "AND d.classoid = 'pg_catalog.pg_class'::regclass "
                "WHERE n.nspname = %s AND c.relkind IN ('r', 'p', 'f') "
                "AND (lower(c.relname) LIKE ANY (%s) OR lower(d.description) LIKE ANY (%s)) "
                "ORDER BY c.relname LIMIT %s",
                parameters=(self._schema, patterns, patterns, limit),
            )
            return [(name, comment) for name, comment in rows]


    toolset = SQLToolset(
        db_conn_id="warehouse",
        schema="analytics",
        search_backend=PostgresCatalogSearchBackend("warehouse", "analytics"),
    )

This backend splits the query into words like the default one, but it is not equivalent to it.
``%`` and ``_`` in the agent's query act as ``LIKE`` wildcards (the values are bound, so this
is not injection), it does not weigh a name match above a comment match, and it orders by table
name.

When ``allowed_tables`` is set, the toolset checks what such a backend returns against it
before the agent sees it, the same as for the default backend. With ``allowed_tables`` unset
nothing is filtered, so the warning above applies: the backend queries with whatever identity
its hook's connection has. Comments the backend returns are masked for registered secrets
and cut to 200 characters before the agent sees them.

.. _bounded-query-results:

Bounded query results
---------------------

A tool result stays in the model's message history for the rest of the run, so its
cost is re-paid on every subsequent model request. The ``query`` tool of both
``SQLToolset`` and ``DataFusionToolset`` bounds that in three ways.

**The result is columnar.** Column names appear once, not once per row:

.. code-block:: json

    {"columns": ["id", "name"], "rows": [[1, "Alice"], [2, "Bob"]], "row_count": 2}

On a table with thousands of columns the repeated names, not the values, are the bulk
of a row-of-dicts payload. Positional rows also keep columns that share a name --
``SELECT o.id, c.id`` -- which a dict per row silently collapsed to one.

**Rows are fetched, not filtered.** ``max_rows`` bounds what leaves the cursor, so a
query matching a whole table costs the worker roughly what one matching ``max_rows``
costs. How much is saved depends on the driver: with a server-side cursor the
remaining rows are never sent, while a client-buffering driver (psycopg2's default
cursor, MySQLdb) has already received them and only the per-row conversion is skipped.
Hooks whose cursor is not DBAPI 2.0 (``ExasolHook`` passes a pyexasol statement) fall
back to a full fetch, where the payload is bounded but the transfer is not.
``DataFusionToolset`` pushes the bound into the query instead: it runs the statement
with a DataFusion ``LIMIT`` of ``max_rows + 1``, so the engine never materializes more
than that and the extra row only signals truncation.

**A byte budget bounds the payload.** ``max_rows`` caps rows, which says nothing about
size -- one row of a 3000-column table is larger than a thousand rows of a narrow one.
``max_result_bytes`` is what actually bounds context. Rows are returned as a contiguous
prefix: the result stops at the first row that does not fit the remaining budget rather
than skipping it and packing later ones, so a single wide row early in the result ends
it. The result says which limit it hit:

.. code-block:: json

    {"columns": ["..."], "rows": ["..."], "row_count": 3,
     "truncated": true, "truncated_by": "max_result_bytes"}

``truncated_by`` is ``max_rows`` or ``max_result_bytes``. When not even one row fits,
or the column names alone exceed the budget, the result carries a ``hint`` telling the
agent to narrow its projection -- the only move that helps. ``total_rows`` is present
when the driver reports a row count for the query; several (SQLite, some warehouse
drivers) do not, and it is then omitted rather than guessed. ``DataFusionToolset``
never reports it, because it reads only ``max_rows + 1`` rows and so has no total to
report; an agent that needs one runs ``COUNT(*)``.

The default budget is deliberately generous: the columnar shape alone shrinks a wide
result several-fold, so results that fit before still fit. Lower ``max_result_bytes``
when an agent makes many queries in one run, since every result is re-paid on every
later request.

.. _bounded-schema-results:

Bounded schema results
----------------------

``get_schema`` has the same context problem as ``query`` but cannot be solved the same
way. Column names are what the agent needs to write SQL, so truncating to the first N
columns would leave it unable to reference or discover the rest. The tool filters and
summarizes instead.

**Filter with** ``name_contains``. Pass a case-insensitive substring to get back only
the columns whose name contains it, so on a very wide table the agent asks for the
columns relevant to its question rather than all of them.

**A summary replaces a very wide list.** Above ``max_columns`` (default ``100``), or when
the serialized columns exceed ``max_result_bytes``, the full list is replaced by a
summary that reports the shape and points at the filter:

.. code-block:: json

    {"column_count": 3200, "truncated": true, "truncated_by": "max_columns",
     "hint": "...", "type_histogram": {"VARCHAR": 2000, "NUMBER": 1200},
     "sample_columns": [{"name": "id", "type": "NUMBER"}]}

``truncated_by`` is ``max_columns`` or ``max_result_bytes``. ``type_histogram`` counts
columns per type (capped to the most common, the tail folded into one entry), and
``sample_columns`` previews the first columns -- both only while they fit the budget, so
a pathologically small budget still returns the ``column_count`` and ``hint``. Column comments count
against the same budget (see :ref:`sql-toolset-comments`). A filtered
call echoes ``name_contains`` and adds ``total_columns`` so a subset is never mistaken for
the whole table.

When to choose it
-----------------

**Choose it when** the question is a query and the data is in a DBAPI database.
:class:`~airflow.providers.common.ai.toolsets.sql.SQLToolset` gives the agent
four tools: list tables, get schema, query, check query. Set ``allowed_tables``
and that allow-list is enforced by parsing the SQL rather than by matching
strings; see :ref:`allowed-tables-enforcement` for how the walk handles CTEs,
subqueries and joins.

**What it cannot do**

- ``allowed_tables`` is an application-level guardrail, not a replacement for
  database permissions. Its own docstring says so, and names the residual gap:
  an engine or query the parser reads differently. Point ``db_conn_id`` at a
  least-privilege role whose grants match the allow-list.
- It cannot bound the fetch for every driver. Hooks that hand their handler
  something other than a DBAPI cursor (``ExasolHook`` and its pyexasol
  statement, for instance) fall back to a full fetch. The payload handed to the
  model is still bounded; the transfer is not. See :ref:`bounded-query-results`.
- Its parser-level closure is opt-in, not the default. The table walk returns
  immediately while ``allowed_tables`` is unset, so out of the box the agent
  reaches every table the connection can see. Only omitting the argument grants
  that: an explicit ``None`` or empty list is rejected at construction.
  ``DESCRIBE`` and ``SHOW`` both pass, on dialects that parse them, while
  ``allowed_tables`` stays unset. Set ``allowed_tables`` and the walk
  turns fail-closed for ``SHOW``, but not for ``DESCRIBE``: it instead
  becomes an ordinary table reference, allowed only when the table it names
  is on the list. See :ref:`allowed-tables-enforcement` for what else the
  walk rejects once ``allowed_tables`` is active. Statements that modify
  data, ``COPY`` among them, are rejected either way while ``allow_writes``
  is ``False``.
- It tells an unreachable database from a bad statement by when the error
  happens, not by what it says. Failing to reach the database fails the
  attempt straight away for Airflow to retry: the connection is not defined,
  the hook rejects one of ``hook_params``, connecting fails (an unreachable
  host, rejected credentials), SQLAlchemy cannot be set up for ``list_tables``
  or ``get_schema`` (a dialect it cannot
  load, a token it cannot fetch), or SQLAlchemy reports the connection lost
  while they run. With :doc:`../durable_execution` the retry queries the
  database again instead of replaying the failure. The task fails with
  :class:`~airflow.providers.common.ai.exceptions.SQLToolsetConnectionError`,
  whose message reads ``Could not reach the database of connection '<id>': ...``,
  or ``Connection '<id>' does not provide a DbApiHook`` when the connection is
  of the wrong type. Match that class in a retry policy
  (:doc:`../retry_policies`) to retry an unreachable database on a different
  schedule from other failures. When the driver's message carries a secret the
  masker cannot remove from the exception, the task fails with a ``RuntimeError``
  holding the masked message instead, and a rule on the class does not match it.
  Inside :doc:`../code_mode` the split does not hold: a
  tool the model's code calls hands any exception back to the model as a
  retry, this one included.
  Once connected, an error from the statement becomes a ``ModelRetry`` so the
  model can correct it, bounded by the retry budget
  (:ref:`toolset-retry-budget`). A connection that drops while a ``query``
  runs falls in this second group, since the driver reports it like any
  other statement error; the model usually runs the query again, on a new
  connection. So does any failure of a hook whose ``get_conn`` does not open
  a network connection, since nothing is reached until the statement runs.
  Two paths do not raise: ``check_query`` catches its own errors and reports
  them back as a normal ``{"valid": false, ...}`` result, and ``get_schema``
  returns a normal ``{"error": ...}`` result instead of raising when the
  requested table is outside ``allowed_tables``.

**A real example.** ``example_pydantic_ai_hook.py`` builds an agent around
``SQLToolset`` inside a plain ``@task`` function, with no operator involved:

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_pydantic_ai_hook.py
    :language: python
    :start-after: [START howto_task_with_toolsets]
    :end-before: [END howto_task_with_toolsets]

**Credentials and where it runs.** ``db_conn_id`` is resolved through
``BaseHook.get_connection``, and the connection must supply a ``DbApiHook``.
Queries run from the Airflow worker process against the database. Its tool
calls act as barriers, as they do for the other routes that build their own
tools; see :ref:`toolset-call-barriers`.
