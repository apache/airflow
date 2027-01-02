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

Securing agent tools
====================

LLM agents call tools based on natural-language reasoning. This makes them
powerful but introduces risks that don't exist with deterministic operators.

Securing an agent has two sides. The first is what the agent can reach: the
tools you register, the connections behind them, and the limits on each. Most
of this page is about that side, because it is where the provider gives you
controls. The second side is what reaches the agent and what leaves it, and
that one belongs to the Dag author: keep sensitive data out of the prompt and
the tool results when the agent can also reach an untrusted system such as the
web, and treat the agent's output as untrusted input for whatever consumes it
downstream. The :ref:`checklist <agent-security-checklist>` at the end covers
both.

The :doc:`security` page is the provider's vulnerability-reporting policy, not a
guide to securing agents.

What the agent can and cannot reach
-------------------------------------

An agent's reach is exactly the set of tools you register on it, and nothing
more. The model never executes arbitrary code: it can only request one of the
tools you provided, and pydantic-ai rejects any tool name outside that set
before it runs. If no registered tool can read the environment, the
filesystem, or other connections, the model cannot reach them, regardless of
what the prompt instructs it to do.

This is what "untrusted" means in this context. The Dag file itself is
author-written and trusted, exactly like any other Dag. What is untrusted is
the model's *output*: the tool-call requests and text it generates. That output
is confined to your registered tools and bounded by the tool-call budget. An
agent cannot create a new connection, read another connection's credentials, or
run a shell command unless a tool you registered exposes that capability.

The corollary is that every tool you add widens the blast radius, and a custom
toolset is only as safe as you make it. A tool that returns ``os.environ`` or
runs shell commands hands the model whatever that tool can reach. Audit any
custom toolset, and any MCP server you connect through ``MCPToolset``, against
the same standard the bundled toolsets below are built to.

.. _toolset-defense-layers:

Defense layers
--------------

No single layer is sufficient on its own. They work together.

.. list-table::
   :header-rows: 1
   :widths: 20 40 40

   * - Layer
     - What it does
     - What it does NOT do
   * - **Airflow Connections**
     - Credentials are stored in Airflow's secret backend, never in Dag code.
       The LLM agent cannot see API keys or database passwords.
     - Does not prevent the agent from using the connection to access data
       the connection has access to.
   * - **Secret masking of tool output**
     - What a tool returns, and the error text handed to the model so it can correct a
       call, pass through Airflow's secret masker first. A connection password that shows
       up in a database error or a hook's return value reaches the model, the model
       provider and any trace as ``***``. Every agent this provider builds applies this
       to what each tool returns or raises while it runs, however the tool reaches the
       agent: ``toolsets``, ``agent_params``, or any capability, including your own.
       That covers ``AgentOperator``, the other LLM operators, an agent you build with
       ``PydanticAIHook.create_agent``, and one you build with ``Agent(...)`` and give
       ``MaskingCapability`` (see :doc:`frameworks/pydantic_ai`). The SQL, hook, object storage, HTTP,
       DataFusion, MCP, sandbox and managed-agent toolsets apply it wherever they run, including in a
       Pydantic AI agent you build yourself.
     - Masks only secrets Airflow has registered, such as connection passwords and
       sensitive connection extras. A credential that exists only in the data itself is
       not recognized. Not masked: prompts, model output, errors raised while validating
       a tool's arguments or the agent's output, what an output function (``ToolOutput``
       or a function ``output_type``) returns or raises, a result a capability returns
       in place of running the tool, tools the model provider runs itself (native ``WebSearch``,
       ``WebFetch`` or ``ImageGeneration``, and ``MCP(native=True)``), a framework's own
       tools, and MCP servers a framework connects to itself. Another capability can also
       see some results before they are masked: through a toolset wrapper, if it declares
       the innermost position, and, for a tool that a capability adds from its own
       ``get_wrapper_toolset``, through an innermost tool hook or the toolset wrapper of a
       capability listed before it (see
       :ref:`the capabilities guide <capabilities-secret-masking>`). In a
       sandbox, the model writes the commands, so it can print a secret in a form the
       masker does not recognize; masking there guards against accidents only.
   * - **ObjectStorageToolset: one read-only root**
     - The agent can list and read files under ``path`` and nothing else: it cannot write,
       and a path that is absolute, carries a scheme or climbs out with ``..`` is refused.
       On a local root, so is a symbolic link that leads out of it.
     - The check is on the path the model supplies. What the connection may read is the
       real limit, so scope its role or key to the prefix you pass as ``path``. On a
       filesystem that follows symlinks on the server side, such as SFTP, the path check
       cannot see where a link leads.
   * - **HttpToolset: one fixed GET endpoint**
     - The agent can call one ``GET`` endpoint on the host of the connection and fill in only
       the query parameters ``query_schema`` declares. Every limit in it (``enum``,
       ``pattern``, ranges) is enforced when the agent calls the tool, before the request is sent,
       and a keyword the toolset cannot enforce is refused when the Dag is parsed. The method, path, headers and request
       options are not the model's to set. Redirects are never followed, and the wait for the
       connection and for each read of the response is limited to 30 seconds unless you change
       ``timeout``.
     - The host and credentials come from the connection, so what that connection can reach is
       the real limit: scope its credentials. The response body goes to the model, and text
       from a server you do not control can try to instruct it. ``timeout`` is not a limit on
       the whole request: a server that keeps sending slowly can take longer. A header value the
       server echoes back is masked only when Airflow's secrets masker treats the header name
       as sensitive; keep credentials in the connection.
       See :ref:`howto/toolset:http:headers`.
   * - **HookToolset: explicit allow-list**
     - Only methods listed in ``allowed_methods`` are exposed as tools.
       Auto-discovery is not supported. Methods are validated at Dag parse
       time.
     - Restricts only the arguments named in ``pinned_arguments``, and only by parameter
       name; the agent chooses every other argument of an allowed method.
   * - **SQLToolset: read-only by default**
     - ``allow_writes=False`` (default) validates every SQL query through
       ``validate_sql()``: SELECT-family and read-only metadata
       (``DESCRIBE``/``SHOW``) statements pass; INSERT, UPDATE, DELETE, DROP,
       writes hidden behind ``EXPLAIN``, SQL comments (``/*+ ... */`` hints included)
       and Unicode-escaped identifiers or strings (``U&"..."``, ``U&'...'``) are
       rejected. Locking reads (``FOR UPDATE``, ``FOR SHARE``, T-SQL ``WITH (UPDLOCK)``
       and other locking table hints) are rejected too, and so are functions that read
       files or other servers, change state, take locks or sleep on the connection's
       engine (``pg_sleep``, ``set_config``, ``nextval`` on PostgreSQL; ``sleep``,
       ``load_file`` on MySQL; ``read_csv``, ``read_parquet``, ``FROM 'file.csv'``,
       ``SUMMARIZE 'file.csv'`` and a quoted table name that looks like a file path, URL
       or glob pattern on DuckDB; ``dbms_lock.sleep`` and the ``utl_http``/``utl_file``
       packages on Oracle). A function named in ``allowed_functions`` is let through
       this list, so ``allowed_functions=["read_parquet"]`` gives DuckDB its Parquet
       reads back with every other check still on. With ``allow_writes=True`` comments
       and Unicode escapes are rejected only when ``allowed_tables`` is set; without it
       the SQL is sent as written.
     - Does not prevent the agent from reading sensitive data that the
       database user has SELECT access to. Without ``allowed_tables`` the function
       check is a fixed list of names per engine, applied only when the engine is
       known and whatever schema qualifies the call (so a user function that shares a
       listed name is refused too); a function missing from it still runs. It is a
       second layer under a read-only database role, not a complete list. On DuckDB,
       ``FROM data.csv`` without quotes reads the file too and cannot be told from a
       table ``csv`` in schema ``data``: turn off file access with the hook's
       ``settings`` (``enable_external_access=false``) when the agent should only read
       tables.
       Setting ``allowed_tables`` adds a function check, but it rejects only functions
       sqlglot cannot type; typed syntax such as T-SQL ``NEXT VALUE FOR`` or Snowflake
       ``seq.nextval`` still passes. Use a least-privilege role and, where the database
       supports it, a read-only default for that role or session (for example
       ``ALTER ROLE <role> SET default_transaction_read_only = on`` on PostgreSQL).
       The toolset opens its own connection per call, so you cannot set a transaction
       from the Dag, and a read-only setting is defense in depth: it does not stop every
       side-effecting function.
   * - **DataFusionToolset: read-only by default**
     - ``allow_writes=False`` (default) validates every SQL query through
       ``validate_sql()`` and rejects CREATE TABLE, CREATE VIEW, INSERT
       INTO, other non-SELECT statements, and any query with a SQL comment or a
       Unicode-escaped identifier or string.
     - Does not prevent the agent from reading any registered data source.
   * - **SQLToolset: allowed_tables**
     - Restricts the agent to listed tables across ``list_tables``,
       ``get_schema``, ``query``, and ``check_query``. Queries are parsed and
       every referenced table (including via subqueries, CTEs, JOINs, and
       ``DESCRIBE``) is checked against the list before execution.
     - Rejects ``COPY`` and every function sqlglot cannot type (the channel for
       ``pg_read_file`` / ``query_to_xml`` / ``dblink``) unless named in
       ``allowed_functions``, and every table-valued function, including one under
       ``LATERAL``, even when named there (except for recognized column generators
       under ``LATERAL``). In read-only mode the per-engine function
       list above runs first and also lets through what ``allowed_functions`` names.
       Fail-closed, but only as exact as the SQL parser. Not a
       security boundary -- always pair it with least-privilege database grants. See
       :ref:`allowed-tables-enforcement` below.
   * - **SQLToolset: allowed_columns**
     - With ``allowed_tables``, narrows the agent to some columns of a listed table.
       ``get_schema`` shows only those columns, and ``query`` replaces each restricted table
       with a subquery of its allowed columns before running, so the database refuses any
       other column of that table. A query that cannot be rewritten that way is refused. See
       :ref:`allowed-columns-enforcement`.
     - Only as exact as the SQL parser, and columns are restricted by name. Not a security
       boundary -- the database's column privileges, views or masking policies are. Table
       comments and database error text are not filtered. Column lists are read once per
       toolset, so recreate it after a schema change.
   * - **SQLToolset: max_rows / max_result_bytes**
     - Bounds a query result by rows (default 50) and by serialized size
       (default 64 KiB), preventing the agent from pulling entire tables into
       context.
     - Does not limit the number of queries the agent can make, and each result
       stays in message history for the rest of the run. Rows past ``max_rows``
       are not read out of the cursor, but a client-buffering driver has already
       transferred them -- this bounds context, not database or network load.
   * - **MCPToolset: external server**
     - Connects the agent to tools exposed by an MCP server, authenticated
       through an Airflow connection.
     - Does **not** constrain what those tools do. An MCP server can expose
       shell, filesystem, or network access. Run only trusted servers and
       audit the tools they expose.
   * - **SandboxToolset: off-worker execution**
     - Runs the agent's commands and file operations in a disposable microVM,
       never in the worker process. Airflow injects nothing of its own; only
       what ``SandboxSpec`` names goes in, and egress is denied by default. A
       backend that cannot enforce a spec field raises rather than ignoring it.
       Commands are bounded by a timeout ceiling and per-stream output caps.
     - **Does not contain the agent.** The agent loop and every other toolset on
       the same agent still run in the worker with its credentials, so this does
       not stop an agent reaching connections through some other tool. It also
       does not sanitize what the code computes or returns. Custom images can
       carry secrets and a backend you add can expose its own identity. The
       ``sbx`` backend leaks orphaned microVMs if the worker is killed outright (SIGKILL), and its
       CPU allocation defaults to every host CPU; the Modal backend reclaims its
       sandboxes on a server-side timeout, and if you opt into
       ``egress_enforcement="sni"`` its hostname allowlist is enforced at the TLS
       layer, so a host that shares a TLS endpoint with a listed one can be reached.
   * - **pydantic-ai: tool call budget**
     - pydantic-ai's ``max_result_retries`` and ``model_settings`` control
       how many tool-call rounds the agent can make before stopping.
     - Requires explicit configuration; the default allows many rounds.

.. _allowed-tables-enforcement:

How ``allowed_tables`` is enforced
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

When ``allowed_tables`` is set it governs every tool, not just discovery:

- ``list_tables``, ``get_schema`` and, when a ``search_backend`` is set, ``search_tables``
  only reveal listed tables. With ``allowed_tables`` unset, ``search_tables`` results are not filtered,
  so a standalone backend indexed with a broader role than the agent's connection can leak
  table names and comments; see :ref:`the identity warning <sql-toolset-search-identity>`.
- ``query`` and ``check_query`` parse the SQL with `sqlglot
  <https://github.com/tobymao/sqlglot>`_ and reject it before execution if it
  references any table that is not on the list. Tables reached indirectly are
  caught too -- through subqueries, CTEs, JOINs, set operations (``UNION`` etc.),
  ``DESCRIBE``, catalog views such as ``information_schema``, and DML. CTE
  references are excluded by lexical scope, so a same-named CTE in another scope
  cannot hide a real table. A reference to a CTE's own name inside its definition is
  taken for the CTE only under ``WITH RECURSIVE`` in the last branch of a ``UNION`` or
  ``UNION ALL`` (not DuckDB's ``UNION BY NAME``); anywhere else it is checked as a
  table. The database/catalog is part of the match, so a cross-database reference like
  ``otherdb.public.orders`` is refused. Table names are compared ignoring ASCII case only, while a
  reference names a CTE only when spelled in the same case (see :ref:`sql-toolset-name-matching`).
- Constructs the list cannot describe are rejected outright while it is active:
  table-valued functions (``dblink``), ``TABLE('name')`` row sources, the ``TABLE <name>``
  shorthand, ``x IN <name>`` with a bare name, ``SHOW``, dynamic SQL (``EXEC``), ``COPY``
  (file/program I/O), and **comments and Unicode escapes** (``U&"..."``), even with
  ``allow_writes=True`` -- because parser-vs-engine differences hide in them (MySQL
  executes ``/*! ... */`` while sqlglot and other engines ignore it, and PostgreSQL
  decodes ``U&"n\0065xtval"`` to ``nextval`` while whether sqlglot does depends on its
  release and the dialect). With
  ``allow_writes=False`` these are rejected whether or not ``allowed_tables`` is set.
  While ``allowed_tables`` is set, anything after ``LATERAL`` or ``APPLY`` other than a
  subquery or a column generator such as ``UNNEST``, including a plain table, is rejected.
  After ``LATERAL``, ``split_to_table`` and ``strtok_split_to_table`` also count as column
  generators, but only on Snowflake, and ``stack`` only on Hive, Spark and Databricks; a
  sqlglot release that does not recognize one of them also needs it in
  ``allowed_functions``.
- **Any function sqlglot does not recognize is rejected (fail-closed).** A function
  whose string argument reaches data outside the table graph --
  ``pg_read_file('/etc/passwd')`` (a file), ``query_to_xml('SELECT * FROM other_table', ...)``
  (SQL over another table), a scalar ``dblink`` (a remote database) -- carries no table
  reference for the parser to catch. Rather than maintain a denylist of such functions
  (unbounded, engine-specific, and it would fail *open* on anything missed), the toolset
  rejects every function sqlglot cannot type. Ordinary builtins (``count``, ``lower``,
  ``sum``) are recognized and pass. A legitimate function sqlglot does not type
  (``json_build_object``, ``jsonb_agg``) or a project UDF is rejected until you list it
  in ``allowed_functions``:

  .. code-block:: python

      SQLToolset(
          db_conn_id="analytics_db",
          allowed_tables=["orders"],
          allowed_functions=["json_build_object"],  # opt in per function you trust
      )

  Listing a function only permits calling it on values. Used as a table source, in
  ``FROM`` or under ``LATERAL``, it is still refused, because the tables it reads cannot
  be checked against the list. The only exception is the dialect-specific generators
  above, and only under ``LATERAL``.

So ``SELECT * FROM secrets`` with ``allowed_tables=["orders"]`` is refused, and
the rejection is handed back to the agent so it can re-target an allowed table.

.. warning::

    This is a strong **application-level guardrail, not a security boundary.** The
    fail-closed function check raises the bar, but any query the engine parses
    differently from sqlglot is a residual gap, and ``allowed_functions`` is a trust
    decision you own. **Always** point the connection at a least-privilege database
    role -- that is the boundary that holds even when the parser cannot see through a
    function, and it is what actually keeps an agent (which may be under prompt
    injection) away from data and files you have not granted it:

    .. code-block:: sql

        -- Create a read-only role with access to specific tables only
        CREATE ROLE airflow_agent_reader;
        GRANT SELECT ON orders, customers TO airflow_agent_reader;
        -- Use this role's credentials in the Airflow connection

Defense in depth: the allow-list contains the agent's *intent* (and gives it a
correctable error), while the database role is the boundary that holds even if
the agent reaches data the parser cannot see. The connection should use a
database user with the minimum privileges required.

.. _allowed-columns-enforcement:

How ``allowed_columns`` is enforced
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

``allowed_columns`` narrows the tables on the ``allowed_tables`` list further, to some of
their columns. ``get_schema`` leaves the other columns out. Before ``query`` runs a statement,
each reference to a restricted table is replaced by a subquery of its allowed columns,
``FROM customers c`` becoming ``FROM (SELECT "id", "name" FROM customers) c``, and the rest of
the SQL runs as written. The database resolves every column itself, so a column that is not
allowed does not exist for the query and the database reports it as missing. The rewritten
SQL is parsed again, and a query in which a restricted table is not read through its subquery
is refused. ``check_query`` makes the same checks without running the query, so it does not
report a column that is not allowed.

A query that cannot be rewritten is refused before it runs: one that reaches a restricted
table when the connection's SQL dialect cannot be resolved, ``DESCRIBE`` of a restricted
table, ``PRAGMA`` and ``SHOW`` whatever they name, an ``INSERT``, ``UPDATE``, ``DELETE``,
``MERGE`` or ``CREATE TABLE ... AS`` that reaches a restricted table, a restricted table
with syntax attached to it (``TABLESAMPLE``, ``PIVOT``, ``ONLY``, a table hint, time
travel) or outside a plain ``FROM`` or ``JOIN`` item, a ``WITH RECURSIVE`` CTE named like a
restricted table that uses that name in its own definition, a reference to a CTE that sits
inside the definition of another CTE whose name differs from it only in case
(``WITH customers AS (...), Customers AS (SELECT * FROM customers)``), and ``IN <name>`` with a
bare name, on every dialect, whichever table it names.

Like ``allowed_tables``, this is an application-level guardrail and not a boundary: it
relies on the parser reading the query as the database does, so combine it with the
database's column-level ``GRANT``, views or masking policies. Columns are restricted by name:
a hidden column renamed to an allowed name, or the same data exposed by a view or another
allowed table, can be read. A function in ``allowed_functions`` that reads a whole table or
runs arbitrary SQL is beyond its reach. Table comments are not filtered. The column lists
are read once per toolset, so create a new toolset after a schema change. See
:ref:`sql-toolset-allowed-columns` for the configuration, what changes for the agent's
queries, and how column names are matched.

``HookToolset`` guidelines
^^^^^^^^^^^^^^^^^^^^^^^^^^

- List only the methods the agent needs. Never expose ``run()`` or
  ``get_connection()``: these give broad access. To let an agent call an HTTP endpoint, use
  :doc:`toolsets/http` instead of exposing ``HttpHook.run()``.
- Prefer read-only methods (``list_*``, ``get_*``, ``describe_*``).
- The agent controls arguments. If a method accepts a ``path`` parameter,
  the agent can pass any path the hook has access to, unless the Dag author pins it with
  ``pinned_arguments`` (see :doc:`toolsets/hook`).

.. code-block:: python

    # Good: expose only list and read
    HookToolset(
        s3_hook,
        allowed_methods=["list_keys", "read_key"],
        tool_prefix="s3",
    )

    # Bad: exposes delete and write operations
    HookToolset(
        s3_hook,
        allowed_methods=["list_keys", "read_key", "delete_object", "load_string"],
    )

Recommended configuration
^^^^^^^^^^^^^^^^^^^^^^^^^

**Read-only analytics** (the most common pattern):

.. code-block:: python

    SQLToolset(
        db_conn_id="analytics_readonly",  # Connection with SELECT-only grants
        allowed_tables=["orders", "customers"],  # Hide other tables from agent
        allow_writes=False,  # Default; validates SQL
        max_rows=50,  # Default; cap rows
        max_result_bytes=65536,  # Default; cap bytes. Lower it for wide tables
    )

**Agents that need to modify data** (use with caution):

.. code-block:: python

    SQLToolset(
        db_conn_id="app_db",
        allowed_tables=["user_preferences"],
        allow_writes=True,  # Disables SQL validation; agent can INSERT/UPDATE
        max_rows=100,
    )

.. _agent-security-checklist:

Production checklist
^^^^^^^^^^^^^^^^^^^^

Before deploying an agent task to production:

1. **Connection credentials**: Use Airflow's secret backend. Never hardcode
   API keys in Dag files.
2. **Database permissions**: Create a dedicated database user with minimum
   required grants. Don't reuse the admin connection.
3. **Tool allow-list**: Review ``allowed_methods`` / ``allowed_tables``. The
   agent can call any exposed tool with any arguments it does not pin.
4. **Read-only default**: Keep ``allow_writes=False`` unless the task
   specifically requires writes.
5. **Result limits**: Set ``max_rows`` and ``max_result_bytes`` appropriate to
   the use case. ``max_rows`` alone does not bound size -- on wide tables it is
   ``max_result_bytes`` that keeps a result from dominating the context window for
   the rest of the run.
6. **Model budget**: Configure pydantic-ai's ``model_settings`` (e.g.
   ``max_tokens``) and ``retries`` to bound cost and prevent runaway loops.
7. **System prompt**: Include safety instructions in ``system_prompt`` (e.g.
   "Only query tables related to the question. Never modify data.").
8. **Prompt injection**: Be cautious when the prompt includes untrusted data
   (user input, external API responses, upstream XCom). Consider sanitizing
   inputs before passing them to the agent. A tool that reads an untrusted
   source, a web page or a shared inbox for example, brings that text into the
   context too, so do not pair such a tool with sensitive data in the same run.
9. **Output handling**: The agent's answer is model output. Validate it with
   ``output_type`` where a shape is expected, and treat free text as untrusted
   before a downstream task acts on it, posts it, or writes it somewhere.
