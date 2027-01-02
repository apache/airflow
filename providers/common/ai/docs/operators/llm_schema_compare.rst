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

.. _howto/operator:llm_schema_compare:

Detect schema drift: ``LLMSchemaCompareOperator`` and ``@task.llm_schema_compare``
==================================================================================

Use :class:`~airflow.providers.common.ai.operators.llm_schema_compare.LLMSchemaCompareOperator`
to compare schemas across different database systems and detect drift using LLM reasoning.

The operator introspects schemas from multiple data sources and uses an LLM to identify
mismatches that would break data loading. The LLM handles complex cross-system type
mapping that simple equality checks miss (e.g., ``varchar(255)`` vs ``string``,
``timestamp`` vs ``timestamptz``).

The result is a structured :class:`~airflow.providers.common.ai.operators.llm_schema_compare.SchemaCompareResult`
containing a list of mismatches with severity levels, descriptions, and suggested actions.

.. seealso::
    :ref:`Connection configuration <howto/connection:pydanticai>`

Basic Usage
-----------

Provide ``db_conn_ids`` pointing to two or more database connections and
``table_names`` to compare. The operator introspects each table via
``DbApiHook.get_table_schema()`` and sends the schemas to the LLM:

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_llm_schema_compare.py
    :language: python
    :start-after: [START howto_operator_llm_schema_compare_basic]
    :end-before: [END howto_operator_llm_schema_compare_basic]

``db_conn_ids``, ``table_names`` and ``data_sources`` can be Jinja templates or an
upstream task's output. A list, tuple or set is counted when the task is created, even if its
items are templates, so the Dag import fails if the counts are already wrong, whatever the
templates and upstream outputs resolve to. A non-empty dict, a non-zero number, ``True`` or a
single ``DataSourceConfig`` written in place of a list also fails the Dag import (for
``table_names``, when ``db_conn_ids`` is a non-empty list, tuple or set). A value written as
``None``, ``0``, ``False`` or an empty container means the argument is not given. An argument that
is itself a template or an upstream output is counted when the task runs, after rendering. When
the task runs, the type of every argument in use and of each ``data_sources`` item is checked.
A Jinja template renders a list only with
``render_template_as_native_obj=True``, set on the Dag, or on the task from Airflow 3.2; a
string value fails the task. So does ``data_sources`` or ``db_conn_ids`` rendering to
``None``: an upstream task with no sources to add must return ``[]``. A mapped task is
different: ``None`` or another empty value passed through ``.expand()`` counts as omitting the
argument, so the task compares only the remaining sources, and fails if there are fewer than two.
A mapped task is created when it runs, so these checks fail that task instead of the Dag import.
``table_names`` is ignored when there are no ``db_conn_ids``. Fields inside a
``DataSourceConfig`` are not rendered; template the whole list instead.

Basic context strategy
----------------------

By default the schema context sent to the model includes primary keys, foreign keys and
indexes alongside the columns (``context_strategy="full"``). Set
``context_strategy="basic"`` to send column names and types only, which shortens the
prompt for tables with many indexes and constraints, or when the comparison is about
columns alone:

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_llm_schema_compare.py
    :language: python
    :start-after: [START howto_operator_llm_schema_compare_basic_context]
    :end-before: [END howto_operator_llm_schema_compare_basic_context]

With Object Storage or a Database Table
---------------------------------------

.. note::

    A source whose connection is not a ``DbApiHook`` runs on the DataFusion
    engine of ``common.sql``, which pins ``datafusion`` below 52 because the DataFusion
    52 crate is not supported with ``iceberg-core``.

Use ``data_sources`` with
:class:`~airflow.providers.common.sql.config.DataSourceConfig` to include
object-storage sources (S3, GCS, Azure Blob Storage, Parquet, CSV, Iceberg, etc.) in the comparison.
These can be freely combined with ``db_conn_ids``. Whether an entry is
introspected via ``DbApiHook`` or DataFusion depends on what its ``conn_id``
resolves to, not on its ``uri``/``format`` fields: a ``DataSourceConfig``
with neither ``uri`` nor ``format`` set only works when ``conn_id`` resolves
to a ``DbApiHook``:

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_llm_schema_compare.py
    :language: python
    :start-after: [START howto_operator_llm_schema_compare_datasource]
    :end-before: [END howto_operator_llm_schema_compare_datasource]

Customizing the System Prompt
-----------------------------

The operator ships with a ``DEFAULT_SYSTEM_PROMPT`` that teaches the LLM about
cross-system type equivalences (e.g., ``varchar`` vs ``string``, ``bigint`` vs
``int64``) and severity-level definitions (``critical``, ``warning``, ``info``).

When you pass a custom ``system_prompt``, it **replaces** the default entirely.
If you want to **keep** the built-in rules and add any specific instructions
on top, concatenate them:

.. code-block:: python

    from airflow.providers.common.ai.operators.llm_schema_compare import (
        DEFAULT_SYSTEM_PROMPT,
        LLMSchemaCompareOperator,
    )

    LLMSchemaCompareOperator(
        task_id="compare_with_custom_rules",
        prompt="Compare schemas and flag breaking changes",
        llm_conn_id="pydanticai_default",
        db_conn_ids=["postgres_source", "snowflake_target"],
        table_names=["customers"],
        system_prompt=DEFAULT_SYSTEM_PROMPT
        + ("Project-specific rules:\n" "- Snowflake VARIANT columns are compatible with PostgreSQL jsonb.\n"),
    )

TaskFlow Decorator
------------------

The ``@task.llm_schema_compare`` decorator lets you write a function that returns
the prompt. The decorator handles schema introspection, LLM comparison, and
structured output:

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_llm_schema_compare.py
    :language: python
    :start-after: [START howto_decorator_llm_schema_compare]
    :end-before: [END howto_decorator_llm_schema_compare]

The callable may also return a non-empty ``Sequence[UserContent]`` for
multimodal inputs -- see
:ref:`@task.agent multimodal prompts <howto/operator:agent-multimodal>`.

Human-in-the-Loop Approval
--------------------------

Set ``require_approval=True`` to pause the task after the comparison and wait
for a human reviewer to approve the result before it is returned. The review
body shows the compatibility verdict, a mismatch severity summary, and the
full result JSON. Rejecting the review, or letting ``approval_timeout``
expire with the default ``on_approval_timeout="fail"``, fails the task:

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_llm_schema_compare.py
    :language: python
    :start-after: [START howto_operator_llm_schema_compare_approval]
    :end-before: [END howto_operator_llm_schema_compare_approval]

``approval_timeout``, ``on_approval_timeout``, ``allow_modifications``,
``approval_notifiers``, ``approval_assigned_users``, and the rest of the approval
behaviour are inherited from
:ref:`LLMOperator <howto/operator:llm>`.
``decision_policy`` is not supported here: the operator runs its own ``execute`` without the
confidence gate and rejects a policy with a bar at construction.

Conditional ETL Based on Schema Compatibility
----------------------------------------------

The operator returns a dict with a ``compatible`` boolean. Use it with
``@task.branch`` to gate downstream ETL on schema compatibility:

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_llm_schema_compare.py
    :language: python
    :start-after: [START howto_operator_llm_schema_compare_conditional]
    :end-before: [END howto_operator_llm_schema_compare_conditional]

Structured Output
-----------------

The operator always returns a dict (serialized from
:class:`~airflow.providers.common.ai.operators.llm_schema_compare.SchemaCompareResult`)
with these fields:

- ``compatible`` (bool): ``False`` if any critical mismatches exist.
- ``mismatches`` (list): Each mismatch contains:

  - ``source`` / ``target``: The data source labels.
  - ``column``: Column where the mismatch was detected.
  - ``source_type`` / ``target_type``: The data types in each system.
  - ``severity``: ``"critical"``, ``"warning"``, or ``"info"``.
  - ``description``: Human-readable explanation.
  - ``suggested_action``: Recommended resolution.
  - ``migration_query``: Suggested migration SQL.

- ``summary`` (str): High-level summary of the comparison.

Parameters
----------

- ``prompt``: Instructions for the LLM on what to compare and flag.
- ``llm_conn_id``: Airflow connection ID for the LLM provider.
- ``model_id``: Model identifier (e.g. ``"openai:gpt-6.1-sol"``). Overrides the
  connection's extra field.
- ``system_prompt``: Instructions included in the LLM system prompt. Defaults to
  ``DEFAULT_SYSTEM_PROMPT`` which contains cross-system type equivalences and
  severity definitions. Passing a value **replaces** the default, so concatenate
  with ``DEFAULT_SYSTEM_PROMPT`` to extend it (see
  :ref:`Customizing the System Prompt <howto/operator:llm_schema_compare>` above).
- ``model_settings``: Pydantic AI ``ModelSettings`` for the model call, such as
  ``temperature`` or ``max_tokens``. Supports Jinja templating.
- ``output_retries``: How many times the model is asked again when its output fails
  validation. Default ``None`` (Pydantic AI's default).
- ``usage_limits``: Optional pydantic-ai ``UsageLimits`` (or a templated ``dict`` of
  the same fields) enforced on the run; the task fails when a budget is exceeded.
  Default ``None``. See :ref:`Usage Limits <howto/operator:llm_usage_limits>`.
- ``db_conn_ids``: List of database connection IDs to compare. Each must resolve
  to a ``DbApiHook``.
- ``table_names``: Tables to introspect from each ``db_conn_id``.
- ``data_sources``: List of ``DataSourceConfig`` objects for object-storage
  or catalog-managed sources. An entry with neither ``uri`` nor ``format``
  set works only if its ``conn_id`` resolves to a ``DbApiHook``.
- ``context_strategy``: ``"full"`` (default) sends column names and types plus primary
  keys, foreign keys and indexes; ``"basic"`` sends column names and types only.
- ``require_approval``: If ``True``, the task pauses after the comparison and
  waits for human review before returning the result.  Default ``False``.
- ``approval_timeout``: Maximum time to wait for a review (``timedelta``).  ``None``
  means wait indefinitely.  Default ``None``.
- ``on_approval_timeout``: Outcome when ``approval_timeout`` expires without a
  review: ``"fail"`` (default), ``"approve"``, or ``"reject"``.  Requires
  ``require_approval=True`` and a positive ``approval_timeout``.
- ``allow_modifications``: If ``True``, the reviewer can edit the result JSON
  before approving.  An edit that is not a valid result fails the task with
  ``ReviewedOutputValidationError``.  Default ``False``.
- ``approval_notifiers``: Notifier, or list of notifiers, called once the review
  is open.  Default ``None``.
- ``approval_assigned_users``: Users allowed to answer the review.  ``None``
  (default) lets any user with the permission respond.  Needs Airflow 3.1+.

Logging
-------

After each LLM call, the operator logs a summary with model name, token usage,
and request count at INFO level. See :ref:`AgentOperator logging <howto/operator:agent>`
for details on the log format.

Like :doc:`llm`, the operator also pushes ``usage``, ``run_id`` and the model name to
XCom, on a failed run too. See :doc:`../observability`.
