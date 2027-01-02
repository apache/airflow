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

.. _asset_definitions:

Asset Definitions
=================

.. versionadded:: 2.4

.. versionchanged:: 3.0

  The concept was previously called "Dataset".

What is an "Asset"?
--------------------

An Airflow asset is a logical grouping of data. Upstream producer tasks can update assets, and asset updates contribute to scheduling downstream consumer Dags.

`Uniform Resource Identifiers (URI) <https://en.wikipedia.org/wiki/Uniform_Resource_Identifier>`_ define assets:

.. code-block:: python

    from airflow.sdk import Asset

    example_asset = Asset("s3://asset-bucket/example.csv")

Airflow makes no assumptions about the content or location of the data represented by the URI, and treats the URI like a string. This means that Airflow treats any regular expressions, like ``input_\d+.csv``, or file glob patterns, such as ``input_2022*.csv``, as an attempt to create multiple assets from one declaration, and they will not work.

You must create assets with a valid URI. Airflow core and providers define various URI schemes that you can use, such as ``file`` (core), ``postgres`` (by the Postgres provider), and ``s3`` (by the Amazon provider). Third-party providers and plugins might also provide their own schemes. These pre-defined schemes have individual semantics that are expected to be followed. You can use the optional name argument to provide a more human-readable identifier to the asset.

.. code-block:: python

    from airflow.sdk import Asset

    example_asset = Asset(uri="s3://asset-bucket/example.csv", name="bucket-1")

What is valid URI?
------------------

Technically, the URI must conform to the valid character set in RFC 3986, which is basically ASCII alphanumeric characters, plus ``%``,  ``-``, ``_``, ``.``, and ``~``. To identify a resource that cannot be represented by URI-safe characters, encode the resource name with `percent-encoding <https://en.wikipedia.org/wiki/Percent-encoding>`_.

The URI is also case sensitive, so ``s3://example/asset`` and ``s3://Example/asset`` are considered different. Note that the *host* part of the URI is also case sensitive, which differs from RFC 3986.

For pre-defined schemes (e.g., ``file``, ``postgres``, and ``s3``), you must provide a meaningful URI. If you can't provide one, use another scheme altogether that doesn't have the semantic restrictions. Airflow will never require a semantic for user-defined URI schemes  (with a prefix x-), so that can be a good alternative. If you have a URI that can only be obtained later (e.g., during task execution), consider using ``AssetAlias`` instead and update the URI later.

.. code-block:: python

    # invalid asset:
    must_contain_bucket_name = Asset("s3://")

Do not use the ``airflow`` scheme, which is reserved for Airflow's internals.

Airflow always prefers using lowercase in schemes, and case sensitivity is needed in the host part of the URI to correctly distinguish between resources.

.. code-block:: python

    # invalid assets:
    reserved = Asset("airflow://example_asset")
    not_ascii = Asset("èxample_datašet")

If you want to define assets with a scheme that doesn't include additional semantic constraints, use a scheme with the prefix ``x-``. Airflow skips any semantic validation on URIs with these schemes.

.. code-block:: python

    # valid asset, treated as a plain string
    my_ds = Asset("x-my-thing://foobarbaz")

The identifier does not have to be absolute; it can be a scheme-less, relative URI, or even just a simple path or string:

.. code-block:: python

    # valid assets:
    schemeless = Asset("//example/asset")
    csv_file = Asset("example_asset")

Non-absolute identifiers are considered plain strings that do not carry any semantic meanings to Airflow.

Describing an asset
-------------------

.. versionadded:: 3.5.0

Give an asset a ``description`` to say what it holds. The asset page in the UI has a button that opens it, rendered as Markdown, and the REST API returns it, so someone who finds the asset in the list can tell what it is without opening the Dag that produces it.

.. code-block:: python

    orders = Asset(
        "s3://warehouse/orders.parquet",
        description="One row per order, refreshed hourly from the orders service.",
    )

On an ``@asset`` function, ``description`` describes both the asset and the Dag created for it:

.. code-block:: python

    @asset(schedule="@hourly", description="One row per order, refreshed hourly from the orders service.")
    def orders():
        """Write the orders file..."""

With ``@asset.multi``, ``description`` describes only the Dag, and each outlet carries its own.

Only a description written on an asset in a Dag file is stored. An asset that a task adds at runtime through an ``AssetAlias`` is stored without one.

A task can read the stored description from an asset it looks up, such as ``self.description`` in an ``@asset`` function, and from the asset of an event in ``inlet_events``. The assets in ``triggering_asset_events`` do not carry it.

Like ``extra``, the description does **NOT** affect the identity of an asset, so a Dag that only consumes the asset can name it without repeating the description:

.. code-block:: python

    @dag(schedule=[Asset("s3://warehouse/orders.parquet")])
    def orders_report(): ...

A definition without a description leaves the stored one as it is. For the same reason, removing ``description`` from every definition does not remove it from the asset; set ``description=""`` to clear it. If definitions of the same asset carry different descriptions, only one of them is stored, and it is not guaranteed which.

Extra information on assets
----------------------------

If needed, you can include an additional dictionary in an asset using the ``extra`` parameter:

.. code-block:: python

    example_asset = Asset(
        "s3://asset/example.csv",
        extra={"team": "trainees"},
    )

This allows you to provide custom metadata about the asset, such as ownership information or the purpose of the file. The ``extra`` field does **NOT** affect the identity of an asset.
Thus, maintaining the uniqueness of the ``extra`` value is the user's responsibility. It is suggested to have only one single set of ``extra`` value per asset.

For example, in the following snippet, only one of the ``extra`` dictionaries will ultimately be stored, but it is not guaranteed which one will be stored.

.. code-block:: python

     Asset("s3://asset/example.csv", extra={"d": "e"})
     Asset("s3://asset/example.csv", extra={"f": "g"})

This behavior also applies to dynamically generated assets created through ``AssetAlias``.
In the example below, the final stored ``extra`` value is not guaranteed and it might vary based on Dag processor settings.

.. code-block:: python

    from airflow.sdk import AssetAlias


    @dag(schedule=None)
    def my_dag_1():

        @task(outlets=[AssetAlias("my-task-outputs")])
        def my_task_with_outlet_events(*, outlet_events):
            outlet_events[AssetAlias("my-task-outputs")].add(
                # Asset extra set as {"from": "asset alias"}
                Asset("s3://bucket/my-task", extra={"from": "asset alias"})
            )

        my_task_with_outlet_events()


    # Asset extra set as {"key": "value"}
    @dag(schedule=Asset("s3://bucket/my-task", extra={"key": "value"}))
    def my_dag_2(): ...


    my_dag_1()
    my_dag_2()

    # It's not guaranteed which extra will be the one stored

Security Warnings
----------------------------

1. **Secure naming of asset URIs:** Asset URIs and values in the ``extra`` field are stored in cleartext in Airflow's metadata database. These fields are **not encrypted**. **DO NOT** store sensitive information, especially credentials, in either the asset URI or the ``extra`` dictionary.

2. **Security Implication of Asset Creation**: In Airflow's security model, granting the ``can_create`` permission on Assets is effectively equivalent to granting "trigger" permissions on all downstream Dags that depend on those assets. Because Airflow uses an "implicit trust" model for data-aware scheduling, any user who can create an Asset Event (via the API or a task) can trigger any Dag scheduled on that asset, even if the user does not have permission to view or edit the downstream Dags. Exercise caution when granting ``can_create`` on Assets in multi-tenant environments, as it allows users to influence workflows outside their direct scope.


Creating a task to emit asset events
------------------------------------

Once an asset is defined, tasks can be created to emit events against it by specifying ``outlets``:

.. code-block:: python

    from airflow.sdk import DAG, Asset
    from airflow.providers.standard.operators.python import PythonOperator

    example_asset = Asset(name="example_asset", uri="s3://asset-bucket/example.csv")


    def _write_example_asset():
        """Write data to example_asset..."""


    with DAG(dag_id="example_asset", schedule="@daily"):
        PythonOperator(task_id="example_asset", outlets=[example_asset], python_callable=_write_example_asset)

This is quite a lot of boilerplate. Airflow provides a shorthand for this simple but most common case of *creating a Dag with one single task that emits events of one asset*. The code block below is exactly equivalent to the one above:

.. code-block:: python

    from airflow.sdk import asset


    @asset(uri="s3://asset-bucket/example.csv", schedule="@daily")
    def example_asset():
        """Write data to example_asset..."""

Declaring an ``@asset`` automatically creates:

* An ``Asset`` with *name* set to the function name.
* A ``DAG`` with *dag_id* set to the function name.
* A task inside the ``DAG`` with *task_id* set to the function name, and *outlet* to the created ``Asset``.

The parameter names ``self``, ``context``, and ``outlet_events`` are **reserved** in an ``@asset`` function: they are populated by Airflow at runtime (with the asset itself, the execution context, and the outlet event accessor respectively) and are never treated as inlet asset references.

Attaching extra information to an emitting asset event
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

.. versionadded:: 2.10.0

A task with an asset outlet can optionally attach extra information before it emits an asset event. This is different
from `Extra information on assets`_. Extra information on an asset statically describes the entity pointed to by the asset URI; extra information on the *asset event* instead should be used to annotate the triggering data change, such as how many rows in the database are changed by the update, or the date range covered by it.

The easiest way to attach extra information to the asset event is by ``yield``-ing a ``Metadata`` object from a task:

.. code-block:: python

    from airflow.sdk import Metadata, asset


    @asset(uri="s3://asset/example.csv", schedule=None)
    def example_s3(self):  # 'self' here refers to the current asset.
        df = ...  # Get a Pandas DataFrame to write.
        # Write df to asset...
        yield Metadata(self, {"row_count": len(df)})

Airflow automatically collects all yielded metadata, and populates asset events with extra information for corresponding metadata objects.

This can also be done in classic operators. The best way is to subclass the operator and override ``execute``. Alternatively, extras can also be added in a task's ``pre_execute`` or ``post_execute`` hook. If you choose to use hooks, however, remember that they are not rerun when a task is retried, and may cause the extra information to not match actual data in certain scenarios.

Another way to achieve the same is by accessing ``outlet_events`` in a task's execution context directly:

.. code-block:: python

    @asset(schedule=None)
    def write_to_s3(self, context):
        context["outlet_events"][self].extra = {"row_count": len(df)}

There's minimal magic here---Airflow simply writes the yielded values to the exact same accessor. This also works in classic operators, including ``execute``, ``pre_execute``, and ``post_execute``.

.. note:: Asset event extra information can only contain JSON-serializable values (list and dict nesting is possible). This is due to the value being stored in the database.

.. _fetching_information_from_previously_emitted_asset_events:

Fetching information from previously emitted asset events
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

.. versionadded:: 2.10.0

Events of an asset defined in a task's ``outlets``, as described in the previous section, can be read by a task that declares the same asset in its ``inlets``. An asset event entry contains ``extra`` (see previous section for details), ``timestamp`` indicating when the event was emitted from a task, and ``source_task_instance`` linking the event back to its source.

Inlet asset events can be read with the ``inlet_events`` accessor in the execution context. Continuing from the ``write_to_s3`` asset in the previous section:

.. code-block:: python

    @asset(schedule=None)
    def post_process_s3_file(context, write_to_s3):  # Declaring an inlet to write_to_s3.
        events = context["inlet_events"][write_to_s3]
        last_row_count = events[-1].extra["row_count"]

Each value in the ``inlet_events`` mapping is a sequence-like object that orders past events of a given asset by ``timestamp``, earliest to latest. It supports most of Python's list interface, so you can use ``[-1]`` to access the last event, ``[-2:]`` for the last two, etc. The accessor is lazy and only hits the database when you access items inside it.

The accessor also supports chaining methods to filter events before fetching them. For example, to retrieve only events matching a specific partition key regular expression:

.. code-block:: python

    @task(inlets=[regional_sales])
    def process_us_sales(*, inlet_events):
        us_events = inlet_events[regional_sales].partition_key_regexp_pattern(r"^us\|")
        for event in us_events:
            print(event.extra, event.partition_key)

For an exact partition key match, use ``.partition_key(value)`` instead. Regexp filtering is opt-in: it is enabled only by setting :ref:`[api] regexp_query_timeout <config:api__regexp_query_timeout>` to a positive number of seconds, which also bounds the query runtime; see the config for the security trade-off.

You can also filter events by their ``extra`` key-value pairs:

.. code-block:: python

    @task(inlets=[regional_sales])
    def process_high_priority(*, inlet_events):
        events = inlet_events[regional_sales].extra("region", "us").extra("env", "prod")
        for event in events:
            print(event.extra)

The ``.extra(key, value)`` method can be chained multiple times; all conditions
are combined with AND logic. Other chaining methods include
``.after(timestamp)``, ``.before(timestamp)``, ``.ascending()``, and
``.limit(n)``. The timestamp passed to ``.after()`` and ``.before()`` can be an
ISO 8601 string, or a :class:`~datetime.datetime` object. It must include
timezone information in either case.

The REST API also supports filtering asset events by extra key-value pairs using the ``extra`` query parameter (repeat for multiple conditions):

.. code-block:: bash

    curl "http://<airflow-host>/api/v2/assets/events?extra=region%3Dus&extra=env%3Dprod"

Each ``extra`` value uses ``key=value`` format. Multiple entries are combined with AND logic.

Dependency between ``@asset``, ``@task``, and classic operators
---------------------------------------------------------------

Since an ``@asset`` is simply a wrapper around a Dag with a task and an asset, it is quite easy to read from an ``@asset`` in a ``@task`` or a classic operator. For example, the above ``post_process_s3_file`` can also be written as a task (inside a Dag, omitted here for brevity):

.. code-block:: python

    @task(inlets=[write_to_s3])
    def post_process_s3_file(*, inlet_events):
        events = inlet_events[example_s3_asset]
        last_row_count = events[-1].extra["row_count"]


    post_process_s3_file()

The other way around also applies:

.. code-block:: python

    example_asset = Asset("example_asset")


    @task(outlets=[example_asset])
    def emit_example_asset():
        """Write to example_asset..."""


    @asset(schedule=None)
    def process_example_asset(example_asset):
        """Process inlet example_asset..."""

In addition, ``@asset`` can be used with ``@task`` to customize the task that generates the asset,
utilizing the modern TaskFlow approach described in :doc:`/tutorial/taskflow`.

This combination allows you to set initial arguments for the task and to use various operators, such as the ``BashOperator``:

.. code-block:: python

    @asset(schedule=None)
    @task.bash(retries=3)
    def example_asset():
        """Write to example_asset, from a Bash task with 3 retries..."""
        return "echo 'run'"

Output to multiple assets in one task
-------------------------------------

It is possible for a task to emit events for multiple assets. This is generally discouraged, but needed in certain situations, such as when you need to split a data source into several. This is straightforward with tasks since ``outlets`` is plural by design:

.. code-block:: python

    from airflow.sdk import DAG, Asset, task

    input_asset = Asset("input_asset")
    out_asset_1 = Asset("out_asset_1")
    out_asset_2 = Asset("out_asset_2")

    with DAG(dag_id="process_input", schedule=None):

        @task(inlets=[input_asset], outlets=[out_asset_1, out_asset_2])
        def process_input():
            """Split input into two."""

The shorthand for this is ``@asset.multi``:

.. code-block:: python

    from airflow.sdk import Asset, asset

    input_asset = Asset("input_asset")
    out_asset_1 = Asset("out_asset_1")
    out_asset_2 = Asset("out_asset_2")


    @asset.multi(schedule=None, outlets=[out_asset_1, out_asset_2])
    def process_input(input_asset):
        """Split input into two."""


Dynamic data events emitting and asset creation through AssetAlias
-----------------------------------------------------------------------
Use ``AssetAlias`` when a task must declare an asset dependency before the Asset's fixed attributes
(like URI or name) are available. The alias is listed in ``outlets`` as a stable name, and the task
resolves it at runtime by adding one or more concrete ``Asset`` objects through ``outlet_events`` or
yielded ``Metadata``. Downstream Dags can depend on the alias, and Airflow triggers them when events
are emitted for the resolved assets.

How to use AssetAlias
~~~~~~~~~~~~~~~~~~~~~~~

``AssetAlias`` has one single argument ``name`` that uniquely identifies the alias. The task must
first declare the alias as an outlet, and then use ``outlet_events`` or yield ``Metadata`` during
execution to associate the alias with the concrete assets it produced.

The following example creates an asset event against the S3 URI ``f"s3://bucket/my-task"``  with optional extra information ``extra``. If the asset does not exist, Airflow will dynamically create it and log a warning message, unless it :ref:`conflicts with an asset that a Dag references <asset_alias_conflicts>`.

**Emit an asset event during task execution through outlet_events**

.. code-block:: python

    from airflow.sdk import AssetAlias


    @task(outlets=[AssetAlias("my-task-outputs")])
    def my_task_with_outlet_events(*, outlet_events):
        outlet_events[AssetAlias("my-task-outputs")].add(Asset("s3://bucket/my-task"), extra={"k": "v"})


**Emit an asset event during task execution through yielding Metadata**

.. code-block:: python

    from airflow.sdk import Metadata


    @task(outlets=[AssetAlias("my-task-outputs")])
    def my_task_with_metadata():
        s3_asset = Asset("s3://bucket/my-task")
        yield Metadata(s3_asset, extra={"k": "v"}, alias=AssetAlias("my-task-outputs"))

Only one asset event is emitted for an added asset, even if it is added to the alias multiple times, or added to multiple aliases. However, if different ``extra`` values are passed, it can emit multiple asset events. In the following example, two asset events will be emitted.

.. code-block:: python

    from airflow.sdk import AssetAlias


    @task(
        outlets=[
            AssetAlias("my-task-outputs-1"),
            AssetAlias("my-task-outputs-2"),
            AssetAlias("my-task-outputs-3"),
        ]
    )
    def my_task_with_outlet_events(*, outlet_events):
        outlet_events[AssetAlias("my-task-outputs-1")].add(Asset("s3://bucket/my-task"), extra={"k": "v"})
        # This line won't emit an additional asset event as the asset and extra are the same as the previous line.
        outlet_events[AssetAlias("my-task-outputs-2")].add(Asset("s3://bucket/my-task"), extra={"k": "v"})
        # This line will emit an additional asset event as the extra is different.
        outlet_events[AssetAlias("my-task-outputs-3")].add(Asset("s3://bucket/my-task"), extra={"k2": "v2"})

.. _asset_alias_conflicts:

Conflicts with assets that Dags reference
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Active assets must have a unique name and a unique URI. Airflow skips an asset added through an alias if it has the same name as another active asset but a different URI, or the same URI but a different name, and a Dag references that other asset in its schedule or in a task's inlets or outlets. References from a paused Dag count, but references from a stale Dag do not, for example a Dag that was removed or whose file fails to import. An asset that is known only through aliases or ``Asset.ref`` does not cause a conflict, so a task can add an asset with the same name and a new URI on every run.

A single string, as in ``Asset("s3://bucket/orders")``, is used as both the name and the URI. The following two assets therefore conflict, because they have the same URI but different names:

.. code-block:: python

    from airflow.sdk import DAG, Asset, AssetAlias, task


    @task(outlets=[AssetAlias("my-task-outputs")])
    def produce_orders(*, outlet_events):
        # The name and the URI are both "s3://bucket/orders"
        outlet_events[AssetAlias("my-task-outputs")].add(Asset("s3://bucket/orders"))


    # The name is "orders" and the URI is "s3://bucket/orders"
    with DAG(dag_id="consume_orders", schedule=Asset(name="orders", uri="s3://bucket/orders")):
        ...

To fix this, use the same name and URI in both places. If the two are meant to be different assets, give the asset added through the alias a name and URI that no other asset uses; it then does not trigger ``consume_orders``.

When an asset is skipped, the task still succeeds, but Airflow does not create the asset or record an event for it, so it does not trigger Dags scheduled on the alias. The reason is not in the task log. To see it, open the task instance in the UI and select the **Audit Log** tab, or check the API server log. The audit log event is named ``alias asset event skipped``, which you can filter on. With the default roles of the FAB auth manager, only Admin can read audit logs, so you might see the tab but not the entry. In that case, ask an administrator to look it up.

Fetching information from previously emitted asset events through resolved asset aliases
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

As mentioned in :ref:`Fetching information from previously emitted asset events<fetching_information_from_previously_emitted_asset_events>`, inlet asset events can be read with the ``inlet_events`` accessor in the execution context, and you can also use asset aliases to access the asset events triggered by them.

.. code-block:: python

    with DAG(dag_id="asset-alias-producer"):

        @task(outlets=[AssetAlias("example-alias")])
        def produce_asset_events(*, outlet_events):
            outlet_events[AssetAlias("example-alias")].add(Asset("s3://bucket/my-task"), extra={"row_count": 1})


    with DAG(dag_id="asset-alias-consumer", schedule=None):

        @task(inlets=[AssetAlias("example-alias")])
        def consume_asset_alias_events(*, inlet_events):
            events = inlet_events[AssetAlias("example-alias")]
            last_row_count = events[-1].extra["row_count"]

Cross-team asset event filtering with ``producer_teams``
--------------------------------------------------------

.. versionadded:: 3.3.0

When :doc:`Multi-Team mode </core-concepts/multi-team>` is enabled, asset events are filtered by team
membership. By default, a consuming Dag only receives asset events produced by Dags within the same team
or by global (teamless) Dags. This prevents unintended cross-team triggers.

To configure cross-team access, use the ``access_control`` parameter on the ``Asset`` definition with an
``AssetAccessControl`` instance:

.. code-block:: python

    from airflow.sdk import Asset, AssetAccessControl

    shared_data = Asset(
        name="my_data",
        uri="s3://bucket/shared/data.csv",
        access_control=AssetAccessControl(
            producer_teams=["team_analytics", "team_ml"],
        ),
    )

In this example, asset events produced by Dags belonging to ``team_analytics`` or ``team_ml`` will be
accepted by any consuming Dag that schedules on ``shared_data``, in addition to events from the consuming
Dag's own team.

``AssetAccessControl`` parameters
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

The ``AssetAccessControl`` class accepts the following parameters:

- **producer_teams** (``list[str]``, default ``[]``): List of team names allowed to produce events
  consumed by this asset's consumers, in addition to the consumer's own team.
- **consumer_teams** (``list[str] | None``, default ``None``): List of team names allowed to consume
  events produced by this asset's producers. See
  :ref:`Cross-team asset event filtering with consumer_teams <asset_consumer_teams>`.
- **allow_global** (``bool``, default ``True``): Whether teamless (global) Dags can participate in
  cross-team event delivery. See :doc:`/core-concepts/multi-team` for the full semantics on both
  consumer-side and producer-side assets.

Blocking global producers
~~~~~~~~~~~~~~~~~~~~~~~~~

By default, global (teamless) Dags can trigger any consumer. In strict team isolation scenarios, you
may want to block teamless producers:

.. code-block:: python

    from airflow.sdk import Asset, AssetAccessControl

    strict_data = Asset(
        name="strict_data",
        uri="s3://bucket/strict/data.csv",
        access_control=AssetAccessControl(
            producer_teams=["team_analytics"],
            allow_global=False,
        ),
    )

With ``allow_global=False``, only Dags belonging to the consumer's own team or to ``team_analytics`` can
trigger consumers of ``strict_data``. Teamless Dag producers are blocked.

.. note::

   The ``allow_global`` flag only affects Dag producers. Teamless API users are always restricted to
   triggering teamless consumers only, regardless of this setting.

Default behavior
~~~~~~~~~~~~~~~~

When ``access_control`` is not specified, a default ``AssetAccessControl()`` is used (empty
``producer_teams``, ``consumer_teams=None``, and ``allow_global=True``). See
:doc:`/core-concepts/multi-team` for the complete behavioral rules table. In summary, the rules
depend on whether the producer and consumer have a team association:

- **Both have the same team**: The event is always delivered.
- **Producer has a team, consumer has a different team**: The event is blocked (unless the
  producer's team is in the asset's ``producer_teams``).
- **Producer has no team (global Dag)**: The event is delivered to all consumers whose asset has
  ``allow_global=True`` (the default). Global Dags act as shared infrastructure that any team can
  depend on.
- **Consumer has no team (global Dag)**: The consumer accepts events from any source,
  regardless of the producer's team. Teamless consumers act as shared infrastructure that any
  team can feed into.
- **Neither has a team**: The event is delivered (both are global).

When Multi-Team mode is disabled, ``access_control`` is ignored and all asset events are delivered to all
consuming Dags, preserving backward compatibility.

.. _asset-partitions:

Asset partitions
----------------

.. versionadded:: 3.2.0

Asset events can include a ``partition_key`` to make it *partitioned*. This lets you model
the same asset at partition granularity (for example, ``2026-03-10T09:00:00`` for an
hourly partition).

To produce partitioned events on a schedule, use
``CronPartitionTimetable`` in the producer Dag (or ``@asset``). This timetable
creates asset events with a partition key on each run.

.. code-block:: python

    from airflow.sdk import CronPartitionTimetable, asset


    @asset(
        uri="file://incoming/player-stats/team_b.csv",
        schedule=CronPartitionTimetable("15 * * * *", timezone="UTC"),
    )
    def team_b_player_stats():
        pass

Partitioned events are intended for partition-aware downstream scheduling, and
do not trigger non-partition-aware Dags.

Pre-determined vs runtime partitioning
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Both kinds attach a partition key to a Dag run — the difference is *when* and
*by whom* the key is decided:

* **Pre-determined partitioning** — the partition key is worked out before the
  task runs, using the timetable's schedule cadence and partition mappers to match
  upstream keys to downstream keys and trigger partition-based Dag runs.
  :class:`~airflow.sdk.CronPartitionTimetable` uses this kind as a producer;
  :class:`~airflow.sdk.PartitionedAssetTimetable` uses it as a consumer.

* **Runtime partitioning** — the partition key is deferred to task runtime:
  the producing task records key(s) via ``outlet_events[self].add_partitions(...)``.
  :class:`~airflow.sdk.PartitionedAtRuntime` uses this kind and never schedules on its
  own (``can_be_scheduled=False``); a schedulable timetable can also defer to runtime
  by subclassing :class:`~airflow.timetables.trigger.CronTriggerTimetable` and setting
  ``partitioned_at_runtime = True`` (see the custom plugin example below).

A timetable uses one kind or the other, not both: it either resolves partitions
ahead of the run or defers them to task runtime.

**Practical rule:** use :class:`~airflow.sdk.CronPartitionTimetable` when the
partition key follows from the schedule cadence; use :class:`~airflow.sdk.PartitionedAtRuntime`
when the key is only known once the task runs (e.g. a watermark from source data);
use :class:`~airflow.sdk.PartitionedAssetTimetable` downstream to consume either kind.

For downstream partition-aware scheduling, use ``PartitionedAssetTimetable``:

.. code-block:: python

    from airflow.sdk import DAG, StartOfHourMapper, PartitionedAssetTimetable

    with DAG(
        dag_id="clean_and_combine_player_stats",
        schedule=PartitionedAssetTimetable(
            assets=team_a_player_stats & team_b_player_stats & team_c_player_stats,
            default_partition_mapper=StartOfHourMapper(),
        ),
        catchup=False,
    ):
        ...

``PartitionedAssetTimetable`` requires partitioned asset events. If an asset
event does not contain a ``partition_key``, it will not trigger a downstream
Dag that uses ``PartitionedAssetTimetable``.

``default_partition_mapper`` is used for every upstream asset unless you
override it via ``partition_mapper_config``. The default mapper is
``IdentityMapper`` (no key transformation).

Partition mappers define how upstream partition keys are transformed to the
downstream Dag partition key:

* ``IdentityMapper`` keeps keys unchanged.
* Temporal mappers such as ``StartOfHourMapper``, ``StartOfDayMapper``, and
  ``StartOfYearMapper`` normalize time keys to a chosen grain. For input key
  ``2026-03-10T09:37:51``, the default outputs are:

  * ``StartOfHourMapper`` -> ``2026-03-10T09``
  * ``StartOfDayMapper`` -> ``2026-03-10``
  * ``StartOfYearMapper`` -> ``2026``
* ``ProductMapper`` maps composite keys segment-by-segment.
  It applies one mapper per segment and then rejoins the mapped segments.
  For example, with key ``us|2026-03-10T09:00:00``,
  ``ProductMapper(IdentityMapper(), StartOfDayMapper())`` produces
  ``us|2026-03-10``.
* ``AllowedKeyMapper`` validates that keys are in a fixed allow-list and
  passes the key through unchanged if valid.
  For example, ``AllowedKeyMapper(["us", "eu", "apac"])`` accepts only those
  region keys and rejects all others.
* ``FixedKeyMapper`` collapses every upstream key onto a fixed downstream key,
  regardless of the upstream value.
* ``SegmentWindow`` declares a fixed categorical set of string keys (e.g. regions,
  tenants) that constitute one downstream period; paired with ``FixedKeyMapper``
  inside a ``RollupMapper`` it holds the downstream run until every declared segment
  has arrived (see :ref:`segment-rollup <segment-categorical-rollup>`).

Example of per-asset mapper configuration and composite-key mapping:

.. code-block:: python

    from airflow.sdk import (
        Asset,
        IdentityMapper,
        PartitionedAssetTimetable,
        ProductMapper,
        StartOfDayMapper,
    )

    regional_sales = Asset(uri="file://incoming/sales/regional.csv", name="regional_sales")

    with DAG(
        dag_id="aggregate_regional_sales",
        schedule=PartitionedAssetTimetable(
            assets=regional_sales,
            default_partition_mapper=ProductMapper(IdentityMapper(), StartOfDayMapper()),
        ),
    ):
        ...

You can also override mappers for specific upstream assets with
``partition_mapper_config``:

.. code-block:: python

    from airflow.sdk import Asset, DAG, StartOfDayMapper, IdentityMapper, PartitionedAssetTimetable

    hourly_sales = Asset(uri="file://incoming/sales/hourly.csv", name="hourly_sales")
    daily_targets = Asset(uri="file://incoming/sales/targets.csv", name="daily_targets")

    with DAG(
        dag_id="join_sales_and_targets",
        schedule=PartitionedAssetTimetable(
            assets=hourly_sales & daily_targets,
            # Default behavior: map timestamp-like keys to daily keys.
            default_partition_mapper=StartOfDayMapper(),
            # Override for assets that already emit daily partition keys.
            partition_mapper_config={
                daily_targets: IdentityMapper(),
            },
        ),
    ):
        ...

If transformed partition keys from all required upstream assets do not align,
the downstream Dag will not be triggered for that partition.

The same applies when a mapper cannot transform a key. For example, if an
upstream event has ``partition_key="random-text"`` and the downstream mapping
uses ``StartOfDayMapper`` (which expects a timestamp-like key), no downstream
partition match can be produced, so the downstream Dag is not triggered for
that key.

While partitions wait for their upstream events, Airflow keeps pending
partition-driven Dag runs for them. Each scheduler loop evaluates a bounded batch of
pending runs and creates a Dag run for every one whose condition is met, oldest first.
When more runs are pending than one loop evaluates, the scheduler goes through them
in rotation over several loops, so runs that keep waiting, such as a rollup whose
window is not complete yet, cannot hold the others back. Across those loops, Dag runs
are created in rotation order rather than strictly oldest first. New pending runs are
evaluated in the loop that finds them, in up to half of its batch, and the rest of the
batch goes on with the rotation. A full rotation goes through the runs that were pending
when it started, and the runs added since then wait for the next one, so the rotation
keeps getting back to the older runs while new ones arrive. A pending run that receives
the event it was waiting for, such as the last input of a rollup or an ``&`` condition,
is not new: its Dag run is created when the rotation gets to it, which can take up to
one full rotation. The ``scheduler.asset_partitions.pass_loops`` metric reports about how many
loops a full rotation takes, and ``scheduler.asset_partitions.oldest_pending_age`` the
age of the oldest pending run evaluated in the scheduler's last full rotation that
evaluated one, or 0 once the rotation has none left to evaluate, for example because
their Dags are paused.

Inside partitioned Dag runs, access the resolved partition through
``dag_run.partition_key``. When the consumer's partition mapper can
resolve the key to a ``datetime``, that value is also available as
``dag_run.partition_date``, so templates can use
``{{ partition_date | ds }}``. This covers the ``StartOf*Mapper`` family
(which decode the key directly), ``IdentityMapper`` (which carries the
producer's ``partition_date`` through; an asset watcher event has none), and composite mappers —
``RollupMapper``, ``ChainMapper`` and ``FanOutMapper`` — whose effective
child mapper is temporal (they delegate the anchor to that child).
Mappers whose key carries no temporal meaning (``ProductMapper``,
``AllowedKeyMapper`` and custom mappers that do not implement
``to_partition_date``) leave ``partition_date`` ``None`` even when the
resulting key is date-shaped, so those consumers should keep parsing
``partition_key``.

You can also trigger a DagRun manually with a partition key (for example,
through the Trigger Dag window in the UI, or through the REST API by
including ``partition_key`` in the request body):

.. code-block:: bash

    curl -X POST "http://<airflow-host>/api/v2/dags/aggregate_regional_sales/dagRuns" \
      -H "Content-Type: application/json" \
      -d '{
        "logical_date": "2026-03-10T00:00:00Z",
        "partition_key": "us|2026-03-10T09:00:00"
      }'

.. _monitor-pending-asset-partitions:

Monitoring pending partitioned Dag runs
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

When required asset inputs are incomplete, Airflow tracks a pending partitioned Dag
run before creating the Dag run itself. To warn when this wait exceeds your expectations,
set :ref:`[scheduler] pending_partitioned_dag_run_timeout <config:scheduler__pending_partitioned_dag_run_timeout>`.
The value is a JSON object mapping exact consumer Dag IDs to positive, finite numbers
of seconds. Keys identify the consuming Dags, not asset names or URIs. The default,
``{}``, disables monitoring. For example, in ``airflow.cfg``:

.. code-block:: ini

    [scheduler]
    pending_partitioned_dag_run_timeout = {"clean_and_combine_player_stats": 7200}

Use the same setting on every scheduler. For each configured, active partitioned Dag,
the scheduler adds a warning when its oldest pending partitioned Dag run is strictly
older than the configured threshold. It reports how many partitioned Dag runs are
pending and when the oldest became pending. Several pending runs can share a partition key.

The warning reports the length of the wait, not its cause. Check both the Dag's asset
inputs and the scheduler's pending partition backlog: older pending runs from other
Dags can occupy the scheduler's evaluation window and delay an otherwise ready partition.

To view **Pending partitioned Dag runs** in the UI, open **Dags → the affected Dag → Overview**
and click the warning icon before the breadcrumb. This works before any Dag run exists;
the warning is not shown on Dag list rows or cards. It is also available through
``GET /api/v2/dagWarnings`` with ``warning_type=asset partition pending`` in the
:doc:`REST API </stable-rest-api-ref>`.

Age is measured from when the pending partitioned Dag run was first recorded. Choose a
threshold that allows for expected upstream delays and rollup windows. Paused, draining,
and stale Dags are excluded. Time spent paused is still included in the age, so a resumed
Dag can warn on its first check.

Each scheduler checks up to 100 Dag IDs every 60 seconds, rotating through configured
Dags and Dags with an existing warning. Updates are eventually consistent: with more
than 100 Dags, a full pass takes multiple checks. The warning clears on the next check
of that Dag when no pending partitioned Dag runs exceed the threshold, the Dag becomes ineligible,
or its policy is removed.

Invalid configuration errors identify the offending entry. Each scheduler also checks
up to 100 previously unchecked configured Dag IDs per poll and logs IDs that do not
match a registered Dag. Check for typos, or whether the Dag has been parsed yet.
These diagnostics do not stop monitoring valid Dags. An ID is checked again after
it is removed from the policy and re-added, or when the scheduler restarts.

This advisory warning does not send notifications or recover inputs automatically.
It only monitors existing pending partitioned Dag runs. When none exists, it cannot
detect stale assets, missed expected runs, or progress already removed after a Dag
definition change. Use separate freshness or expected-cadence monitoring for these cases.

Handling late or corrected events
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

.. versionadded:: 3.5.0

``refire_policy`` on ``PartitionedAssetTimetable`` controls what happens when a
late or corrected event arrives for a partition that has already triggered a Dag
run. By default, the earlier Dag run is left as it is, and the late event starts
collecting events for the partition again from scratch. ``"newrun"`` and
``"rerun"`` instead reuse the events that triggered the earlier Dag run:

.. code-block:: python

    from airflow.sdk import DAG, PartitionedAssetTimetable

    with DAG(
        dag_id="clean_and_combine_player_stats",
        schedule=PartitionedAssetTimetable(
            assets=team_a_player_stats & team_b_player_stats,
            refire_policy="rerun",
        ),
        catchup=False,
    ):
        ...

* ``refire_policy=None`` (default) — the late event counts only toward a new
  Dag run, and none of the earlier events are reused.

  * With a single-asset condition, the late event satisfies the condition on its
    own (unless the asset uses a rollup mapper), so it triggers a new,
    independent Dag run for the same partition key that consumes only the late
    event.
  * With a multi-asset condition such as ``team_a_player_stats &
    team_b_player_stats``, or a rollup mapper, the late event alone does not
    satisfy the condition. No Dag run is created until every other required
    asset (or source key) produces a new event for that partition key.

* ``"newrun"`` — the late event, together with the events that triggered the
  previous Dag run for the partition, triggers a new Dag run right away. Only the
  earlier events that the late events replace are left out, so the new run
  consumes the late events plus every other asset's and source key's earlier
  event. This also holds when several late events arrive before the scheduler
  handles them. For a single-asset condition without a rollup mapper, this is
  the same as the default.
* ``"rerun"`` — like ``"newrun"``, the condition is satisfied right away, but
  instead of creating a new Dag run, Airflow clears the Dag run that the
  partition previously triggered. The cleared Dag run consumes the same events
  a ``"newrun"`` Dag run would, and runs on the latest version of the Dag. Its
  ``clear_number`` is incremented, and the task instances of earlier attempts
  are kept as try history. Only the Dag run triggered by this partition is
  cleared; manual or backfill Dag runs with the same partition key are never
  touched.

``"newrun"`` and ``"rerun"`` find the earlier events through the Dag run the
partition triggered, and deleting that Dag run removes this link. A late event
that arrives after the Dag run was deleted is therefore handled as with the
default. With ``"rerun"``, if the Dag run is deleted after the late event
arrived but before the scheduler handled it, a new Dag run is created as with
``"newrun"``. The earlier events are also not reused, and the late event is
handled as with the default, when the Dag's assets or partition mappers have
changed since the earlier Dag run.

With ``"rerun"``, a Dag run that has already finished goes back to ``queued``,
and all its task instances run again. A Dag run that is still queued or running
keeps its state: running task instances are stopped and restarted, and all other
task instances are reset to run again, as when the Dag run is cleared from the
UI. With ``"newrun"`` and the default, an earlier Dag run that is still running is
not affected, and the new Dag run runs alongside it, subject to
``max_active_runs``.

Rollup mappers
~~~~~~~~~~~~~~

.. versionadded:: 3.3.0

The mappers shown above match upstream keys to a single downstream key one-for-one.
For a coarser downstream period made up of many upstream events — an hourly upstream
that drives a daily summary, daily inputs that compose a weekly report — use
:class:`~airflow.sdk.RollupMapper`. :class:`~airflow.sdk.RollupMapper` composes an
upstream mapper (which normalizes each upstream key to the downstream granularity)
with a :class:`~airflow.sdk.Window` that declares the full set of upstream keys
required for one downstream key. The scheduler holds the Dag run until every upstream
key in the window has arrived; partial windows stay pending on the next-run-assets
view so operators can see progress.

The shipped windows are :class:`~airflow.sdk.HourWindow` (sixty minutes per hour),
:class:`~airflow.sdk.DayWindow` (twenty-four hours per day),
:class:`~airflow.sdk.WeekWindow` (seven days per week),
:class:`~airflow.sdk.MonthWindow`, :class:`~airflow.sdk.QuarterWindow`, and
:class:`~airflow.sdk.YearWindow`. Pair each window with the upstream mapper of the
same downstream period — :class:`~airflow.sdk.StartOfHourMapper` with
:class:`~airflow.sdk.HourWindow`, :class:`~airflow.sdk.StartOfDayMapper` with
:class:`~airflow.sdk.DayWindow`, :class:`~airflow.sdk.StartOfMonthMapper` with
:class:`~airflow.sdk.MonthWindow`, and so on. The upstream mapper decides which
downstream run each upstream event joins; the window lists the upstream keys that
run needs.

Each upstream asset event carries a fine-grained partition key such as
``2026-03-10T09:00:00`` (second precision). :class:`~airflow.sdk.StartOfDayMapper`
normalizes that key to the day ``2026-03-10``, which becomes the downstream partition
key, so every hourly event of that day joins the same pending Dag run.
:class:`~airflow.sdk.DayWindow` expands the day into its twenty-four hourly members,
and the mapper encodes each member back in its ``input_format``
(``2026-03-10T00:00:00`` through ``2026-03-10T23:00:00``) — the same strings the
upstream producer emits, which the scheduler matches against the events that have
arrived.

The following hourly-to-daily example produces a daily summary once all twenty-four
upstream hourly partitions for a calendar day have arrived:

.. code-block:: python

    from airflow.sdk import (
        DAG,
        Asset,
        CronPartitionTimetable,
        DayWindow,
        PartitionedAssetTimetable,
        RollupMapper,
        StartOfDayMapper,
        task,
    )

    hourly_sales = Asset(uri="file://incoming/sales/hourly.csv", name="hourly_sales")

    # Producer: emits one partitioned event per hour (key looks like 2026-03-10T09:00:00).
    with DAG(
        dag_id="ingest_hourly_sales",
        schedule=CronPartitionTimetable("0 * * * *", timezone="UTC"),
    ):

        @task(outlets=[hourly_sales])
        def ingest():
            pass

        ingest()

    # Consumer: fires once a day's twenty-four hourly partitions are all in.
    with DAG(
        dag_id="daily_sales_summary",
        schedule=PartitionedAssetTimetable(
            assets=hourly_sales,
            default_partition_mapper=RollupMapper(
                upstream_mapper=StartOfDayMapper(),
                window=DayWindow(),
            ),
        ),
        catchup=False,
    ):

        @task
        def summarize(dag_run=None):
            # dag_run.partition_key is the day, e.g. "2026-03-10".
            print(dag_run.partition_key)

        summarize()

A misconfigured ``RollupMapper`` — e.g. pairing an identity-decoding upstream mapper
with a ``DayWindow`` — raises ``TypeError`` at Dag parse so the misconfiguration
surfaces immediately instead of silently holding every downstream run forever. The
error is a type mismatch: an identity-decoding mapper's ``expected_decoded_type`` is
``str``, but temporal windows such as :class:`~airflow.sdk.DayWindow` require
``datetime``; ``RollupMapper`` detects the mismatch at construction time and
raises before the Dag is scheduled.

The check compares only decoded types, so it does not catch a temporal mapper of the
wrong period. ``RollupMapper(upstream_mapper=StartOfHourMapper(), window=DayWindow())``
parses without error, but each hourly event becomes its own pending run keyed by the
hour (e.g. ``2026-03-10T09``), and with the default wait policy none of them ever
collects twenty-four hours.

``DayWindow`` always enumerates twenty-four hourly steps. With an upstream mapper
configured for a local timezone that observes daylight-saving time, the spring-forward
day has only twenty-three real hours (one window member never has a matching event,
so the run is held indefinitely) and the fall-back day has twenty-five (the repeated
hour is dropped). Use a UTC-based upstream mapper for any rollup that crosses a DST
boundary; see the ``DayWindow`` class docstring for the full discussion.

Wait policies
~~~~~~~~~~~~~

:class:`~airflow.sdk.RollupMapper` accepts an optional ``wait_policy`` argument
that decides when the downstream Dag run fires given the expected window vs the
upstream keys that have actually arrived.

* :class:`~airflow.sdk.WaitForAll` (the default) holds the run until every expected
  upstream key in the window has arrived.
* :class:`~airflow.sdk.MinimumCount` ``(n)`` fires early once at least ``n`` of the
  expected keys have arrived — useful to tolerate a slow or missing upstream partition
  rather than holding the run indefinitely.

.. code-block:: python

    from airflow.sdk import (
        DAG,
        Asset,
        FixedKeyMapper,
        MinimumCount,
        PartitionedAtRuntime,
        PartitionedAssetTimetable,
        RollupMapper,
        SegmentWindow,
        asset,
    )


    @asset(
        uri="file://incoming/player-stats/multi-region.csv",
        schedule=PartitionedAtRuntime(),
    )
    def multi_region_player_stats(self, outlet_events):
        outlet_events[self].add_partitions(["us", "eu", "apac"])


    # Consumer: fires once at least two of the three declared region partitions arrive.
    with DAG(
        dag_id="segment_region_stats_early_rollup",
        schedule=PartitionedAssetTimetable(
            assets=Asset.ref(name="multi_region_player_stats"),
            default_partition_mapper=RollupMapper(
                upstream_mapper=FixedKeyMapper("all_regions"),
                window=SegmentWindow(["us", "eu", "apac"]),
                wait_policy=MinimumCount(2),
            ),
        ),
        catchup=False,
    ):
        ...

``MinimumCount(-1)`` is the relative spelling of the same threshold — "at most one
missing" — and is equivalent to ``MinimumCount(2)`` for a three-member window.
Pass :class:`~airflow.sdk.WaitForAll` explicitly when you want to document intent
rather than relying on the default.

.. _segment-categorical-rollup:

Segment (categorical) rollup
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

.. versionadded:: 3.3.0

For categorical partitioning — regions, tenants, experiment variants — compose a
``RollupMapper`` from two primitives:

* ``SegmentWindow(["us", "eu", "apac"])`` declares the fixed set of string keys
  that constitute one downstream period; ``to_upstream`` returns the full set
  regardless of the downstream anchor.
* ``FixedKeyMapper("all_regions")`` collapses every upstream key onto the single
  downstream partition key ``"all_regions"``.

By default, the scheduler holds the downstream Dag run until every declared segment has arrived
from the upstream producer, then fires once. All the segment events count toward the
same downstream Dag run; the fired run's ``partition_key`` is the value passed
to ``FixedKeyMapper``. To fire when only some segments have arrived, use
:class:`~airflow.sdk.MinimumCount` as described in `Wait policies`_. A segment that arrives after
that early Dag run is created goes to a new pending run with the same ``partition_key``. The new
run stays pending until it reaches the threshold, so segments from the next round can join it and
mix the two rounds.

.. code-block:: python

    from airflow.sdk import (
        DAG,
        Asset,
        FixedKeyMapper,
        PartitionedAtRuntime,
        PartitionedAssetTimetable,
        RollupMapper,
        SegmentWindow,
        asset,
        task,
    )


    @asset(
        uri="file://incoming/player-stats/multi-region.csv",
        schedule=PartitionedAtRuntime(),
    )
    def multi_region_player_stats(self, outlet_events):
        # Emit one event per region in a single run.
        outlet_events[self].add_partitions(["us", "eu", "apac"])


    # Consumer: fires once all three region partitions have arrived.
    with DAG(
        dag_id="segment_region_stats_rollup",
        schedule=PartitionedAssetTimetable(
            assets=Asset.ref(name="multi_region_player_stats"),
            default_partition_mapper=RollupMapper(
                upstream_mapper=FixedKeyMapper("all_regions"),
                window=SegmentWindow(["us", "eu", "apac"]),
            ),
        ),
        catchup=False,
    ):

        @task
        def aggregate_all_regions(dag_run=None):
            # dag_run.partition_key is the downstream key once all segments arrive.
            print(dag_run.partition_key)

        aggregate_all_regions()

Construction validates both components: ``SegmentWindow`` raises ``ValueError`` for
an empty list, non-string items, or empty-string keys; duplicate entries are silently
deduplicated. ``FixedKeyMapper`` raises ``ValueError`` if its argument is not a
non-empty string. Pass a distinct ``FixedKeyMapper`` key when one consumer Dag rolls
up more than one asset, so each rollup uses a distinct bucket and they do not collide
on the same ``(target_dag_id, partition_key)``.

For a segment set that must be computed at runtime, do not encode it here — evaluate
completeness in a consumer-side task instead (the scheduler must not run user code to
decide a partition set).

Setting partition keys at runtime
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

When the partition key is not known ahead of time (for example, a watermark
discovered from the source data, a late-arriving file, or a backfill request),
let the producing task decide it while it runs. Schedule the producer with
``PartitionedAtRuntime()`` and record the key(s) on the emitted event with
``outlet_events[self].add_partitions(...)``:

.. code-block:: python

    from airflow.sdk import PartitionedAtRuntime, asset


    @asset(
        uri="file://incoming/player-stats/live-region.csv",
        schedule=PartitionedAtRuntime(),
    )
    def live_region_player_stats(self, outlet_events):
        # The key is only known once the task runs.
        outlet_events[self].add_partitions("us")

Inside an ``@asset`` function, ``self`` (the emitted ``Asset``) and
``outlet_events`` (the outlet event accessor) are reserved parameter names that
Airflow populates at runtime. Pass a single key, or a list to fan out to several
partitions in one run. Each key produces its own asset event, and duplicate
keys collapse to a single event:

.. code-block:: python

    @asset(
        uri="file://incoming/player-stats/multi-region.csv",
        schedule=PartitionedAtRuntime(),
    )
    def multi_region_player_stats(self, outlet_events):
        outlet_events[self].add_partitions(["us", "eu", "apac"])

When a runtime run emits exactly one partition key, the producing
``dag_run.partition_key`` is back-filled to that key. Downstream Dags consume
these events the same way as timetable-produced partitions, through
``PartitionedAssetTimetable``.

You can also query asset events filtered by partition key using the REST API.
Two parameters are available:

- ``partition_key`` for **exact match** — uses the B-tree index for fast lookups:

.. code-block:: bash

    curl -G "http://<airflow-host>/api/v2/assets/events" \
      --data-urlencode "partition_key=us|2026-03-10"

- ``partition_key_regexp_pattern`` for **regular-expression filtering**:

.. code-block:: bash

    curl -G "http://<airflow-host>/api/v2/assets/events" \
      --data-urlencode "partition_key_regexp_pattern=^us"

Both parameters can be combined; the conditions are applied with AND logic.

.. note::

    ``partition_key_regexp_pattern`` is evaluated by the database's own regular-expression engine,
    which is a Regular expression Denial of Service (ReDoS) surface. For that reason it is **disabled
    by default**: it is enabled only by setting :ref:`[api] regexp_query_timeout <config:api__regexp_query_timeout>`
    to a positive number of seconds (fractional values allowed), which simultaneously bounds the query
    runtime (enforced as a ``statement_timeout`` on PostgreSQL and as ``max_execution_time`` on MySQL).
    Prefer the exact-match ``partition_key`` (which uses the B-tree index and is always enabled)
    whenever a full key is known.

The same filters are available in the ``InletEventsAccessor``:

.. code-block:: python

    # Exact match
    events = inlet_events[Asset("my_asset")].partition_key("us|2026-03-10").limit(1)

    # Regular-expression pattern
    events = inlet_events[Asset("my_asset")].partition_key_regexp_pattern(r"^us\|2026-03-").limit(10)

Fan-out mappers
~~~~~~~~~~~~~~~

.. versionadded:: 3.3.0

:class:`~airflow.sdk.FanOutMapper` is the mirror of :class:`~airflow.sdk.RollupMapper`:
instead of holding many upstream events until one downstream run can fire, a single
upstream event fans *out* to one downstream Dag run per window member. It composes an
``upstream_mapper`` (which normalizes the upstream key to the window anchor) with a
:class:`~airflow.sdk.Window` that enumerates the downstream period, and an optional
``downstream_mapper`` that converts each window member into a downstream partition key
string.

For temporal windows (:class:`~airflow.sdk.WeekWindow`, :class:`~airflow.sdk.MonthWindow`,
etc.) a default ``downstream_mapper`` is applied automatically — for example
:class:`~airflow.sdk.WeekWindow` defaults to :class:`~airflow.sdk.StartOfDayMapper`,
so each of the seven daily members is encoded as a ``YYYY-MM-DD`` string. For
:class:`~airflow.sdk.SegmentWindow` there is no default-table entry, so an explicit
``downstream_mapper`` is required.

The following example fans a weekly model artifact out to seven daily inference runs —
one Dag run per day in the week:

.. code-block:: python

    from airflow.sdk import (
        DAG,
        Asset,
        CronPartitionTimetable,
        FanOutMapper,
        PartitionedAssetTimetable,
        StartOfWeekMapper,
        WeekWindow,
        task,
    )

    weekly_model_artifact = Asset(uri="file://artifacts/models/weekly.bin", name="weekly_model_artifact")

    # Producer: emits one partitioned event per week (key is the Monday date).
    with DAG(
        dag_id="train_weekly_model",
        schedule=CronPartitionTimetable("0 0 * * 1", timezone="UTC"),
        catchup=False,
    ):

        @task(outlets=[weekly_model_artifact])
        def train_model():
            pass

        train_model()


    # Consumer: one Dag run per day derived from the weekly upstream event.
    with DAG(
        dag_id="daily_inference",
        schedule=PartitionedAssetTimetable(
            assets=weekly_model_artifact,
            default_partition_mapper=FanOutMapper(
                upstream_mapper=StartOfWeekMapper(),
                window=WeekWindow(),
                max_downstream_keys=7,
            ),
        ),
        catchup=False,
    ):

        @task
        def run_inference(dag_run=None):
            # dag_run.partition_key is one daily key, e.g. "2026-03-10".
            print(dag_run.partition_key)

        run_inference()

``max_downstream_keys`` caps how many downstream Dag runs one upstream event may
create. When exceeded, the runs for that event are **not** queued and a "partition
fan-out exceeded" audit-log entry is recorded instead. Omitting it falls back to the
global ``[scheduler] partition_mapper_max_downstream_keys`` config (default 1000).
Set it explicitly to document intent and guard against accidental fan-out explosions.

Window direction: FORWARD and BACKWARD
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Every :class:`~airflow.sdk.Window` supports a ``direction`` parameter that controls
which period the window enumerates relative to its anchor.

* ``Window.Direction.FORWARD`` (the default) — yields the period *starting* at the
  upstream key. For a weekly upstream key ``"2026-03-09"`` (Monday),
  ``WeekWindow()`` yields the seven days ``2026-03-09`` through ``2026-03-15``.
* ``Window.Direction.BACKWARD`` — yields the trailing period *ending* at the key.
  The same ``"2026-03-09"`` key with ``WeekWindow(direction=Window.Direction.BACKWARD)``
  yields the seven days ending on that Monday (``2026-03-03`` through ``2026-03-09``).

.. code-block:: python

    from airflow.sdk import FanOutMapper, PartitionedAssetTimetable, StartOfWeekMapper, WeekWindow, Window

    PartitionedAssetTimetable(
        assets=weekly_model_artifact,
        default_partition_mapper=FanOutMapper(
            upstream_mapper=StartOfWeekMapper(),
            window=WeekWindow(direction=Window.Direction.BACKWARD),
        ),
    )

.. Update this note once RollupMapper routing honors window direction;
   tracked at https://github.com/apache/airflow/issues/77669

.. note::

    Only :class:`~airflow.sdk.FanOutMapper` honors ``direction``. Use the default
    ``Window.Direction.FORWARD`` with :class:`~airflow.sdk.RollupMapper`. A rollup
    sends each upstream event to the downstream partition its ``upstream_mapper``
    returns: the period that contains the key. A ``BACKWARD`` window expects
    mostly keys from the period before, so those events are counted for the wrong
    downstream Dag run. With the default ``WaitForAll()`` wait policy, that Dag run
    never fires.

Custom partition mappers, windows, and timetables in plugins
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Custom :class:`~airflow.partition_mappers.base.PartitionMapper`,
:class:`~airflow.partition_mappers.window.Window`, and partition-aware
:class:`Timetable <airflow.timetables.base.Timetable>` classes can be shipped as
Airflow plugins by listing them in ``AirflowPlugin.partition_mappers``,
``.windows``, and ``.timetables`` respectively.  Once a plugin is installed,
these classes become usable in :class:`~airflow.sdk.PartitionedAssetTimetable`
and :class:`~airflow.partition_mappers.base.RollupMapper` without modifying core
Airflow.

**Custom partition mapper** — strip a namespace prefix so that upstream keys
like ``"eu::daily-sales"`` and ``"us::daily-sales"`` both collapse to the
downstream key ``"daily-sales"``:

.. exampleinclude:: /../src/airflow/example_dags/plugins/custom_partition_mapper.py
    :language: python
    :start-after: [START custom_partition_mapper]
    :end-before: [END custom_partition_mapper]

**Custom rollup window** — yield only weekday period-starts from a calendar
month so a downstream asset waits only for business-day upstream partitions:

.. exampleinclude:: /../src/airflow/example_dags/plugins/business_day_window.py
    :language: python
    :start-after: [START custom_window]
    :end-before: [END custom_window]

**Custom runtime-partitioned timetable** — a schedulable cron timetable that
defers the partition key to task runtime, so the producing task can check whether
the period's data exists before emitting a partition:

.. exampleinclude:: /../src/airflow/example_dags/plugins/custom_partition_timetable.py
    :language: python
    :start-after: [START custom_partition_timetable]
    :end-before: [END custom_partition_timetable]

A producer Dag schedules on the timetable's cron cadence and decides the
partition key at runtime — emitting it only when the period's upstream data is
present. If the data has not arrived, the task simply does not call
``add_partitions`` (an empty or ``None`` key is rejected anyway), so no
partitioned event — and therefore no downstream ``PartitionedAssetTimetable``
run — is produced for that period:

.. code-block:: python

    from airflow.sdk import DAG, Asset, task

    # ScheduledRuntimePartitionTimetable is provided by the plugin registered above.
    from my_plugin.plugins import ScheduledRuntimePartitionTimetable

    daily_export = Asset(uri="file://exports/daily.csv", name="daily_export")

    with DAG(
        dag_id="export_when_ready",
        schedule=ScheduledRuntimePartitionTimetable("0 6 * * *", timezone="UTC"),
        catchup=False,
    ):

        @task(outlets=[daily_export])
        def export(*, outlet_events):
            # Fires every day at 06:00 UTC. The partition key is not fixed by the
            # schedule — decide it at runtime from the data itself: find which
            # day's source file has actually landed.
            partition_key = latest_ready_day("s3://raw")  # your own check; e.g. "2026-06-23" or None
            if partition_key:
                build_export(partition_key)
                outlet_events[daily_export].add_partitions(partition_key)
            # If nothing is ready, emit nothing: with no partition key recorded,
            # no partitioned event is produced and no downstream
            # PartitionedAssetTimetable run is triggered for this period.

        export()

For complete runnable examples, see
``airflow-core/src/airflow/example_dags/example_asset_partition.py``.
