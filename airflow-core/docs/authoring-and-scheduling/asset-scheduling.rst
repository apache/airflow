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

Asset-Aware Scheduling
======================

.. versionadded:: 2.4

Quickstart
----------

In addition to scheduling Dags based on time, you can also schedule Dags to run based on when a task updates an asset.

.. code-block:: python

    from airflow.sdk import DAG, Asset

    with DAG(...):
        MyOperator(
            # this task updates example.csv
            outlets=[Asset("s3://asset-bucket/example.csv")],
            ...,
        )


    with DAG(
        # this Dag should be run when example.csv is updated (by dag1)
        schedule=[Asset("s3://asset-bucket/example.csv")],
        ...,
    ):
        ...


.. image:: /img/ui-dark/asset_scheduled_dags.png

.. seealso::

    :ref:`asset_definitions` for how to declare assets.

Schedule Dags with assets
-------------------------

You can use assets to specify data dependencies in your Dags. The following example shows how after the ``producer`` task
in the ``producer`` Dag successfully completes, Airflow schedules the ``consumer`` Dag. Airflow marks an asset as ``updated``
only if the task completes successfully. If the task fails or if it is skipped, no update occurs, and Airflow doesn't
schedule the ``consumer`` Dag.

.. code-block:: python

    example_asset = Asset("s3://asset/example.csv")

    with DAG(dag_id="producer", ...):
        BashOperator(task_id="producer", outlets=[example_asset], ...)

    with DAG(dag_id="consumer", schedule=[example_asset], ...):
        ...


You can find a listing of the relationships between assets and Dags in the :ref:`Asset Views <ui-asset-views>`.

Multiple assets
-----------------

Because the ``schedule`` parameter is a list, Dags can require multiple assets. Airflow schedules a Dag after **all** assets
the Dag consumes have been updated at least once since the last time the Dag ran:

.. code-block:: python

    with DAG(
        dag_id="multiple_assets_example",
        schedule=[
            example_asset_1,
            example_asset_2,
            example_asset_3,
        ],
        ...,
    ):
        ...


If one asset is updated multiple times before all consumed assets update, the downstream Dag still only runs once, as shown in this illustration:

.. ::
    ASCII art representation of this diagram

    example_asset_1   x----x---x---x----------------------x-
    example_asset_2   -------x---x-------x------x----x------
    example_asset_3   ---------------x-----x------x---------
    Dag runs created                   *                    *

.. graphviz::

    graph asset_event_timeline {
      graph [layout=neato]
      {
        node [margin=0 fontcolor=blue width=0.1 shape=point label=""]
        e1 [pos="1,2.5!"]
        e2 [pos="2,2.5!"]
        e3 [pos="2.5,2!"]
        e4 [pos="4,2.5!"]
        e5 [pos="5,2!"]
        e6 [pos="6,2.5!"]
        e7 [pos="7,1.5!"]
        r7 [pos="7,1!" shape=star width=0.25 height=0.25 fixedsize=shape]
        e8 [pos="8,2!"]
        e9 [pos="9,1.5!"]
        e10 [pos="10,2!"]
        e11 [pos="11,1.5!"]
        e12 [pos="12,2!"]
        e13 [pos="13,2.5!"]
        r13 [pos="13,1!" shape=star width=0.25 height=0.25 fixedsize=shape]
      }
      {
        node [shape=none label="" width=0]
        end_ds1 [pos="14,2.5!"]
        end_ds2 [pos="14,2!"]
        end_ds3 [pos="14,1.5!"]
      }

      {
        node [shape=none margin=0.25  fontname="roboto,sans-serif"]
        example_asset_1 [ pos="-0.5,2.5!"]
        example_asset_2 [ pos="-0.5,2!"]
        example_asset_3 [ pos="-0.5,1.5!"]
        dag_runs [label="DagRuns created" pos="-0.5,1!"]
      }

      edge [color=lightgrey]

      example_asset_1 -- e1 -- e2       -- e4       -- e6                                        -- e13 -- end_ds1
      example_asset_2             -- e3       -- e5             -- e8       -- e10        -- e12        -- end_ds2
      example_asset_3                                     -- e7       -- e9        -- e11               -- end_ds3

    }

Gate scheduled runs on asset updates
------------------------------------

Use ``AssetAndTimeSchedule`` when you want a Dag to follow a normal time-based timetable but only create a scheduled DagRun after specific assets have been updated. Airflow creates the scheduled DagRun only when both the timetable's scheduled time has arrived and every required asset has queued an event. When the DagRun is created, those asset events are consumed so the next scheduled run waits for new updates. This does not create additional asset-triggered runs.

If the scheduled time arrives before the required assets are ready, Airflow does not create a DagRun. The scheduler re-checks on later loops and holds the oldest pending scheduled slot until the assets arrive.

.. code-block:: python

    from airflow.sdk import DAG, Asset, AssetAndTimeSchedule, CronTriggerTimetable

    example_asset = Asset("s3://asset/example.csv")

    with DAG(
        dag_id="gated_hourly_dag",
        schedule=AssetAndTimeSchedule(
            timetable=CronTriggerTimetable("0 * * * *", timezone="UTC"),
            assets=[example_asset],
        ),
        ...,
    ):
        ...


Fetching information from a triggering asset event
----------------------------------------------------

A triggered Dag can fetch information from the asset that triggered it using the ``triggering_asset_events`` template or parameter. See more at :ref:`templates-ref`.

The ``triggering_asset_events`` is a dictionary that looks like this:

.. code-block:: python

    {
        Asset("s3://asset-bucket/example.csv"): [
            AssetEvent(uri="s3://asset-bucket/example.csv", source_dag_run=DagRun(...), ...),
            ...,
        ],
        Asset("s3://another-bucket/another.csv"): [
            AssetEvent(uri="s3://another-bucket/another.csv", source_dag_run=DagRun(...), ...),
            ...,
        ],
    }

You can access this information in your tasks using Jinja templating or directly in Python functions.

Accessing triggering asset events with Jinja
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

.. note::

   In Airflow 3.1.x, the ``source_dag_run`` attribute of ``AssetEvent`` is not
   exposed to Jinja templates, and attempting to access it will result in a
   template rendering error.

.. versionadded:: 3.2.0

You can use Jinja templating to pass information from the triggering asset events to your operators.

**Example: Single Triggering Asset**

If your DAG is triggered by a single asset, you can access its information like this:

.. code-block:: python

    example_snowflake_asset = Asset("snowflake://my_db/my_schema/my_table")

    with DAG(dag_id="query_snowflake_data", schedule=[example_snowflake_asset], ...):
        SQLExecuteQueryOperator(
            task_id="query",
            conn_id="snowflake_default",
            sql="""
              SELECT *
              FROM my_db.my_schema.my_table
              WHERE "updated_at" >= '{{ (triggering_asset_events.values() | first | first).source_dag_run.data_interval_start }}'
              AND "updated_at" < '{{ (triggering_asset_events.values() | first | first).source_dag_run.data_interval_end }}';
            """,
        )

In this example, ``triggering_asset_events.values() | first | first`` does the following:
1. ``triggering_asset_events.values()``: Gets a list of all lists of asset events.
2. ``| first``: Gets the first list of asset events (since we only have one triggering asset).
3. ``| first``: Gets the first ``AssetEvent`` from that list.

**Example: Multiple Triggering Assets**

When your DAG is triggered by multiple assets, you can iterate through them in your Jinja template.

.. code-block:: python

    with DAG(dag_id="process_assets", schedule=[asset1, asset2], ...):
        BashOperator(
            task_id="process",
            bash_command="""
            {% for asset_uri, events in triggering_asset_events.items() %}
              echo "Processing asset: {{ asset_uri }}"
              {% for event in events %}
                echo "  Triggered by DAG: {{ event.source_dag_run.dag_id }}"
                echo "  Data interval start: {{ event.source_dag_run.data_interval_start }}"
                echo "  Data interval end: {{ event.source_dag_run.data_interval_end }}"
              {% endfor %}
            {% endfor %}
            """,
        )


Accessing triggering asset events in Python
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

You can also access the ``triggering_asset_events`` directly in a Python function by passing it as a parameter.

.. code-block:: python

    @task
    def print_triggering_asset_events(triggering_asset_events=None):
        if triggering_asset_events:
            for asset, asset_events in triggering_asset_events.items():
                print(f"Asset: {asset.uri}")
                for event in asset_events:
                    print(f"  - Triggered by DAG run: {event.source_dag_run.dag_id}")
                    print(
                        f"    Data interval: {event.source_dag_run.data_interval_start} to {event.source_dag_run.data_interval_end}"
                    )
                    print(f"    Run ID: {event.source_dag_run.run_id}")
                    print(f"    Timestamp: {event.timestamp}")


    print_triggering_asset_events()

.. note::
    When a DAG is scheduled by multiple assets, there may be multiple asset events for each asset. The logic for handling these events can be complex. It is up to the DAG author to decide how to process them. For example, you might want to process all new data since the last run, or you might want to process each triggering event individually.

Note that this example is using `(.values() | first | first) <https://jinja.palletsprojects.com/en/3.1.x/templates/#jinja-filters.first>`_ to
fetch the first of one asset given to the Dag, and the first of one AssetEvent for that asset. An implementation can be quite complex if you
have multiple assets, potentially with multiple AssetEvents.


Event-driven scheduling
-------------------------

Asset-based scheduling triggered by other Dags (internal event-driven scheduling) does not cover all use cases.
Often you also need to trigger Dags from **external events** such as system signals, messages, or real-time data changes.
Airflow supports two main approaches for external event-driven scheduling:

Push-based scheduling (REST API)
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

.. versionadded:: 2.9

External systems can **push asset events into Airflow** using the REST API.
For example, the Dag ``waiting_for_asset_1_and_2`` will be triggered when tasks update both assets "asset-1" and "asset-2".
Once "asset-1" is updated, Airflow creates a record. This ensures that Airflow knows to trigger the Dag when "asset-2" is updated.
These records are called *queued asset events*.

.. code-block:: python

    with DAG(
        dag_id="waiting_for_asset_1_and_2",
        schedule=[Asset("asset-1"), Asset("asset-2")],
        ...,
    ):
        ...


``queuedEvent`` API endpoints are available to manipulate these records:

* Get a queued asset event for a Dag: ``/assets/queuedEvent/{uri}``
* Get queued asset events for a Dag: ``/dags/{dag_id}/assets/queuedEvent``
* Delete a queued asset event for a Dag: ``/assets/queuedEvent/{uri}``
* Delete queued asset events for a Dag: ``/dags/{dag_id}/assets/queuedEvent``
* Get queued asset events for an asset: ``/dags/{dag_id}/assets/queuedEvent/{uri}``
* Delete queued asset events for an asset: ``DELETE /dags/{dag_id}/assets/queuedEvent/{uri}``

For details on usage and parameters, see :doc:`Airflow API </stable-rest-api-ref>`.

Publishing an event for one consumer
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

.. versionadded:: 3.5.0

To queue an asset event for one consumer, include ``consumer_dag_id`` in the body of
``POST /api/v2/assets/events``:

.. code-block:: json

    {
      "asset_id": 42,
      "partition_key": "k",
      "consumer_dag_id": "target"
    }

Omitting ``consumer_dag_id`` keeps the usual fan-out to eligible consumers. Supplying it
limits queueing to the selected Dag; it does not override access controls, asset-team
restrictions, paused or draining Dags, or partition mapper rules.
The caller needs permission to create asset events and to create runs for the selected Dag.
A custom asset manager (:ref:`[core] asset_manager_class <config:core__asset_manager_class>`)
that overrides ``register_asset_change`` and ignores ``consumer_dag_id`` can accept the
request and queue the event for every eligible consumer.

A request with ``consumer_dag_id`` is rejected when it could not queue anything for that Dag,
or when the Dag's current state does not allow it:

* ``400``: the Dag is not an eligible consumer of the asset (it does not depend on the asset,
  or team restrictions exclude it). A Dag scheduled only on an asset alias is not eligible,
  because events created through the API are not attached to any alias. Also returned when a
  partitioned Dag gets no partition key, a non-partitioned Dag gets one, or the Dag's partition
  mapper cannot process the key, exceeds its fan-out limit, or produces no partitions.
* ``403``: the caller may not create events for the asset or runs for the Dag.
* ``404``: the asset or the Dag does not exist.
* ``409``: the Dag's serialized definition does not match its current schedule on the asset yet,
  or the Dag is a partitioned Dag whose timetable batches asset events and a partition that the
  input maps to still has pending inputs from an earlier partition definition (see
  `Recovering progress from an old definition`_).

  * After changing a Dag's schedule, wait until the latest definition is serialized before
    sending the event again. :ref:`[core] min_serialized_dag_update_interval
    <config:core__min_serialized_dag_update_interval>` can delay this.
  * If the old and the new definition both schedule on the asset, and both or neither are
    partitioned, the request is not rejected, and a non-partitioned Dag can use the event for a
    run of the old definition.

* ``422``: the request body is invalid, the asset is inactive, or the Dag is paused, draining,
  or stale.

  * Eligibility of a paused or draining Dag is checked only once it is no longer in that state,
    so the request can then still return ``400``.
  * Wait until a stale Dag has been parsed again. If it stays stale, check for import errors,
    and that the Dag file still exists, defines the Dag, and belongs to a configured Dag bundle.

None of these responses creates an asset event. A ``200`` response means that the input was
queued for the selected Dag, not that a Dag run has been created. For a partitioned Dag, the
scheduler can still discard that input if the partition definition changes before the run is
created. When the timetable batches asset events, it can also be discarded if pending progress
for an old definition is written at the same time as the request. Sending the same request
again creates another asset event.

Each accepted request creates a **new asset event**, with a new identity and timestamp. The
event remains in global asset history, and the usual asset listeners and metrics still run.
``consumer_dag_id`` limits only which Dag is queued immediately. With ``catchup=True``
(``False`` by default), a later run of any non-partitioned consumer of the asset may include
the event, as a separate run if batching is disabled. A selected non-partitioned
``catchup=True`` Dag can also pick up older, unconsumed events. See
`Controlling DagRun creation per asset event`_.
As an API-produced event, it does not preserve the original task/run provenance or carry
the producer's ``partition_date``. A temporal partition mapper still derives the partition
date from the key. With an identity mapper, a date can only come from other inputs of the same
pending partition, including ones that arrive later, so a partition whose inputs are all
resent through the API has no ``partition_date``.

With a rollup mapper, only the keys that the window expects count towards a partition. For
example, ``StartOfWeekMapper`` with ``WeekWindow`` expects midnight keys such as
``2024-06-05T00:00:00``. A request with ``2024-06-05T13:00:00`` returns ``200``, but that key
does not count, and the partition keeps waiting for the midnight one.

For example, suppose a ``PartitionedAssetTimetable`` consumer changes from ``A`` to
``A & B``, using identity mappers. B has already published partition ``k`` before the
consumer starts depending on it. After the new Dag definition is parsed and serialized,
A publishes ``k``, leaving the consumer waiting for B. Publish B/``k`` with
``consumer_dag_id`` set to that consumer to supply the missing input without queueing
another event for other B consumers. The old B event is not consumed retroactively.

Recovering progress from an old definition
""""""""""""""""""""""""""""""""""""""""""

If pending progress was created under an **old** set of assets or partition mappers, recover
in the order below. If only the way the assets are combined changes (for example, ``A & B``
to ``A | B``), the pending progress is kept and evaluated against the new condition, so this
procedure does not apply.

#. Wait until the new definition is serialized, and confirm that the Dag is active, that is,
   not paused, draining, or stale.
#. Clear the old queued inputs. For identity mappings, the Dag-scoped request is:

   .. code-block:: text

       DELETE /api/v2/dags/target/assets/queuedEvents?partition_key=k

   The request needs delete permission on assets and edit (``PUT``) permission on the Dag.
   A ``404`` response means that no pending input matched, possibly because the scheduler
   already cleared it. After confirming the Dag ID and source key, continue.
#. Resend every input that the new definition requires.

Clear before you resend. When the timetable batches asset events, a request with
``consumer_dag_id`` returns ``409`` if a partition that the input maps to still has old pending
progress; other partitions are not checked. An event sent without ``consumer_dag_id`` joins the
pending partition for the same key even if that partition belongs to the old definition, and
is then discarded together with it.

The ``partition_key`` filter matches the **source event's partition key**, which may differ from the
consumer's partition key; the ``409`` message about old progress names the consumer's. With
other mappings, clear all contributing source keys for the affected pending progress; a source
key can feed several target partitions. Clearing only some inputs retains the remaining pending
progress. Clearing a source key removes its queued events from every pending partition of the
Dag that they feed, so resend those inputs too. A resent input is queued for every partition it
maps to, including one that already has a Dag run, which can then get another.

The public REST API does not list the source keys of pending partitions, so if you do not know
them, wait until the scheduler logs
``Cleared provisional partition Dag run(s) because the rollup definition (mapper / window)
has changed since they were queued`` for the Dag, then resend the inputs. The message does not
name a partition key and can appear over several scheduler loops, because each loop evaluates a
limited number of pending partitions, so check the result after resending. Nothing is logged if
there was no old pending progress, and the public REST API has no read-only way to confirm that
none is left. If the message has not appeared after the scheduler has had time to evaluate
every pending partition (see the ``scheduler.asset_partitions.pass_duration`` metric), resend
the inputs. If it appears afterwards, check the Dag's runs for the partition key before
resending again. Inputs resent without ``consumer_dag_id`` to a timetable that batches asset
events may have been discarded with the old progress, but see above before resending inputs
that already produced a Dag run.

Neither this recovery procedure nor changing the Dag definition automatically restores
historical events.

Pull-based scheduling (Asset Watchers)
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Instead of relying on external systems to push events, Airflow can **pull** from external event sources directly.
This is done using ``AssetWatcher`` classes and triggers compatible with event-driven scheduling.

* An ``AssetWatcher`` monitors an external source such as a queue or storage system.
* When a relevant event occurs, it updates the corresponding asset and triggers Dag execution.
* Only triggers that inherit from ``BaseEventTrigger`` are compatible, to avoid infinite rescheduling scenarios.

For more details and examples, see :doc:`event-scheduling`.

Advanced asset scheduling with conditional expressions
--------------------------------------------------------

Apache Airflow includes advanced scheduling capabilities that use conditional expressions with assets.
This feature allows you to define complex dependencies for Dag executions based on asset updates, using logical
operators for more control on workflow triggers.

Logical operators for assets
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Airflow supports two logical operators for combining asset conditions:

- **AND (``&``)**: Specifies that the Dag should be triggered only after all of the specified assets have been updated.
- **OR (``|``)**: Specifies that the Dag should be triggered when any of the specified assets is updated.

These operators enable you to configure your Airflow workflows to use more complex asset update conditions, making them more dynamic and flexible.

Example Use
-------------

**Scheduling based on multiple asset updates**

To schedule a Dag to run only when two specific assets have both been updated, use the AND operator (``&``):

.. code-block:: python

    dag1_asset = Asset("s3://dag1/output_1.txt")
    dag2_asset = Asset("s3://dag2/output_1.txt")

    with DAG(
        # Consume asset 1 and 2 with asset expressions
        schedule=(dag1_asset & dag2_asset),
        ...,
    ):
        ...

**Scheduling based on any asset update**

To trigger a Dag execution when either one of two assets is updated, apply the OR operator (``|``):

.. code-block:: python

    with DAG(
        # Consume asset 1 or 2 with asset expressions
        schedule=(dag1_asset | dag2_asset),
        ...,
    ):
        ...

**Complex Conditional Logic**

For scenarios requiring more intricate conditions, such as triggering a Dag when one asset is updated or when both of two other assets are updated, combine the OR and AND operators:

.. code-block:: python

    dag3_asset = Asset("s3://dag3/output_3.txt")

    with DAG(
        # Consume asset 1 or both 2 and 3 with asset expressions
        schedule=(dag1_asset | (dag2_asset & dag3_asset)),
        ...,
    ):
        ...


Scheduling based on asset aliases
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Since asset events added to an alias are just simple asset events, a downstream Dag depending on the actual asset can read asset events of it normally, without considering the associated aliases. A downstream Dag can also depend on an asset alias. The authoring syntax is referencing the ``AssetAlias`` by name, and the associated asset events are picked up for scheduling. Note that a Dag can be triggered by a task with ``outlets=AssetAlias("xxx")`` if and only if the alias is resolved into ``Asset("s3://bucket/my-task")``. The Dag runs whenever a task with outlet ``AssetAlias("out")`` gets associated with at least one asset at runtime, regardless of the asset's identity, unless the asset is skipped because it :ref:`conflicts with an asset that a Dag references <asset_alias_conflicts>`. The downstream Dag is not triggered if no assets are associated to the alias for a particular given task run. This also means we can do conditional asset-triggering.

The asset alias is resolved to the assets during Dag parsing. Thus, if the "min_file_process_interval" configuration is set to a high value, there is a possibility that the asset alias may not be resolved. To resolve this issue, you can trigger Dag parsing.

.. code-block:: python

    with DAG(dag_id="asset-producer"):

        @task(outlets=[Asset("example-alias")])
        def produce_asset_events():
            pass


    with DAG(dag_id="asset-alias-producer"):

        @task(outlets=[AssetAlias("example-alias")])
        def produce_asset_events(*, outlet_events):
            outlet_events[AssetAlias("example-alias")].add(Asset("s3://bucket/my-task"))


    with DAG(dag_id="asset-consumer", schedule=Asset("s3://bucket/my-task")):
        ...

    with DAG(dag_id="asset-alias-consumer", schedule=AssetAlias("example-alias")):
        ...


In the example provided, once the Dag ``asset-alias-producer`` is executed, the asset alias ``AssetAlias("example-alias")`` will be
resolved to ``Asset("s3://bucket/my-task")``. However, the Dag ``asset-alias-consumer`` will have to wait for the next Dag re-parsing
to update its schedule. To address this, Airflow will re-parse the Dags relying on the asset alias ``AssetAlias("example-alias")``
when it's resolved into assets that these Dags did not previously depend on. As a result, both the "asset-consumer" and
"asset-alias-consumer" Dags will be triggered after the execution of Dag ``asset-alias-producer``.


Combining asset and time-based schedules
------------------------------------------

AssetTimetable Integration
~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Asset-aware timetables combine asset expressions with a time-based schedule:

* Use ``AssetOrTimeSchedule`` to create runs both on a timetable and when assets update, producing scheduled runs and asset-triggered runs independently.
* Use ``AssetAndTimeSchedule`` to keep a Dag on a timetable but only create scheduled runs once the referenced assets have been updated.

For more detailed information on asset-aware timetables, refer to :ref:`AssetOrTimeSchedule <asset-timetable-section>`.


Controlling DagRun creation per asset event
---------------------------------------------

.. versionadded:: 3.4.0

Asset-triggered Dags create one Dag run per event by default. Set
``batch_asset_events=True`` on the timetable to consume queued events together
in one run. The :ref:`config:scheduler__batch_asset_events` setting changes the
default for the deployment; an explicit timetable argument takes precedence.
Reparse Dags after changing the setting. Previously serialized timetables without
this option retain batching until they are reparsed.

The option is also available on ``AssetOrTimeSchedule`` and
``PartitionedAssetTimetable``. Asset conditions using ``&`` and partition mappers based on
``RollupMapper`` need several events to satisfy their condition and cannot consume each event
independently, so they default to batching when ``batch_asset_events`` is not set.
Passing ``batch_asset_events=False`` explicitly for them makes timetable validation
raise an error. Single-asset schedules and ``|`` expressions support either mode.

Pending partitioned runs created while batching was disabled are not merged when you
enable batching, so let them finish before changing the setting.

For non-partitioned Dags, per-event run creation respects ``max_active_runs`` and the scheduler's
:ref:`config:scheduler__max_dagruns_to_create_per_loop` budget. Events left over
remain queued for subsequent scheduler passes.

For non-partitioned asset-triggered Dags, ``catchup=False`` consumes only events
queued for that Dag. It does not discard a queued backlog: with batching disabled,
each queued event still produces its own run.

With ``catchup=True``, once queued events satisfy the asset condition, the scheduler
also includes older, unconsumed events for the Dag's scheduled assets and aliases,
including events emitted before the Dag started consuming them. Events already
consumed by a run of that Dag are excluded in both modes. ``batch_asset_events``
controls whether the eligible events produce separate runs or are consumed together.

.. code-block:: python

    from airflow.sdk import DAG, Asset, AssetTriggeredTimetable

    # Each update to "data-file" produces its own DagRun
    with DAG(
        dag_id="per-event-consumer",
        schedule=AssetTriggeredTimetable(
            assets=Asset("s3://bucket/data-file"),
            batch_asset_events=False,
        ),
    ):
        ...

To consume several queued updates to an asset in one run, enable batching:

.. code-block:: python

    with DAG(
        dag_id="combined-consumer",
        schedule=AssetTriggeredTimetable(
            assets=Asset("s3://bucket/orders"),
            batch_asset_events=True,
        ),
    ):
        ...
