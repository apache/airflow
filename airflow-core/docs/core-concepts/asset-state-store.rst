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

.. _concepts:asset-state-store:

.. spelling:word-list::

   accessors
   subscripted
   subscripting

Asset State Store
=================

.. versionadded:: 3.3

Asset store is a persistent key/value store scoped to an *asset*, independent of any particular DAG run. Unlike :doc:`task state store </core-concepts/task-state-store>`, which is tied to a single task instance, asset state store persists across runs and is logically owned by the asset itself. It is the natural home for cross-run metadata such as watermarks, incremental-load cursors, and per-asset configuration.

Asset store is accessed through the task context via ``context["asset_state_store"]``.


When is ``asset_state_store`` available?
----------------------------------------

When using asset state store within a task, ``context["asset_state_store"]`` is populated for **concrete** :class:`~airflow.sdk.definitions.asset.Asset` inlets and outlets. A task must declare at least one concrete inlet or outlet for ``asset_state_store`` to contain any entries.

If a task has no inlets or outlets and accesses ``context["asset_state_store"]``, a ``KeyError`` is raised at runtime. Declare at least one asset inlet or outlet on the task to use asset state store.

This applies to both the ``@asset`` pattern and the ``@task`` pattern:

.. code-block:: python

    from airflow.sdk import Asset, DAG, asset, task

    my_asset = Asset("my_data", uri="s3://bucket/my_data")


    # @asset Dags implicitly declare the asset as an outlet
    @asset(schedule=None)
    def my_asset_dag(context):
        context["asset_state_store"].set("watermark", "2024-06-01")


    # @task within a @dag requires explicit inlets or outlets
    with DAG("example", schedule=None):

        @task(outlets=[my_asset])
        def my_task(**context):
            context["asset_state_store"].set("watermark", "2024-06-01")

Accessing asset state store using ``context``
---------------------------------------------

An asset becomes available through context["asset_state_store"] when it is included in inlets or outlets. You can then retrieve its asset state store by subscripting context["asset_state_store"] with the asset object.

.. code-block:: python

    from airflow.sdk import Asset, DAG, task

    my_asset = Asset("my_data", uri="s3://bucket/my_data")

    with DAG("example_asset_store", schedule=None):

        @task(inlets=[my_asset], outlets=[my_asset])
        def process(**context):
            asset_state_store = context["asset_state_store"][my_asset]
            watermark = asset_state_store.get("watermark")
            asset_state_store.set("watermark", "2024-06-01")

To see asset state store in-action in a real DAG, checkout the DAG in `example_asset_state_store.py <https://github.com/apache/airflow/blob/main/airflow-core/src/airflow/example_dags/example_asset_state_store.py>`_.

Single-inlet shorthand
~~~~~~~~~~~~~~~~~~~~~~~

For tasks with exactly **one** concrete inlet or outlet, you can call ``get``, ``set``, ``delete``, and ``clear`` directly on ``context["asset_state_store"]`` without subscripting.

.. code-block:: python

    @task(inlets=[my_asset], outlets=[my_asset])
    def process_single(**context):
        asset_state_store = context["asset_state_store"]
        watermark = asset_state_store.get("watermark")
        asset_state_store.set("watermark", "2024-06-01")

If the task has more than one concrete inlet or outlet, calling the shorthand raises a ``ValueError``. Use the subscript form (``context["asset_state_store"][my_asset]``) whenever a task has multiple inlets.


API reference
-------------

The following methods are available on both the per-asset accessor (``context["asset_state_store"][my_asset]``) and the shorthand (``context["asset_state_store"]``) when the task has exactly one inlet. Each has an ``a``-prefixed async counterpart — ``aget``, ``aset``, ``adelete``, ``aclear`` — for use inside ``async`` tasks and watcher triggers.

``get(key, default)``
~~~~~~~~~~~~~~~~~~~~~

Returns the stored JSON value, or the ``default`` value if the key does not exist.

.. code-block:: python

    # Using context
    watermark = context["asset_state_store"][my_asset].get("watermark", default="initial_watermark")

``set(key, value)``
~~~~~~~~~~~~~~~~~~~

Writes or overwrites a key-value pair. Unlike task state store, asset state store has no ``retention`` parameter. Values persist until explicitly deleted or until the asset is deactivated. Like with task state store, ``value`` can be any JSON-compatible type, except for ``None``. This includes:

* ``str``
* ``int``
* ``float``
* ``bool``
* ``list``
* ``dict``

.. code-block:: python

    # Using context
    context["asset_state_store"][my_asset].set("watermark", "2024-06-01T00:00:00Z")

``delete(key)``
~~~~~~~~~~~~~~~

Deletes a single key. No-op if the key does not exist.

.. code-block:: python

    # Using context
    context["asset_state_store"][my_asset].delete("watermark")

``clear()``
~~~~~~~~~~~

Deletes *all* asset state store keys for the asset.

.. code-block:: python

    # Using context
    context["asset_state_store"][my_asset].clear()

``aget``, ``aset``, ``adelete``, ``aclear``
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Async counterparts of ``get``, ``set``, ``delete``, and ``clear``. They take the same arguments and behave identically to their synchronous siblings — ``aset`` has no ``retention`` parameter either — but ``await`` the round-trip to the API server instead of blocking the event loop, so a coroutine can read and advance asset state without stalling other concurrent work.

.. code-block:: python

    watermark = await context["asset_state_store"][my_asset].aget("watermark", default="initial_watermark")
    await context["asset_state_store"][my_asset].aset("watermark", "2024-06-01T00:00:00Z")
    await context["asset_state_store"][my_asset].adelete("watermark")
    await context["asset_state_store"][my_asset].aclear()

Calling the synchronous ``get``/``set``/``delete``/``clear`` from inside an ``async`` task blocks the event loop and defeats the concurrency the coroutine was written for. Use the ``a``-prefixed methods there instead.

Using ``asset_state_store`` inside a Watcher Trigger
-----------------------------------------------------

:class:`~airflow.triggers.base.BaseEventTrigger` subclasses (watcher triggers) can read and write asset state store directly from within ``run()``. The triggerer injects ``self.asset_state_store`` before ``run()`` is called, scoped to the asset or assets this trigger watches. It is not available during ``__init__`` or ``serialize()``, only access it from within ``run()``.

Unlike task-based access (where the asset is identified by an inlet or outlet declaration), the accessor in a watcher trigger is automatically bound to the watched assets, so no subscripting is needed.

Watchers on several assets that use the same trigger class and arguments share one trigger. The accessor then covers all of those assets: ``set`` and ``delete`` apply to every one of them, and ``get`` returns the value from the first asset (by name) that holds the key. ``clear`` still needs exactly one asset, because it would also remove keys that tasks wrote, so a shared trigger should ``delete`` its own keys instead. Tasks and other triggers can use the same assets, so include what the trigger watches in the key name. If a task needs to change a shared trigger's state, it should write the key to every asset the trigger watches: the trigger only reads the first asset by name that holds the key, and its next ``set`` overwrites every copy.

.. note::

   An asset that stops being watched and is watched again later keeps the value it had. If it comes first by name, ``get`` returns that older value, and the trigger may send events again that it already sent.

Saving state with an event
~~~~~~~~~~~~~~~~~~~~~~~~~~

A watcher trigger usually keeps a cursor, such as the last record ID or object version it reported. Saving that cursor with ``aset`` and then yielding the event leaves a gap: ``aset`` is written at once, while the triggerer writes the event to the database a moment later. If the triggerer stops in between, the cursor says the record was reported but no event exists, and the event is lost. Saving after the ``yield`` does not close the gap either.

Pass the cursor in ``asset_state_updates`` of an :class:`~airflow.triggers.base.AssetTriggerEvent` instead. The triggerer saves those keys to every asset the trigger watches in the same database transaction as the asset events, so either both are saved or neither is. If the triggerer stops before that transaction, the restarted trigger reads the previous cursor and sends the event again. An event can therefore be sent twice, but it is not lost.

The new values are readable only after that transaction commits, which happens shortly after the ``yield``. Read the cursor once when ``run()`` starts, and keep it in memory after each event, as in the example below. A trigger that reads it back with ``aget`` after every event gets the old value and sends the same event again. For the same reason, do not also write a key saved with events through ``aset`` or ``adelete``: those are saved at once, so an event still waiting to be saved then overwrites them with its older value.

``asset_state_updates`` was added in Airflow 3.5.0. The values follow the same rules as ``set``. If they cannot be stored after the ``yield``, for example because a worker-side backend cannot reach its storage or the database refuses a key, the triggerer logs a warning and saves the event without them, so a restart sends it again. Two cases are only partly covered by the single transaction:

* A worker-side ``[workers] state_store_backend`` offloads values the same way as ``set``, when the event is yielded, and the database transaction only holds the reference. A backend that writes a key to the same location every time, such as the ObjectStorage backend of the ``common.io`` provider, replaces the stored value before the event is saved.
* A custom ``[state_store] backend`` receives the same session, and shares the transaction only if it writes through that session. The default backend does.

.. code-block:: python

    import asyncio
    from collections.abc import AsyncIterator
    from typing import Any

    from airflow.triggers.base import AssetTriggerEvent, BaseEventTrigger, TriggerEvent


    class PollEventsTrigger(BaseEventTrigger):
        def __init__(self, source: str, waiter_delay: int, **kwargs):
            super().__init__(**kwargs)
            self.source = source
            self.waiter_delay = waiter_delay

        def serialize(self) -> tuple[str, dict[str, Any]]:
            return (
                f"{self.__class__.__module__}.{self.__class__.__qualname__}",
                {"source": self.source, "waiter_delay": self.waiter_delay},
            )

        def _poll_for_new_record(self, source: str, last_seen: str) -> str | None:
            ...  # Add logic for polling a certain source
            return None

        async def run(self) -> AsyncIterator[TriggerEvent]:
            key = f"last_seen_id:{self.source}"
            # Read once: values saved with an event are readable only after the triggerer commits it.
            last_seen = await self.asset_state_store.aget(key, default=0)
            while True:
                new_id = self._poll_for_new_record(
                    source=self.source,
                    last_seen=last_seen,
                )

                if new_id is not None:
                    yield AssetTriggerEvent(
                        {"status": "success", "record_id": new_id},
                        asset_state_updates={key: new_id},
                    )
                    last_seen = new_id

                await asyncio.sleep(self.waiter_delay)

``run()`` is a coroutine, and every trigger on a triggerer shares one event loop, so use the async accessors there. The synchronous methods also work, but they hold the loop for the whole round-trip to the API server.

The corresponding :class:`~airflow.sdk.definitions.asset.AssetWatcher` wires the trigger to the asset:

.. code-block:: python

    from airflow.sdk import Asset, AssetWatcher

    from my_dag.triggers import PollEventsTrigger

    my_asset = Asset(
        name="orders_api",
        watchers=[
            AssetWatcher(
                name="orders_api_watcher",
                trigger=PollEventsTrigger(source="orders", waiter_delay=30),
            )
        ],
    )

    ...

Two assets watched by the same trigger share it, and its state is written to both:

.. code-block:: python

    orders_trigger = PollEventsTrigger(source="orders", waiter_delay=30)

    orders_eu = Asset(name="orders_eu", watchers=[AssetWatcher(name="eu_watcher", trigger=orders_trigger)])
    orders_us = Asset(name="orders_us", watchers=[AssetWatcher(name="us_watcher", trigger=orders_trigger)])

For a trigger that watches one asset, ``self.asset_state_store`` behaves identically to the per-asset accessor described in the task sections above: ``get``, ``set``, ``delete``, ``clear`` and their async counterparts ``aget``, ``aset``, ``adelete``, ``aclear`` are all available. Values written by the trigger are visible to any task that declares ``my_asset`` as an inlet or outlet, and vice versa. A trigger shared by several assets works as described above.

.. note::

   ``self.asset_state_store`` is only available inside :class:`~airflow.triggers.base.BaseEventTrigger` subclasses. Plain :class:`~airflow.triggers.base.BaseTrigger` subclasses (used for task deferral) do not have access to asset state store.


Some Example Use cases
----------------------

Watermark pattern
~~~~~~~~~~~~~~~~~

The canonical use case for asset state store is an incremental-load task that advances a watermark on each run. The watermark is stored on the asset itself so any task that reads or writes that asset can access it. This use case is especially applicable when building things like asset "watchers" using ``BaseEventTrigger``'s.

.. code-block:: python

    from airflow.sdk import Asset, DAG, task

    orders = Asset("orders", uri="s3://data/orders/")

    with DAG("incremental_orders", schedule="@daily"):

        @task(inlets=[orders], outlets=[orders])
        def load_new_orders(**context):
            asset_state_store = context["asset_state_store"]  # single-inlet shorthand

            # Read the last watermark, default to epoch if first run.
            watermark = asset_state_store.get("watermark", default="1970-01-01T00:00:00Z")

            # Fetch only rows created after the watermark.
            rows = fetch_orders_since(watermark)
            if not rows:
                return

            upload_to_warehouse(rows)

            # Advance the watermark to the latest row seen.
            new_watermark = max(r["created_at"] for r in rows)
            asset_state_store.set("watermark", new_watermark)

On each run the task reads the watermark left by the previous run, fetches only the new data, and then advances the watermark. Because asset state store persists across runs, the next run starts exactly where this one left off, even across retries, manual re-runs, or Scheduler restarts.


Lifetime and garbage collection
--------------------------------

Asset store rows persist indefinitely. They are **not** subject to the ``[state_store] default_retention_days`` time-based expiry that applies to task state store.

The only automatic cleanup is an *orphan sweep*: when an asset is deactivated (no ``asset_active`` record exists), its store rows are removed during the next garbage-collection pass. Until that sweep runs, stale rows may exist in the database but cannot be written to. The Execution API resolver filters to active assets only.

To remove asset state store entries explicitly, call ``clear()`` from within a task, or use the REST API.

.. note::

   ``[state_store] clear_on_success`` does **not** clear asset state store. Asset store is cross-run by design, so automatic task-level cleanup would destroy information that the next run depends on. Always clear asset state store explicitly when it is no longer needed.
