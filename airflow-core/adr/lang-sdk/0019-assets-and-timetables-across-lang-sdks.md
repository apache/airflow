<!--
 Licensed to the Apache Software Foundation (ASF) under one
 or more contributor license agreements.  See the NOTICE file
 distributed with this work for additional information
 regarding copyright ownership.  The ASF licenses this file
 to you under the Apache License, Version 2.0 (the
 "License"); you may not use this file except in compliance
 with the License.  You may obtain a copy of the License at

   http://www.apache.org/licenses/LICENSE-2.0

 Unless required by applicable law or agreed to in writing,
 software distributed under the License is distributed on an
 "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 KIND, either express or implied.  See the License for the
 specific language governing permissions and limitations
 under the License.
 -->

# ADR-0019: Assets and Timetables Across Lang SDKs

## Status

Proposed.

## Context

A Lang SDK Dag cannot use assets: it cannot define one, schedule on one, declare inlets or outlets,
or read and emit asset events. Its `schedule` takes only a cron expression or a preset. The runtimes
send `task_outlets: []` and `outlet_events: []` on success, so even a stub TaskHandler behind a
Python `@task.stub` with outlets records no asset event.

This ADR fixes the contract every SDK shares. Each SDK records its own spelling in its own ADR:
[TypeScript](../../../ts-sdk/adr/0005-assets-and-timetables-authoring-interface.md),
[Go](../../../go-sdk/adr/0010-assets-and-timetables-authoring-interface.md) and
[Java](../../../java-sdk/adr/0004-assets-and-timetables-authoring-interface.md).

## Decision

1. **No new stored format.** Assets, refs, aliases and `all`/`any` conditions use
   `encode_asset_like`, flat in the timetable's asset condition and watchers, and wrapped as
   `{"__type": "asset", "__var": {...}}` in task `inlets` and `outlets`. Timetables and partition mappers are stored as
   `{"__type": <import path>, "__var": <the class's serialize() output>}`. Asset watcher triggers use
   `{"classpath": <import path>, "kwargs": {...}, "queue": <optional>}`.
2. **What every SDK can author**: `Asset` (name and/or URI, group, extra, watchers, access
   control), `AssetRef` by name or by URI, `AssetAlias`, `AssetWatcher`, `all`/`any` conditions,
   and task `inlets` and `outlets`.
3. **A Lang SDK runtime sends `task_outlets` as a Python task does**, built from its own task
   definitions, aliases included, beside `outlet_events`, with normalized URIs (decision 5). The
   Execution API does not change. Before the handler runs, the runtime sends the existing
   `ValidateInletsAndOutlets` and fails on an inactive asset, as Python does. A task in a Lang SDK
   Dag uses the inlets and outlets of its own definition. Only a stub TaskHandler, whose inlets and
   outlets are declared on the Python `@task.stub`, gets them from the Python sidecar (decision 5).
4. **The Dag processor validates; each SDK validates on a best-effort basis at build time.** The
   Lang SDK Dag processor runs a registered list of post-parse steps on each Dag a runtime returns.
   Each step is a small object with one method. Steps that fix the raw Dag run before
   `validate_serialized_dag` and steps that need the deserialized Dag run after it:

   ```python
   class PostParseStep(Protocol):
       def apply(self, data: dict[str, Any], dag: SerializedDAG | None, ctx: PostParseContext) -> None: ...


   PRE_VALIDATE_STEPS = [FillConfigDefaults(), NormalizeAssets(), BuildPythonRefs(), FillBatchAssetEvents()]
   POST_VALIDATE_STEPS = [ApplyTeamRules(), NormalizeLoops(), DeriveDagDependencies()]
   ```

   `NormalizeAssets` runs the checks Python's `Asset` runs, including `_sanitize_uri` with the URI
   handlers providers register, and writes the normalized URI back in both asset shapes of decision
   1 and in the partition mapper config. A URI-only asset gets the raw URI as its name, and a
   name-only asset gets its name as its URI, before the URI is normalized, as in Python, so the same
   asset defined in Python and in a Lang SDK gets the same key. An `AssetUriRef` keeps its raw URI,
   as in Python. `FillBatchAssetEvents` fills Python's default when an SDK leaves
   `batch_asset_events` unset: `[scheduler] batch_asset_events`, or true when the condition needs
   batching as Python's `requires_batching` computes it (an `all` over more than one object,
   directly or nested) or a mapper is a rollup, which it reads from the class `BuildPythonRefs`
   built for a mapper ref. `DeriveDagDependencies` adds the asset `dag_dependencies` with the
   existing dependency detectors on the deserialized Dag and keeps the ones the SDK wrote. Any error
   becomes an import error. URI handlers and the constructors of Python refs run only in the
   parse-time Python sidecar, which the steps reach through `ctx`: one sidecar per Dag file parse,
   where a failure for one Dag is an import error for that Dag and a sidecar crash is an import
   error for the file. As today for any Dag, `validate_serialized_dag` still runs a plugin
   timetable's or mapper's `deserialize()` in the Dag processor manager and, when the Dag processor
   publishes through the Execution API, again in the API server. The stored Dag, the UI and
   `dag_dependencies` show the normalized URI. An SDK checks a subset that needs no Python, such as
   a non-empty name or URI, a scheme other than `airflow`, a JSON `extra` and cron syntax.
5. **The runtime normalizes every asset URI it uses, through the Python sidecar.** A runtime holds
   the raw URI and cannot run `_sanitize_uri`, so it sends a new supervisor message,
   `NormalizeAssetUris`. The supervisor passes it to the per-task Python sidecar process, the
   process that runs the XCom backend today (`coordinators/_xcom_backend.py`), and returns each
   normalized URI or an error. It answers asynchronously, as it does for the XCom backend, so its
   request loop keeps heartbeating. The sidecar runs one call at a time, so the supervisor applies a
   timeout to each call; when it passes, the supervisor stops the sidecar and fails its queued
   calls, which fails the task. The runtime sends the declared inlets and outlets in one batch
   before the handler runs, so a bad URI fails the attempt before any side effect, and sends again
   for a URI built at run time. It caches each result for the task instance, then keys triggering
   events, outlet events, `task_outlets` and inlet event queries on a concrete asset's normalized
   URI. An `AssetUriRef` is sent raw, as Python sends it, and the asset state store keys by name or
   by a ref's URI (decision 9). A stub TaskHandler cannot tell whether its task declares assets, so
   it always sends `GetStubTaskAssets` instead: the sidecar imports the Python Dag file, as
   [ADR-0016](0016-mapped-tasks-across-lang-sdks.md) does for a mapped stub task, once per task
   instance, and returns the task's declared inlets and outlets with normalized URIs, which the
   runtime uses as its declared assets. Provider URI handlers run in neither the supervisor nor the
   API server. An error throws in user code, so the task fails and retries apply, as in Python. A
   sidecar crash or timeout fails the task the same way. When the Python Dag file does not import
   or the stub task is missing, `GetStubTaskAssets` fails as Python's task startup does: the
   supervisor reports `RescheduleTask` while the task's reschedule count is below `[workers]
   missing_dag_retries`, and otherwise the task fails and retries apply.

   ```python
   class NormalizeAssetUris(BaseModel):  # runtime to supervisor
       uris: list[str]
       type: Literal["NormalizeAssetUris"] = "NormalizeAssetUris"


   class NormalizedAssetUris(BaseModel):  # the reply, or ErrorResponse
       uris: dict[str, str]  # raw URI to normalized URI
       type: Literal["NormalizedAssetUris"] = "NormalizedAssetUris"


   class GetStubTaskAssets(BaseModel):  # runtime to supervisor, for a stub TaskHandler
       type: Literal["GetStubTaskAssets"] = "GetStubTaskAssets"


   class StubTaskAssets(BaseModel):  # the reply, or ErrorResponse
       inlets: list[AssetProfile]
       outlets: list[AssetProfile]
       type: Literal["StubTaskAssets"] = "StubTaskAssets"
   ```

6. **Python references keep the existing envelopes for now.** Each SDK has a `python` module with
   `timetableRef(path, kwargs)`, `partitionMapperRef(path, kwargs)` and `triggerRef(path, kwargs)`.
   `kwargs` are constructor arguments, sent as `encode_trigger` writes them: scalars and arrays pass
   through, and the SDK wraps an object and a typed value in their `BaseSerialization` tags. A
   timetable or mapper ref is sent as `{"__type": <import path>, "__kwargs": {...}}`.
   `BuildPythonRefs` constructs the class in the Python sidecar at parse time and replaces it with
   the stored envelope of decision 1, and checks that a watcher's trigger is a `BaseEventTrigger`,
   as Python does, so a plugin's `serialize()` format stays private to the
   plugin and the stored format does not change. Future Python references, such as callbacks and retry
   policies, go in the same module.
7. **Every built-in timetable and partition mapper has a typed builder** in each SDK, which writes
   the stored envelope directly. They cover `BUILTIN_TIMETABLES` and `BUILTIN_PARTITION_MAPPERS` in
   `airflow/serialization/encoders.py`, plus the windows and wait policies a rollup or fan-out mapper
   takes. Builder parameters follow the Python constructors, including which are required, such as
   the timezone of a cron timetable. A cron builder resolves a preset to its cron expression, as
   Python's constructor does. CI generates golden JSON from Python's encoders for each
   built-in. Each SDK's conformance tests check that its builders produce the same JSON, and that
   `decode_timetable` or `decode_partition_mapper` reads it back. A CI test also checks that each
   builder covers every constructor parameter, except `presorted` of `EventsTimetable`, which the
   stored form drops. A duration is sent as seconds. `decode_run_immediately` will accept an
   integer as well as a float, but not a boolean, so an SDK does not need to force a float.
8. **`schedule` accepts a timetable.** Cron expressions and presets keep their current meaning, and
   a timetable is now accepted too. TS and Java widen the field in place; Go changes its type, as
   its ADR records. Durations are seconds and datetimes carry an offset. Calendar
   durations (`relativedelta`) are out of scope; use `timetableRef`.
9. **Accessors take an asset or a ref**, so a stub TaskHandler can name an asset by `name` or `uri`.
   Outlet events and triggering events are on the task context, since they are local. Triggering
   events come from `consumed_asset_events` in the start-up details, so they have no `id` or asset
   `group` and add the source alias names; each SDK gives them their own type. A lookup needs no
   round trip: an `Asset` or an `AssetNameRef` matches an event's asset by name, which is unique and
   never normalized, and an `AssetUriRef` matches by its raw URI, as the server matches it in
   Python. Inlet events and the asset state store (`get`, `set`, `delete`, `clear`) are on the
   client, since each call is a round trip. The asset state store addresses an `Asset` or an
   `AssetNameRef` by name and an `AssetUriRef` by URI, as Python does. It throws for an asset that
   is not among the task's inlets or outlets, as Python raises `KeyError`. It does not take an
   alias, unlike Python, which expands an alias inlet with `GetAssetsByAlias`; that can follow
   later. When `[workers] state_store_backend` is set, the supervisor runs asset state store calls
   through the Python sidecar, which applies the backend as Python does: `set` stores the backend's
   marker, `get` unwraps it and `delete` and `clear` remove the backend object.
10. **Inlet events take the same filters as Python**: `after` (`>=`), `before` (`<=`),
   `ascending` (default true), `limit`, exact partition key, partition key pattern, and `extra`
   key/value pairs that must all match, as `GetAssetEventByAsset` and `GetAssetEventByAssetAlias`
   define them. Each SDK names its parameter type `InletEventQueryParams` and adds `first()` and
   `last()`, which send `limit: 1` in ascending or descending order. Asking for inlet events on an
   asset that is not among the task's inlets throws, as Python raises `KeyError`.
11. **Outlet events serialize as
    [`_serialize_outlet_events`](https://github.com/apache/airflow/blob/76c71156732a1bb39c7e67bf4d4fd5a756953bd3/task-sdk/src/airflow/sdk/execution_time/task_runner.py#L1516)
    does.** `extra` is a JSON object. A
    partition key is a non-blank string of at most 250 characters, and is rejected on an alias, as
    in Python. An alias event names a destination asset or ref and its `extra`; it registers only
    when the alias is among the task's outlets. On `add()` the runtime resolves the destination as
    Python does: it only normalizes a concrete asset's URI (decision 5), and the server creates a
    missing destination asset. It fetches a ref with the existing `GetAssetByName` or
    `GetAssetByUri` message, since the event needs the asset's name, URI and `extra`, and a missing
    ref throws. Two cases throw: an alias event on a non-alias accessor, and an
    outlet event for an asset that is not among the task's outlets. Python drops these events
    silently today. A separate Python change makes them raise, and the SDKs land after it.
12. **Not supported for now**: an `@asset`-style asset-producing Dag and a trigger written in a
    Lang SDK. An asset watcher takes a `triggerRef` only.

## Flows

Parsing a Lang SDK Dag. The asset rows come from the existing `AssetModelOperation`.

```mermaid
sequenceDiagram
    participant RT as Lang SDK runtime
    participant DP as Lang SDK Dag processor
    participant HP as Python sidecar
    participant DB as Metadata DB
    RT->>DP: Dag JSON with raw asset URIs and Python refs with kwargs
    DP->>HP: raw URIs, Python refs
    HP-->>DP: normalized URIs, serialize() output
    DP->>DP: pre-validate steps, validate_serialized_dag, post-validate steps
    alt a step fails
        DP->>DB: import error
    else all steps pass
        DP->>DB: serialized Dag with normalized URIs
        DP->>DB: assets, aliases, schedule and task references, watcher triggers
    end
```

URI normalization at run time. Every later flow uses the cached normalized URIs.

```mermaid
sequenceDiagram
    participant RT as Lang SDK runtime
    participant SV as Supervisor
    participant HP as Python sidecar
    alt a task in a Lang SDK Dag
        RT->>SV: NormalizeAssetUris with declared inlets and outlets
        SV->>HP: raw URIs
    else a stub TaskHandler
        RT->>SV: GetStubTaskAssets
        SV->>HP: the task instance
        HP->>HP: import the Python Dag file, read the task's inlets and outlets
    end
    HP-->>SV: normalized URIs or an error
    SV-->>RT: NormalizedAssetUris, StubTaskAssets or ErrorResponse
    RT->>RT: cache, or throw in user code on an error
    RT->>SV: ValidateInletsAndOutlets
    RT->>RT: the handler
```

Task start. Triggering events need no core change.

```mermaid
sequenceDiagram
    participant SCH as Scheduler
    participant SV as Supervisor
    participant API as Execution API
    participant RT as Lang SDK runtime
    SCH->>SCH: create a Dag run from queued asset events
    SV->>API: start the task instance
    API-->>SV: run context with consumed_asset_events
    SV-->>RT: start-up details
    RT->>RT: triggeringAssetEvents filters them by normalized asset key or alias
```

Task success. Everything after the runtime is the Python task path, unchanged.

```mermaid
sequenceDiagram
    participant RT as Lang SDK runtime
    participant SV as Supervisor
    participant API as Execution API
    participant DB as Metadata DB
    RT->>SV: SucceedTask with normalized task_outlets and outlet_events
    SV->>API: set the task instance state to success
    API->>DB: an asset event per outlet asset, or per outlet event on it
    API->>DB: alias events link the alias and create a missing destination asset
    API->>DB: queue the Dag runs of consumers, partitioned or not
```

Inlet event queries and asset state store calls.

```mermaid
sequenceDiagram
    participant RT as Lang SDK runtime
    participant SV as Supervisor
    participant HP as Python sidecar
    participant API as Execution API
    RT->>SV: inlet event query or asset state store call, with normalized URIs
    alt an asset state store call with state_store_backend set
        SV->>HP: the call
        HP->>SV: asset state store call with the backend marker
        SV->>API: the call
        API-->>SV: result
        SV-->>HP: result
        HP-->>SV: result with the marker unwrapped
    else otherwise
        SV->>API: the call as is
        API-->>SV: result
    end
    SV-->>RT: result
```

Asset watchers and asset-triggered scheduling run as they do for a Python Dag, from the rows the
parsing flow writes.

## Alternatives considered

- **Deliver the normalized declared assets from the stored Dag.** The Dag processor already stores
  normalized inlets and outlets for every task, stub tasks included, so the run context could carry
  them. It needs an Execution API change, and a runtime still needs the sidecar for a URI it builds
  at run time, so this ADR keeps the Execution API unchanged.

## Consequences

- No scheduler, triggerer or Execution API change. The core changes are:
  - the supervisor: the `NormalizeAssetUris` and `GetStubTaskAssets` handlers and the asset state
    store backend path, all through the Python sidecar process, which must land first;
  - the Lang SDK Dag processor: the registered post-parse steps, a Python sidecar per parse, and
    the existing detectors accepting a deserialized Dag;
  - `decode_run_immediately` accepting an integer;
  - `EventsTimetable`'s stored form keeping `_summary`, which its `deserialize()` reads and its
    encoder drops today, so its golden fixture decodes;
  - the golden fixtures and their decode check.
- The XCom backend process becomes a Python sidecar process. It runs every partial Python step of
  a Lang SDK task or parse that involves user code or provider code, starting with the XCom
  backend, URI normalization and Python refs.
- Each SDK gains a `python` module as a public interface for referring to objects on the Python
  side. It is the escape hatch for timetables, partition mappers and triggers from providers and
  plugins that have no typed builder.
- A new Lang SDK post-parse feature adds a step to a list instead of editing the Dag processor.
- Each new built-in timetable or mapper needs a builder in each SDK; the golden fixtures fail CI
  until it has one.
- Every stub TaskHandler pays for a Python Dag file import in the sidecar, as a Python task does,
  so the docs remind users to keep that file light to import. This replaces ADR-0016's rule that
  only a stub task consuming `map()` imports the Dag file. A later optimization can skip the import:
  the run context, which `ti_run` already fills from the serialized stub task, could say whether
  the task has inlets or outlets. Its worker needs the Dag
  file's Python dependencies, as [ADR-0016](0016-mapped-tasks-across-lang-sdks.md) notes for a
  mapped stub task, and a missing one fails the task instance.
- Every task that uses assets starts the per-task sidecar, which today starts only for a custom
  XCom backend.
- A runtime that gets an unknown-message error for `NormalizeAssetUris` or `GetStubTaskAssets`
  fails the task with a message naming the minimum Airflow version.
- A worker needs the same providers as the Dag processor to normalize a URI the same way, as a
  Python task already does.
