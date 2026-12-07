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
   `{"__type": <the discriminator encode_asset_like returns>, "__var": {...}}` in task `inlets` and
   `outlets`, such as `asset`, `asset_alias` or `asset_ref`. Timetables and partition mappers are stored as
   `{"__type": <import path>, "__var": <the class's serialize() output>}`. Asset watcher triggers use
   `{"classpath": <import path>, "kwargs": {...}, "queue": <optional>}`.
2. **What every SDK can author**: `Asset` (name and/or URI, group, extra, watchers, access
   control), `AssetRef` by name or by URI, `AssetAlias`, `AssetWatcher`, `all`/`any` conditions,
   and task `inlets` and `outlets`.
3. **A Lang SDK runtime sends `task_outlets` as a Python task does**, built from its own task
   definitions, aliases included, beside `outlet_events`, with normalized URIs (decision 5). The
   Execution API does not change in the first version. Before the handler runs, the runtime sends
   the existing `ValidateInletsAndOutlets` and fails on an inactive asset, as Python does. A task in
   a Lang SDK Dag uses the inlets and outlets of its own definition. Only a stub TaskHandler, whose
   inlets and outlets are declared on the Python `@task.stub`, gets them from the Python sidecar
   (decision 5).
4. **The Dag processor validates and builds the stored form; each SDK validates on a best-effort
   basis at build time.** [Post-parse steps](#post-parse-steps) lists the steps and the sidecar
   exchange.
   - The Lang SDK Dag processor runs a list of pre-validate steps on the raw Dag JSON, then
     `validate_serialized_dag`, then a list of post-validate steps on the deserialized Dag.
   - URI handlers and the constructors of Python refs run only in a parse-time Python sidecar: one
     per Dag file parse, started only when a Dag has an asset URI or a Python ref.
   - Before any step runs, the Dag processor sends every sidecar request of the file in one exchange
     and waits for the reply in its selector loop, as the supervisor waits for an XCom backend
     call, so other files keep parsing.
   - The exchange has a deadline from the file's import timeout (`[core] dagbag_import_timeout` or
     the `get_dagbag_import_timeout` policy). Passing it, or a sidecar crash, stops the sidecar and
     is an import error for the file.
   - A step error, or a sidecar error for one request, is an import error for that Dag only.
   - `parsing_result` is set after the last step, as today. `validate_serialized_dag` still runs a
     plugin timetable's or mapper's `deserialize()` in the Dag processor manager, and again in the
     API server when the Dag processor publishes through the Execution API.
   - The stored Dag, the UI and `dag_dependencies` show the normalized URI.
   - An SDK checks a subset that needs no Python: a non-empty name or URI, a scheme other than
     `airflow`, a JSON `extra`, and cron and preset syntax.
5. **The runtime normalizes every asset URI it uses, through the Python sidecar.**
   [Run-time asset requests](#run-time-asset-requests) has the messages and the details.
   - Before the handler runs, the runtime sends the declared inlets and outlets and the concrete
     assets in the Dag's schedule condition in one batch, so a bad URI fails the attempt before any
     side effect.
   - It keys events, `task_outlets` and inlet event queries on a concrete asset's name and
     normalized URI, as Python keys them on `AssetUniqueKey`.
   - A stub TaskHandler gets its assets from the Python Dag file instead, with `GetStubTaskAssets`.
   - An error, a sidecar crash or a timeout fails the task, and retries apply, as in Python.
6. **Python references keep the existing envelopes for now.** Each SDK has a `python` module with
   `timetableRef(path, kwargs)`, `partitionMapperRef(path, kwargs)` and `triggerRef(path, kwargs)`.
   `kwargs` are constructor arguments, sent as `encode_trigger` writes them: scalars and arrays pass
   through, and the SDK wraps an object and a typed value in their `BaseSerialization` tags. A
   timetable or mapper ref is sent as `{"__type": <import path>, "__kwargs": {...}}`. The parse-time
   sidecar constructs the class and returns the stored envelope of decision 1 (`BuildTimetables`,
   `BuildPartitionMappers`), and checks that a watcher's trigger is a `BaseEventTrigger`
   (`CheckWatcherTriggers`), so a plugin's `serialize()` format stays private to the plugin and the
   stored format does not change. Future
   Python references, such as callbacks and retry policies, go in the same module.
7. **Every built-in timetable and partition mapper has a typed builder** in each SDK, which sends
   the same `{"__type", "__kwargs"}` shape as a ref. They cover `BUILTIN_TIMETABLES` and
   `BUILTIN_PARTITION_MAPPERS` in `airflow/serialization/encoders.py`, plus the windows and wait
   policies a rollup or fan-out mapper takes. A built-in is constructed in the Dag processor, since
   it is core code, and a plugin class in the sidecar. A built-in can hold a plugin part, such as a
   `partitionMapperRef` in `partitionedAsset` or a `timetableRef` in `assetOrTime`: the Dag
   processor decodes the part's envelope with `decode_timetable` or `decode_partition_mapper`, which
   validation already runs, and builds the built-in around it (`BuildPartitionMappers`,
   `BuildTimetables`). Each SDK's output is therefore a parse-time form that the Dag processor
   turns into the stored form; no SDK copies a class's `serialize()` output. Builder parameters
   follow the Python constructors, including which are required, such as the timezone of a cron
   timetable, and a constructor error is an import error. Positional varargs are sent as a list
   under a fixed key: `mappers` for `ChainMapper` and `ProductMapper`, which need two or more, and
   `crons` for `MultipleCronTriggerTimetable`. A CI test checks that each builder covers every
   constructor parameter, except `presorted` of `EventsTimetable`: the events builder sorts the
   dates itself and does not send it. A duration is sent as seconds. `decode_run_immediately` will
   accept an integer as well as a float, but not a boolean, so an SDK does not need to force a float.
8. **`schedule` accepts a timetable.** Cron expressions and presets keep their current meaning, and
   a timetable is now accepted too. An SDK sends a string schedule as the string in the Dag JSON's
   `timetable` field, which now takes a string, null or a timetable, and `BuildTimetables` turns
   it into a timetable as Python's `_create_timetable` does, with the timezone in the Dag's
   `timezone` field as the SDK writes it today (UTC, or the `start_date` offset in Java, read with
   `parse_timezone`), so `[scheduler] create_cron_data_intervals` applies to a Lang SDK Dag too. No
   schedule is sent as null and becomes `NullTimetable`, as Python's `None` does. An SDK rejects an
   empty or blank string at build time, as TS and Java do today, and keeps its cron and preset check
   (decision 4). A string is accepted only as the whole schedule; a built-in that takes a timetable,
   such as `assetOrTime`, takes a timetable builder. TS and Java widen the field in place; Go
   changes its type, as its ADR records. Durations are seconds and datetimes carry an offset.
   Calendar durations (`relativedelta`) are out of scope; use `timetableRef`.
9. **Accessors take an asset or a ref**, so a stub TaskHandler can name an asset by `name` or `uri`.
   Outlet events and triggering events are on the task context, since they are local. Triggering
   events come from `consumed_asset_events` in the start-up details, so they have no `id` or asset
   `group` and add the source alias names; each SDK gives them their own type. A lookup needs no
   round trip: an `Asset` matches an event's asset by name and normalized URI (decision 5), an
   `AssetNameRef` by name and an `AssetUriRef` by its raw URI, as Python matches them. Inlet events
   and the asset state store (`get`, `set`, `delete`, `clear`) are on the client, since each call is
   a round trip. The asset state store addresses an `Asset` or an `AssetNameRef` by name and an
   `AssetUriRef` by URI, as Python does. It throws for an asset that is not among the task's inlets
   or outlets, as Python raises `KeyError`. It does not take an alias, unlike Python, which expands
   an alias inlet with `GetAssetsByAlias`; that can follow later. When `[workers]
   state_store_backend` is set, the supervisor runs asset state store calls through the Python
   sidecar, which applies the backend as Python does: `set` stores the backend's marker, `get`
   unwraps it and `delete` and `clear` remove the backend object.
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
    silently today. A separate Python change makes them raise
    ([#77759](https://github.com/apache/airflow/pull/77759)), and the SDKs land after it.
12. **A task can read its run's partition.** The `dagRun` of
    [ADR-0018](0018-task-execution-context-across-lang-sdks.md) gains `partitionKey` (string,
    nullable) and `partitionDate` (timestamp, nullable), read from the start-up `dag_run`, as
    Python's task context exposes `partition_key` and `partition_date`.
13. **Not supported for now**: an `@asset`-style asset-producing Dag and a trigger written in a
    Lang SDK. An asset watcher takes a `triggerRef` only.

## Post-parse steps

Each step is a small class. A pre-validate step mutates `data` in place, and the next step sees the
result. A result that is not JSON, such as a mapper object, goes on `ctx`, so a later step reads it
from there and fails clearly when it is missing. A post-validate step reads the Dag from `dag` and
writes only derived fields into `data`, which is what the Dag processor stores.

```python
class RawDagStep(Protocol):
    def sidecar_requests(self, data: dict[str, Any]) -> list[SidecarRequest]: ...  # [] if none
    def apply(self, data: dict[str, Any], ctx: PostParseContext) -> None: ...


class SerializedDagStep(Protocol):
    def apply(self, data: dict[str, Any], dag: SerializedDAG, ctx: PostParseContext) -> None: ...


PRE_VALIDATE_STEPS: list[RawDagStep] = [
    FillConfigDefaults(),
    NormalizeAssets(),
    BuildPartitionMappers(),
    BuildTimetables(),
    CheckWatcherTriggers(),
    FillBatchAssetEvents(),
]
POST_VALIDATE_STEPS: list[SerializedDagStep] = [ApplyTeamRules(), NormalizeLoops(), DeriveDagDependencies()]
```

Pre-validate steps, in order:

- **`FillConfigDefaults`** (no sidecar request): fills the Dag config defaults, as
  `DagSerialization.fill_config_defaults` does today.
- **`NormalizeAssets`** (`NormalizeAssetUri` per concrete asset): runs the checks Python's `Asset`
  runs. A URI-only asset gets the raw URI as its name, and a name-only asset gets its name as its
  URI, before the URI is normalized, as in Python, so the same asset defined in Python and in a Lang
  SDK gets the same key. Writes the normalized URI back in both asset shapes of decision 1 and in
  the partition mapper config. An `AssetUriRef` keeps its raw URI, as in Python.
- **`BuildPartitionMappers`** (`BuildPartitionMapperRef` per plugin mapper): builds each built-in
  mapper, window and wait policy in the Dag processor, decodes each plugin mapper's envelope with
  `decode_partition_mapper`, and puts the mapper objects on `ctx` by location.
- **`BuildTimetables`** (`BuildTimetableRef` per plugin timetable): turns a string or null
  `timetable` into a timetable (decision 8), builds a built-in around the mappers on `ctx` and the
  decoded plugin timetables, and replaces `timetable` with `encode_timetable` of the whole tree.
- **`CheckWatcherTriggers`** (`CheckWatcherTrigger` per asset watcher): fails a trigger that is not
  a `BaseEventTrigger`, as Python does.
- **`FillBatchAssetEvents`** (no sidecar request): fills Python's default when an SDK leaves
  `batch_asset_events` unset: `[scheduler] batch_asset_events`, or true when the condition needs
  batching as Python's `requires_batching` computes it (an `all` over more than one object, directly
  or nested) or a mapper on `ctx` is a rollup.

Post-validate steps, in order:

- **`ApplyTeamRules`**: checks executors and moves tasks to the team's pool, as `_apply_team_rules`
  does today.
- **`NormalizeLoops`**: as `normalize_loops` does today.
- **`DeriveDagDependencies`**: adds the asset `dag_dependencies` with the existing dependency
  detectors on the deserialized Dag and keeps the ones the SDK wrote.

### Sidecar requests

A pre-validate step returns one request per value it cannot handle in core. `sidecar_requests()`
reads only the raw Dag JSON, so `NormalizeAssets` applies the same name and URI fill there too.
`location` is a JSON pointer to the value in the Dag JSON, such as `/timetable` or
`/timetable/__kwargs/timetable`; the sidecar never sees it.

```python
class NormalizeAssetUri(BaseModel):
    uri: str  # raw URI, after the name and URI fill
    location: str


class BuildTimetableRef(BaseModel):
    import_path: str  # the Python class to construct
    kwargs: dict[str, Any]
    location: str


class BuildPartitionMapperRef(BaseModel):
    import_path: str
    kwargs: dict[str, Any]
    location: str


class CheckWatcherTrigger(BaseModel):
    classpath: str
    kwargs: dict[str, Any]
    queue: str | None
    location: str


SidecarRequest = NormalizeAssetUri | BuildTimetableRef | BuildPartitionMapperRef | CheckWatcherTrigger


# One per request in the reply, or SidecarError(error: str).
class NormalizedAssetUri(BaseModel):
    uri: str


class BuiltTimetable(BaseModel):
    envelope: dict[str, Any]  # {"__type", "__var"}, from encode_timetable


class BuiltPartitionMapper(BaseModel):
    envelope: dict[str, Any]  # from encode_partition_mapper


class CheckedWatcherTrigger(BaseModel): ...
```

```mermaid
sequenceDiagram
    participant ST as Pre-validate step
    participant DP as Dag processor
    participant HP as Parse sidecar
    loop each step of each Dag in the file
        ST->>DP: sidecar_requests(data)
    end
    DP->>DP: drop requests that differ only in location
    DP->>HP: one message with every request
    HP->>HP: handle each request on its own
    HP-->>DP: one message: a result or SidecarError per request
    DP->>DP: ctx[(dag_id, location)] = result
    loop each step of each Dag
        DP->>ST: apply(data, ctx)
        ST->>DP: ctx.sidecar_result(location)
        alt SidecarError
            DP->>DP: import error for that Dag
        end
    end
```

- The Dag processor collects the requests of every Dag in the file and drops duplicates that differ
  only in `location`, so the same URI in five places or three Dags is sent once.
- The sidecar handles each request on its own and returns every result in one message. No request
  needs another's result: a ref whose kwargs hold an asset gets the raw URI, and the sidecar's
  `Asset(...)` normalizes it in its constructor, as Python does.
- Every location that asked for a request gets its result or error. Steps rewrite values but never
  move them, so a location stays valid after earlier steps run.

## Run-time asset requests

A runtime holds the raw URI and cannot run `_sanitize_uri`. It sends a supervisor message, and the
supervisor passes it to the per-task Python sidecar, the process that runs the XCom backend today
(`coordinators/_xcom_backend.py`). Provider URI handlers run in neither the supervisor nor the API
server.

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
    schedule_assets: list[AssetProfile]  # concrete assets in the schedule condition
    type: Literal["StubTaskAssets"] = "StubTaskAssets"
```

- **Calls.** The supervisor answers asynchronously, as it does for the XCom backend, so its request
  loop keeps heartbeating. The sidecar runs one call at a time, so the supervisor applies a timeout
  to each call; when it passes, the supervisor stops the sidecar and fails its queued calls.
- **The batch.** The schedule assets include the condition inside `assetOrTime`, `assetAndTime` and
  `partitionedAsset`, so a task can read the triggering events of a schedule asset it does not
  declare, as in Python. Refs and aliases in the schedule need no request, since triggering events
  match them by name, raw URI or alias name (decision 9). An asset that is both declared and in the
  schedule is sent once. The runtime sends again for a URI built at run time, and caches each
  result for the task instance.
- **Outlet refs.** The same batch resolves each ref among the declared outlets with the existing
  `GetAssetByName` or `GetAssetByUri`, since an outlet event needs the asset's name and URI. A
  missing ref is recorded, and an outlet event for it throws when the handler asks for it, as Python
  raises on the accessor lookup. An `AssetUriRef` is sent raw, as Python sends it.
- **Errors.** An error throws in user code, so the task fails and retries apply.
- **Stub TaskHandlers.** A stub TaskHandler cannot tell whether its task declares assets, so it
  always sends `GetStubTaskAssets`. The sidecar imports the Python Dag file once per task instance,
  as [ADR-0016](0016-mapped-tasks-across-lang-sdks.md) does for a mapped stub task, and returns the
  task's inlets and outlets and the schedule assets with normalized URIs, which the runtime uses as
  its batch. When the file does not import or the task is missing, the supervisor reports
  `RescheduleTask` while the task's reschedule count is below `[workers] missing_dag_retries`, as
  Python's task startup does, and otherwise the task fails. When an older supervisor answers with an
  unknown-message error, the runtime uses no assets, as stub tasks do today.

## Flows

Parsing a Lang SDK Dag. The asset rows come from the existing `AssetModelOperation`.

```mermaid
sequenceDiagram
    participant RT as Lang SDK runtime
    participant DP as Lang SDK Dag processor
    participant HP as Python sidecar
    participant DB as Metadata DB
    RT->>DP: Dag JSON with raw asset URIs, timetables and mappers with kwargs
    DP->>DP: collect sidecar_requests() from every pre-validate step
    opt an asset URI or a plugin ref
        DP->>HP: one batch: raw URIs, plugin refs
        HP-->>DP: normalized URIs, plugin envelopes
    end
    DP->>DP: run pre-validate steps, building built-ins around decoded plugin parts
    DP->>DP: validate_serialized_dag, post-validate steps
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
        RT->>SV: NormalizeAssetUris with declared and schedule assets
        SV->>HP: raw URIs
    else a stub TaskHandler
        RT->>SV: GetStubTaskAssets
        SV->>HP: the task instance
        HP->>HP: import the Python Dag file, read the task's and schedule assets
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
    RT->>RT: triggeringAssetEvents filters them by asset key, ref or alias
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
  at run time, so the first version keeps the Execution API unchanged and the follow-up below adds
  it to skip the Dag file import.

## Follow-up: stub TaskHandler assets from the run context

This is not in the first version. It removes the Python Dag file import for a stub TaskHandler that
is not mapped.

```mermaid
sequenceDiagram
    participant API as API server (ti_run)
    participant RT as Lang SDK runtime
    participant SV as Supervisor
    API->>API: read the serialized stub task
    API-->>RT: TIRunContext.stub_task_assets {inlets, outlets, schedule_assets}
    alt stub_task_assets set
        RT->>RT: use it as the batch, no Dag file import
    else unset (older API server)
        RT->>SV: GetStubTaskAssets
    end
```

- `ti_run` fills `stub_task_assets` for every stub task that is not mapped, from the serialized
  Dag, where the Dag processor already stored its inlets, outlets and schedule assets with
  normalized URIs. A stub task with no assets gets empty lists, so for a stub task that is not
  mapped, unset means only an older API server. Other tasks leave it unset. Refs and aliases map
  to `AssetProfile` with their `type`, as `GetStubTaskAssets` returns them.
- The field comes in a new Execution API version, and Cadwyn drops it for an older client.
- A runtime that gets the field uses it as its batch and skips `GetStubTaskAssets`. Without it, the
  runtime sends `GetStubTaskAssets` as in decision 5.
- A mapped stub task still sends `GetStubTaskAssets`, which reuses the Dag file import ADR-0016
  already does, and a URI built at run time still goes through `NormalizeAssetUris`.

## Consequences

- No scheduler, triggerer or Execution API change in the first version. The core changes are:
  - the supervisor: the `NormalizeAssetUris` and `GetStubTaskAssets` handlers and the asset state
    store backend path, all through the Python sidecar process, which must land first;
  - the Lang SDK Dag processor: the registered post-parse steps, one sidecar batch per parse, a
    string or null `timetable` turned into a timetable, and the existing detectors accepting a
    deserialized Dag;
  - `schedule_assets` in `StubTaskAssets`;
  - `decode_run_immediately` accepting an integer.
- Each SDK adds `partitionKey` and `partitionDate` to the `dagRun` of ADR-0018 (decision 12).
- The XCom backend process becomes a Python sidecar process. It runs every partial Python step of
  a Lang SDK task or parse that involves user code or provider code, starting with the XCom
  backend, URI normalization and Python refs.
- Each SDK gains a `python` module as a public interface for referring to objects on the Python
  side. It is the escape hatch for timetables, partition mappers and triggers from providers and
  plugins that have no typed builder.
- A new Lang SDK post-parse feature adds a step to a list instead of editing the Dag processor.
- Each new built-in timetable or mapper needs a builder in each SDK; the parameter coverage test
  fails CI until it has one. A change to a built-in's `serialize()` needs no SDK change.
- A Lang SDK's Dag JSON is a parse-time form, not a stored serialized Dag: only the Dag processor
  turns it into one.
- Every stub TaskHandler pays for a Python Dag file import in the sidecar, as a Python task does,
  so the docs remind users to keep that file light to import. This replaces ADR-0016's rule that
  only a stub task consuming `map()` imports the Dag file, until the follow-up above removes the
  import for a stub task that is not mapped. The worker that runs the stub task needs the Dag
  file's Python dependencies for the sidecar, as [ADR-0016](0016-mapped-tasks-across-lang-sdks.md)
  notes for a mapped stub task. A missing one fails the import, which reschedules and then fails
  the task as decision 5 says.
- Every stub TaskHandler, and every task that declares assets, whose schedule has a concrete asset,
  or that normalizes a URI built at run time, starts the per-task sidecar, which today starts only
  for a custom XCom backend.
- A runtime that gets an unknown-message error for `NormalizeAssetUris` fails the task with a
  message naming the minimum Airflow version. For `GetStubTaskAssets` it uses no assets instead.
- A worker needs the same providers as the Dag processor to normalize a URI the same way, as a
  Python task already does.
