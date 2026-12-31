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

Accepted.

## Context

A Lang SDK Dag cannot use assets: it cannot define one, schedule on one, declare inlets or outlets,
or read and emit asset events. Its `schedule` takes only a cron expression or a preset. The runtimes
send `task_outlets: []` and `outlet_events: []` on success, so even a `@task.stub` task with
outlets records no asset event.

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
2. **What every SDK can author**: `Asset` (name and/or URI, group, extra, description, watchers,
   access control), `AssetRef` by name or by URI, `AssetAlias`, `AssetWatcher`, `all`/`any`
   conditions, and task `inlets` and `outlets`.
3. **A Lang SDK runtime sends `task_outlets` as a Python task does**, built from its own task
   definitions, aliases included, beside `outlet_events`, with normalized URIs (decision 5). Before
   the handler runs, the runtime sends the existing `ValidateInletsAndOutlets` and fails on an
   inactive asset, as Python does. Every Lang SDK task gets its inlets and outlets from the run
   context (decision 5). For a `@task.stub` task they are the ones declared on
   `@task.stub`.
4. **The Dag processor validates and builds the stored form; each SDK validates on a best-effort
   basis at build time.** [Post-parse steps](#post-parse-steps) lists the steps and the sidecar
   exchange.
   - The Lang SDK Dag processor runs the pre-validate steps on the raw Dag JSON, then
     `validate_serialized_dag`, then the post-validate steps on the deserialized Dag, each in order.
   - URI handlers and the constructors of Python refs run only in a parse-time Python sidecar: one
     per Dag file parse, started only when a Dag has an asset URI or a Python ref.
   - Before any step runs, the Dag processor sends every sidecar request of the file in one exchange
     and waits for the reply in its selector loop, as the supervisor waits for an XCom backend
     call, so other files keep parsing.
   - The exchange has a deadline from the file's import timeout (`[core] dagbag_import_timeout` or
     the `get_dagbag_import_timeout` policy). Passing it, or a sidecar crash, stops the sidecar and
     is an import error for the file. An import timeout of 0 or less means none, so the exchange then
     has no deadline of its own. In the Dag processor manager, `[dag_processor]
     dag_file_processor_timeout` still bounds the whole processor. The DagBag path,
     `LangSDKDagFileProcessorProcess.run()`, is bound by the import timeout alone once the runtime
     has reported its schema version, so it falls back to `dag_file_processor_timeout` for the
     exchange when there is no import timeout.
   - The Lang SDK Dag processor stops the parse sidecar in `kill()` and `close()`, also after the
     runtime has exited, where the base `kill()` returns early. A file dropped for a processor
     timeout, a removal or a shutdown therefore does not leave a sidecar running.
   - A step error, or a sidecar error for one request, is an import error for that Dag only.
   - When the runtime's parse result arrives, the Dag processor records that it has one and rejects
     a second, as it does today. It sets `parsing_result` after the last step. The runtime may exit
     while the exchange runs, so the file is ready only once the runtime has exited and the
     exchange has finished. The import-timeout kill covers the runtime until its result arrives, and
     the exchange deadline covers the rest. The "exited without a parse result" import error applies
     only when no result arrived.
   - `validate_serialized_dag` still runs a registered plugin timetable's or mapper's
     `deserialize()` in the Dag processor manager, and in the API server when the Dag processor
     publishes through the Execution API, as it does for a Python Dag. That is code the Deployment
     Manager installed, which the scheduler also runs. The sidecar keeps only Dag-author input, such
     as constructor kwargs and URI handlers, out of the manager.
   - The stored Dag, the UI and `dag_dependencies` show the normalized URI.
   - An SDK checks a subset that needs no Python: a non-empty name or URI, a scheme other than
     `airflow`, a JSON `extra`, and cron and preset syntax.
5. **Every Lang SDK task gets its assets already normalized in the run context.**
   [Run-time asset requests](#run-time-asset-requests) has the messages and the details.
   - `TIRunContext.task_assets` holds the task's inlets and outlets and the concrete assets in the
     Dag's schedule condition, copied from the stored Dag, whose URIs the Dag processor normalized
     at parse time. No URI handler and no user code runs on the worker for them.
   - The runtime keys events, `task_outlets` and inlet event queries on a concrete asset's name and
     normalized URI, as Python keys them on `AssetUniqueKey`.
   - A URI built at run time, such as an alias destination, goes through the per-task Python
     sidecar. So does every declared and schedule asset of a task in a Lang SDK Dag when the API
     server is older and `task_assets` is `None`.
   - An error, a sidecar crash or a timeout fails the task, and retries apply, as in Python.
6. **Python references keep the existing envelopes for now.** Each SDK has a `python` module with
   `timetableRef(path, kwargs)`, `partitionMapperRef(path, kwargs)` and `triggerRef(path, kwargs,
   queue)`, where `queue` is the optional triggerer queue. `kwargs` are constructor arguments, sent
   as `encode_trigger` writes them. An SDK accepts only values with a Python counterpart and rejects
   any other at build time:
   - a string, number, boolean, null, list or string-keyed map, as the same JSON value;
   - a datetime with an offset, as a `datetime`, and a duration, as a `timedelta`;
   - an asset, ref, alias or `all`/`any` condition, as its Python class.

   Scalars pass through. The SDK encodes a list element by element and wraps a map and a typed
   value in their `BaseSerialization` tags, at any depth. NaN and infinite numbers are rejected at
   build time. A timetable or mapper ref is sent as `{"__type": <import path>, "__kwargs": {...}}`.
   The parse-time sidecar accepts only an import path that the decoders accept, a core class or one
   a plugin registers (`is_core_*_import_path`, `find_registered_custom_*`), and fails any other
   before importing it. A watcher trigger class must be a `BaseEventTrigger`, checked before it is
   constructed. The sidecar then constructs the class and returns its stored form
   (`BuildTimetables`, `BuildPartitionMappers`, `BuildWatcherTriggers`), so a plugin's `serialize()`
   format stays private to the plugin and the stored format does not change. Future Python
   references, such as callbacks and retry policies, go in the same module.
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
   `crons` for `MultipleCronTriggerTimetable`. Core commits a generated JSON snapshot that maps the
   import path of a built-in timetable to the JSON Schema of its `__kwargs`. It lists a timetable
   only when every constructor argument has a JSON form, which leaves out the timetables that take
   assets. It does not cover partition mappers yet. A prek hook keeps the snapshot current. Each
   SDK vendors it, as it vendors `dag-schema.json`, and a CI test checks that each builder covers
   every argument in it. The snapshot leaves out `presorted` of `EventsTimetable`, since the events
   builder sorts the dates itself. A duration is sent as seconds, and the Dag processor passes it
   to the constructor as a `timedelta`. A boolean `run_immediately` is passed as is.
8. **`schedule` accepts a timetable.** A cron expression or preset follows Python's meaning, and
   a timetable is now accepted too. An SDK sends a string schedule as the string in the Dag JSON's
   `timetable` field, which now takes a string, null or a timetable, and `BuildTimetables` turns
   it into a timetable as Python's `_create_timetable` does, with the timezone in the Dag's
   `timezone` field as the SDK writes it today (UTC, or the `start_date` offset in Java, read with
   `parse_timezone`), so `[scheduler] create_cron_data_intervals` applies to a Lang SDK Dag too. No
   schedule is sent as null and becomes `NullTimetable`, as Python's `None` does. An SDK rejects an
   empty or blank string at build time, as TS and Java do today, and keeps its cron and preset check
   (decision 4). A string is accepted only as the whole schedule; a built-in that takes a timetable,
   such as `assetOrTime`, takes a timetable builder, and every SDK rejects `none()` there at build
   time. TS and Java widen the field in place; Go
   changes its type, as its ADR records. Durations are seconds and datetimes carry an offset.
   Calendar durations (`relativedelta`) are out of scope; use `timetableRef`.
9. **Accessors take an asset or a ref**, so the handler behind a `@task.stub` task can name an asset by `name` or `uri`.
   Outlet events and triggering events are on the task context, since they are local unless a call
   needs a ref or a URI that the run context does not hold. Triggering events come from
   `consumed_asset_events` in the start-up details, so they have no `id` or asset `group` and add
   the source alias names; each SDK gives them their own type. An `Asset` matches an event's asset
   by name and normalized URI (decision 5). `task_assets` holds the URI of an asset the task
   declares or the Dag schedules on, and any other `Asset`, such as one a `@task.stub` handler
   defines itself, goes through `NormalizeAssetUris`. A ref is resolved as Python resolves it, on
   first use: the runtime fetches the asset with `GetAssetByName` or `GetAssetByUri`, caches it for
   the task instance and matches by its name and URI. A missing asset throws, and an asset with no
   events gives an empty list. Since `triggeringAssetEvents` can make a round trip, it returns a
   promise in TypeScript and an error in Go, and blocks in Java. Inlet events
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
    missing destination asset.
    - A ref is resolved lazily, as in Python. Accessing an outlet event by ref, to set its `extra`
      or partition key, or adding a ref to an alias fetches the asset with the existing
      `GetAssetByName` or `GetAssetByUri` message on first use and caches it, since the event needs
      the asset's name, URI and `extra`. A missing ref throws. These calls can make a round trip, so
      TypeScript returns a promise from them and Go returns an error. Java blocks.
    - An outlet event is valid when its asset is among the task's outlets. A concrete asset matches
      an outlet `Asset` by name and normalized URI, and an outlet declared as a name or URI ref
      when that ref resolves to the same asset. The runtime resolves only the outlet refs that
      share the asset's name or URI, as #77759 does, so other refs cost no round trip. An outlet
      ref that the server cannot find matches no asset. An alias matches an alias outlet by name.
      The check can need a round trip, so TypeScript and Go run it in the accessor's methods and
      Java in `outletEvents`.
    - Three cases are invalid: an alias event on a non-alias accessor, an outlet event for an
      asset that is not among the task's outlets, and one for an `Asset` that has the same name
      or URI as an outlet but is a different asset. Python drops these events silently today.
      [#77759](https://github.com/apache/airflow/pull/77759) adds `[core] outlet_events_check_level`
      to Python. Its default, `log`, logs an error and drops the event, and `raise` raises an
      error. The SDKs always throw, and Go returns an error, whatever the option is set to. The
      option exists to migrate existing Python Dags gradually, and a Lang SDK Dag has none to
      migrate. The user-facing docs state this difference from Python. The SDKs land after
      #77759.
12. **A task can read its run's partition.** The `dagRun` of
    [ADR-0018](0018-task-execution-context-across-lang-sdks.md) has `partitionKey` (string, nullable)
    and `partitionDate` (timestamp, nullable). Each SDK reads them from the start-up `dag_run`, as
    Python's task context exposes `partition_key` and `partition_date`.
13. **Not supported for now**: an `@asset`-style asset-producing Dag and a trigger written in a
    Lang SDK. An asset watcher takes a `triggerRef` only. Python's `yield Metadata(...)` has no
    counterpart; a task writes the same `extra` and alias events through outlet events
    (decision 11).
14. **An SDK that sends this Dag JSON declares a new `supervisor_schema_version`.** Even a plain
    `@daily` schedule is now sent as a string, which an older core's `validate_serialized_dag`
    rejects. An older core does not know the new version, so parsing the bundle fails with an
    import error and launching its task fails with a `TaskLaunchError` that does not retry. The
    same version adds `task_assets` and `NormalizeAssetUris` to the supervisor schema, and a
    `VersionChange` drops `task_assets` for a runtime on an older version. For a task with outlets
    on such a runtime, the supervisor logs a warning, since that runtime sends an empty
    `task_outlets`; the task otherwise runs as today. Each SDK ADR records the version.

## Post-parse steps

Each step is a small class. A pre-validate step mutates `data` in place, and the next step sees the
result. A result that is not JSON, such as a mapper object, goes on `ctx`, so a later step reads it
from there and fails clearly when it is missing. A post-validate step reads the Dag from `dag` and
writes only derived fields into `data`, which is what the Dag processor stores.

```python
class RawDagStep(ABC):
    def sidecar_requests(self, data: dict[str, Any]) -> list[SidecarRequest]:
        return []  # a step that needs the sidecar overrides this

    @abstractmethod
    def apply(self, data: dict[str, Any], ctx: PostParseContext) -> None: ...


class SerializedDagStep(ABC):
    @abstractmethod
    def apply(self, data: dict[str, Any], dag: SerializedDAG, ctx: PostParseContext) -> None: ...


PRE_VALIDATE_STEPS: tuple[RawDagStep, ...] = (
    FillConfigDefaults(),
    NormalizeAssets(),
    BuildPartitionMappers(),
    BuildWatcherTriggers(),
    BuildTimetables(),
)
POST_VALIDATE_STEPS: tuple[SerializedDagStep, ...] = (
    ApplyTeamRules(),
    NormalizeLoops(),
    CheckMappedTasks(),
    DeriveDagDependencies(),
)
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
- **`BuildWatcherTriggers`** (`BuildWatcherTrigger` per asset watcher): the sidecar constructs the
  trigger and replies with `encode_trigger` of it, so a wrapper such as `MessageQueueTrigger` is
  stored as the provider trigger it wraps, as in Python. It fails a trigger that is not a
  `BaseEventTrigger`, or whose constructor warns that an argument is deprecated, such as a broker
  URI in `MessageQueueTrigger`'s `queue` or its `trigger_queue`. The stored `queue` is the ref's
  queue when set, otherwise the trigger's own; both set to different values is an error. The step
  replaces the watcher's trigger with the result.
- **`BuildTimetables`** (`BuildTimetableRef` per plugin timetable): turns a string or null
  `timetable` into a timetable (decision 8), builds a built-in around the mappers on `ctx` and the
  decoded plugin timetables, and replaces `timetable` with `encode_timetable` of the whole tree. An
  unset `batch_asset_events` is left out of the kwargs, so the constructor applies Python's default:
  `[scheduler] batch_asset_events`, or true when the condition or a rollup mapper needs batching. A
  `{"__type", "__var"}` envelope, which a bundle built before this ADR sends for a cron, `@once` or
  null schedule, passes through unchanged, and `validate_serialized_dag` decodes it as today.

Post-validate steps, in order:

- **`ApplyTeamRules`**: checks executors and moves tasks to the team's pool, as `_apply_team_rules`
  does today.
- **`NormalizeLoops`**: as `normalize_loops` does today.
- **`CheckMappedTasks`**: as `check_mapped_tasks` does today, so a bad mapped Dag is an import
  error and does not fail at run time.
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


class BuildWatcherTrigger(BaseModel):
    classpath: str
    kwargs: dict[str, Any]
    queue: str | None  # the ref's triggerer queue
    location: str


SidecarRequest = NormalizeAssetUri | BuildTimetableRef | BuildPartitionMapperRef | BuildWatcherTrigger


# One per request in the reply, or SidecarError(error: str).
class NormalizedAssetUri(BaseModel):
    uri: str


class BuiltTimetable(BaseModel):
    envelope: dict[str, Any]  # {"__type", "__var"}, from encode_timetable


class BuiltPartitionMapper(BaseModel):
    envelope: dict[str, Any]  # from encode_partition_mapper


class BuiltWatcherTrigger(BaseModel):
    trigger: dict[str, Any]  # {"classpath", "kwargs", "queue"}, from encode_trigger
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
- Every location that asked for a request gets its result or error. `BuildWatcherTriggers`
  replaces only a watcher's trigger, which no other request points into. `BuildTimetables` replaces
  `timetable` and is the last step that reads a sidecar result, so every location still points into
  the raw Dag JSON when its step reads it.

## Run-time asset requests

A runtime holds raw URIs and cannot run `_sanitize_uri`. The assets a task declares or schedules on
come normalized in the run context. For a URI built at run time, the runtime sends a supervisor
message, and the supervisor passes it to the per-task Python sidecar, the generic sidecar under
[`coordinators/_sidecar/`](https://github.com/apache/airflow/tree/ce43c1301395a8224508aac4335252bcbecb4472/task-sdk/src/airflow/sdk/coordinators/_sidecar)
that runs the XCom backend today. Provider URI handlers run in neither the supervisor nor the API server.

```python
class NormalizeAssetUris(BaseModel):  # runtime to supervisor
    uris: list[str]
    type: Literal["NormalizeAssetUris"] = "NormalizeAssetUris"


class NormalizedAssetUris(BaseModel):  # the reply, or ErrorResponse
    uris: dict[str, str]  # raw URI to normalized URI
    type: Literal["NormalizedAssetUris"] = "NormalizedAssetUris"


class TaskAssets(BaseModel):
    inlets: list[AssetProfile]
    outlets: list[AssetProfile]
    schedule_assets: list[AssetProfile]  # concrete assets in the schedule condition


class TIRunContext(BaseModel):  # existing Execution API model, one new field
    ...
    task_assets: TaskAssets | None = None  # set for every Lang SDK task, None otherwise
```

- **Calls.** The supervisor answers asynchronously, as it does for the XCom backend, so its request
  loop keeps heartbeating. The sidecar runs one call at a time, and `NormalizeAssetUris` has its
  own timeout. The sidecar stops a call that runs past it, and that call fails. If the process does
  not stop within a short margin, or crashes, the supervisor replaces it and sends the queued calls
  to the new process, as for the XCom backend, so one slow URI handler does not fail an unrelated
  call. After three processes are lost in a row, it starts no more and the queued calls fail.
- **The run context.** `ti_run` sets `task_assets` inside its existing `is_stub` gate, which every
  task in a Lang SDK Dag and every Python `@task.stub` passes, mapped or not. It copies the task's
  inlets and outlets and the Dag's schedule assets from the serialized Dag. Their URIs are already
  normalized: by `NormalizeAssets` for a Lang SDK Dag, and by `Asset` running `_sanitize_uri` when
  the Dag processor parses a Python Dag file. So `ti_run` runs no URI handler and no user code. A
  mapped task reads its inlets and outlets from `partial_kwargs`, so they are the same for every
  map index. Refs and aliases map to `AssetProfile` with their `type`, and a task with no assets
  gets empty lists.
- **Schedule assets.** They include the condition inside `assetOrTime`, `assetAndTime` and
  `partitionedAsset`, so a task can read the triggering events of a schedule asset it does not
  declare, as in Python. Refs and aliases in the schedule are left out, since triggering events
  resolve a ref through the server and match an alias by name (decision 9). An asset that is both
  declared and in the schedule is in every list it belongs to.
- **Own definitions.** A task in a Lang SDK Dag finds a concrete asset of its own definition in
  `task_assets` by name, which is unique among active assets, and takes its normalized URI. It
  does so only when the asset's URI is the one its Dag definition declares for that name. Any other
  `Asset`, such as one a `@task.stub` handler defines itself or one with a declared name but another
  URI, takes the path in "URIs built at run time", so the outlet check compares normalized URIs.
- **Refs.** Before the handler runs, the runtime resolves each inlet ref with the existing
  `GetAssetByName` or `GetAssetByUri`, as Python's `build_lookups` does, so `inletEvents(asset)`
  matches an inlet declared as a ref. A missing inlet ref fails the task before the handler runs.
  An outlet ref is resolved on first use (decision 11): when the handler uses an event for the ref
  itself, or checks a concrete asset against the outlets that share its name or URI. A missing ref
  throws when the handler uses it, as Python's accessor raises, and matches no concrete asset. In
  `task_outlets` an outlet ref is sent as it is, and the server skips a missing one with a warning,
  as for a Python task. An `AssetUriRef` is sent raw, as Python sends it.
- **URIs built at run time.** The runtime sends `NormalizeAssetUris` for a URI that is not in
  `task_assets`, such as an alias destination, and caches each result for the task instance. When
  `task_assets` is `None`, the API server is older than the worker. A task in a Lang SDK Dag then
  sends its declared and schedule assets the same way before the handler runs, and a `@task.stub`
  task uses no assets, as stub tasks do today.
- **Errors.** An error throws in user code, so the task fails and retries apply.
- **Version skew.** The field comes in a new Execution API version, and Cadwyn drops it for an
  older client. A task that declares outlets would succeed on such a client without its asset
  events, so `ti_run` fails the task instance through its normal failure handling, honoring its
  retries, commits the failure and then answers 422 with the reason
  `task_assets_need_newer_client`. It commits first because the route's session rolls back when the
  handler raises, which would leave the task instance queued and its failure reported as killed
  externally. A retry on an upgraded worker then emits the events. A task with only inlets, or no
  assets, still runs on an older client, as today.
  - The check applies to a task with outlets when `ti.is_stub and not
    client_supports_task_assets()`, a new helper beside `client_supports_arg_bindings()`. It sits
    outside the `client_supports_arg_bindings()` condition of the existing gates, since a client on
    an older API version, such as a 3.3 worker, fails that condition, and a check inside it would
    skip exactly the workers it is for.
  - When `ti.is_stub` is null, on a row from before 3.4, or `get_task()` returns `None`, `ti_run`
    cannot read the task's outlets. It sends no 422 and leaves `task_assets` as `None`, as it does
    for the other stub fields. A task in a Lang SDK Dag then normalizes its own assets through the
    sidecar, and a `@task.stub` task emits no asset events, as today.
  - A bundle built before this ADR on an upgraded worker is not an older client. The API server
    sends `task_assets`, the `VersionChange` of decision 14 drops it for that runtime, and the
    runtime sends an empty `task_outlets`. A task with outlets then succeeds without its asset
    events, and a retry does not help until the bundle is rebuilt. The supervisor logs a warning
    that the task's asset events are not sent and the bundle needs a rebuild. It reads
    `task_assets` before the `VersionChange` drops it, and runs the task as it does today.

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

Assets at run time. Every later flow uses the normalized URIs.

```mermaid
sequenceDiagram
    participant RT as Lang SDK runtime
    participant SV as Supervisor
    participant HP as Python sidecar
    RT->>RT: read task_assets from the start-up details
    opt task_assets is None, a task in a Lang SDK Dag
        RT->>SV: NormalizeAssetUris with declared and schedule assets
        SV->>HP: raw URIs
        HP-->>SV: normalized URIs or an error
        SV-->>RT: NormalizedAssetUris or ErrorResponse
    end
    RT->>SV: GetAssetByName or GetAssetByUri per inlet ref
    RT->>SV: ValidateInletsAndOutlets
    RT->>RT: the handler
    opt a URI built at run time
        RT->>SV: NormalizeAssetUris
        SV-->>RT: NormalizedAssetUris or ErrorResponse
    end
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
    API-->>SV: run context with consumed_asset_events and task_assets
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

- **Have the sidecar import the Python Dag file for a `@task.stub` task's assets.** The runtime
  would send `GetStubTaskAssets`, and the sidecar would import the file, read the task's assets and
  normalize them. Every stub task would start a sidecar and import the file, even one with no
  assets, and its worker would need the Python Dag's dependencies. A `TIRunContext` flag saying
  whether the task has assets would skip this for a task with none. A task with assets would still
  run user code on the worker to rebuild what the Dag processor already stored, normalized, so
  `ti_run` sends the stored assets instead.
- **Normalize a Lang SDK task's declared assets in the per-task sidecar.** Every task with assets
  would start the sidecar and run URI handlers on the worker, and a worker with other providers
  than the Dag processor would key events differently from the stored Dag. The stored Dag already
  holds the normalized URIs.

## Consequences

- No scheduler or triggerer change. The core changes are:
  - the supervisor: the `NormalizeAssetUris` handler and the asset state store backend path, both
    through the Python sidecar, and a warning for a task with outlets on a runtime older than
    `task_assets`;
  - the supervisor schema: a new version with `task_assets` and `NormalizeAssetUris`, and a
    `VersionChange` that drops `task_assets` for an older runtime (decision 14);
  - the Execution API: `TIRunContext.task_assets` in a new version, and the
    `task_assets_need_newer_client` 422 for a task with outlets on an older client, checked outside
    the `client_supports_arg_bindings()` condition;
  - the Lang SDK Dag processor: the registered post-parse steps, one sidecar batch per parse, a
    string or null `timetable` turned into a timetable, the existing detectors accepting a
    deserialized Dag, stopping the parse sidecar in `kill()` and `close()`, and a deadline for the
    exchange when there is no import timeout.
- Each SDK adds `partitionKey` and `partitionDate` to its `dagRun` (decision 12).
- Two Python sidecar processes run the user code and provider code a Lang SDK needs:
  - the per-task sidecar, which the supervisor starts for a task and which runs only the XCom backend
    today. It adds URIs built at run time and the asset state store backend.
  - the parse-time sidecar, which the Dag processor starts for one Dag file parse. It runs URI
    handlers and Python refs.
- Each SDK gains a `python` module as a public interface for referring to objects on the Python
  side. It is the escape hatch for timetables, partition mappers and triggers from providers and
  plugins that have no typed builder.
- To add a Lang SDK post-parse feature, add a step to `PRE_VALIDATE_STEPS` or
  `POST_VALIDATE_STEPS` instead of editing the Dag processor.
- Each new built-in timetable or mapper needs a builder in each SDK. For a timetable in the
  snapshot, the argument coverage test fails CI until it has one. A change to a built-in's
  `serialize()` needs no SDK change.
- A Lang SDK's Dag JSON is a parse-time form, not a stored serialized Dag: only the Dag processor
  turns it into one.
- A `@task.stub` task imports no Python Dag file for its assets. Only a mapped stub task with
  `_arg_bindings` imports it, for [ADR-0016](0016-mapped-tasks-across-lang-sdks.md)'s argument
  resolution.
- For assets, a task starts the per-task sidecar only to normalize a URI built at run time, or its
  declared assets when the API server is older. Today the sidecar starts only for a custom XCom
  backend.
- Until a worker is upgraded, a task that declares outlets fails on it with
  `task_assets_need_newer_client` and retries.
- On an upgraded worker, a task with outlets in a bundle built before this ADR still succeeds
  without its asset events. The supervisor logs a warning, and rebuilding the bundle fixes it.
- With `[scheduler] create_cron_data_intervals = True`, rebuilding a bundle with an SDK that has
  this ADR moves a Dag with a cron-string schedule from `CronTriggerTimetable` to
  `CronDataIntervalTimetable`. Its logical dates shift and the next run skips one period, as when
  the option flips for a Python Dag. The cron builder of each SDK keeps `CronTriggerTimetable`. Each
  SDK release that ships this needs a significant newsfragment about it.
- The SDKs throw on an invalid outlet event (decision 11) whatever
  `[core] outlet_events_check_level` says, unlike Python's default `log`. The user-facing docs
  state this difference.
- A worker needs the same providers as the Dag processor only to normalize a URI built at run time
  the same way, as a Python task already does.
- A bundle built with an SDK that has this ADR needs a core that knows its
  `supervisor_schema_version` (decision 14).
