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

# ADR-0016: Mapped Tasks Across Lang SDKs

## Status

Proposed.

Depends on the supervisor running `[core] xcom_backend` in a per-task Python sidecar, added in [#75184](https://github.com/apache/airflow/pull/75184).

Amends [ADR-0007](0007-taskflow-across-language-boundary.md): it defines the bindings of a mapped stub task, and supports three forms 0007 rejects, a `.map()`, `.zip()` or `.concat()` result as an expand argument, a mapped upstream's aggregated output, and a stub task with arguments inside a mapped task group.
It also moves per-map-index resolution, which 0007 placed at `ti_run`, to the worker.

## Terms

| Term | Means |
|---|---|
| Expansion | Turning one mapped task into N task instances while the Dag run is in flight. |
| Expand input | The serialized description of what a task expands over. One per mapped task. |
| Map length | How many instances an expansion produces. |
| Map index | An instance's position in its expansion, `0..N-1`. `-1` is the placeholder that has not expanded yet. |
| Region | The row that scopes one expansion, so the same mapped task expands independently per enclosing iteration. |
| Producer | The task whose output is expanded over. |
| Consumer | The mapped task itself. |
| Binding | One resolved call argument delivered to a runtime. |
| Python task | A task whose body runs in Python, such as `@task` or a classic operator. Not a stub task. |
| Stub task | A task whose body runs in another language's runtime. Its serialized task has `is_stub` set. |
| Lang-SDK task | A stub task, from either authoring mode below. |
| Python Dag with stub TaskHandler | A Dag file written in Python whose `@task.stub` tasks run as a handler in another language. |
| Dag definition | A Dag written in an SDK's own language, which its runtime serializes for the Dag processor. Every task in it is a stub task. |
| Python sidecar | The supervisor's per-task Python subprocess from #75184, which runs the XCom backend for a Lang-SDK task. |
| Reduce | Reading a mapped task's whole output from a downstream task, as a sequence rather than one value. |

## Decision

1. **Expansion stays in the scheduler for every language.** Map length, instance creation, regions, `REMOVED` handling and trigger rules are core's, not an SDK's.
   An SDK emits an expand input and consumes one value per map index; it never decides how many instances exist.
2. **The expand input keeps Python's `{__type, __var}` encoding.** An SDK emits the same form the Dag processor already writes for a Python mapped task, so core parses one format and no SDK invents a second.
3. **A Lang-SDK producer's map length is computed once in the supervisor, instead of in each SDK.** The server tells the supervisor whether the length is needed; the supervisor measures the return value and rejects one that is absent or not mappable.
   A Python task keeps measuring in its own runtime, so its `ti_run` loads no more of the Dag than today, and both apply the same `is_mappable_value` rule.
4. **Every Python mapping primitive is in scope, and for a stub task or a Dag definition the supervisor's Python sidecar resolves all of them.** A primitive an SDK has not implemented yet is a capability flag, not a core limit.
   For a Lang-SDK task, four shapes fail at parse time in both authoring modes: a `map()` that is not the outermost call of an expand argument, a `zip()` inside a `zip()`,
   a `map()`, `zip()` or `concat()` result passed whole, to an unmapped task or through `partial()` to a mapped one, and an argument that a task in a mapped task group takes from a task in a more deeply nested mapped group.
   A Dag definition also fails a fifth: a task that reads a mapped task group's arguments but not one that a `map()` builds, since its runtime runs only the callables of what the task reads, and Python skips the task when any of them skips.
5. **A runtime never resolves the expand input itself; the supervisor's Python sidecar does, from the Dag the worker parses.** For a Python Dag with stub TaskHandler the sidecar imports the Dag file and resolves the real task, as a Python task does.
   For a Dag definition the runtime sends the serialized Dag it already writes for the Dag processor, and the sidecar rebuilds the task from it.
   Either way the sidecar runs the resolution module of decision 9 and reads values through the XCom backend.
   No SDK re-implements element selection or cross-product arithmetic, and `ti_run` neither resolves a binding nor reads an XCom value.
6. **Only a Dag definition's `map()` callables run outside the sidecar, applied to the element the sidecar picked.** Python keeps selection and transformation apart: [`_MapResult`](https://github.com/apache/airflow/blob/0e615367203b91eb3e812e41e92f6b5237b1499c/task-sdk/src/airflow/sdk/definitions/xcom_arg.py#L392) indexes first, then applies the callables.
   In a Python Dag with stub TaskHandler the callables are Python, so the sidecar applies them while it resolves, as a Python task does.
   They see a running Python task's context, and can read Connections, Variables, XComs and earlier Dag runs, but cannot write any of them.
   A Dag definition's callables are its runtime's, so the sidecar leaves the outermost `map()` to the runtime, which applies its own closures.
   No language reads another's callable.
7. **The map-index label is a runtime call, not a template.** `map_index_template` is Jinja and no other language renders it; an SDK sends `SetRenderedMapIndex` instead.
8. **Reduce is a lazy sequence, never a materialized value.** A downstream consumer reads length and elements on demand, as [`LazyXComSequence`](https://github.com/apache/airflow/blob/0e615367203b91eb3e812e41e92f6b5237b1499c/task-sdk/src/airflow/sdk/execution_time/lazy_sequence.py#L64) does.
9. **Python and Lang-SDK tasks share one resolution module, each in its own process.** A Python task keeps resolving its arguments in its own task process, and the sidecar calls the same module for a stub task or a Dag definition.
   The module is the Task SDK's expand-input resolution: the `resolve` methods of `DictOfListsExpandInput`, `ListOfDictsExpandInput` and `MappedArgument`, which `MappedOperator._expand_mapped_kwargs` and template rendering call today.
   Only the sidecar adds the Lang-SDK steps: rebuilding a Dag definition's task from JSON, taking off the outermost `map()`, and writing `apply_map`, `kwarg`, `fallback` and `spread`.
   A Python task also keeps measuring its map length and storing its XComs in its own process.

## Context

Mapped task behaviour spans four layers: the authoring API builds it, serialization carries it,
the scheduler materializes it, and the worker resolves one element. Python implements all four. An
SDK that copied that split would re-implement the scheduler's half in its own language, and the two
would diverge.

An SDK owns *what to expand over* and *what to do with one element*, and core owns *how many* and
*which*. The same split holds inside a task loop: a region scopes one expansion to one iteration,
so a mapped task in a loop expands once per iteration with no extra work in the SDK. Task loops
therefore need no mapping design of their own.

This ADR changes the Lang-SDK path: a Dag definition, and a Python Dag with stub TaskHandler.
A Python task keeps resolving its arguments, measuring its map length and storing its XComs in its own runtime, as today. Only its resolution code is shared with the sidecar (decision 9).

## Who runs what

The coordinator only starts the SDK runtime subprocess; the supervisor handles every request that runtime sends.

| Process | Language | Its share of mapping |
|---|---|---|
| Scheduler | Python | Counts the expansion and turns the `-1` placeholder into N instances. |
| API server, Execution API | Python | Forwards a stub task's `_arg_bindings` at `ti_run`, where it never resolves a binding or reads an XCom value. |
| Supervisor | Python, in the worker process | Measures a Lang-SDK producer's map length; for a mapped instance of a Python Dag with stub TaskHandler, has the sidecar resolve the bindings before the runtime receives `StartupDetails`, and reports a skip or failure from it; for a Dag definition, hands the runtime's `ResolveArgBindings` to the sidecar; forwards every XCom request. |
| Python sidecar | Python, one per Lang-SDK task instance, started on the first request that needs it | Resolves a mapped stub's bindings with the module of decision 9, from the imported Dag file or from the serialized Dag the runtime sends. Runs `[core] xcom_backend`, so a runtime only sends and receives plain values. |
| SDK runtime | the SDK's own language | Runs the handler. For a Dag definition, sends its serialized Dag to have the bindings resolved and applies its own `map()` callables. Holds the reduce sequence. |

## Authoring interface

- Each SDK keeps Python's spelling as far as its argument binding allows: core's names, `partial`,
  `expand`, `expand_kwargs`, `map`, `zip`, `concat` and `fillvalue`, in its language's own casing.
  Where an SDK cannot, the substitute is the same in every SDK that needs it, never one per language.
  TypeScript's `padding`, from [`ts-sdk/adr/0004`](../../../ts-sdk/adr/0004-task-mapping-authoring-interface.md)
  decision 7, predates this list and is its one exception; it is still written as `fillvalue` on the wire.
- `expand` takes the arguments that vary per instance; `partial` takes the arguments that stay the same at every instance.
  An SDK that binds arguments by position cannot split them by keyword, so it marks each expanded
  argument in place with `expand`, and every unmarked argument is a `partial` one. Since the marker
  sits inside the call, such an SDK also marks the task itself as mapped, outside the argument list:
  where the task is declared or where it is added to the Dag.
- A mapped task's reference goes wherever a task reference goes on an edge, and into a later `expand`.
  Where the type system can tell it from an unmapped one, it has its own type, so passing it to an
  unmapped task type-checks as a reduce: only where the parameter is a sequence of its element type.
- `zip`, `concat` and `map` are methods, not free functions, so they chain in declaration order. They sit on a reference, or, in an SDK whose types cannot name a reference's element type, on the expanded argument that names it.
- A reduce consumer receives a sequence of the element type, not the element type.
- Expanding over a list of `T` gives each instance a `T`; expanding over a dict gives each instance a `[key, value]` pair, as a Python task gets `(key, value)`.

The running example, in the TypeScript SDK, whose full spelling is
[`ts-sdk/adr/0004`](../../../ts-sdk/adr/0004-task-mapping-authoring-interface.md). Every later
section follows this same `extract → transform → report`.

```ts
async function extract(): Promise<string[]>; // ["uk ", " fr", "de "]
async function transform(args: { region: string; row: string }): Promise<number>;
async function report(args: { totals: XComSequence<number> }): Promise<void>;
```

```ts
const rows = dag.task(extract);
const totals = dag.task(transform).partial({ region: "eu" }).expand({ row: rows });
dag.task(report, { totals });
```

`transform` runs once per element of `extract`'s output and receives one `row`; `report` runs once
and receives every result, as decision 8's lazy sequence.

## What the Dag serialization carries

The expand input holds the items themselves for a literal, and only a reference for another task's
output. A literal therefore needs no producer: the scheduler creates every instance with the Dag
run.

```jsonc
// .expand({ row: ["uk ", " fr", "de "] })
"expand_input": {"type": "dict-of-lists", "value": {"__type": "dict", "__var": {
  "row": ["uk ", " fr", "de "]}}}

// .expand({ row: rows })
"expand_input": {"type": "dict-of-lists", "value": {"__type": "dict", "__var": {
  "row": {"__type": "xcomref", "__var": {"task_id": "extract", "key": "return_value"}}}}}

// .expand({ row: rows.map(clean) })
"expand_input": {"type": "dict-of-lists", "value": {"__type": "dict", "__var": {
  "row": {"__type": "xcomref", "__var": {
    "type": "map",
    "arg": {"task_id": "extract", "key": "return_value"},
    "callables": ["(row) => row.trim()"]}}}}}

// .expand({ row: rows.zip(lookup, { padding: "" }) })
"expand_input": {"type": "dict-of-lists", "value": {"__type": "dict", "__var": {
  "row": {"__type": "xcomref", "__var": {
    "type": "zip",
    "args": [{"task_id": "extract", "key": "return_value"},
             {"task_id": "lookup", "key": "return_value"}],
    "fillvalue": ""}}}}}
```

Three details an SDK emitter has to get right:

- The outer `type` is the expand input's: `expand()` writes `dict-of-lists`, and `expand_kwargs()` writes `list-of-dicts`, whose value can be an `xcomref`. The inner `type` is the XCom argument's, one of `map`, `zip` and `concat`; a plain argument omits it.
- Only the outermost argument is wrapped in `xcomref`. A nested one, such as `map`'s `arg` or `zip`'s and `concat`'s `args`, is the bare dict, because [`serialize_xcom_arg`](https://github.com/apache/airflow/blob/0e615367203b91eb3e812e41e92f6b5237b1499c/task-sdk/src/airflow/sdk/definitions/xcom_arg.py#L587) recurses without re-wrapping.
- `zip`'s `fillvalue` is written bare, never in `{__type, __var}` form, because core reads it with `data.get("fillvalue", NOTSET)`. Whether the key is present decides between the longest and the shortest zip, so a padded zip writes it even when the padding is null, as `"fillvalue": null`, and an unpadded zip leaves it out.

A `map()` callable is stored as source text, one string per callable in call order: Python writes
`inspect.getsource(f)`, an SDK writes its own equivalent — `fn.toString()` in TypeScript. Core never
deserializes these strings; they exist so the UI can show the transform. Execution always re-enters
the real Dag, so no binding carries a callable or a reference to one.

### Stub-task arg bindings

Serialization drops `python_callable`, so a stub task's signature is lost, and a stub runtime never
parses the Dag file. `_arg_bindings` carries what resolution needs instead: one plain-JSON entry per
parameter, in declaration order, whose `kind` says how far parse time got. `literal`, `xcom` and
`sequence` need no per-index work; the sidecar resolves `param` and `kwargs`, because their value
differs per map index.

| `kind` | Means | Other keys |
|---|---|---|
| `literal` | the value itself | `value`, `from_default` |
| `xcom` | an upstream task's output | `task_id` |
| `sequence` | a mapped upstream's whole output, read as a lazy sequence | `task_id` |
| `param` | the sidecar resolves it per map index | `default`, `group_arg` |
| `kwargs` | a Dag definition's own task only: this index's `expand_kwargs()` dict, which the runtime spreads | none |

```jsonc
// @task.stub def transform(region: str, row: str, scale: int = 2) -> int: ...
// transform.partial(region="eu").expand(row=rows)
"_arg_bindings": [
  {"kind": "param", "name": "region", "value_schema": {"type": "string"}},
  {"kind": "param", "name": "row", "value_schema": {"type": "string"}},
  {"kind": "param", "name": "scale", "default": 2,
   "value_schema": {"type": "integer", "format": "int64"}}
]
```

Every kind but `kwargs` carries `name`, and may carry `value_schema`: the parameter's name, and the JSON Schema of its
annotation for a runtime that decodes into machine types. Declaration order is load-bearing: an SDK
that binds by position, as Go does, has nothing else to go on.

A `param` entry has a `default` key exactly when the Dag author gives the parameter a default and
the call does not set it through `partial()` or `expand()`. `"default": null` is a default of `None`,
or its equivalent in the runtime's language, not a missing default: a parameter that defaults to
`None` is common in Python. So a writer emits `default` whenever the sidecar may read it, `null`
included, a reader tells the two cases apart by the key and not by its value, and anything that
reads and rewrites an entry keeps the key's presence. The Python models below do so by dumping with
`exclude_unset=True`, since a model field cannot otherwise tell an absent key from `null`. Which
signature's default counts is in *Which signature a call is checked against* below.

`expand_kwargs()` is the one form that needs every parameter's real name when the Dag is written,
because each instance's dict is matched against `name` by key. A stub always has them. A Dag
definition's own task may not: a TypeScript handler's argument type is erased, so a call whose dicts
come from an upstream names no keys. Such a task writes a single `kwargs` entry in place of a `param`
per expanded parameter. The sidecar still picks this index's dict, and the runtime spreads it into the
handler's arguments beside the `partial()` ones. Its keys follow *Which signature a call is
checked against* below, with the handler as the signature. A runtime that binds by position cannot spread a dict either, so an SDK
that writes synthetic names, as Go writes `arg0`, `arg1`, … since a Go function keeps no parameter
names at run time, offers `expandKwargs` only for a handler whose names it can read, such as the
fields of a struct argument.

A `param` entry is the signature, not the call; its `value_schema` comes with [#70523](https://github.com/apache/airflow/issues/70523). The mapped values stay in the fields Python already writes: `op_kwargs_expand_input`, a decorated task's name for `expand_input`, and `partial_kwargs.op_kwargs`.
The sidecar resolves them with the module of decision 9, on the real task or the rebuilt one, which covers `expand()`, `expand_kwargs()`, `partial()` and an enclosing mapped task group's argument.
`group_arg`, `{group_id, key}`, names that group argument, so a rebuilt task can wire it; the real task of a Python Dag with stub TaskHandler already has it.
A parameter that resolution leaves unbound takes `default`, and with no `default` it fails the task. Only `expand_kwargs()` can leave a parameter unbound until run time, so only it needs that fallback.
A `kwargs` entry resolves from the same expand input to this index's dict, sent with `spread` set.

Parse time emits `param` in three cases: for a mapped stub's parameters, for a group member's
argument that names its group, and for the `partial()` arguments of a Dag definition's own task
called through `expand_kwargs()`, which also writes one `kwargs` entry, last, for the rest. A member's other arguments are ordinary `literal`, `xcom` or `sequence`
entries, and its unbound parameters take their defaults at parse time, because that
fallback does not vary by index.

A Python Dag with stub TaskHandler's runtime never receives `param` or `kwargs`: the sidecar resolves them before the runtime receives `StartupDetails`.
A Dag definition's runtime does receive them, and sends `ResolveArgBindings` before it binds anything, getting back a `kwargs` entry as a binding with `spread`.
Nor is the kind in the Dag always the kind on the wire: an argument naming a task in
the same mapped group is `sequence`, that producer being expanded itself, and the sidecar narrows it
to this index's row. After resolution a runtime never binds an `xcom`: the sidecar reads it and returns a `literal`.

With no `_arg_bindings` at all, a stub task keeps its older behaviour of ignoring call arguments.

#### Which signature a call is checked against

A stub task's call is checked against the stub, even where its task handler is written in the same
language, so only the stub's defaults count; one declared only in the handler does not. A Dag
definition's own task has no stub, so its handler is the signature and its defaults apply.

Under `expand_kwargs()`, that signature decides each instance's dict as a whole:

- A parameter the dict leaves out takes its `partial()` value or the signature's default, and fails
  the instance with neither, as a missing argument does in Python.
- A key that is no parameter, or that names a parameter `partial()` sets, fails the instance, as
  Python's constructor and `mapping already partial` do. With `strict=False`, a key naming a
  `partial()` parameter replaces its value instead, as Python's `expand_kwargs(..., strict=False)`
  does. Only a Python Dag's stub can set it; `spread` is always strict.

The sidecar checks the dict against the `param` entries when it resolves them, in the order Python
does. When a Dag definition's `map()` builds the dict, the sidecar cannot see its keys, so the runtime
checks them after its callables: a key that no `kwarg` binding names fails the instance (step 4).
With `spread`, the runtime fails a key that `partial()` sets and passes the rest on to the handler,
whose runtime rejects an unknown one as far as it can.

## What the Execution API sends

The server resolves nothing per map index, and sends no Dag structure. For a stub task, `ti_run` forwards its `_arg_bindings` entries as the Dag processor wrote them, `param` and `kwargs` included.
The wire models widen today's `xcom` and `literal` kinds, so `ti_run` validates every kind it forwards:

```python
class _ArgBindingBase(BaseModel):
    name: str
    value_schema: ArgValueSchema | None = None


class XComArgBinding(_ArgBindingBase):
    kind: Literal["xcom"]
    task_id: str


class LiteralArgBinding(_ArgBindingBase):
    kind: Literal["literal"]
    value: JsonValue | None = None
    from_default: bool = False


class XComSequenceArgBinding(_ArgBindingBase):
    """A mapped producer's whole output, read as a lazy sequence (decision 8)."""

    kind: Literal["sequence"]
    task_id: str


class GroupArg(BaseModel):
    group_id: str
    key: str


class ParamArgBinding(_ArgBindingBase):
    """Resolved per map index by the sidecar."""

    kind: Literal["param"]
    default: JsonValue | None = None
    """Present exactly when the parameter has a default; ``null`` is a default of ``None``."""

    group_arg: GroupArg | None = None


class KwargsArgBinding(BaseModel):
    """
    A Dag definition's own task only: this index's ``expand_kwargs()`` dict.

    Has no name; the binding it resolves to is named ``**``.
    """

    kind: Literal["kwargs"]


TaskArgBinding = Annotated[
    XComArgBinding | LiteralArgBinding | XComSequenceArgBinding | ParamArgBinding | KwargsArgBinding,
    Field(discriminator="kind"),
]
```

```python
class TIRunContext(BaseModel):
    ...
    arg_bindings: list[TaskArgBinding] | None = None
    """
    The task's ``_arg_bindings`` entries, as the Dag processor wrote them.

    For a mapped instance of a Python Dag with stub TaskHandler, the supervisor replaces them with
    the sidecar's ``LiteralArgBinding`` and ``XComSequenceArgBinding`` results before ``StartupDetails``.
    """

    needs_mapped_length: bool | None = None
    """
    Whether the supervisor has to measure this task's return value.

    Set only for a Lang-SDK task: True when its return value is expanded over downstream. Derived
    from ``not is_mapped(task) and any(task.iter_mapped_dependants())``. None for a Python task,
    which measures its own.
    """
```

## What the sidecar resolves

The sidecar needs the task, its task groups and the tasks it reads. It gets them from the worker, never from the server:

| Authoring mode | Where the task comes from |
|---|---|
| Python Dag with stub TaskHandler | The sidecar imports the Dag file from the pinned bundle, as a Python task's runtime does, and takes the real task. The supervisor asks for it before the runtime receives `StartupDetails`, for every instance with a map index of 0 or more and `_arg_bindings`. |
| Dag definition | The runtime sends `ResolveArgBindings` with its serialized Dag, the JSON it writes for the Dag processor, for every instance with a map index of 0 or more and `_arg_bindings`. The sidecar rebuilds the task as Task SDK objects, with a placeholder operator for each upstream task and the task groups around them. |

The supervisor tells the two apart as the coordinator does when it launches the task: a file that a coordinator's Dag importer claims is a Dag definition.
The sidecar then resolves the expand input with the module of decision 9, as a Python task does, but without the template rendering that `render_template_fields` adds.
A stub task's `partial()` literals therefore stay literal, as they do for an unmapped stub.
A mapped task group member is not a mapped operator, so for its arguments the sidecar calls `XComArg.resolve` and `MappedArgument.resolve` directly, the calls template rendering makes for a Python task.
It reads values with the requests a Python task sends, `GetXCom`, `GetXComCount`, `GetXComSequenceItem` and `GetTICount`.
The supervisor answers them with the stored row, and the sidecar runs the XCom backend's deserialize itself, so the supervisor never calls back into a sidecar that is busy resolving.
An argument the sidecar cannot resolve, such as a missing key or an index past the end, fails the task with the error a Python task would raise, and follows the task's retries as that error does.
In either mode, a task whose parameters disagree with the stored bindings, such as a parameter one has and the other lacks, fails without retry, since a retry resolves the same Dag.
A mapped instance with no `_arg_bindings`, such as one serialized before this change, keeps ignoring its arguments and starts no sidecar to resolve them.

Resolving is a new job on the sidecar protocol of #75184, beside the XCom backend calls.
That protocol widens: today the sidecar can send only its XCom backend call handshake and results, `GetConnection`, `GetVariable` and `MaskSecret`, and resolving adds the four requests above and the other reads a `map()` callable can make: `GetXComSequenceSlice`, `GetVariableKeys`, `GetPreviousDagRun`, `GetPrevSuccessfulDagRun`, `GetDagRunState` and `GetDRCount`.
A write, such as `SetXCom` or `PutVariable`, is refused.
The supervisor sends `ResolveTaskArgs`, and the sidecar answers `ArgBindingsResult` or `ArgBindingsFailed`:

```python
class ResolveTaskArgs(BaseModel):
    """Supervisor to sidecar: resolve this instance's arguments."""

    type: Literal["ResolveTaskArgs"] = "ResolveTaskArgs"
    ti: TaskInstance
    ti_context: TIRunContext

    bundle_info: BundleInfo | None = None
    dag_rel_path: str | None = None
    """A Python Dag with stub TaskHandler: where to import the Dag file from, as in ``StartupDetails``."""

    dag: dict[str, JsonValue] | None = None
    """A Dag definition: the serialized Dag its runtime sent."""


class ArgBindingsFailed(BaseModel):
    type: Literal["ArgBindingsFailed"] = "ArgBindingsFailed"
    outcome: Literal["skip", "fail", "fail_without_retry"]
    error: str
```

`skip` comes from a Python `map()` callable that raised `AirflowSkipException`, `fail_without_retry` from a mismatch with the stored bindings, and `fail` from any other error.
The supervisor acts on it for a Python Dag with stub TaskHandler, and forwards it to a Dag definition's runtime, which ends the task the same way.
The supervisor waits for the answer inside its usual loop, so heartbeats keep running while the sidecar imports and resolves.
The Dag-file import is bounded by the file's import timeout, `[core] dagbag_import_timeout` or the `get_dagbag_import_timeout` policy, as a Python task's own parse is, since `execution_timeout` does not cover Dag parsing. The rest of the resolution gets 30 s on top of that, and the supervisor waits 60 s more for the answer. With an import timeout of 0 or less, neither limit applies, as for a Python task's parse. Passing either limit stops the sidecar and fails the task, with retries, as `fail` does, and so does a sidecar that exits before it answers.

Resolution reads key order from the Dag the worker runs, never from storage, where MySQL may sort JSON keys.
So the order of a multi-key `expand()` and of a literal dict is the order the SDK writes, and an SDK writes one order, the same on every serialization: declaration or insertion order where the language keeps one, otherwise one fixed order of its own, such as sorted by key. The order only has to agree between instances of the same SDK.
Two instances that saw different orders could otherwise pick the same combination of a cross product.

The sidecar turns each resolved value into a binding with the JSON rules of a `literal`: a tuple becomes an array, and a `LazyXComSequence` becomes a `sequence` binding.
A `sequence` names only its producer, so a `LazyXComSequence` of another XCom key or of the previous loop iteration is sent as an array instead.
A value that is not JSON-serializable fails the task.

### A Python Dag with stub TaskHandler

The sidecar resolves the real task, `map()` callables included, so the runtime receives finished values in `TIRunContext.arg_bindings`: `literal`, or `sequence` for a reduce.
A callable that raises `AirflowSkipException` skips the instance, and any other error fails it.
The runtime has not received `StartupDetails` yet, so the supervisor reports that skip or failure itself and stops the runtime, as `_fail_before_start` does for a failure today.
Reporting a skip from there is new: `_fail_before_start` only records a retry or a failure.

### A Python task

A Python task starts no sidecar. Its task process resolves the expand input after the fork, as it does today, by calling the same resolution module the sidecar calls.
Both read XComs through the supervisor, with the requests a Python task already sends.

### A Dag definition

A mapped producer and one instance of the task mapped over it:

```mermaid
sequenceDiagram
    participant S as Scheduler
    participant API as Execution API
    participant Sup as Supervisor
    participant Side as Python sidecar
    participant RT as Lang SDK runtime

    Note over S,RT: Upstream task
    Sup->>API: ti_run
    API-->>Sup: TIRunContext with needs_mapped_length
    Sup->>RT: start task
    RT->>Sup: return value
    Sup->>Sup: measure map length
    Sup->>API: push XCom and map length
    S->>S: expand the mapped task into N task instances

    Note over S,RT: Mapped task instance i
    Sup->>API: ti_run
    API-->>Sup: arg_bindings as stored, no arithmetic
    Sup->>RT: start task
    RT->>Sup: ResolveArgBindings with its serialized Dag
    Sup->>Side: ResolveTaskArgs
    Side->>Side: rebuild the task with placeholder upstreams
    Side->>API: get upstream XComs (through Supervisor)
    API-->>Side: stored rows
    Side->>Side: deserialize through the XCom backend
    Side->>Side: resolve the expand input at index i, leave the outermost .map() off
    Side-->>Sup: literal and sequence bindings
    Sup-->>RT: literal and sequence bindings
    opt .map() callable
        RT->>RT: apply its own callable
    end
    RT->>Sup: return value
```

The rebuild needs a Task SDK deserializer for the serialized Dag, which does not exist today.
Core's `deserialize_dag` builds scheduler objects, and those have no `resolve`.
A placeholder upstream keeps its task id, whether it is mapped, and its task group nesting, which `get_relevant_map_indexes` walks to pick a group member's rows.

The sidecar resolves from the serialized Dag the runtime sends, because that is the version the worker runs.
If it disagrees with the `_arg_bindings` from `ti_run` in any field, a literal's `value` or an upstream's `task_id` included, the task fails without retry, as above.
Values compare exactly as JSON, after a binding field the Task SDK does not know is dropped from both sides, as the Execution API drops it from the stored ones.
A database can store a large float as an integer, so a Dag should pass such a value as a string.

The runtime sends one request before it binds anything:

```python
class ResolveArgBindings(BaseModel):
    """Have the Python sidecar resolve a Dag definition's task arguments at this map index."""

    type: Literal["ResolveArgBindings"] = "ResolveArgBindings"

    dag: dict[str, JsonValue]
    """The serialized Dag, as the runtime writes it for the Dag processor."""


class ArgBindingsResult(BaseModel):
    type: Literal["ArgBindingsResult"] = "ArgBindingsResult"

    bindings: list[ResolvedLiteralArgBinding | XComSequenceArgBinding]
```

The callables are the runtime's, so the sidecar takes an outermost `map()` off before it resolves, and tells the runtime what is left to do on the binding:

```python
class ResolvedLiteralArgBinding(LiteralArgBinding):
    apply_map: bool = False
    """Run this argument's ``map()`` callables on the value (decision 6)."""

    kwarg: str | None = None
    """
    ``expand_kwargs()`` only: take this key of the value, after any ``map()`` callables.

    Set for a parameter ``partial()`` does not set, and with ``strict=False`` for one it does too.
    """

    fallback: JsonValue | None = None
    """
    The value when the dict has no ``kwarg`` key.

    The signature default, or with ``strict=False`` the ``partial()`` value. Present exactly when
    there is one, as with ``default``, so it is dumped with ``exclude_unset=True``.
    """

    spread: bool = False
    """
    ``expand_kwargs()`` on a Dag definition's own task only: spread the value into the arguments.

    The value, after any ``map()`` callables, is a dict the runtime spreads into the handler's
    arguments. ``name`` is then ``**``.
    """
```

| The resolved argument | The runtime receives |
|---|---|
| a value | `literal` |
| a mapped upstream's whole output, which Python resolves to a lazy sequence | `sequence`, unread |
| an element under an outermost `map()` | `literal` of the element before the callables, with `apply_map` |
| a key of an `expand_kwargs()` dict that `map()` builds | `literal` of the element, with `apply_map`, `kwarg` and `fallback` |
| this index's `expand_kwargs()` dict, for a `kwargs` entry | `literal` with `spread` |

`map()` is elementwise, so taking it off cannot move an index. Over a dict it gives each index its `(key, value)` pair, as a dict expanded directly does, so the runtime receives that pair as a two-item array with `apply_map`.
Python's `expand_kwargs()` needs a dict after the callables, so over a `map()` the sidecar resolves the wrapped element instead and leaves the key to the runtime, through `kwarg` and `fallback`.
A failure comes back as `ArgBindingsFailed`, and the runtime ends the task as its `outcome` says.

### Both modes

`zip` and `concat` need no binding kind of their own: the sidecar reads their element as a Python task does.
A dict expanded directly gives its `(key, value)` pair, which the runtime receives as a two-item array.
Inside `zip()` and `concat()` a dict behaves as it does in Python: `concat()` gives the key, and `zip()` looks the index up as a key.
A stub task that is neither mapped nor in a mapped task group keeps its plain `literal` and `xcom` bindings, and its runtime reads an `xcom` one itself, as before.

`serialization/schema.json` also gains `expand_input` as a declared property, which exists today only as a `dependencies` entry, so
the key validates by accident.
Its `arg_binding` definition widens too: `kind` allows `sequence`, `param` and `kwargs` besides `xcom` and `literal`, it declares `default` and `group_arg`, and `name` is required for every kind but `kwargs`.

Each change ships behind an Execution API version with a mirrored supervisor wire-schema version.
An older client gets no `needs_mapped_length`.
A stub whose bindings need the new version cannot be sent to an older client: every mapped stub with `_arg_bindings`, since its parameters are `param` or `kwargs` entries, and an unmapped stub with a reduce's `sequence`.
For such a stub, `ti_run` fails the task instance through its normal failure handling, honoring its retries, and answers 422 with the reason `arg_bindings_need_newer_client`.
A retry can then run on an upgraded worker, and the instance does not wait in queued until `[scheduler] task_queued_timeout`.
Only a mapped stub with no `_arg_bindings` still runs on an older client, and it keeps ignoring its arguments as before.

## Write path

```
 AUTHOR (SDK)                 DAG PROCESSOR          SCHEDULER                  PRODUCER'S SDK RUNTIME
 ────────────                 ─────────────          ─────────                  ──────────────────────
 .expand({ row: rows }) ──▶ serialize:                                          result = extract()
                              _is_mapped                                        SetXCom(return_value) ─┐
                              partial_kwargs                                                           │
                              expand_input     ──▶ literal items:           SUPERVISOR                 │
                                                     N instances at once      length needed? ◀─────────┘
                                                   reference:                   len(value) ──▶ xcom.mapped_length
                                                     one placeholder (-1)
                                                     ↓ deps met
                                                   get_task_map_length ──▶ (region, 0..N-1)
```

[`get_task_map_length`](https://github.com/apache/airflow/blob/0e615367203b91eb3e812e41e92f6b5237b1499c/airflow-core/src/airflow/serialization/definitions/xcom_arg.py#L150)
reads `xcom.mapped_length` for an unmapped producer and counts the rows of a mapped one
(see *Read path*). `zip` takes the `min` of its arguments, or the `max` when a fill value is set;
`concat` takes the sum; `map` delegates to the argument it wraps, because it is elementwise and
cannot change the count.

### Acting on `needs_mapped_length`

| Process | What it does |
|---|---|
| API server | Sets the flag at `ti_run` for a Lang-SDK task, off the serialized task it already loads for the bindings when `ti.is_stub`. A Python task's `ti_run` is unchanged and leaves it `None`. |
| Supervisor | On `SetXCom` for `return_value`, checks the value with `is_mappable_value` and passes `len(value)` as `mapped_length`, before the XCom backend stores it. A value that is not mappable, such as a string, fails the task. No `return_value` push by task end also fails it, since the consumer would otherwise be `UPSTREAM_FAILED` with no reason. Clears the field before forwarding the context, as it already empties `xcom_keys_to_clear`. |
| SDK runtime | Nothing. It never receives the flag and never sends a length. |
| Python task | Unchanged: its runtime measures in `_push_xcom_if_needed` before the value is stored. |

## Read path

The sidecar resolves every binding to this map index's value. Only where it gets the task, and who applies `map()` callables, differ by authoring mode.

```
 API SERVER     ti_run ──▶ TIRunContext{ ti.map_index, expanded_ti_count, arg_bindings }
                  │
 SUPERVISOR       ├─ Python Dag with stub TaskHandler?
                  │     └─ map index 0 or more and _arg_bindings: PYTHON SIDECAR imports the Dag file, resolves the real task,
                  │        map() callables included ──▶ literal and sequence bindings
                  │
 SDK RUNTIME      ├─ Dag definition with a map index of 0 or more and _arg_bindings?
                  │     └─ ResolveArgBindings{ dag } ──▶ PYTHON SIDECAR: rebuild the task, resolve it
                  │        ◀── literal and sequence bindings, keeping apply_map
                  │        └─ apply_map? ──▶ the runtime applies its own callables
                  └─ transform({ region: "eu", row: … })
```

What the sidecar reads for each authoring form, and what the runtime receives.

| Authoring form | The sidecar reads | The runtime receives |
|---|---|---|
| `.expand({ row: ["a", "b"] })` | nothing: the element is in the expand input | `literal` |
| `.expand({ row: rows })` | `rows`, then element `i` | `literal`: element `i` of the row |
| `.expand({ row: mappedUpstream })` | the producer's `i`-th row, in map-index order | `literal`: that row |
| `.expand({ a: …, b: … })` | each argument's element, picked as Python picks a cross product | one `literal` per argument |
| `.partial({ region: … })` | the literal, or the upstream's whole value | the same value at every index |
| `.expandKwargs(rows)` | element `i`, then each parameter's key, else its fallback | one `literal` per parameter |
| `.expandKwargs(rows)`, from a `kwargs` entry | element `i` | `literal` with `spread` |
| `.zip(a, b)` | each part's element, the fill value where a part runs out | `literal`: the parts as one array |
| `.concat(a, b)` | the element of whichever argument owns this index | `literal` |
| `.map(f)` in a Python Dag with stub TaskHandler | the element, then `f` of it | `literal` |
| `.map(f)` in a Dag definition | the element the `map()` wraps | `literal` with `apply_map` |
| Mapped task group | the member's value, taken through the innermost common mapped ancestor | `literal` |
| Reduce, in a downstream task | nothing | `sequence`, from which it builds a lazy handle and fetches nothing yet |

An element of a dict expanded directly is its `(key, value)` pair in the stored value's order, the pair a Python task reading the same XCom gets.
A runtime receives it as a two-item array, such as `["uk", 3]`.
A mapped producer instance that writes no row gives the consumer no instance, as a Python task returning `None` does, so instance `i` reads the producer's `i`-th row in map-index order rather than producer map index `i`, as Python's lazy sequence does.
A null the producer stores, explicitly or from a typed return ([#77281](https://github.com/apache/airflow/pull/77281)), is an element like any other, and its consumer instance receives null.
With `.expandKwargs(…)`, each key of this index's dict follows *Which signature a call is checked against*.

### Acting on `expanded_ti_count`

| Process | What it does |
|---|---|
| API server | Counts the live instances in this instance's region, so inside a loop it counts one iteration. |
| Supervisor | Forwards it. |
| SDK runtime | Exposes it to the handler read-only, so a handler can say "index 3 of 10". It is **not** used to resolve arguments. |

Python picks which upstream map indexes a mapped-task-group member pulls from `GetTICount`, which also counts removed instances, not from this count.
The sidecar runs that same code for a Lang-SDK task, so no SDK implements it.

### map()

`map()` must be the outermost call of an expand argument, so its callables always apply to the whole picked value.
`rows.zip(lookup).map(f)` is allowed; `rows.map(f).zip(lookup)` and `a.map(f).concat(b)` fail at parse time.
Chained `map()` calls are one wrapper with several callables, applied in order.

**Case A: a Dag definition, so the callable is the SDK's.** The running example, with the rows trimmed on the way in:

```ts
const clean = (row: string) => row.trim();
dag.task(transform).partial({ region: "eu" }).expand({ row: rows.map(clean) });
```

```
   ti_run  ──▶  arg_bindings: [{ name: "region", kind: "param" }, { name: "row", kind: "param" }]
                     │
   SDK RUNTIME       ├─ map index 2: send ResolveArgBindings{ dag: <its serialized Dag> }
                     │
   PYTHON SIDECAR    ├─ rebuild transform, take map() off row, resolve it at index 2
                     │    GetXCom(extract)                   ──▶  ["uk ", " fr", "de "]
                     └─ ArgBindingsResult{ region: "eu", row: "de " with apply_map }
                     │
   SDK RUNTIME       ├─ find row's map() closures in its OWN Dag definition, by the binding's name
                     ├─ apply them in order                 ──▶  clean("de ") == "de"
                     └─ transform({ region: "eu", row: "de" })
```

Every SDK follows one order: the callables, then `kwarg`, then `fallback`.
With `.expandKwargs(rows.map(toKwargs))` the callables build each instance's dict, and each parameter takes its `kwarg` from it.
A binding with `kwarg` or `spread` takes its callables from the `expand_kwargs()` input of its task, or of the mapped task group its stored `group_arg` names, not by the binding's name.
Any other binding of a group member takes them by the `group_arg` key of its stored binding, which can differ from the parameter's name.
`toKwargs` runs once per instance: a runtime reuses the result across parameters, keeping one result for each `expand_kwargs()` input, since nested groups each build their own dict.

**Case B: a Python Dag, so the callable is Python.** The same Dag, authored in Python with the body in TypeScript:

```python
# Dag file. The transform is Python; the task body is not.
def clean(row: str) -> str:
    return row.strip()


@task.stub(queue="typescript")
def transform(region: str, row: str) -> int: ...


transform.partial(region="eu").expand(row=extract().map(clean))
```

```ts
// TaskHandler. It sees a finished value and no map() at all.
export async function transform({ region, row }: { region: string; row: string }): Promise<number>;
```

```
   ti_run  ──▶  arg_bindings: [{ name: "region", kind: "param" }, { name: "row", kind: "param" }]
                     │
   SUPERVISOR        ├─ a Python Dag with stub TaskHandler: hand the bindings to the Python sidecar before StartupDetails
                     │
   PYTHON SIDECAR    ├─ import the Dag file from the pinned bundle
                     ├─ resolve transform at index 2, as a Python task does
                     │    GetXCom(extract), then clean("de ") ──▶  "de"
                     └─ literal bindings: region "eu", row "de"
                     │
   SDK RUNTIME       └─ transform({ region: "eu", row: "de" })
```

Either way the handler receives a finished value, and no callable crosses the wire.
A `map()` callable may skip its instance, as a Python one does by raising `AirflowSkipException`.
A Python callable's skip skips the instance before the runtime receives `StartupDetails`; a runtime handles a skip from its own callables like a skip raised by the handler.
Any other error fails the task.

### Reduce

`report` is not mapped, so it reads every `transform` result instead of one.

1. `ti_run` delivers a `sequence` binding naming `transform`. Nothing is fetched, and no sidecar starts.
2. The runtime hands the handler a handle, not a value.
3. `length()` sends `GetXComCount`, which the supervisor turns into `HEAD /execution/xcoms/{dag}/{run}/{task}/{key}`.
4. `at(i)` sends `GetXComSequenceItem` → `GET …/{key}/item/{offset}`.
5. `slice(a, b)` sends `GetXComSequenceSlice` → `GET …/{key}/slice`.
6. The server decides which producer rows are live and orders them iteration first, then map index. The runtime sends only the offset it wants.
7. With a configured `[core] xcom_backend`, the supervisor's Python sidecar decodes each value on the way back.

### A handler's own read of a mapped producer

A handler can also read an upstream's XCom itself, through its SDK client's `getXCom`. A map index
means the same there in every SDK. The server decides whether the producer is mapped from its
serialized task, as it does for bindings, not from its rows, so a producer that expanded to nothing
still reads as mapped:

| Producer | Map index | The read returns |
|---|---|---|
| Not mapped | none or `-1` | its value |
| Not mapped | any other | not found |
| Mapped | none | every instance's value, as a list in map-index order; not found when it expanded to nothing |
| Mapped | `0 <= i < length` | instance `i`'s value |
| Mapped | any other | not found |

Not found reads as null in every SDK, the same as a value nothing pushed.
Unlike a reduce binding, the whole-output read is materialized, because the handler asked for the value.
For an omitted map index on a mapped producer, the server redirects the ordinary read to the slice of every instance's value, and the supervisor's API client turns an empty slice into not found.
A Python task reading with no map index, as `XCom.get_one(map_index=None)` does, gets the same answers.

### Python sidecar subprocess for the XCom backend

The supervisor runs `[core] xcom_backend` for a Lang-SDK task, so a runtime only sends and receives plain values.
The backend runs in the supervisor's Python sidecar, one process per task instance, started the way a Python task process is, on the first call the configured backend handles.
With the default backend no sidecar starts for XComs.
The sidecar reads connections and variables through the supervisor's API client, as a Python task does.
The supervisor measures a value before the backend stores it, and every value read back goes through the backend first, so nothing measures or indexes a storage path.
A Python task keeps running the backend in its own process.
Resolving a mapped stub's bindings is a second job for the same sidecar, which starts for it whatever the XCom backend.
It imports the Dag file for a Python Dag with stub TaskHandler only, never for a Dag definition.

## Runtime steps

What every SDK implements, in order. Nothing here is language-specific.

1. Read `ti.map_index` and `ti_context.expanded_ti_count` from `StartupDetails`. A `map_index` of `-1` means the task is not mapped.
2. For a Dag definition's task with a `map_index` of 0 or more and bindings, send `ResolveArgBindings` with the serialized Dag, and use the bindings it returns. On `ArgBindingsFailed`, end the task as its `outcome` says. A stub task of a Python Dag with stub TaskHandler gets its bindings already resolved, and never receives `param` or `kwargs`.
3. Take each binding for this map index: a `literal`, or a `sequence` for a reduce. A kind from this ADR that the SDK does not implement, or a set field it does not know, such as `apply_map`, fails the task before the handler runs, without retry, since a retry would get the same binding.
4. For a binding with `apply_map`, apply the Dag definition's own callables. Then take `kwarg`, or `fallback` when the key is missing, failing the instance when there is no `fallback` or when the dict has a key no `kwarg` binding names, unless the stored bindings have a `group_arg`, since a group member reads only the keys it uses; with `spread`, merge the value's keys into the handler's arguments, failing the instance on one a `partial()` binding also sets. Run the callables once per instance and per `expand_kwargs()` input, even when several parameters share them. A skip from them skips the instance. These failures follow the task's retries, as the same error does in a Python task.
5. Optionally send `SetRenderedMapIndex` to label the instance. The supervisor keeps the last label it receives and reports it however the task ends, crash and timeout included; a terminal message replaces it only when it carries a label of its own.
6. Run the handler with that one element.
7. Push the return value. The supervisor adds the map length; the SDK sends none.

## Consequences

- **A mapped stub task in a Python Dag with stub TaskHandler costs a Dag-file import per instance.** Every instance of a stub task that is mapped or in a mapped task group pays it, whether or not it consumes a `map()`. Any other stub TaskHandler keeps the no-parse path that bindings give it. The sidecar executes Dag-file Python on the worker for a task whose body is not Python: the same trust boundary as any Python task there, but a new one for a stub TaskHandler. The user docs will ask authors to keep top-level work in such a Dag file light.
- **A worker running a mapped stub task of a Python Dag with stub TaskHandler needs the Dag file's Python dependencies.** The sidecar imports the Dag file, so every provider and library it imports must be installed on the workers serving that queue, which a Lang-SDK worker image did not need before. A missing one fails those instances at run time.
- **The sidecar needs a new Task SDK deserializer for the serialized Dag.** Core's `deserialize_dag` builds scheduler objects, which have no `resolve`, so rebuilding a Dag definition's task needs its own deserializer. It must read every serialized field resolution uses, and the conformance test above covers it.
- **A Dag definition's mapped task serializes its Dag once per instance**, in memory and with no extra process, and sends it to the sidecar.
- **The sidecar resolves the Dag the worker runs.** The scheduler counts from the serialized Dag, and the sidecar resolves from the bundle version the task runs, the pairing a Python task already has. In either mode, a task whose parameters disagree with the stored bindings fails without retry.
- **`map()` callables are serialized as source text for display only.** Core deliberately does not deserialize them ([`SchedulerMapXComArg`](https://github.com/apache/airflow/blob/0e615367203b91eb3e812e41e92f6b5237b1499c/airflow-core/src/airflow/serialization/definitions/xcom_arg.py#L105-L113)), so an SDK emits its own source the same way and no language has to read another's.
- **One resolution module serves Python and Lang-SDK tasks.** A Python task process and the sidecar call the same code, so a fix to it reaches every SDK, and a Python task gains no process or Dag-file import. A conformance test resolves every authoring form from a Python Dag with stub TaskHandler and from its serialized form, as a Dag definition sends it, and compares what each instance receives.
- **The sidecar starts for every Lang-SDK instance with a map index of 0 or more and `_arg_bindings`**, with the default XCom backend too. A stub that is neither mapped nor in a mapped task group does not start it.
- **The extra Dag-file import costs what the Dag file's import costs.** A prototype that imports the Dag file once more outside the task process, before it starts, as the sidecar does, measured each mapped instance ([numbers](https://github.com/jason810496/airflow/blob/exp/python-full-supervisor-path/files/mapped_resolution_bench/12ffdd92ee6-summary.md)). A light Dag file added about 5 ms to the median. A heavy one, whose import takes about 1 s, added about 1.05 s and 200 MB of peak memory. Unmapped instances did not change. Runs that stalled more than 4.5 s above the median rose from 29 to 44 of 800. The stall looks like the supervisor waiting in `select()` after the task process closes its sockets but before it exits ([#78429](https://github.com/apache/airflow/issues/78429)). Why the extra import makes it more frequent is not yet known. The runs used 8 mapping shapes, 5 repetitions each, on 10 CPUs with Python 3.12 and the default XCom backend with small values, so a custom backend or large values are not covered.

## Rejected alternatives

**The API server resolves each instance's bindings at `ti_run`.** The server would send coordinates, the row and element each binding reads, and the supervisor would read and narrow them.
It is a second implementation of Python's mapping arithmetic, in core, that has to track the Task SDK's: the SDK's `concat()` length was fixed in [#77159](https://github.com/apache/airflow/pull/77159) on the SDK side only.
It also adds per-instance XCom lookups and mapping work to `ti_run`, the kind of work [#60803](https://github.com/apache/airflow/pull/60803) moved out of it for API server memory, by computing `upstream_map_indexes` in the Task SDK.

**A mapping spec stored in the serialized Dag.** The Dag processor wrote the part of the serialized Dag resolution reads under each mapped stub task, and `ti_run` forwarded it.
It is a second schema for data the serialized Dag already holds, copied into every SDK's Dag schema, and it needed the keys of each expand input listed again, because MySQL's JSON column may return them sorted.

**`ti_run` slices the stored serialized Dag for the sidecar.** It adds no schema, but sends part of the stored Dag with every mapped stub instance start, and a Dag definition's worker already holds the version it runs.

**Resolving a mapped Python task in the supervisor process before its task process starts.** A prototype matched today's results on every mapping shape, but imports the Dag file twice. With a Dag file that took 1 s and 200 MB to import, each instance took about 1 s longer and used about 200 MB more memory. It also runs Dag-file code and `map()` callables in the process that holds the task's API token.

**Resolving a mapped Python task in the sidecar before its task process starts.** It keeps Dag-file code out of the supervisor, but pays the same double import, plus a process start, for no gain over sharing the module.

**Running a Dag definition's runtime twice, once to parse its Dag and once to run the task.** Each instance would pay a second process start and bundle load, when the runtime running the task already holds the Dag.

**`ApplyMap`: in a Python Dag with stub TaskHandler, the runtime asks the sidecar to run the Python callables after resolution.** It is a round trip per argument, and once the sidecar resolves from the imported Dag file it already has the callables.

**A second field beside `_arg_bindings` for the entries the sidecar resolves.** Splitting one list by
whether parse time could finish it gives a reader two shapes to learn, duplicates `name` and
`value_schema` across both, and leaves `value` meaning the delivered value in one and the unresolved
call argument in the other. A `param` kind says the same thing in one field, and the resolver already
has the discriminator it needs in `is_mapped` and `get_closest_mapped_task_group`. The cost is
widening `arg_binding.kind` on a field that already ships, which the serialized-Dag versioning work
covers.

**`{__type, __var}` encoding for those entries.** Nothing in a binding needs it. An XCom reference is
`kind` plus `task_id`, because a stub argument may only name an upstream task's `return_value`, so
there is no key to record. A `map()`, `zip()` or `concat()` expand argument is a
`param`, resolved from the expand input Python already writes.
Every `value` and `default` is checked JSON-serializable when it is written, so it crosses
the language boundary as it stands. Plain JSON also keeps the stored Dag readable, where the encoded
form wrapped every `value_schema` and every dict-valued `default` in a second object.

**An explicit flag beside `default` for whether a parameter has one.** It would let a writer leave
out a `None` default, where a typed model's natural spelling cannot tell an absent key from `null`.
The flag says nothing the key's presence does not, every SDK's JSON library can write a present
`null` with one idiom, and a second field admits entries where the two disagree.

**A Dag definition lists the keys of an `expand_kwargs()` input, with Dag-side defaults.** It
would repeat the handler's signature in the Dag for the one form that needs it, where a Dag
definition's handler already is the signature. A type checker can hold the list to the handler's
type, but not check that it is complete.

**Handler defaults for a stub paired with a task handler.** The call is checked against the stub, so
a default only the handler declares would let one Dag bind differently depending on which handler
serves the task.

**The server reads the XCom to pick an element.** Under an offloading XCom backend the row holds only a storage path,
and every `ti_run` of a mapped Lang-SDK task would read XCom values. The sidecar already reads through the backend.

**Each runtime picks its own element.** Every SDK would re-implement list indexing, dict pairs, `zip` assembly and the `expand_kwargs` split,
and Go cannot recover a JSON object's key order once it decodes one into a map.

**Recording where each `map()` sits in the argument tree.** A `map()` inside a `zip()` or `concat()` applies to one part only,
so the binding would carry a path into the tree and every runtime would walk it. Keeping `map()` outermost leaves one rule: apply the callables to the picked value.

**Each runtime repeats its last label in every terminal message.** It needs no change in core, but every SDK would carry the same state and the same rule,
and a runtime that crashes or is killed for a timeout sends no terminal message, so its label would still be lost. The supervisor already reports the label it holds on each of those paths; it only has to hold the right one.

## Related work, out of scope

- **Moving a Python task's XCom writes onto the supervisor.** A Python task could send plain values and let the supervisor measure and store them, as it does for a Lang-SDK task. A prototype matched today's results on the test Dags. In a single run with a custom XCom backend, it doubled the supervisor's memory for a 40 MB value. It also changed some error types, and decoding a large value blocks the supervisor's request loop.
- **The shapes decision 4 rejects for a Lang-SDK task.** A `map()` inside a `zip()` or `concat()`, a `zip()` inside a `zip()`, and a `map()`, `zip()` or `concat()` result passed whole, to an unmapped task or through `partial()` to a mapped one. The sidecar could resolve most of them for a Python Dag with stub TaskHandler, but they stay rejected so both authoring modes accept the same shapes. In a Dag definition a `map()` that is not outermost needs a binding that says where in the argument its callables apply. An argument from a task in a more deeply nested mapped group reads a range of that producer's rows, and no binding carries a subset of a producer's rows.
