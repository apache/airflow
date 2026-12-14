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

# 14. Task mapping core interface

Date: 2026-12-14

## Status

Proposed.

Follows [ADR-0016](../../airflow-core/adr/lang-sdk/0016-mapped-tasks-across-lang-sdks.md) as amended in
[#78959](https://github.com/apache/airflow/pull/78959): how `fillvalue` is written (this ADR's decision 6),
the order of a literal map's keys (decision 7), and who keeps the instance label when the task ends
(decision 15). The last is a change to the supervisor, tracked as its own implementation issue.

## Context

[ADR 12](https://github.com/apache/airflow/pull/78022), proposed alongside this one, defines what a Go
author writes to map a task. This ADR defines what the Go SDK exchanges with Airflow core for that
task. [ADR-0016](../../airflow-core/adr/lang-sdk/0016-mapped-tasks-across-lang-sdks.md) sets one
contract for every SDK; this ADR records the Go side of it.

The SDK meets core at two points:

- **At parse time**, the SDK writes the serialized Dag that the Dag processor stores
  ([ADR 8](0008-native-dag-interface.md)). Core reads it and never runs Go code from it.
- **At run time**, the Go runtime talks to the supervisor over its socket
  ([ADR 3](0003-coordinator-protocol-msgpack-ipc.md)). The supervisor answers from the Execution
  API and from its Python sidecar (ADR-0016, *Who runs what*).

Package reflect cannot read a Go function's parameter names, so `_arg_bindings` names a Go task's
parameters `arg0`, `arg1`, …, in order, as it does for an unmapped task today. The Java SDK's
ADR-0008 makes the same decisions for Java, under the same numbers.

## Decision

### At parse time: what the SDK writes

1. **A mapped task is written as Python writes a mapped decorated task.** Every task of a Go Dag is a
   stub (`is_stub: true`), since the Go runtime runs it, so a mapped one is what ADR-0016 calls a
   mapped stub task, and core reads one shape for every language. It carries `_is_mapped: true`, its
   settings under `partial_kwargs` instead of at the top level, `_expand_input_attr:
   "op_kwargs_expand_input"` and `_disallow_kwargs_override: false`, as `serialize_mapped_operator`
   writes them. Core reads the last two without a default.
2. **The expand input is `op_kwargs_expand_input`, as `dict-of-lists`.** It has one key per
   `Expand`, named after its parameter: `arg1` for the second parameter after the `Context`. A
   `*TaskRef` is an `xcomref`, with `map`, `zip` or `concat` as its inner `type` when a source builds
   it. A literal is its items in Python's `{__type, __var}` encoding, every map inside an item
   included: core reads the field with `BaseSerialization.deserialize`, which fails on a bare dict.
   Only the outermost argument is wrapped in `xcomref` (ADR-0016, *What the Dag serialization
   carries*).
3. **Every other input goes under `partial_kwargs.op_kwargs`**, under the same `argN` names and in
   the same encoding, since Python serializes every `partial_kwargs` value. A `*TaskRef` there is an
   `xcomref` too.
4. **`_arg_bindings` has one `param` entry per parameter after the `Context`**, in declaration order,
   named `arg0`, `arg1`, …. Order is all a Go runtime binds by. No entry carries `default`, since a Go
   function declares none, and none carries `value_schema`, which the SDK does not write today; the
   runtime decodes into the parameter's own type. An unmapped task that reduces a mapped one writes a
   `sequence` entry for that parameter, naming the producer's `task_id`, beside its `literal` and
   `xcom` entries; `serializeArgBindings` writes only those two kinds today. A mapped task that takes
   a mapped task's whole output as an input that does not vary, as `report` does in ADR 12's example,
   writes it as an `xcomref` under `partial_kwargs.op_kwargs` (decision 3), and the sidecar returns
   it as a `sequence` binding (ADR-0016, *What the sidecar resolves*). A `sequence` entry needs the
   Execution API version ADR-0016 adds, like every other part of mapping.
5. **A `Map` callable is written as a name, for display only.** ADR-0016 stores each callable as text
   that the UI shows and core never reads. A compiled Go function keeps no source, so the SDK writes
   its name from `runtime.FuncForPC`, such as `main.trimRow` or `main.main.func1`. The runtime finds
   the callable in its own Dag, never through this string (decision 10).
6. **The `FillValue` is written bare as `fillvalue`, and `FillValue(nil)` writes `"fillvalue":
   null`.** Core reads the field with `data.get("fillvalue", NOTSET)`, without `{__type, __var}`
   unwrapping, and `is_arg_set` on it decides between the longest and the shortest zip. So a padded
   zip always writes the key, null included, and an unpadded one leaves it out. ADR-0016's *What the
   Dag serialization carries* states this rule, as amended in #78959.
7. **A literal map's keys are written sorted.** Resolution reads key order from the Dag the runtime
   sends, never from storage (ADR-0016, *What the sidecar resolves*), so every instance of a cross
   product must see one order. A Go map keeps no insertion order, so the SDK writes the keys sorted,
   as `encoding/json` does, which ADR-0016 allows as amended. `Literal` copies a value through
   `encoding/json` into a `map[string]any`, and the frame encoder writes a Go map in Go's random order
   today, so the serializer writes the Dag's maps with their keys sorted, which keeps one order in
   every Dag the runtime sends. Other frames, such as an XCom, keep the encoder they have, so a large
   value does not pay for a sort it does not need.
8. **What a task expands over is checked where Python checks it.** A literal whose JSON copy is not
   an array or an object panics when the task is added (ADR 12, decision 3), as Python rejects one
   when the Dag is parsed. An upstream task's value is checked at run time by the supervisor, which
   fails the producer when the value is not a list or a dict (ADR-0016, decision 3); the SDK does not
   measure it.

### At run time: what the runtime does

9. **A mapped task takes its arguments from `ResolveArgBindings`.** For a task of a Go Dag definition
   with a map index of 0 or more and `_arg_bindings`, the runtime sends `ResolveArgBindings` with the serialized Dag it
   writes for the Dag processor, before it binds anything, and binds the bindings that come back,
   not its own `Inputs`, by position, as `binding.AnalyzePositional` binds a Dag definition's task
   today. ADR-0016 decision 5 has no runtime resolve an expand input itself, so a Go and a Python
   instance of the same expansion receive the same element. A task handler of a Python Dag's mapped
   stub sends nothing: the supervisor has already resolved its bindings before `StartupDetails`, as
   `literal` and `sequence` only (ADR-0016, *Runtime steps*). On `ArgBindingsFailed`, the runtime ends
   the task as its `outcome` says. A binding kind or field it does not know fails the task before the
   handler runs, without retry; today an argument the runtime cannot convert fails the task with a
   retry, which stays so for the other cases.
10. **`apply_map` runs the Dag's own callables.** For a binding with `apply_map`, the runtime finds the
    source that fills that binding's `argN` parameter in its own `Inputs` and applies its callables in
    order, once per instance. It decodes the element into the first callable's `T` as it decodes an
    argument, and hands each `U` on as a Go value.
11. **A failure in a callable follows the task's retries.** A returned `airflow.SkipTask`, or an error
    that wraps it, from a handler or a callable ends the instance with `TaskState` skipped, which the
    runtime sends today only for a task from `airflow.TriggerDagRun`. Any other error from a callable,
    a panic in one, and an element that does not decode into the callable's `T` or the parameter's
    type, fail the instance with the task's retries, as ADR-0016's runtime step 4 has it and as the
    same error does in a Python task. Only `ArgBindingsFailed` with `fail_without_retry` and an
    unknown binding kind fail without retry. The callables run in the task process after
    `ResolveArgBindings` has answered and before the handler, so the sidecar's limits do not cover
    them, and neither does `execution_timeout`: the runtime arms it with `SetExecutionTimeout` just
    before it calls the handler, after it has resolved the arguments. That is Python's behaviour too:
    its `map()` callables run while the task's arguments are rendered (`_prepare` in
    `task_runner.py`), before `execution_timeout` is armed.
12. **Bindings decode into Go types.** `pkg/binding` changes in four places:
    - `classifyParam` rejects an interface with methods today. It accepts `airflow.XComSequence`,
      which ADR 9 needs too. `pkg/binding` cannot import package `airflow`, so `airflow` registers the
      type and the constructor that builds one from a `sequence` binding, as it registers
      `NewContext` through `binding.RegisterTaskContext` today, and `binding.Arg`, sealed to
      `XComArg` and `LiteralArg` today, gains a sequence kind.
    - `collectStructFields` skips an untagged field whose type it cannot decode, so an
      `airflow.XComSequence` field would register and then stay nil. It rejects such a field, tagged
      or not, when the handler registers: a reduce reaches a handler only as a parameter of its own.
    - `Analyze`, which binds a stub task handler, treats a lone struct parameter as fields to fill by
      name. It leaves an `airflow.Entry` to decode as one value, from the two-item array a dict
      element arrives as, so a task handler can take an `Entry` too. Any other lone struct, one with
      `UnmarshalJSON` included, is still bound by field, so no handler that registers today binds
      differently. `airflow` registers the test that recognizes an `Entry`.
    - A `Zip` element's array decodes into a slice or an array parameter, as any array does.
13. **A reduce reads through a lazy `XComSequence`, as the server orders it.** An unmapped task of a
    Go Dag and a mapped task build the sequence from the `sequence` binding they receive. `Len` sends
    `GetXComCount`, `At` and `UnmarshalAt` send `GetXComSequenceItem`, and `Slice` and
    `UnmarshalSlice` send `GetXComSequenceSlice`. The server decides which rows are live and orders
    them, iteration first, then map index. `Slice` follows the server: `stop` is exclusive, and a
    bound past the end is clamped, as a Python slice is, so a slice never needs a count first. `At`
    with an offset the server has no row for returns an error, and so does a negative offset or bound,
    before any request, since no Go slice takes one. `All` reads through `GetXComSequenceSlice` in
    pages, not one `GetXComSequenceItem` per element, so reading a large fan-out costs one round trip
    per page.
14. **A nil result is an element.** A function with a result writes a row whenever it returns without
    an error ([#77281](https://github.com/apache/airflow/pull/77281)): a nil pointer, a nil interface
    or a nil `any` pushes null, a nil slice or map pushes an empty one, and a type with its own
    `MarshalJSON` or `MarshalText` pushes what that method writes. ADR-0016 (*Read path*) makes a null
    the producer stores an element like any other, so a later `Expand` gives that instance's
    downstream instance null, and a reduce reads it as null. Python writes no row for `None`, but a
    Go function with a result has no way to return no value, so it follows ADR-0016's rule for a
    stored null.
15. **The supervisor keeps the label, so it survives the end of the task.**
    `airflow.SetRenderedMapIndex(actx, label)` sends `SetRenderedMapIndex` (ADR-0016, decision 7). Today the supervisor forwards it but does not keep it, and when the task ends it reports the
    label it takes from the terminal message (`_handle_finished_task` and `_handle_task_state` in
    `supervisor.py`). `succeedTask` leaves the field out, so the label is cleared as the task ends.
    ADR-0016's runtime step 5, as amended in #78959, has the supervisor keep the last label
    `SetRenderedMapIndex` sent and report it however the task ends, crash and timeout included. The Go
    runtime keeps no label state, and its terminal messages need no change. Until that supervisor
    change ships, a label is cleared when the task ends, which is how it behaves today.
16. **`expanded_ti_count` is passed through, read-only.** The runtime reads
    `ti_context.expanded_ti_count` from `StartupDetails` into `airflow.TaskInstance.ExpandedTICount`
    (ADR 12, decision 10). It is nil for a task that is not mapped, and the runtime never uses it to
    resolve arguments (ADR-0016, *Acting on `expanded_ti_count`*).
17. **`map_index_template` is never written.** No SDK but Python renders it (ADR-0016, decision 7).
    While the deprecated `TaskSpec.MapIndexTemplate` field stays (ADR 12, decision 9), the serializer
    drops its value and adding the task logs a warning that names `SetRenderedMapIndex`.
18. **Each part of mapping has its capability flag now.** `capabilities.yaml` keeps `mapped-tasks`
    unsupported in both authoring modes until the serializer and the runtime above ship. Each kind of
    task that ADR 12 decision 15 leaves unmapped gets its own flag at the same time, declared
    unsupported: `mapped-task-groups`, `mapped-operator-tasks` (a task from `airflow.TriggerDagRun`)
    and `mapped-deciders`, the names the Java SDK uses for the same kinds. Turning `mapped-tasks` on
    raises `min_airflow_version` to the first Airflow release with ADR-0016's Execution API version
    and bumps `SupervisorSchemaVersion` with `supervisor_schema_version`, so a mapped task needs a
    supported Airflow rather than failing instance by instance on an older one. Both values belong to
    the SDK release, not to a bundle, so the new floor applies to every bundle built on that release,
    whether or not it maps a task. A user on an older Airflow stays on the previous SDK release.

## Consequences

- **Core reads one shape for a mapped task, whatever language wrote it.** The Dag processor and the
  scheduler need nothing Go-specific.
- **A mapped Go task binds from resolution, not from its `Inputs`.** Each instance costs one
  `ResolveArgBindings` round trip, which sends the whole serialized Dag and starts the supervisor's
  Python sidecar for that instance (ADR-0016, *Consequences*). At a large fan-out that cost grows with
  the Dag's size times its instance count. Its `Inputs` still supply the `Map` callables.
- **A literal map's order is not the author's.** The keys are written sorted. An author who needs an
  order expands over a slice.
- **A nil result reaches its consumer, where Python's `None` does not.** A downstream instance
  receives null and has to handle it.
- **Nothing in Go carries the element type of a reduce.** ADR 9 already says so for a loop:
  `UnmarshalAt` and `UnmarshalSlice` name the type at the read.
- **The label survives the end of the task, however it ends.** The supervisor reports the last label
  on success, failure, retry, a crash and a timeout alike, for every SDK at once.
- **`Map` callables are not bounded by `execution_timeout`.** As in Python, a callable that hangs
  holds the instance until the task is killed some other way.
- **An argument the runtime does not know how to bind no longer retries.** A binding kind or field
  from ADR-0016 that the runtime does not implement fails without retry, since a retry would get the
  same binding.

## Alternatives

- **Having the runtime repeat its last label in every terminal message.** It needs no change in core.
  Rejected: every SDK would carry the same state and the same rule, and a runtime that crashes or is
  killed for a timeout sends no terminal message, so its label would still be lost.
- **Resolving a mapped task's arguments from its own `Inputs`, as an unmapped task's are.** Rejected
  by ADR-0016 decision 5: two runtimes could pick different elements for the same instance.
- **`Slice` returning an error on a bound past the end, as a slice expression panics.** Rejected: it
  would need a `GetXComCount` round trip before every slice, only to return an error where the
  server already answers.
- **Writing a callable's source text.** Rejected: a compiled Go function keeps none, and core only
  shows the string.
