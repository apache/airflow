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

# 22. Task mapping core interface

Date: 2026-12-14

## Status

Proposed.

Follows [ADR-0016](../../airflow-core/adr/lang-sdk/0016-mapped-tasks-across-lang-sdks.md) as amended in
[#79136](https://github.com/apache/airflow/pull/79136).

## Context

[ADR 12](0012-task-mapping-authoring-interface.md) defines what a Go author writes to map a task. This
ADR records only the choices the Go SDK makes in exchanging that task with Airflow core.
[ADR-0016](../../airflow-core/adr/lang-sdk/0016-mapped-tasks-across-lang-sdks.md) sets the contract
for every SDK, and the Go SDK follows it as written everywhere else, so this ADR does not restate it.
In particular:

- A mapped task is written as `serialize_mapped_operator` writes a mapped decorated task, as a mapped
  stub: the expand input under `op_kwargs_expand_input` as `dict-of-lists` in Python's `{__type, __var}`
  encoding, every map inside an item included, the other inputs under `partial_kwargs.op_kwargs`, and
  `fillvalue` bare (ADR-0016, decision 2 and *What the Dag serialization carries*). Core reads
  `_expand_input_attr` and `_disallow_kwargs_override` without a default, so the SDK writes both.
- An upstream task's value is checked by the supervisor (ADR-0016, decision 3); a literal whose JSON
  copy is not an array or an object panics when the task is added (ADR 12, decision 3).
- `expanded_ti_count` reaches `airflow.TaskInstance.ExpandedTICount` read-only (ADR 12, decision 10;
  ADR-0016, *Acting on `expanded_ti_count`*), and `map_index_template` is never written (ADR 12,
  decision 9; ADR-0016, decision 7).

The Java SDK's ADR-0017 makes the same decisions for Java, under the same numbers.

## Decision

### At parse time: what the SDK writes

1. **Parameters are named `arg0`, `arg1`, …, and no `_arg_bindings` entry carries `default` or
   `value_schema`.** Package reflect cannot read a Go function's parameter names, so the expand
   input's keys, `partial_kwargs.op_kwargs` and `_arg_bindings` name the parameters after the
   `Context` by position, as an unmapped task's bindings do today: `arg1` is the second. Order is all
   a Go runtime binds by. A Go function declares no default, and the SDK does not write
   `value_schema` today; the runtime decodes into the parameter's own type.
2. **A `Map` callable is written as a name, for display only.** ADR-0016 stores each callable as text
   that the UI shows and core never reads. A compiled Go function keeps no source, so the SDK writes
   its name from `runtime.FuncForPC`, such as `main.trimRow` or `main.main.func1`. The runtime finds
   the callable in its own Dag, never through this string (decision 5).
3. **A literal map's keys are written sorted.** A Go map keeps no insertion order, so the SDK writes
   the keys sorted, as `encoding/json` does, the fixed order ADR-0016 (*What the sidecar resolves*)
   allows a language that keeps none. `Literal` copies a value through `encoding/json` into a
   `map[string]any`, and the frame encoder writes a Go map in Go's random order today, so the
   serializer writes the Dag's maps with their keys sorted, which keeps one order in every Dag the
   runtime sends. Other frames, such as an XCom, keep the encoder they have, so a large value does
   not pay for a sort it does not need.

### At run time: what the runtime does

4. **A mapped task binds its resolved bindings by position.** It sends `ResolveArgBindings` and binds
   what comes back (ADR-0016, decision 5 and *Runtime steps*), not its own `Inputs`, by position, as
   `binding.AnalyzePositional` binds a Dag definition's task today. An unmapped task that reduces a
   mapped one builds its `XComSequence` from the `sequence` binding it receives.
5. **`apply_map` runs the Dag's own callables.** For a binding with `apply_map`, the runtime finds the
   source that fills that binding's `argN` parameter in its own `Inputs` and applies its callables in
   order, once per instance. It decodes the element into the first callable's `T` as it decodes an
   argument, and hands each `U` on as a Go value.
6. **A skip is `airflow.SkipTask`.** Returning it, or an error that wraps it, from a handler or a
   callable ends the instance with `TaskState` skipped, which the runtime sends today only for a task
   from `airflow.TriggerDagRun`. Any other error from a callable, a panic in one, and an element that
   does not decode into its `T`, follow the task's retries (ADR-0016, *Runtime steps*). The runtime
   arms `execution_timeout` with `SetExecutionTimeout` just before it calls the handler, so the
   callables run outside it, as Python's `map()` callables run before it is armed.
7. **Bindings decode into Go types.** `pkg/binding` changes in four places:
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
8. **`Slice` follows the server.** `XComSequence.Slice` and `UnmarshalSlice` have `stop` exclusive
   and clamp a bound past the end, as the server and a Python slice do, so a slice never needs a
   count first. A negative offset or bound returns an error before any request, since no Go slice
   takes one, and so does `At` with an offset the server has no row for. `All` reads in pages through
   `GetXComSequenceSlice` (ADR-0016, *Reduce*).
9. **A nil result is an element.** A function with a result writes a row whenever it returns without
   an error ([#77281](https://github.com/apache/airflow/pull/77281)), since it has no way to return
   no value: a nil pointer, a nil interface or a nil `any` pushes null, a nil slice or map pushes an
   empty one, and a type with its own `MarshalJSON` or `MarshalText` pushes what that method writes.
   ADR-0016 (*Read path*) makes a stored null an element like any other.
10. **The runtime keeps no label state.** `airflow.SetRenderedMapIndex(actx, label)` sends
    `SetRenderedMapIndex`, and the supervisor keeps the last label and reports it however the task
    ends (ADR-0016, *Runtime steps*, as amended in [#79136](https://github.com/apache/airflow/pull/79136)), so `succeedTask` needs no change.
    Until that supervisor change ships, a label is cleared when the task ends, as it is today.
11. **Each part of mapping has its capability flag now.** `capabilities.yaml` keeps `mapped-tasks`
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

- **A mapped Go task binds from resolution, not from its `Inputs`.** It pays ADR-0016's
  `ResolveArgBindings` round trip and sidecar start per instance. Its `Inputs` still supply the `Map`
  callables.
- **A literal map's order is not the author's.** The keys are written sorted. An author who needs an
  order expands over a slice.
- **A nil result reaches its consumer, where Python's `None` does not.** A downstream instance
  receives null and has to handle it.
- **Nothing in Go carries the element type of a reduce.** ADR 9 already says so for a loop:
  `UnmarshalAt` and `UnmarshalSlice` name the type at the read.
- **`Map` callables are not bounded by `execution_timeout`.** As in Python, a callable that hangs
  holds the instance until the task is killed some other way.
- **An argument the runtime does not know how to bind no longer retries.** Today an argument the
  runtime cannot convert fails the task with a retry. A binding kind or field from ADR-0016 that the
  runtime does not implement now fails without retry, since a retry would get the same binding.

## Alternatives

- **`Slice` returning an error on a bound past the end, as a slice expression panics.** Rejected: it
  would need a `GetXComCount` round trip before every slice, only to return an error where the
  server already answers.
- **Writing a callable's source text.** Rejected: a compiled Go function keeps none, and core only
  shows the string.
