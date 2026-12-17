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

Follows [ADR-0016](../../airflow-core/adr/lang-sdk/0016-mapped-tasks-across-lang-sdks.md).

## Context

[ADR 12](0012-task-mapping-authoring-interface.md) defines what a Go author writes to map a task.
[ADR-0016](../../airflow-core/adr/lang-sdk/0016-mapped-tasks-across-lang-sdks.md) sets what every SDK
writes for the Dag processor and what every runtime does with a mapped task. The Go SDK follows both
as written, so this ADR records only the choices left to the Go SDK. A literal map's keys are written
sorted, as `encoding/json` writes them, the fixed order ADR-0016 (*What the sidecar resolves*) allows
a language that keeps no insertion order.

## Decision

1. **A `Map` callable is written as a name, for display only.** ADR-0016 stores each callable as text
   that the UI shows and core never reads. A compiled Go function keeps no source, so the SDK writes
   its name from `runtime.FuncForPC`, such as `main.trimRow` or `main.main.func1`. The runtime finds
   the callable in its own Dag, never through this string (decision 3).
2. **The serializer writes every map in the Dag sorted by key.** `Literal` copies a value through
   `encoding/json` into a `map[string]any`, and the frame encoder writes a Go map in Go's random
   order today, so a literal map's sorted keys would not survive the frame. The serializer writes the
   Dag's maps with their keys sorted, which keeps one order in every Dag the runtime sends. Other
   frames, such as an XCom, keep the encoder they have, so a large value does not pay for a sort it
   does not need.
3. **`apply_map` runs the Dag's own callables.** For a binding with `apply_map`, the runtime finds the
   source that fills that binding's `argN` parameter in its own `Inputs` and applies its callables in
   order, once per instance. It decodes the element into the first callable's `T` as it decodes an
   argument, and hands each `U` on as a Go value.
4. **Bindings decode into Go types.** `pkg/binding` changes in four places:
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
5. **Turning `mapped-tasks` on raises the SDK's Airflow floor.** The release that turns the flag on
   raises `min_airflow_version` to the first Airflow release with ADR-0016's Execution API version and
   bumps `SupervisorSchemaVersion` with `supervisor_schema_version`, so a mapped task needs a
   supported Airflow rather than failing instance by instance on an older one. Both values belong to
   the SDK release, not to a bundle, so the new floor applies to every bundle built on that release,
   whether or not it maps a task. A user on an older Airflow stays on the previous SDK release.

## Consequences

- **A mapped Go task binds from resolution, not from its `Inputs`.** It pays ADR-0016's
  `ResolveArgBindings` round trip and sidecar start per instance. Its `Inputs` still supply the `Map`
  callables.
- **A literal map's order is not the author's.** The keys are written sorted. An author who needs an
  order expands over a slice.
- **The Dag's maps pay for a sort.** Only the serialized Dag does; an XCom keeps today's encoder.
- **An argument the runtime does not know how to bind no longer retries.** Today an argument the
  runtime cannot convert fails the task with a retry. A binding kind or field from ADR-0016 that the
  runtime does not implement now fails without retry, as ADR-0016's runtime steps have it, since a
  retry would get the same binding.
- **Every bundle on the release that maps needs the newer Airflow.** The floor is the SDK release's,
  so a bundle that maps nothing still needs it.

## Alternatives

- **Writing a callable's source text.** Rejected: a compiled Go function keeps none, and core only
  shows the string.
