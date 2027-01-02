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

# ADR-0017: Task Mapping — Java Core Interface

## Status

Proposed.

Follows [ADR-0016](../../airflow-core/adr/lang-sdk/0016-mapped-tasks-across-lang-sdks.md). Amends
[ADR-0007](../../airflow-core/adr/lang-sdk/0007-taskflow-across-language-boundary.md) decision G for a
mapped task (decision 2).

## Context

[ADR-0006](https://github.com/apache/airflow/pull/78023), proposed alongside this one, defines what a
Java author writes to map a task.
[ADR-0016](../../airflow-core/adr/lang-sdk/0016-mapped-tasks-across-lang-sdks.md) sets what every SDK
writes for the Dag processor and what every runtime does with a mapped task. The Java SDK follows
both as written, so this ADR records only the choices left to the Java SDK. A literal map's keys are
written sorted by `String.compareTo`, the fixed order ADR-0016 (*What the sidecar resolves*) allows a
language that keeps no insertion order, since `Map.of`, `HashMap` and a wrapper such as
`Collections.unmodifiableMap` do not tell the SDK one.

## Decision

1. **A `map` callable is written as a name, for display only.** ADR-0016 stores each callable as text
   that the UI shows and core never reads. A compiled lambda keeps no source, so the SDK writes the
   method a `MapFn` runs, such as `java.lang.String::strip` or a lambda's synthetic method name, read
   from its `SerializedLambda`. When it cannot read one, as for a named class that implements `MapFn`
   or a lambda in a module not opened to the SDK, it writes the class name instead. The runtime finds
   the callable in its own Dag, never through this string (decision 3).
2. **Local resolution stops at a mapped task.** ADR-0007 decision G lets a runtime that holds its own
   Dag resolve call arguments itself, which `ArgValues` does for a wired task today. A mapped task
   instead sends `ResolveArgBindings` and binds what comes back (ADR-0016, decision 5). An unmapped
   task keeps resolving its wired arguments locally, and one that reduces a mapped task builds its
   `XComSequence` from the wired `MappedTaskRef`'s `task_id`.
3. **`apply_map` runs the Dag's own callables.** For a binding with `apply_map`, the runtime finds
   the source that fills that binding's parameter in its own Dag and applies its callables in order,
   once per instance. It decodes the element into the class that
   `SerializedLambda.getInstantiatedMethodType()` gives for the first callable's parameter, and hands
   each later callable the previous one's result as it is. For a named class that implements
   `MapFn`, it reads the class from the class's `MapFn<T, U>` supertype instead, and where neither
   names one, as for a lambda in a module not opened to the SDK, the element decodes with Jackson's
   untyped defaults. A lambda or method reference gets the erased class: a record, an `Integer` or a
   `String` decodes fully, but a parameterized type such as `List<Row>` decodes with Jackson's untyped
   defaults. A named class that implements `MapFn` keeps the type arguments it gives, with each type
   variable that a subclass, or the owner type of an inner class, fixes replaced wherever it is. One
   that none fixes takes its bound, resolved as any other type. Only the first function in a `map`
   chain has its element decoded, and `map` refuses it when the Dag is declared where that could not
   work: a Kotlin lambda or function reference passed to `map`, which Kotlin wraps in a class that
   names no types, and a type variable whose bound is `Object` or leads back to it.
4. **Bindings decode into Java types.** A dict element's two-item array decodes into a `Map.Entry`,
   which Jackson does not do by itself. A `zip` element's array decodes as any `List` parameter
   does. A `TaskInput` parameter of a mapped task of a Dag definition decodes its one binding as a
   whole object, as its wired path does. A mapped stub of a Python Dag keeps matching a `TaskInput`'s
   fields by name, since its bindings are named after the stub's parameters.
5. **Turning `mapped-tasks` on raises the SDK's Airflow floor.** The release that turns the flag on
   raises `min_airflow_version` to the first Airflow release with ADR-0016's Execution API version and
   bumps `supervisor_schema_version`, so a mapped task needs a supported Airflow rather than failing
   instance by instance on an older one. Both values belong to the SDK release, not to a bundle, so
   the new floor applies to every bundle built on that release, whether or not it maps a task. A user
   on an older Airflow stays on the previous SDK release.

## Consequences

- **A mapped Java task stops resolving its own arguments.** Local resolution still serves every
  unmapped task. A mapped one pays ADR-0016's `ResolveArgBindings` round trip and sidecar start per
  instance.
- **A literal map's order is not the author's.** The keys are written sorted, so a `LinkedHashMap`'s
  order is not kept, though a Python dict's is. An author who needs an order expands over a list.
- **A lambda's element is decoded into an erased class.** A lambda or method reference that needs a
  parameterized type takes its element through a typed task parameter instead. A named class that
  implements `MapFn` keeps the type arguments it gives.
- **Every bundle on the release that maps needs the newer Airflow.** The floor is the SDK release's,
  so a bundle that maps nothing still needs it.

## Alternatives

- **Writing a literal map in its own order when it has one.** Rejected: the SDK cannot tell reliably,
  since a wrapper such as `Collections.unmodifiableMap` hides the map under it, and a wrong guess
  writes a different order in a different JVM.
- **Writing a callable's source text.** Rejected: a compiled lambda keeps none, and core only shows
  the string.
