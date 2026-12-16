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

Follows [ADR-0016](../../airflow-core/adr/lang-sdk/0016-mapped-tasks-across-lang-sdks.md) as amended in
[#79136](https://github.com/apache/airflow/pull/79136).

## Context

[ADR-0006](https://github.com/apache/airflow/pull/78023), proposed alongside this one, defines what a
Java author writes to map a task. This ADR records only the choices the Java SDK makes in exchanging
that task with Airflow core. [ADR-0016](../../airflow-core/adr/lang-sdk/0016-mapped-tasks-across-lang-sdks.md)
sets the contract for every SDK, and the Java SDK follows it as written everywhere else, so this ADR
does not restate it. In particular:

- A mapped task is written as `serialize_mapped_operator` writes a mapped decorated task, as a mapped
  stub: the expand input under `op_kwargs_expand_input` as `dict-of-lists` in Python's `{__type, __var}`
  encoding, every map inside an item included, the other arguments under `partial_kwargs.op_kwargs`,
  and `fillvalue` bare (ADR-0016, decision 2 and *What the Dag serialization carries*). Core reads
  `_expand_input_attr` and `_disallow_kwargs_override` without a default, so the SDK writes both.
- An upstream task's value is checked by the supervisor (ADR-0016, decision 3); a literal is a `List`
  or a `Map` by its type (ADR-0006, decision 4).
- `expanded_ti_count` reaches `context.ti` read-only (ADR-0006, decision 10; ADR-0016, *Acting on
  `expanded_ti_count`*), and `map_index_template` is never written (ADR-0006, decision 9; ADR-0016,
  decision 7).

The Go SDK's ADR 22 makes the same decisions for Go, under the same numbers.

## Decision

### At parse time: what the SDK writes

1. **No `_arg_bindings` entry carries `default` or `value_schema`.** A Java method declares no
   default, and the SDK does not write `value_schema` today; the runtime decodes into the parameter's
   own type. Each entry and each expand-input key is named after the task method's parameter.
2. **A `map` callable is written as a name, for display only.** ADR-0016 stores each callable as text
   that the UI shows and core never reads. A compiled lambda keeps no source, so the SDK writes the
   method a `MapFn` runs, such as `java.lang.String::strip` or a lambda's synthetic method name, read
   from its `SerializedLambda`. When it cannot read one, as for a named class that implements `MapFn`
   or a lambda in a module not opened to the SDK, it writes the class name instead. The runtime finds
   the callable in its own Dag, never through this string (decision 5).
3. **A literal map's keys are written sorted by `String.compareTo`.** `Map.of` iterates in an order
   salted per JVM run, `HashMap` in one that follows hash codes, and a wrapper such as
   `Collections.unmodifiableMap` hides whether the map under it keeps an order. The SDK cannot know an
   insertion order, so it writes the keys sorted, whatever map it gets, the fixed order ADR-0016
   (*What the sidecar resolves*) allows a language that keeps none.

### At run time: what the runtime does

4. **Local resolution stops at a mapped task.** [ADR-0007](../../airflow-core/adr/lang-sdk/0007-taskflow-across-language-boundary.md)
   decision G lets a runtime that holds its own Dag resolve call arguments itself, which `ArgValues`
   does for a wired task today. A mapped task instead sends `ResolveArgBindings` and binds what comes
   back (ADR-0016, decision 5 and *Runtime steps*). An unmapped task keeps resolving its wired
   arguments locally, and one that reduces a mapped task builds its `XComSequence` from the wired
   `MappedTaskRef`'s `task_id`.
5. **`apply_map` runs the Dag's own callables.** For a binding with `apply_map`, the runtime finds
   the source that fills that binding's parameter in its own Dag and applies its callables in order,
   once per instance. It decodes the element into the class that
   `SerializedLambda.getInstantiatedMethodType()` gives for the first callable's parameter, and hands
   each later callable the previous one's result as it is. For a named class that implements
   `MapFn`, it reads the class from the class's `MapFn<T, U>` supertype instead, and where neither
   names one, as for a lambda in a module not opened to the SDK, the element decodes with Jackson's
   untyped defaults. The class is erased either way: a record, an `Integer` or a `String` decodes
   fully, but a parameterized type such as `List<Row>` decodes with Jackson's untyped defaults.
6. **A skip is an `AirflowSkipException`.** One from a task method or a callable ends the instance
   with `TaskState` skipped; any other exception from a callable, and an element that does not
   decode into its type, follows the task's retries (ADR-0016, *Runtime steps*). The callables run before the task method, so `execution_timeout`, which covers
   the task method only, does not cover them, as Python's `map()` callables run before it is armed.
7. **Bindings decode into Java types.** A dict element's two-item array decodes into a `Map.Entry`,
   which Jackson does not do by itself. A `zip` element's array decodes as any `List` parameter
   does. A `TaskInput` parameter of a mapped task of a Dag definition decodes its one binding as a
   whole object, as its wired path does. A mapped stub of a Python Dag keeps matching a `TaskInput`'s
   fields by name, since its bindings are named after the stub's parameters.
8. **`slice` follows the server, not `List.subList`.** `XComSequence.slice(start, stop)` has `stop`
   exclusive and clamps a bound past the end, as the server and a Python slice do, so a slice never
   needs a count first. A negative offset or bound throws `IllegalArgumentException` before any
   request, `get` with an offset the server has no row for throws `IndexOutOfBoundsException`, and a
   for-each reads in pages through `GetXComSequenceSlice` (ADR-0016, *Reduce*).
9. **A null return is an element.** A Java task method with a return type pushes a row whenever it
   returns normally, a null result included
   ([#77281](https://github.com/apache/airflow/pull/77281)), since it has no way to return no value.
   ADR-0016 (*Read path*) makes that null an element like any other.
10. **The runtime keeps no label state.** `client.setRenderedMapIndex(label)` sends
    `SetRenderedMapIndex`, and the supervisor keeps the last label and reports it however the task
    ends (ADR-0016, *Runtime steps*, as amended in [#79136](https://github.com/apache/airflow/pull/79136)), so `TaskResult` needs no change. Until
    that supervisor change ships, a label is cleared when the task ends, as it is today.
11. **Each part of mapping has its capability flag now.** `capabilities.yaml` keeps `mapped-tasks`
    unsupported in both authoring modes until the serializer and the runtime above ship. Each kind of
    task that ADR-0006 decision 15 leaves unmapped gets its own flag at the same time, declared
    unsupported: `mapped-task-groups`, `mapped-operator-tasks` (a task that returns a
    `TriggerDagRun`), `mapped-deciders` and, for Java only, `mapped-interface-tasks`. The Go SDK uses
    the same names for the kinds it shares. Turning `mapped-tasks` on raises `min_airflow_version` to
    the first Airflow release with ADR-0016's Execution API version and bumps
    `supervisor_schema_version`, so a mapped task needs a supported Airflow rather than failing
    instance by instance on an older one. Both values belong to the SDK release, not to a bundle, so
    the new floor applies to every bundle built on that release, whether or not it maps a task. A user
    on an older Airflow stays on the previous SDK release.

## Consequences

- **A mapped Java task stops resolving its own arguments.** Local resolution still serves every
  unmapped task. A mapped one pays ADR-0016's `ResolveArgBindings` round trip and sidecar start per
  instance.
- **A literal map's order is not the author's.** The keys are written sorted, so a `LinkedHashMap`'s
  order is not kept, though a Python dict's is. An author who needs an order expands over a list.
- **A null result reaches its consumer, where Python's `None` does not.** A downstream instance
  receives null and has to handle it.
- **A callable's element is decoded into an erased class.** A callable that needs a parameterized
  type takes its element through a typed task parameter instead.
- **`map` callables are not bounded by `execution_timeout`.** As in Python, a callable that hangs
  holds the instance until the task is killed some other way.
- **`slice` clamps where `List.subList` throws.** A Java author reading a sequence gets Python's
  slice behaviour, which the server already has, rather than `List`'s.

## Alternatives

- **Writing a literal map in its own order when it has one.** Rejected: the SDK cannot tell reliably,
  since a wrapper such as `Collections.unmodifiableMap` hides the map under it, and a wrong guess
  writes a different order in a different JVM.
- **`slice` throwing on a bound past the end, as `List.subList` does.** Rejected: it would need a
  `GetXComCount` round trip before every slice, only to throw where the server already answers.
- **Writing a callable's source text.** Rejected: a compiled lambda keeps none, and core only shows
  the string.
