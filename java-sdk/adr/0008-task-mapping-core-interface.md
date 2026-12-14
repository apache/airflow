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

# ADR-0008: Task Mapping — Java Core Interface

## Status

Proposed.

Amends [ADR-0016](../../airflow-core/adr/lang-sdk/0016-mapped-tasks-across-lang-sdks.md) in three
places that apply to every SDK: how `fillvalue` is written (this ADR's decision 6), the order of a
literal dict's keys (decision 7), and who keeps the instance label when the task ends (decision 15).
The last is a change to the supervisor, tracked as its own implementation issue.

## Context

[ADR-0006](https://github.com/apache/airflow/pull/78023), proposed alongside this one, defines what a
Java author writes to map a task. This ADR defines what the Java SDK exchanges with Airflow core for
that task. [ADR-0016](../../airflow-core/adr/lang-sdk/0016-mapped-tasks-across-lang-sdks.md) sets
one contract for every SDK; this ADR records the Java side of it and changes ADR-0016 where Java
cannot follow it as written.

The SDK meets core at two points:

- **At parse time**, the SDK writes the serialized Dag that the Dag processor stores
  ([ADR-0002](0002-native-dag-interface.md)). Core reads it and never runs Java code from it.
- **At run time**, the Java runtime talks to the supervisor over its socket. The supervisor answers
  from the Execution API and from its Python sidecar (ADR-0016, *Who runs what*).

The Go SDK's ADR 14 makes the same decisions for Go, under the same numbers.

## Decision

### At parse time: what the SDK writes

1. **A mapped task is written as Python writes a mapped decorated task.** Every task of a Java Dag is
   a stub (`is_stub: true`), since the Java runtime runs it, so a mapped one is what ADR-0016 calls a
   mapped stub task, and core reads one shape for every language. It carries `_is_mapped: true`, its
   settings under `partial_kwargs` instead of at the top level, `_expand_input_attr:
   "op_kwargs_expand_input"` and `_disallow_kwargs_override: false`, as `serialize_mapped_operator`
   writes them. Core reads the last two without a default.
2. **The expand input is `op_kwargs_expand_input`, as `dict-of-lists`.** It has one key per
   expanded argument, named after the task method's parameter, in parameter order. A `TaskRef` or a
   `MappedTaskRef` is an `xcomref`, with `map`, `zip` or `concat` as its inner `type` when a source
   builds it. A literal is its items in Python's `{__type, __var}` encoding, every map inside an item
   included: core reads the field with `BaseSerialization.deserialize`, which fails on a bare dict.
   Only the outermost argument is wrapped in `xcomref` (ADR-0016, *What the Dag serialization
   carries*).
3. **Every argument that is not expanded goes under `partial_kwargs.op_kwargs`**, under its
   parameter's name and in the same encoding, since Python serializes every `partial_kwargs` value.
   A `TaskRef` or a `MappedTaskRef` there is an `xcomref` too.
4. **`_arg_bindings` has one `param` entry per data parameter**, in declaration order, named after
   the parameter. No entry carries `default`, since a Java method declares none, and none carries
   `value_schema`, which the SDK does not write today; the runtime decodes into the parameter's own
   type. An unmapped task that reduces a mapped one writes a `sequence` entry for that parameter,
   naming the producer's `task_id`, beside its `literal` and `xcom` entries. A mapped task that
   takes a mapped task's whole output as an argument that does not vary, as `report` does in
   ADR-0006's example, writes it as an `xcomref` under `partial_kwargs.op_kwargs` (decision 3), and
   the sidecar returns it as a `sequence` binding (ADR-0016, *What the sidecar resolves*). A
   `sequence` entry needs the Execution API version ADR-0016 adds, like every other part of mapping.
5. **A `map` callable is written as a name, for display only.** ADR-0016 stores each callable as text
   that the UI shows and core never reads. A compiled lambda keeps no source, so the SDK writes the
   method a `MapFn` runs, such as `java.lang.String::strip` or a lambda's synthetic method name, read
   from its `SerializedLambda`. When it cannot read one, as for a named class that implements `MapFn`
   or a lambda in a module not opened to the SDK, it writes the class name instead. The runtime finds
   the callable in its own Dag, never through this string (decision 10).
6. **The `fillValue` is written bare as `fillvalue`, and `fillValue(null)` writes `"fillvalue":
   null`.** Core reads the field with `data.get("fillvalue", NOTSET)`, without `{__type, __var}`
   unwrapping, and `is_arg_set` on it decides between the longest and the shortest zip. So a padded
   zip always writes the key, null included, and an unpadded one leaves it out. This ADR adds that
   rule to ADR-0016's *What the Dag serialization carries*, whose example shows the bare form without
   saying so.
7. **A literal map's keys are written sorted by `String.compareTo`.** Resolution reads key order from
   the Dag the runtime sends, never from storage (ADR-0016, *What the sidecar resolves*), so every
   instance of a cross product must see one order. ADR-0016 has an SDK write insertion order, but
   `Map.of` iterates in an order salted per JVM run, `HashMap` in one that follows hash codes, and a
   wrapper such as `Collections.unmodifiableMap` hides whether the map under it keeps an order. The
   SDK cannot know an insertion order, so it writes the keys sorted, whatever map it gets. This ADR
   changes ADR-0016's rule to one every SDK can keep: an SDK writes one order on every
   serialization, its declaration or insertion order where the language keeps one, otherwise one
   fixed order of its own. The order only has to be the same across this SDK's instances, so
   `String.compareTo`'s UTF-16 order and Go's byte order need not agree.
8. **What a task expands over is checked where Python checks it.** A literal is a `List` or a `Map`
   by its type (ADR-0006, decision 4), so `javac` rejects any other. An upstream task's value is
   checked at run time by the supervisor, which fails the producer when the value is not a list or a
   dict (ADR-0016, decision 3); the SDK does not measure it.

### At run time: what the runtime does

9. **A mapped task takes its arguments from `ResolveArgBindings`.** For a task of a Java Dag
   definition with a map index of 0 or more and `_arg_bindings`, the runtime sends `ResolveArgBindings` with the serialized Dag it
   writes for the Dag processor, before it binds anything, and binds the bindings that come back,
   not its own wiring. [ADR-0007](../../airflow-core/adr/lang-sdk/0007-taskflow-across-language-boundary.md)
   decision G lets a runtime that holds its own Dag resolve call arguments itself, which `ArgValues`
   does for a wired task today. ADR-0016 decision 5 has no runtime resolve an expand input itself, so
   that stops at a mapped task, and a Java and a Python instance of the same expansion receive the
   same element. An unmapped task keeps resolving its wired arguments locally. A task handler of a
   Python Dag's mapped stub sends nothing: the supervisor has already resolved its bindings before
   `StartupDetails`, as `literal` and `sequence` only (ADR-0016, *Runtime steps*). On
   `ArgBindingsFailed`, the runtime ends the task as its `outcome` says. A binding kind or field it
   does not know fails the task before the handler runs, without retry.
10. **`apply_map` runs the Dag's own callables.** For a binding with `apply_map`, the runtime finds
    the source that fills that binding's parameter in its own Dag and applies its callables in order,
    once per instance. It decodes the element into the class that
    `SerializedLambda.getInstantiatedMethodType()` gives for the first callable's parameter, and hands
    each later callable the previous one's result as it is. For a named class that implements
    `MapFn`, it reads the class from the class's `MapFn<T, U>` supertype instead, and where neither
    names one, as for a lambda in a module not opened to the SDK, the element decodes with Jackson's
    untyped defaults. The class is erased either way: a record, an `Integer` or a `String` decodes
    fully, but a parameterized type such as `List<Row>` decodes with Jackson's untyped defaults.
11. **A failure in a callable follows the task's retries.** An `AirflowSkipException` from a task method or a
    callable ends the instance with `TaskState` skipped. Any other exception from a callable, and an
    element that does not decode into the callable's or the parameter's type, fails the instance with
    the task's retries, as ADR-0016's runtime step 4 has it and as the same error does in a Python
    task. Only `ArgBindingsFailed` with `fail_without_retry` and an unknown binding kind fail without
    retry. The callables run in the task process after `ResolveArgBindings` has answered and before
    the task method, so the sidecar's limits do not cover them, and neither does `execution_timeout`,
    which covers the task method only. That is Python's behaviour too: its `map()` callables run while
    the task's arguments are rendered (`_prepare` in `task_runner.py`), before `execution_timeout` is
    armed.
12. **Bindings decode into Java types.** A dict element's two-item array decodes into a `Map.Entry`,
    which Jackson does not do by itself. A `zip` element's array decodes as any `List` parameter
    does. A `TaskInput` parameter of a mapped task of a Dag definition decodes its one binding as a
    whole object, as its wired path does. A mapped stub of a Python Dag keeps matching a `TaskInput`'s
    fields by name, since its bindings are named after the stub's parameters.
13. **A reduce reads through a lazy `XComSequence`, as the server orders it.** An unmapped task of a
    Java Dag builds the sequence from the wired `MappedTaskRef`'s `task_id`; a task handler of a
    Python Dag and a mapped task build it from the `sequence` binding they receive. `length()` sends
    `GetXComCount`, `get(i)` sends `GetXComSequenceItem`, and `slice(start, stop)` sends
    `GetXComSequenceSlice`. The server decides which rows are live and orders them, iteration first,
    then map index. `slice` follows the server: `stop` is exclusive, and a bound past the end is
    clamped, as a Python slice is, so a slice never needs a count first. `get` with an offset the
    server has no row for throws `IndexOutOfBoundsException`. A negative offset or bound throws
    `IllegalArgumentException` before any request, since no `List` takes one. A for-each reads
    through `GetXComSequenceSlice` in pages, not one `GetXComSequenceItem` per element, so reading a
    large fan-out costs one round trip per page.
14. **A null return is an element.** A Java task method with a return type pushes a row whenever it
    returns normally, a null result included
    ([#77281](https://github.com/apache/airflow/pull/77281)). ADR-0016 (*Read path*) makes a null the
    producer stores an element like any other, so a later `expand` gives that instance's downstream
    instance null, and a reduce reads it as null. Python writes no row for `None`, but a Java method
    has no way to return no value, so it follows ADR-0016's rule for a stored null.
15. **The supervisor keeps the label, so it survives the end of the task.**
    `client.setRenderedMapIndex(label)` sends `SetRenderedMapIndex` (ADR-0016, decision 7). Today the
    supervisor forwards it to the Execution API but does not keep it. When the task ends, the
    supervisor reports the label it holds, which it takes from the terminal message
    (`_handle_finished_task` and `_handle_task_state` in `supervisor.py`). `TaskResult` sends `null`
    there, so the label is cleared as the task ends, and a runtime that crashes or is killed sends no
    terminal message at all. This ADR amends ADR-0016's *Runtime steps* so that the supervisor keeps
    the last label `SetRenderedMapIndex` sent and reports it however the task ends, and a terminal
    message replaces it only with a label of its own. The runtime keeps no label state, and a Python
    task, which reports its rendered template in the terminal message, behaves as it does today.
    Until that supervisor change ships, a label is cleared when the task ends, which is how it
    behaves today.
16. **`expanded_ti_count` is passed through, read-only.** The runtime reads
    `ti_context.expanded_ti_count` from `StartupDetails` into `context.ti`'s `expandedTiCount` (ADR-0006,
    decision 10). It is null for a task that is not mapped, and the runtime never uses it to resolve
    arguments (ADR-0016, *Acting on `expanded_ti_count`*).
17. **`map_index_template` is never written.** No SDK but Python renders it (ADR-0016, decision 7).
    While the deprecated `mapIndexTemplate` attribute stays (ADR-0006, decision 9), the serializer
    drops its value and the Dag read logs a warning that names `setRenderedMapIndex`.
18. **Each part of mapping has its capability flag now.** `capabilities.yaml` keeps `mapped-tasks`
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

- **Core reads one shape for a mapped task, whatever language wrote it.** The Dag processor and the
  scheduler need nothing Java-specific.
- **A mapped Java task stops resolving its own arguments.** Local resolution still serves every
  unmapped task. A mapped one reads the bindings resolution returns, at the cost of one
  `ResolveArgBindings` round trip per instance, which sends the whole serialized Dag and starts the
  supervisor's Python sidecar for that instance (ADR-0016, *Consequences*). At a large fan-out that
  cost grows with the Dag's size times its instance count.
- **A literal map's order is not the author's.** The keys are written sorted, so a `LinkedHashMap`'s
  order is not kept, though a Python dict's is. An author who needs an order expands over a list.
- **A null result reaches its consumer, where Python's `None` does not.** A downstream instance
  receives null and has to handle it.
- **A callable's element is decoded into an erased class.** A callable that needs a parameterized
  type takes its element through a typed task parameter instead.
- **The label survives the end of the task, however it ends.** The supervisor reports the last label
  on success, failure, retry, a crash and a timeout alike. Fixing it needs a small change in the
  supervisor, which every SDK, the TypeScript SDK included, gets at once.
- **`map` callables are not bounded by `execution_timeout`.** As in Python, a callable that hangs
  holds the instance until the task is killed some other way.
- **`slice` clamps where `List.subList` throws.** A Java author reading a sequence gets Python's
  slice behaviour, which the server already has, rather than `List`'s.

## Alternatives

- **Writing a literal map in its own order when it has one.** Rejected: the SDK cannot tell reliably,
  since a wrapper such as `Collections.unmodifiableMap` hides the map under it, and a wrong guess
  writes a different order in a different JVM.
- **Having each runtime repeat its last label in every terminal message.** It needs no change in
  core. Rejected: every SDK would carry the same state and the same rule, and a runtime that crashes
  or is killed for a timeout sends no terminal message, so its label would still be lost. The
  supervisor already reports the label it holds on each of those paths; it only has to hold the
  right one.
- **Resolving a mapped task's arguments locally, as an unmapped task's are.** Rejected by ADR-0016
  decision 5: two runtimes could pick different elements for the same instance.
- **`slice` throwing on a bound past the end, as `List.subList` does.** Rejected: it would need a
  `GetXComCount` round trip before every slice, only to throw where the server already answers.
- **Writing a callable's source text.** Rejected: a compiled lambda keeps none, and core only shows
  the string.
