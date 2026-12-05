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

# ADR-0006: Task Mapping — Java Authoring Interface

## Status

Proposed.

## Context

What a mapped task is, what each process does with it, and the authoring rules every SDK follows are
in [`airflow-core/adr/lang-sdk/0016`](../../airflow-core/adr/lang-sdk/0016-mapped-tasks-across-lang-sdks.md).
This ADR records the Java spelling of them, on the annotation surface
[ADR-0002](0002-native-dag-interface.md) defines.

A Python Dag whose stub task is mapped needs no new spelling from a Java task handler's author. The
handler receives one finished value per parameter, bound as [ADR-0001](0001-mixed-lang-dag-interface.md)
binds any stub's, and declares `XComSequence<E>` for a parameter or `TaskInput` field that reads a
mapped upstream's whole output. The runtime pieces below, the instance count, the label and
`SkipException`, serve a task handler as they serve a Dag definition's own task.

Three facts about the Java SDK shape it.

- **A wiring call binds by position.** `transform(rows, lit(0.9))` fills the task method's data
  parameters in order, through the generated `<Dag>Deps` view. ADR-0016 (*Authoring interface*) has an
  SDK that cannot split arguments by keyword mark each expanded argument in place, under one marker
  name shared by every such SDK, and treat every unmarked argument as a `partial` one. The Java marker
  is `expand`, and the Go SDK's mapping ADR, proposed alongside this one, uses the same name,
  `airflow.Expand`.
- **The processor already generates overloads.** [ADR-0003](0003-task-loop-authoring-interface.md)
  decision 7 adds a wiring method per reading of a loop body task. A mapped call is one more reading
  of a task, so it gets one more overload rather than a new verb.
- **A reduce already has a type.** ADR-0003 defines `XComSequence<E>`, ADR-0016's lazy sequence, and
  generates an `Arg<XComSequence<E>>` wiring parameter for it. A mapped task's whole output is the
  same sequence.

## Decision

1. **`expand(...)` marks an expanded argument in place in a wiring call.** It is inherited from `Deps`,
   as `lit` is. Every other argument is the same at every instance, as an argument of Python's
   `partial()` is. A call with at least one `expand` is mapped, and two make a cross product, as two
   keys of Python's `expand()` do. Python's `transform.partial(region="eu").expand(row=rows)` is
   `transform(lit("eu"), expand(rows))`.
2. **The processor generates a mapped overload for each task method with data parameters.** Each
   parameter takes a `MapInput<? extends T>`, the sealed supertype of `Arg<T>` and of every source, and
   the overload returns a `MappedTaskRef<R>`. When every argument is an `Arg`, both overloads apply and
   `javac` picks the plain one, whose parameters are more specific, so an unmapped call compiles
   exactly as it does today. When any argument is a source, only the mapped overload applies. So the
   type of a call's result says whether the task is mapped. No mapped overload is generated for
   `@Airflow.If`, `@Airflow.Switch`, a task that returns a `TriggerDagRun`, or a task method with no
   data parameter.
3. **A `MappedTaskRef<E>` is an `Arg<XComSequence<E>>`, not a `TaskRef<E>`.** Passed plainly to a
   wiring call, it type-checks only where the parameter is `XComSequence<E>` or one of its supertypes,
   such as `Iterable<E>` or `Object`, and it serializes as a reduce. ADR-0003's `Arg<XComSequence<E>>`
   wiring parameter already takes it, as ADR-0003 foresaw for a sequence fed by a mapped task. It
   carries `before` and `after` like any `Flow`, and goes into `expand` for one instance per upstream
   instance with a non-null result. `Then`, `Else` and `Case` gain an overload that takes it, since a
   branch runs or skips a mapped task as a whole.
4. **`expand` and `expandEntries` give each instance a typed element.**

   | Call | Each instance receives |
   |---|---|
   | `expand(TaskRef<? extends List<? extends E>>)` | an `E` |
   | `expand(MappedTaskRef<E>)` | an `E`, one per upstream instance |
   | `expand(List<E>)`, a literal | an `E` |
   | `expandEntries(TaskRef<? extends Map<String, V>>)` | a `Map.Entry<String, V>` |
   | `expandEntries(Map<String, V>)`, a literal | a `Map.Entry<String, V>` |

   ADR-0016 gives each instance of a dict expansion a `[key, value]` pair, and `Map.Entry` is Java's
   name for one. Maps take a second name because `expand(TaskRef<List<…>>)` and
   `expand(TaskRef<Map<…>>)` erase to the same signature. A literal map could take `expand`, since
   `expand(List)` and `expand(Map)` do not clash, but it takes `expandEntries` too, so one name means
   one kind of element. A literal must be JSON, as a `lit` value must. A literal map is always written
   with its keys sorted in `String.compareTo` order, whatever map it is, and expands in that order.
   `Map.of` and `HashMap` give no order that every JVM shares, and a wrapper such as
   `Collections.unmodifiableMap` hides whether the map under it has one. Every serialization of the
   Dag therefore writes the same order, which ADR-0016 needs whichever process resolves an instance:
   two orders could give two instances the same combination of a cross product.
5. **`map`, `zip` and `concat` are methods of the source `expand` returns, each returning its own
   type**, so the shapes ADR-0016 decision 4 rejects do not compile:
   - **`map` stays outermost.** A `MapSource` offers only `map`, and chained calls add callables to one
     wrapper.
   - **No `zip` inside a `zip`.** A `ZipSource` offers only `map` and `padding`, and is not a
     `ListSource`, which is what `zip` and `concat` take.
   - **No whole-argument use.** Only the mapped overload takes a source, where it is always an
     expanded argument, so it cannot reach a task as one value or as a `partial` argument.

   A `ConcatSource<E>` offers `map` and `concat`, and is a `ListSource`, so `a.concat(b).concat(c)` and
   `a.zip(b.concat(c))` both compile. This SDK leaves out Python's `a.concat(b).zip(c)` and
   `a.zip(b).concat(c)` for now, as the TypeScript SDK does.

   ADR-0016 puts these methods on a reference. Here they sit on the source that `expand` returns,
   because Java has no way to name the element type of a `TaskRef<T>` whose `T` is a `List`, and
   `expand` has already named it. They still chain in declaration order, which is what the rule asks
   for.

   `expandEntries` returns an `EntrySource`, which offers only `map` and is not a `ListSource`. Inside
   `zip()` and `concat()` a dict reads as Python iterates one, by key, which no Java author reading
   `Map.Entry` pairs elsewhere would expect. This differs from the TypeScript SDK, whose `zip` and
   `concat` take a record and give its `[key, value]` pairs.
6. **A `map` callable is a `MapFn<T, U>`**, Java's spelling of a function of one element. It runs in
   the task's own runtime, found by the binding's name (ADR-0016, *map()*), which for Java is the task
   method's parameter name, so a lambda is fine. It skips its instance by throwing `SkipException`, a
   new unchecked exception, the Java equivalent of `AirflowSkipException`. Any other exception fails
   the instance. `apply` declares `throws Exception`, so a callable that does checked I/O needs no
   wrapping. `MapFn` is `Serializable`, so the SDK can read the implementing method from its
   `SerializedLambda` and serialize it as `java.lang.String::strip`, or the lambda's synthetic method
   name. A compiled lambda keeps no source, and core reads the string only to show the transform.
7. **A `zip` element is a `List<Object>`** of the parts in zip order, so the parameter that takes it
   declares `List<Object>`. Java has no tuple type, and Jackson decodes an array into a record only
   with a shape annotation on the record. `padding(v)` makes the zip as long as its longest part, with
   `v` standing in for the missing items, as Python's `fillvalue` does; without it the zip is as long
   as its shortest part. `v` is a JSON value, as for `lit`, and is serialized as `fillvalue`.
   `padding(null)` pads with null.
8. **There is no `expandKwargs`.** ADR-0016 lets an SDK that binds by position offer `expandKwargs`
   only for a handler whose parameter names it can read. A `kwargs` entry exists so that a runtime can
   spread each instance's dict into a handler's named arguments, letting the handler's defaults fill
   the keys the dict leaves out. A Java method declares no defaults, and a parameter whose type is a
   record, a class Jackson decodes into, or a `TaskInput` ([ADR-0001](0001-mixed-lang-dag-interface.md))
   already takes a whole object field by field. So `expand` over a list of objects into such a
   parameter is the Java spelling: each instance gets one object, decoded as any structured argument
   is today. A Python Dag that calls `expand_kwargs()` on a stub with a Java task handler needs nothing
   here: the handler receives one value per stub parameter, as for any stub.
9. **The instance label is a client call, and `mapIndexTemplate` leaves `@Airflow.Task`.**
   `client.setRenderedMapIndex(label)` sends `SetRenderedMapIndex` (ADR-0016, decision 7). The
   annotation attributes and `TaskDef.config` keys are generated from the serialization schema, and
   the generator adds `map_index_template` to its excluded task keys, since nothing renders the Jinja
   it holds. A Dag that still sets it no longer compiles on the annotation surface, and
   `config("map_index_template", …)` throws as for any unknown key. `maxActiveTisPerDagrun` stays, an
   ordinary task setting. Jinja templating needs an equivalent in each task language, for this field
   and every other one Python templates; a later ADR specifies it for every SDK.
10. **`context.ti` gains `expandedTiCount`**, an `Integer` beside `mapIndex`, for "instance 3 of 10".
    It is null for a task that is not mapped, as Python's count is `None` and the TypeScript SDK's is
    `null`. A count has no sentinel the way a map index has `-1`, which
    [ADR-0018](../../airflow-core/adr/lang-sdk/0018-task-execution-context-across-lang-sdks.md) gives
    `mapIndex` in place of today's null. It is never used to resolve arguments (ADR-0016, *Acting on
    `expanded_ti_count`*). It is a field of the task instance, where ADR-0018 puts what a task knows
    about itself.
11. **`XComSequence<E>` gains `slice(start, stop)` and becomes `Iterable<E>`**, for ADR-0016's
    `GetXComSequenceSlice` and a for-each loop, beside ADR-0003's `length()` and `get(offset)`. Its
    elements are in map-index order, and an instance whose result is null, or that pushed no value, is
    not one of them. An offset runs from 0 to `length() - 1`, as a `List` index does. It is valid only
    in the task call that received it, because it reads through that call's client.
12. **A mapped instance that returns null gives no downstream instance.** It pushes null, as any Java
    task does since [#77281](https://github.com/apache/airflow/pull/77281), and a later `expand` and a
    reduce both leave it out, as they leave out a Python instance that returned `None`. That needs core
    to leave null rows out of the map length and the sequence, which ADR-0016 (*Read path*) notes it
    does not do yet. `MappedTaskRef<R>` holds the boxed return
    type, which can already be null, so the type needs no change for it.
13. **A mapped task in a loop body is a `MappedTaskRef<E>` too.** Inside the loop, `expand` reads one
    iteration's instances, and a reduce reads that iteration's sequence. From outside the loop, a
    reduce reads every instance of every iteration, ordered by iteration, then by map index (ADR-0016,
    *Reduce*). Both readings take an `XComSequence<E>` parameter, so unlike ADR-0003's `LoopTaskRef<T>`
    a mapped body task needs no type or overload of its own. An `expand` over a body task from outside
    its loop fails when the Dag is read, which is ADR-0017 decision 3 checked early.
14. **`triggerRule = "always"` is rejected on a task that expands over another task's output**, when
    the Dag is read, as Python rejects it: `always` runs the task even when that upstream failed and
    left nothing to expand over.
15. **Four things are not mapped, each behind its own capability flag** (ADR-0016, decision 4):
    - **Task groups.** `@Airflow.TaskGroup` takes no inputs, so there is nothing to expand. A later ADR
      designs groups that take inputs, together with ADR-0016's rules for them: no `expand` inside a
      mapped group, no loop inside one, and the deeper-nesting rule.
    - **Tasks that start a Dag run.** A method that returns a `TriggerDagRun` takes no arguments.
    - **Deciders.** `@Airflow.If` and `@Airflow.Switch` get no mapped overload.
    - **The interface surface.** `DagDef.task(id, Class)` wires no data, so it has nothing to expand.
      A task written against `Task` can still read a mapped task's output with
      `client.getXComSequence(E.class, taskId)` (ADR-0003) and label itself with
      `client.setRenderedMapIndex`. Mapping comes to that surface when it gains data inputs.

## Example

```java
@Airflow.Dag(id = "mapping_example", schedule = "@daily")
public class MappingExample {
  private static final System.Logger log = System.getLogger(MappingExample.class.getName());

  @Airflow.Task(id = "list_files")
  public List<String> listFiles() { return List.of("a.csv", "b.csv"); }

  @Airflow.Task(id = "list_other_files")
  public List<String> listOtherFiles() { return List.of("c.csv"); }

  @Airflow.Task(id = "measure_file")
  public long measureFile(String bucket, String path) { return bucket.length() + path.length(); }

  @Airflow.Task(id = "measure_grid")
  public long measureGrid(String bucket, String path) { return bucket.length() + path.length(); }

  // A null result pushes null, so the instance gives no downstream instance.
  @Airflow.Task(id = "size_if_large")
  public Long sizeIfLarge(String path) { return path.length() >= 5 ? (long) path.length() : null; }

  @Airflow.Task(id = "audit")
  public void audit(Context context, Client client, long size) {
    client.setRenderedMapIndex("size " + size);
    log.log(INFO, "size {0}, one of {1}", size, context.ti.expandedTiCount);
  }

  @Airflow.Task(id = "tag")
  public void tag(Map.Entry<String, String> entry) { log.log(INFO, "{0}={1}", entry.getKey(), entry.getValue()); }

  @Airflow.Task(id = "summarize")
  public void summarize(XComSequence<Long> sizes) {
    for (long size : sizes) {
      log.log(INFO, "size {0}", size);
    }
  }

  @Airflow.Task(id = "summarize_large")
  public void summarizeLarge(XComSequence<Long> sizes) { log.log(INFO, "{0} large", sizes.length()); }

  @Airflow.Task(id = "report")
  public void report(XComSequence<Long> sizes, String format) { log.log(INFO, "{0}: {1}", format, sizes.length()); }

  @Airflow.Task(id = "measure_trimmed")
  public long measureTrimmed(String bucket, String path) { return bucket.length() + path.length(); }

  // A zip element. Either part may be padded, so both slots can be null.
  @Airflow.Task(id = "pair")
  public void pair(List<Object> p) { log.log(INFO, "{0} has size {1}", p.get(0), p.get(1)); }

  @Airflow.Task(id = "measure_both")
  public long measureBoth(String bucket, String path) { return bucket.length() + path.length(); }

  @Airflow.If(id = "has_files")
  public boolean hasFiles(List<String> files) { return !files.isEmpty(); }

  @Airflow.Task(id = "no_files")
  public void noFiles() {}

  @Airflow.Task(id = "cleanup")
  public void cleanup() {}

  @Airflow.Deps
  static class Wiring implements MappingExampleDeps {
    void depends() {
      var files = listFiles(); // TaskRef<List<String>>
      var otherFiles = listOtherFiles();

      // Expand over an upstream's list. "raw" is the same at every instance, as partial() is in Python.
      var sizes = measureFile(lit("raw"), expand(files)); // MappedTaskRef<Long>

      // Two expanded arguments: a cross product, four instances.
      measureGrid(expand(List.of("raw", "eu")), expand(List.of("a.csv", "b.csv")));

      // One audit per measure_file instance.
      audit(expand(sizes));

      // One Map.Entry per key, in key order: env, then team.
      tag(expandEntries(Map.of("team", "data", "env", "prod")));

      // A reduce: the mapped task passed plainly, to an XComSequence<Long> parameter.
      summarize(sizes);
      report(sizes, expand(List.of("csv", "pdf")));

      // An instance that returns null is not in the reduce.
      summarizeLarge(sizeIfLarge(expand(files)));

      // Sources built with map, zip and concat.
      measureTrimmed(lit("raw"), expand(files).map(String::strip));
      pair(expand(files).zip(expand(sizes)).padding(null));
      measureBoth(lit("raw"), expand(files).concat(expand(otherFiles)));

      // A mapped task as a branch target, and as an ordering node.
      hasFiles(files).Then(sizes).Else(noFiles());
      sizes.before(cleanup());
    }
  }
}
```

`measureFile(lit("raw"), expand(files))` compiles against the mapped overload the processor
generates beside the plain one:

```java
// Generated by the Airflow Java SDK annotation processor. Do not edit.
interface MappingExampleDeps extends Deps {
  default TaskRef<List<String>> listFiles() { return Refs.node("", new TaskDef("list_files", ...)); }

  default TaskRef<Long> measureFile(Arg<? extends String> bucket, Arg<? extends String> path) {
    return Refs.call("", new TaskDef("measure_file", ...), List.of("bucket", "path"), bucket, path);
  }

  default MappedTaskRef<Long> measureFile(MapInput<? extends String> bucket, MapInput<? extends String> path) {
    return Refs.callMapped("", new TaskDef("measure_file", ...), List.of("bucket", "path"), bucket, path);
  }

  // A reduce parameter: MappedTaskRef<Long> is an Arg<XComSequence<Long>>, so both overloads take it.
  default TaskRef<Void> summarize(Arg<? extends XComSequence<Long>> sizes) { ... }
  default MappedTaskRef<Void> summarize(MapInput<? extends XComSequence<Long>> sizes) { ... }

  // ... one pair per task method with data parameters
}
```

## Signature

Every type below lives in `org.apache.airflow.sdk`, the package that declares `Arg`, so that the sealed
hierarchies can include it.

```java
// Inherited by every <Dag>Deps from Deps, as lit is.
<E> ExpandSource<E> expand(TaskRef<? extends List<? extends E>> upstream);
<E> ExpandSource<E> expand(MappedTaskRef<E> upstream);
<E> ExpandSource<E> expand(List<E> items);
<V> EntrySource<String, V> expandEntries(TaskRef<? extends Map<String, V>> upstream);
<V> EntrySource<String, V> expandEntries(Map<String, V> items);

/** What a mapped overload's parameter takes: an Arg, the same at every instance, or a source. */
public sealed interface MapInput<T> permits Arg, Expand {}

/** Arg, today a sealed class of TaskRef and LiteralArg, implements MapInput and gains MappedTaskRef. */
public abstract sealed class Arg<T> implements MapInput<T> permits TaskRef, LiteralArg, MappedTaskRef {}

/** A mapped task. It goes on edges and into expand; passed plainly, only as a reduce. */
public final class MappedTaskRef<E> extends Arg<XComSequence<E>> implements Deps.Flow {
  @Override public MappedTaskRef<E> before(Deps.Flow... next);
  @Override public MappedTaskRef<E> after(Deps.Flow... previous);
}

/** A source of elements of type E, accepted only by a mapped overload. */
public abstract sealed class Expand<E> implements MapInput<E>
    permits ExpandSource, MapSource, ZipSource, ConcatSource, EntrySource {}

/** What zip and concat take: a source over a list, or a concat of such sources. */
public sealed interface ListSource<E> permits ExpandSource, ConcatSource {}

public final class ExpandSource<E> extends Expand<E> implements ListSource<E> {
  public <U> MapSource<U> map(MapFn<? super E, ? extends U> fn);
  public ZipSource zip(ListSource<?>... others);
  @SafeVarargs public final ConcatSource<E> concat(ListSource<? extends E>... others);
}

public final class MapSource<E> extends Expand<E> {
  public <U> MapSource<U> map(MapFn<? super E, ? extends U> fn);
}

/** Its element is the parts in zip order. */
public final class ZipSource extends Expand<List<Object>> {
  public <U> MapSource<U> map(MapFn<? super List<Object>, ? extends U> fn);

  /** The longest zip, with value standing in for the missing items. A JSON value; call at most once. */
  public ZipSource padding(Object value);
}

public final class ConcatSource<E> extends Expand<E> implements ListSource<E> {
  public <U> MapSource<U> map(MapFn<? super E, ? extends U> fn);
  @SafeVarargs public final ConcatSource<E> concat(ListSource<? extends E>... others);
}

public final class EntrySource<K, V> extends Expand<Map.Entry<K, V>> {
  public <U> MapSource<U> map(MapFn<? super Map.Entry<K, V>, ? extends U> fn);
}

/** A map callable. Serializable so the SDK can name the method it runs. */
@FunctionalInterface
public interface MapFn<T, U> extends Serializable {
  U apply(T value) throws Exception;
}

/** Thrown from a task method or a map callable to skip this instance. */
public class SkipException extends RuntimeException {
  public SkipException(String message);
}

/** ADR-0003's lazy sequence, read on demand. Valid only in the task call that received it. */
public interface XComSequence<E> extends Iterable<E> {
  int length();
  E get(int offset);

  /** The elements from start up to stop. */
  List<E> slice(int start, int stop);
}

public final class TaskInstance {
  // ...
  public final Integer mapIndex;

  /** How many instances this task's expansion has; null for a task that is not mapped. */
  public final Integer expandedTiCount;
}

public class Client {
  // ...

  /** Labels this instance in the UI, as map_index_template does for a Python task. */
  public void setRenderedMapIndex(String label);
}

public class ConditionRef {
  public ConditionRef Then(MappedTaskRef<?> task);
  public ConditionRef Else(MappedTaskRef<?> task);
}

public class SwitchRef {
  public SwitchRef Case(MappedTaskRef<?> task);
}
```

The SDK is written in Kotlin, so the sealed hierarchies above are Kotlin `sealed` types. They are
shown in Java because that is what an author compiles against. A Java call to `concat`, whose
varargs element type is generic, must compile without an unchecked warning under `-Xlint:unchecked`,
whether through `@SafeVarargs` on the Kotlin method or another signature; a test with a Java caller
settles which. `zip` takes `ListSource<?>`, which needs neither.

## Implementation notes

Every task of a Java Dag is written with `is_stub: true`, since the Java runtime runs it, so a mapped
one is what ADR-0016 calls a mapped stub task. What it writes matches what `serialize_mapped_operator`
writes for a decorated Python task, so core reads one shape. It is also the shape the TypeScript
SDK's ADR-0004 specifies for its own mapped tasks, which that SDK does not write yet:

- `_is_mapped: true`, with the task's settings under `partial_kwargs` instead of at the top level.
- The expand input under `op_kwargs_expand_input`, as `dict-of-lists`, one key per `expand`, named
  after the task method's parameter. A `TaskRef` or a `MappedTaskRef` is an `xcomref`, and a literal is
  its items, in the encoding ADR-0016 shows.
- Every other argument under `partial_kwargs.op_kwargs`, under its parameter's name. A `TaskRef` or a
  `MappedTaskRef` there is an `xcomref` too. A `MappedTaskRef`, as `report` takes `sizes` above, is
  meant to reach the task as a `sequence` binding: Python's resolution of a mapped upstream's whole
  output gives a lazy sequence, and the amendment in #70570 turns that into a `sequence` binding.
  ADR-0016 on main does not spell this case out, so it rests on core's resolution of `param` entries.
- `_arg_bindings` with one `param` entry per data parameter, in declaration order, named after the
  task method's parameters, as the processor already passes them to `Refs.call`. No entry carries
  `default`, since a Java method declares none. No entry carries `value_schema` either, as
  `Serde.argBindings` writes none today; the runtime decodes into the parameter's own type.
- Each `map` callable as its `SerializedLambda` method, and a `padding` value as `fillvalue`.

An unmapped task that reduces a mapped one writes a `sequence` entry for that parameter, with the
producer's `task_id`, beside its ordinary `literal` and `xcom` entries. `Serde.argBindings` matches
`TaskRef` and `LiteralArg` exhaustively today, so adding `MappedTaskRef` to `Arg` makes it add the
`sequence` case. A `sequence` entry needs the Execution API version that ADR-0016 adds, like every
other part of mapping.

The processor emits the mapped overload through a new `Refs.callMapped`, which records the call as
`Refs.call` does, marks the task mapped, and fails when no argument is a source. The recorder runs the
checks of decisions 3, 13 and 14 when it reads the Dag, where ADR-0002's recorder already checks
cycles.

At run time, a task with a map index of 0 or more follows ADR-0016's *Runtime steps*, including its
rule that a binding kind or field the runtime does not know fails the task before the handler runs.
It takes its arguments from the bindings resolution returns, not from its wiring.
[ADR-0007](../../airflow-core/adr/lang-sdk/0007-taskflow-across-language-boundary.md) decision G lets a
runtime that holds its own Dag resolve call arguments locally, which `ArgValues` does for a wired task
today. ADR-0016 decision 5 has no runtime resolve an expand input itself, so that local resolution
stops at a mapped task. The wiring supplies only the `map` callables: for a binding with `apply_map`,
the runtime finds the source that fills that binding's parameter and applies its callables in order.
The runtime changes in four places:

- `TaskArgs` decodes a two-item array into a `Map.Entry`, and an array into a `List<Object>` for a
  `zip` element.
- `ArgValues.bindInput` matches bindings to a `TaskInput`'s fields by name today, and decodes a whole
  object only for a wired input. For a mapped task it decodes the one binding named after the
  `TaskInput` parameter as a whole object, as its wired path does.
- The runtime builds an `XComSequence<E>` for a reduce. An unmapped task of a Java Dag, such as
  `summarize` above, keeps resolving its wired arguments locally, and builds the sequence from the
  wired `MappedTaskRef`'s task_id. A task handler of a Python Dag, and a mapped task, build it from the
  `sequence` binding they receive. Either way it reads through `GetXComCount`, `GetXComSequenceItem`
  and `GetXComSequenceSlice`, and the server decides which rows are live.
- A `SkipException` ends the task with `TaskState` skipped.

The amendment proposed in [#70570](https://github.com/apache/airflow/pull/70570) has the runtime send
`ResolveArgBindings` with its serialized Dag before it binds anything. Nothing in this ADR depends on
which process resolves the bindings.

`capabilities.yaml` keeps `mapped-tasks` unsupported in both authoring modes until the processor,
serializer and runtime above ship, and adds a flag for each part of decision 15 when it is designed.

## Consequences

- **Most mistakes fail in `javac`.** That covers:
  - an element that does not fit the parameter, or expanding over something that has no elements;
  - a mapped task passed as one value;
  - a source passed to an unmapped call, or used whole;
  - a `map` callable whose parameter does not take the element;
  - every shape ADR-0016 decision 4 rejects, and a map source in `zip` or `concat`.

  Five are left to the Dag read:
  - a call through the mapped overload with no source in it, which only an argument typed
    `MapInput` can reach;
  - a literal that is not JSON, as for `lit`;
  - a `padding` set twice;
  - `triggerRule = "always"` with an upstream to expand over;
  - an `expand` over a loop body task from outside its loop.
- **The wiring view doubles for tasks with data parameters.** Each one gets a mapped overload beside
  its plain one. Tasks without data parameters, and deciders, keep one method.
- **A mapped call cannot reduce a plain loop body task.** ADR-0003 reads every iteration of a body
  task through a `LoopTaskRef<E>` overload, and the mapped overload's `MapInput<? extends
  XComSequence<E>>` parameter does not take one. Reading it there needs one more overload per such
  parameter, left out until a Dag needs it, as ADR-0003 narrows its own pair.
- **A mapped Java task stops resolving its own arguments.** Local resolution still serves every
  unmapped task. A mapped one reads the bindings resolution returns, so a Java and a Python instance
  of the same expansion receive the same element.
- **A structured parameter replaces `expandKwargs`, with two differences from Python.** A key that the
  parameter's type does not declare fails the instance, as the SDK's decode fails any unknown field
  today, and as Python fails an unknown keyword. But a key the object leaves out gives its field the
  Java default, where Python's `expand_kwargs()` fails a missing argument that has no default. And no
  `partial` value can fill one of the object's fields, so there is no merge with `partial()` and no
  "mapping already partial" error: a value that every instance shares goes into each object, or into
  a parameter of its own.
- **Maps take a second marker name.** ADR-0016 asks for one marker name across SDKs that bind by
  position. `expandEntries` is the one exception: type erasure forces it for an upstream's map, and
  the literal form takes it too so that each name gives one kind of element.
- **A `LinkedHashMap` literal loses its order.** Decision 4 writes every literal map in key order, so
  an author who needs another order expands over a list instead.
- **Removing `mapIndexTemplate` breaks a Dag that sets it.** It no longer compiles. Today that Dag
  serializes a template nothing renders, so the break surfaces a setting that never worked.
- **`SkipException` is the runtime's first general skip.** Until now only a task that returns a
  `TriggerDagRun` ended itself `skipped`, when its run already existed.

## Alternatives

- **A `partial` and an `expand` call on the task, as Python and the TypeScript SDK spell them**, such
  as `measureFile().partial().bucket(lit("raw")).expand().path(files)`. The processor knows each
  parameter's name, so it could generate such builders. Rejected: it would generate a builder type per
  task and per phase, against one overload, and ADR-0016 asks an SDK that binds by position to mark
  expanded arguments in place, under the marker the Go SDK shares.
- **`MappedTaskRef<E>` as a `TaskRef<E>`, with a call such as `all()` for the reduce**, as a loop body's
  ref is. Rejected: a loop body's ref has a one-iteration reading inside the loop, which is why the
  outside reading has to be written. A mapped task has no one-instance reading anywhere but `expand`,
  and as a `TaskRef<E>` it would compile as an `Arg<? extends E>`, so passing it as one value would
  compile.
- **`map`, `zip` and `concat` as methods of `TaskRef<T>`.** Rejected: Java cannot read a list's
  element type off `T`, so the methods could not type their callable or their result.
- **One `expand` for lists and maps.** Rejected: `TaskRef<List<…>>` and `TaskRef<Map<…>>` erase to the
  same signature, so the overloads cannot both exist.
- **Writing a literal map in its own order when it has one.** Rejected: the SDK cannot tell reliably,
  since a wrapper such as `Collections.unmodifiableMap` hides the map under it, and a wrong guess
  writes a different order in a different JVM.
- **A record or a tuple type for a `zip` element.** Rejected: Java has no tuple type, a generated pair
  or triple per arity adds types for little use, and Jackson decodes an array into a record only with
  a shape annotation on it.
- **`java.util.function.Function` for a `map` callable.** Rejected: it cannot throw a checked
  exception, and it is not `Serializable`, so the SDK could not name the method it runs.
- **An `expandKwargs` that spreads each dict onto the task method's parameters by name.** Rejected by
  decision 8: a Java method has no defaults for the dict to leave keys to, and a structured parameter
  already takes each instance's object.
- **Mapping on the interface surface now.** Rejected: `DagDef.task(id, Class)` wires no data, so a
  mapped task there would need data inputs designed first.
- **Deprecating `mapIndexTemplate` before removing it.** Rejected: nothing has ever rendered it, so a
  warning period would only keep a setting that does nothing.
