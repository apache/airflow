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
- **ADR-0003 already has the processor generate overloads.**
  [ADR-0003](0003-task-loop-authoring-interface.md) decision 7 adds a wiring method per reading of a
  loop body task. A mapped call is one more reading of a task, so it gets one more overload rather
  than a new verb.
- **ADR-0003 already gives a reduce a type.** It defines `XComSequence<E>`, ADR-0016's lazy sequence,
  and generates an `Arg<XComSequence<E>>` wiring parameter for it. A mapped task's whole output is
  the same sequence. Neither is in the SDK yet, so this ADR builds on ADR-0003's design, not on
  shipped code.

## Decision

1. **`expand(...)` marks an expanded argument in place in a wiring call.** It is inherited from `Deps`,
   as `lit` is. Every other argument is the same at every instance, as an argument of Python's
   `partial()` is. A call with at least one `expand` is mapped, and two make a cross product, as two
   keys of Python's `expand()` do. Python's `transform.partial(region="eu").expand(row=rows)` is
   `transform(lit("eu"), expand(rows))`. The processor adds `expand` and `expandEntries` to the view
   names it reserves, as it reserves `lit`. A task method named either one would otherwise get a view
   overload beside the inherited marker, and overload resolution, not the author, would decide which
   one `expand(files)` means.
2. **The processor generates a mapped overload for each task method with data parameters.** Each
   parameter takes a `MapInput<? extends T>`, the sealed supertype of `Arg<T>` and of every source, and
   the overload returns a `MappedTaskRef<R>`. When every argument is an `Arg`, both overloads apply and
   `javac` picks the plain one, whose parameters are more specific, so an unmapped call compiles
   exactly as it does today. When any argument is a source, only the mapped overload applies. So the
   type of a call's result says whether the task is mapped. No mapped overload is generated for
   `@Airflow.If`, `@Airflow.Switch`, an `@Airflow.Until` gate, a task that returns a `TriggerDagRun`,
   or a task method with no data parameter. ADR-0017 (decision 3) refuses a mapped gate.
3. **A `MappedTaskRef<E>` is an `Arg<XComSequence<E>>`, not a `TaskRef<E>`.** Passed plainly to a
   wiring call, it type-checks only where the parameter is `XComSequence<E>` or one of its supertypes,
   such as `Iterable<E>` or `Object`, which then receives the `XComSequence<E>`, and it serializes as
   a reduce. ADR-0003's `Arg<XComSequence<E>>`
   wiring parameter already takes it, as ADR-0003 foresaw for a sequence fed by a mapped task. It
   carries `before` and `after` like any `Flow`, and goes into `expand` for one instance per upstream
   instance that pushed a result, null included (decision 12). `Then`, `Else` and `Case` gain an
   overload that takes it, since a branch runs or skips a mapped task as a whole.
4. **`expand` and `expandEntries` give each instance a typed element.**

   | Call | Each instance receives |
   |---|---|
   | `expand(TaskRef<? extends List<? extends E>>)` | an `E` |
   | `expand(MappedTaskRef<E>)` | an `E`, one per upstream instance |
   | `expand(List<E>)`, a literal | an `E` |
   | `expandEntries(TaskRef<? extends Map<String, V>>)` | a `Map.Entry<String, V>` |
   | `expandEntries(Map<String, V>)`, a literal | a `Map.Entry<String, V>` |

   ADR-0016 gives each instance of a dict expansion a `[key, value]` pair, and `Map.Entry` is Java's
   name for one. `expandEntries` is `expand` over a dict, one entry per instance. It is not Python's
   `expand_kwargs`, which spreads each instance's dict into named arguments; decision 8 covers that.
   Maps take a second name because `expand(TaskRef<List<…>>)` and `expand(TaskRef<Map<…>>)` erase to
   the same signature. A literal map could take `expand`, since `expand(List)` and `expand(Map)` do not
   clash, but it takes `expandEntries` too, so one name means one kind of element. A literal must be
   JSON, as a `lit` value must.

   A mapped producer whose return type is boxed can push null (decision 12), and a primitive
   parameter cannot take it. So an `expand` over such a producer into a primitive parameter, such as
   `Long` into `long`, fails when the Dag is read, since `javac` sees both as `Long`. The check covers
   only that case. A null that reaches a primitive parameter any other way, such as an item of a
   `List<Long>`, a `map` result or a `padding(null)`, fails its instance when it runs, as a null
   argument does today.

   An unmapped producer that a later `expand` reads must return a list or a map, not null: the
   supervisor fails it otherwise (ADR-0016, decision 3).

   ADR-0016 needs every instance of a task to read a literal map's keys in the same order: two orders
   could give two instances the same combination of a cross product. Resolution reads key order from
   the Dag the worker sends, never from storage (ADR-0016, *What the sidecar resolves*), so every
   instance reads the order the SDK writes. ADR-0016 has an SDK write insertion order, but `Map.of`
   iterates in an order salted per JVM run, `HashMap` in one that follows hash codes rather than
   insertion, and a wrapper such as
   `Collections.unmodifiableMap` hides whether the map under it has one. So the SDK writes the keys
   sorted by `String.compareTo`, whatever map it is. The stored Dag may list them in another order,
   since on Postgres it is JSONB, but nothing resolves from it.
5. **`map`, `zip` and `concat` are methods of the source `expand` returns, each returning its own
   type**, so the shapes ADR-0016 decision 4 rejects do not compile:
   - **`map` stays outermost.** A `MapSource` offers only `map`, and chained calls add callables to one
     wrapper.
   - **No `zip` inside a `zip`.** A `ZipSource` offers only `map` and `padding`, and is not a
     `ListSource`, which is what `zip` and `concat` take.
   - **No whole-argument use.** Only the mapped overload takes a source, where it is always an
     expanded argument, so it cannot reach a task as one value or as a `partial` argument.
   - **No `map`, `zip` or `concat` over a literal.** `expand(List)` and `expandEntries(Map)` return a
     `LiteralSource`, which offers none of them and is not a `ListSource`. Core reads every argument
     of a `map`, `zip` or `concat` as a reference to an XCom, and a literal has no task to read, just
     as Python's `map()` exists only on an `XComArg`.

   A `ConcatSource<E>` offers `map` and `concat`, and is a `ListSource`, so `a.concat(b).concat(c)` and
   `a.zip(b.concat(c))` both compile. This SDK leaves out Python's `a.concat(b).zip(c)` and
   `a.zip(b).concat(c)` for now, as the TypeScript SDK does.

   ADR-0016 puts these methods on a reference. Here they sit on the source that `expand` returns,
   because Java has no way to name the element type of a `TaskRef<T>` whose `T` is a `List`, and
   `expand` has already named it. They still chain in declaration order, which is what the rule asks
   for.

   `expandEntries` returns an `EntrySource`, which offers only `map` and is not a `ListSource`. Inside
   `zip()` and `concat()` a dict does not give its pairs: `concat()` gives its keys, and `zip()` looks
   each index up as a key (ADR-0016, *What the sidecar resolves*), which no Java author reading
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
   The runtime decodes each element into the class that `SerializedLambda.getInstantiatedMethodType()`
   gives for the first callable's parameter, and each later callable takes the previous one's result
   as it is. That class is erased: a record, an `Integer` or a `String` decodes fully, but a
   parameterized type such as `List<Row>` decodes with Jackson's untyped defaults, so its items
   arrive as maps. A callable that needs such a type takes its element through a typed task
   parameter instead.
7. **A `zip` element is a `List<Object>`** of the parts in zip order, so the parameter that takes it
   declares `List<Object>`. Java has no tuple type, and Jackson decodes an array into a record only
   with a shape annotation on the record. `padding(v)` makes the zip as long as its longest part, with
   `v` standing in for the missing items, as Python's `fillvalue` does; without it the zip is as long
   as its shortest part. `v` is a JSON value, as for `lit`, and is serialized as `fillvalue`.
   `padding(null)` pads with null.
8. **There is no `expandKwargs`.** ADR-0016 lets an SDK that binds by position offer `expandKwargs`
   for a handler whose parameter names it can read, and the processor can read a task method's, so
   Java could offer it. A `kwargs` entry exists so that a runtime can spread each instance's dict into
   a handler's named arguments, letting the handler's defaults fill the keys the dict leaves out. A
   Java method declares no defaults, so a key a dict leaves out could only fail the instance, and the
   keys and their value types would be checked when the Dag is read, or when the task runs for a dict
   from an XCom, not by `javac`. A parameter whose type is a record, a class Jackson decodes into, or a
   `TaskInput` ([ADR-0001](0001-mixed-lang-dag-interface.md)) already takes a whole object field by
   field, and `javac` checks its type. So `expand` over a list of objects into such a parameter is the
   Java spelling: each instance gets one object, decoded as any structured argument is today. A
   Python Dag that calls `expand_kwargs()` on a stub with a Java task handler needs nothing here: the
   handler receives one value per stub parameter, as for any stub.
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
    `mapIndex`. It is never used to resolve arguments (ADR-0016, *Acting on
    `expanded_ti_count`*). It is a field of the task instance, where ADR-0018 puts what a task knows
    about itself.
11. **`XComSequence<E>` gains `slice(start, stop)` and becomes `Iterable<E>`**, for ADR-0016's
    `GetXComSequenceSlice` and a for-each loop, beside ADR-0003's `length()` and `get(offset)`. Its
    elements are in map-index order. An instance that pushed no value is not one of them, and a null
    result is one. An offset runs from 0 to `length() - 1`, as a `List` index does, and `get` and
    `slice` throw `IndexOutOfBoundsException` outside it, as a `List` does. A for-each into a
    primitive, such as `for (long s : seq)`, throws on a null element, so a sequence that can hold
    null is read as `Long`. It is valid only in the task call that received it, because it reads
    through that call's client.
12. **A mapped instance that returns null is an element like any other.** It pushes null, as any Java
    task does since [#77281](https://github.com/apache/airflow/pull/77281). A later `expand` gives that
    instance's downstream instance null, and a reduce reads it as null, as ADR-0016 (*Read path*)
    specifies for a null the producer stores. This differs from Python, where a task that returns
    `None` writes no row and so gives no downstream instance. A Java task method with a return type
    writes a row whenever it returns normally, even for a null result. `MappedTaskRef<R>` holds the
    boxed return type, which can already be null, so the type needs no change for it. The TypeScript
    SDK's ADR-0004 leaves such an instance out, as Python does; this ADR follows ADR-0016 (*Read
    path*).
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
    - **Deciders.** `@Airflow.If`, `@Airflow.Switch` and an `@Airflow.Until` gate get no mapped
      overload.
    - **The interface surface.** `DagDef.task(id, Class)` wires no data, so it has nothing to expand.
      A task written against `Task` can still read a mapped task's output with
      `client.getXComSequence(E.class, taskId)` (ADR-0003) and label itself with
      `client.setRenderedMapIndex`. Mapping comes to that surface when it gains data inputs.

## Example

```java
@Airflow.Dag(id = "mapping_example", schedule = "@daily")
public class MappingExample {
  private static final System.Logger log = System.getLogger(MappingExample.class.getName());

  // Each instance takes one object into a record, the Java spelling of expand_kwargs (decision 8).
  record CopyJob(String src, String dst, String mode) {}

  @Airflow.Task(id = "list_files")
  public List<String> listFiles() { return List.of("a.csv", "b.csv"); }

  @Airflow.Task(id = "list_other_files")
  public List<String> listOtherFiles() { return List.of("c.csv"); }

  @Airflow.Task(id = "list_more_files")
  public List<String> listMoreFiles() { return List.of("d.csv"); }

  @Airflow.Task(id = "list_owners")
  public Map<String, String> listOwners() { return Map.of("raw", "data", "eu", "platform"); }

  @Airflow.Task(id = "list_copy_jobs")
  public List<CopyJob> listCopyJobs() {
    return List.of(new CopyJob("a.csv", "b.csv", "overwrite"), new CopyJob("c.csv", "d.csv", "append"));
  }

  // At most two instances run at once in one Dag run.
  @Airflow.Task(id = "measure_file", maxActiveTisPerDagrun = 2)
  public long measureFile(String bucket, String path) { return bucket.length() + path.length(); }

  @Airflow.Task(id = "measure_grid")
  public long measureGrid(String bucket, String path) { return bucket.length() + path.length(); }

  // A null result pushes null, which a later expand or a reduce receives as null.
  @Airflow.Task(id = "size_if_large")
  public Long sizeIfLarge(String path) { return path.length() >= 5 ? (long) path.length() : null; }

  // A task method skips its own instance by throwing SkipException.
  @Airflow.Task(id = "audit")
  public void audit(Context context, Client client, long size) {
    if (size == 0) throw new SkipException("empty file");
    client.setRenderedMapIndex("size " + size);
    log.log(INFO, "size {0}, one of {1}", size, context.ti.expandedTiCount);
  }

  @Airflow.Task(id = "tag")
  public void tag(Map.Entry<String, String> entry) { log.log(INFO, "{0}={1}", entry.getKey(), entry.getValue()); }

  @Airflow.Task(id = "copy")
  public void copy(CopyJob job) { log.log(INFO, "{0} to {1}, {2}", job.src(), job.dst(), job.mode()); }

  @Airflow.Task(id = "summarize")
  public void summarize(XComSequence<Long> sizes) {
    for (long size : sizes) {
      log.log(INFO, "size {0}", size);
    }
    log.log(INFO, "first {0}, first two {1}", sizes.get(0), sizes.slice(0, 2));
  }

  // A reduce over size_if_large. A null element is a file that was too small.
  @Airflow.Task(id = "count_large")
  public void countLarge(XComSequence<Long> sizes) {
    long large = 0;
    for (Long size : sizes) {
      if (size != null) large++;
    }
    log.log(INFO, "{0} of {1} large", large, sizes.length());
  }

  @Airflow.Task(id = "report")
  public void report(XComSequence<Long> sizes, String format) { log.log(INFO, "{0}: {1}", format, sizes.length()); }

  @Airflow.Task(id = "measure_trimmed")
  public long measureTrimmed(String bucket, String path) { return bucket.length() + path.length(); }

  @Airflow.Task(id = "measure_all")
  public long measureAll(String bucket, String path) { return bucket.length() + path.length(); }

  @Airflow.Task(id = "label_owner")
  public void labelOwner(String label) { log.log(INFO, "owner {0}", label); }

  @Airflow.Task(id = "label_pair")
  public void labelPair(String label) { log.log(INFO, "pair {0}", label); }

  // A zip element. Either part may be padded, so both slots can be null.
  @Airflow.Task(id = "pair")
  public void pair(List<Object> p) { log.log(INFO, "{0} has size {1}", p.get(0), p.get(1)); }

  // map callables: one skips its instance, and one does checked I/O.
  static String stripOrSkip(String path) {
    if (path.isBlank()) throw new SkipException("blank path");
    return path.strip();
  }

  static String encoded(String path) throws UnsupportedEncodingException {
    return URLEncoder.encode(path, "UTF-8");
  }

  // A loop body with a mapped task. "refine.score", "refine.best", "refine.good_enough".
  @Airflow.Loop(id = "refine", maxIterations = 3)
  static class Refine {

    @Airflow.Task(id = "score")
    public long score(String path) { return path.length(); }

    @Airflow.Task(id = "best")
    public long best(XComSequence<Long> scores) {
      long top = 0;
      for (long score : scores) {
        top = Math.max(top, score);
      }
      return top;
    }

    @Airflow.Until(id = "good_enough")
    public LoopDecision goodEnough(long top) { return new LoopDecision(top >= 5, "best " + top); }
  }

  @Airflow.Task(id = "summarize_scores")
  public void summarizeScores(XComSequence<Long> scores) {
    log.log(INFO, "{0} scores", scores.length());
  }

  @Airflow.If(id = "few_files")
  public boolean fewFiles(List<String> files) { return files.size() < 100; }

  // A switch names the one case that runs by the class generated for it.
  @Airflow.Switch(id = "pick_measure")
  public Class<? extends Task> pickMeasure(List<String> files) {
    return files.size() > 1
        ? MappingExampleBuilder.MeasureAll.class
        : MappingExampleBuilder.MeasureTrimmed.class;
  }

  @Airflow.Task(id = "cleanup")
  public void cleanup() {}

  @Airflow.Deps
  static class Wiring implements MappingExampleDeps {
    void depends() {
      var files = listFiles(); // TaskRef<List<String>>
      var otherFiles = listOtherFiles();
      var moreFiles = listMoreFiles();

      // Expand over an upstream's list. "raw" is the same at every instance, as partial() is in Python.
      var sizes = measureFile(lit("raw"), expand(files)); // MappedTaskRef<Long>

      // Two expanded arguments: a cross product, four instances.
      measureGrid(expand(List.of("raw", "eu")), expand(List.of("a.csv", "b.csv")));

      // One audit per measure_file instance.
      audit(expand(sizes));

      // One Map.Entry per key, from a literal map. Every instance reads the keys sorted.
      tag(expandEntries(Map.of("team", "data", "env", "prod")));

      // One object per instance, decoded into a record parameter.
      copy(expand(listCopyJobs()));

      // A reduce: the mapped task passed plainly, to an XComSequence<Long> parameter.
      summarize(sizes);
      report(sizes, expand(List.of("csv", "pdf")));

      // A null result is an element: count_large reads it as null.
      var large = sizeIfLarge(expand(files));
      countLarge(large);

      // Sources built with map, zip and concat, over task outputs only.
      var trimmed = measureTrimmed(lit("raw"),
          expand(files).map(MappingExample::stripOrSkip).map(String::toLowerCase));
      labelOwner(expandEntries(listOwners()).map(e -> e.getKey() + "=" + e.getValue()));
      pair(expand(files).zip(expand(sizes)).padding(null));
      labelPair(expand(files).zip(expand(otherFiles).concat(expand(moreFiles)))
          .map(p -> p.get(0) + " and " + p.get(1)));
      var all = measureAll(lit("raw"), expand(files).concat(expand(otherFiles)).concat(expand(moreFiles))
          .map(MappingExample::encoded));

      // A mapped task in a loop body. Inside the loop, expand and a reduce read one iteration.
      var scores = refine().score(expand(files)); // MappedTaskRef<Long>
      refine().goodEnough(refine().best(scores));

      // From outside the loop, a reduce reads every instance of every iteration.
      summarizeScores(scores);

      // Mapped tasks as branch targets and switch cases, and as ordering nodes.
      fewFiles(files).Then(sizes).Else(large);
      pickMeasure(files).Case(all).Case(trimmed);
      sizes.after(otherFiles);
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
<E> LiteralSource<E> expand(List<E> items);
<V> EntrySource<String, V> expandEntries(TaskRef<? extends Map<String, V>> upstream);
<V> LiteralSource<Map.Entry<String, V>> expandEntries(Map<String, V> items);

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
    permits ExpandSource, MapSource, ZipSource, ConcatSource, EntrySource, LiteralSource {}

/** What zip and concat take: a source over a task's list, or a concat of such sources. */
public sealed interface ListSource<E> permits ExpandSource, ConcatSource {}

/** A literal list or map to expand over. It offers no map, zip or concat, and is not a ListSource. */
public final class LiteralSource<E> extends Expand<E> {}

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

- `_is_mapped: true`, with the task's settings under `partial_kwargs` instead of at the top level,
  and `_expand_input_attr: "op_kwargs_expand_input"` and `_disallow_kwargs_override: false`, as
  `expand()` writes them. Core reads both without a default.
- The expand input under `op_kwargs_expand_input`, as `dict-of-lists`, one key per `expand` in the
  order of the task method's parameters, named after its parameter. A `TaskRef` or a
  `MappedTaskRef` is an `xcomref`, and a literal is its items, in Python's `{__type, __var}`
  encoding (ADR-0016, decision 2), every map inside an item included: core reads
  `op_kwargs_expand_input` with `BaseSerialization.deserialize`, which fails on a bare dict. This
  differs from `_arg_bindings`, whose literals `Serde.argBindings` writes bare.
- Every other argument under `partial_kwargs.op_kwargs`, under its parameter's name and in the same
  encoding, since Python serializes every `partial_kwargs` value. A `TaskRef` or a `MappedTaskRef`
  there is an `xcomref` too. A `MappedTaskRef`, as `report` takes `sizes` above,
  reaches the task as a `sequence` binding: Python's resolution of a mapped upstream's whole output
  gives a lazy sequence, which ADR-0016 (*What the sidecar resolves*) returns as a `sequence` binding.
- `_arg_bindings` with one `param` entry per data parameter, in declaration order, named after the
  task method's parameters, as the processor already passes them to `Refs.call`. No entry carries
  `default`, since a Java method declares none. No entry carries `value_schema` either, as
  `Serde.argBindings` writes none today; the runtime decodes into the parameter's own type.
- Each `map` callable as its `SerializedLambda` method, and a `padding` value as `fillvalue`.

An unmapped task that reduces a mapped one writes a `sequence` entry for that parameter, with the
producer's `task_id`, beside its ordinary `literal` and `xcom` entries. `Serde.argBindings` matches
`TaskRef` and `LiteralArg` exhaustively today, as do three matches in `ArgValues`, so adding
`MappedTaskRef` to `Arg` makes each of them add its case: `Serde` the `sequence` entry, and
`ArgValues` a reduce resolved locally. `Refs.call` adds an edge only for a `TaskRef` argument, so it
adds one for a `MappedTaskRef` too, and `Refs.callMapped` adds one for each task a source reads.
A `sequence` entry needs the Execution API version that ADR-0016 adds, like every other part of
mapping.

The processor emits the mapped overload through a new `Refs.callMapped`, which records the call as
`Refs.call` does, marks the task mapped, and fails when no argument is a source. The recorder runs the
checks of decisions 4, 7, 13 and 14 when it reads the Dag, where ADR-0002's recorder already checks
cycles. For decision 4's primitive check, the processor records whether each task method's return
type and data parameters are primitive, which the generic `MappedTaskRef<Long>` does not carry.
`RESERVED_VIEW_NAMES` in `AirflowProcessor.kt`, which holds `depends`, `lit` and `Object`'s methods
today, gains `expand` and `expandEntries` (decision 1).

`Serde` writes a literal map's keys in decision 4's sorted order, whatever map the author passed, so
every Dag a runtime sends for resolution has the same order.

At run time, a task with a map index of 0 or more follows ADR-0016's *Runtime steps*, including its
rule that a binding kind or field the runtime does not know fails the task before the handler runs.
`decodeArgBindings` reads only `literal` and `xcom` today and fails on any other kind, so it learns
the kinds ADR-0016 adds. A task takes its arguments from the bindings resolution returns, not from
its wiring.
[ADR-0007](../../airflow-core/adr/lang-sdk/0007-taskflow-across-language-boundary.md) decision G lets a
runtime that holds its own Dag resolve call arguments locally, which `ArgValues` does for a wired task
today. ADR-0016 decision 5 has no runtime resolve an expand input itself, so that local resolution
stops at a mapped task. The wiring supplies only the `map` callables: for a binding with `apply_map`,
the runtime finds the source that fills that binding's parameter and applies its callables in order.
The runtime also changes in these places:

- `TaskArgs` decodes a two-item array into a `Map.Entry`, which Jackson does not do. A `zip`
  element's `List<Object>` already decodes as any `List` parameter does.
- `ArgValues.bindInput` matches bindings to a `TaskInput`'s fields by name today, and decodes a whole
  object only for a wired input. It takes only the type today, so it gains the `TaskInput`
  parameter's name, which the generated handler passes. For a mapped task of a Dag definition,
  recorded through `Refs.callMapped`, it decodes the one binding of that name as a whole object, as
  its wired path does. A mapped stub of a Python Dag, and any `InputTask`, keep matching fields by
  name: a stub's bindings are named after the stub's parameters, none after a `TaskInput` parameter.
- The runtime builds an `XComSequence<E>` for a reduce. An unmapped task of a Java Dag, such as
  `summarize` above, keeps resolving its wired arguments locally, and builds the sequence from the
  wired `MappedTaskRef`'s task_id. A task handler of a Python Dag, and a mapped task, build it from the
  `sequence` binding they receive. Either way it reads through `GetXComCount`, `GetXComSequenceItem`
  and `GetXComSequenceSlice`, and the server decides which rows are live.
- A `SkipException` ends the task with `TaskState` skipped.

ADR-0016, as amended by [#70570](https://github.com/apache/airflow/pull/70570), has the runtime send
`ResolveArgBindings` with its serialized Dag before it binds anything. Apart from decision 4's key
order, which every serialization keeps the same, nothing in this ADR depends on which process
resolves the bindings.

`capabilities.yaml` keeps `mapped-tasks` unsupported in both authoring modes until the processor,
serializer and runtime above ship, and adds a flag for each part of decision 15 when it is designed.

## Consequences

- **Most mistakes fail in `javac`.** That covers:
  - an element that does not fit the parameter, or expanding over something that has no elements;
  - a mapped task passed as one value;
  - a source passed to an unmapped call, or used whole;
  - a `map` callable whose parameter does not take the element;
  - every shape ADR-0016 decision 4 rejects, apart from the group rule that decision 15 defers, a map
    source in `zip` or `concat`, and `map`, `zip` or `concat` over a literal;
  - a task method or group named `expand` or `expandEntries`, which the processor rejects as it
    rejects one named `lit`.

  Six are left to the Dag read:
  - a call through the mapped overload with no source in it, which only an argument typed
    `MapInput` can reach;
  - an `expand` over a producer whose return type is boxed into a primitive parameter;
  - a literal that is not JSON, as for `lit`;
  - a `padding` set twice;
  - `triggerRule = "always"` with an upstream to expand over;
  - an `expand` over a loop body task from outside its loop.
- **The wiring view grows for tasks with data parameters.** Each one gets a mapped overload beside its
  plain one and any ADR-0003 loop overload. Tasks without data parameters, and deciders, gain none.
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
- **A literal map's order is not the author's.** Decision 4 writes the keys sorted, so a
  `LinkedHashMap`'s order is not kept, though a Python dict's is, and an author who needs an order expands
  over a list instead.
- **A null result reaches its consumer, where Python's `None` does not.** A Python task that returns
  `None` writes no row, so it gives no downstream instance. A Java task method with a return type
  writes a row whenever it returns normally, even for a null result, so a downstream instance
  receives null and has to handle it.
- **Removing `mapIndexTemplate` breaks a Dag that sets it.** It no longer compiles, and
  `config("map_index_template", …)` throws when the Dag is read. Today that Dag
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
- **A string-keyed `Args.of(name, value)` form for `partial`, `expand` and `expandKwargs`**, such as
  `measureFile().partial(Args.of("bucket", lit("raw"))).expand(Args.of("path", files))`, with
  `expandKwargs` over a list of `Args` or an upstream's `List<Map<String, ?>>`. The processor knows
  each parameter's name, so it could check the keys when the Dag is read, and it would give Python's
  `expand_kwargs`, writing a `list-of-dicts` expand input and a `kwargs` binding, with a missing key
  failing the instance as Python fails a missing argument. Rejected: element types, names and missing
  arguments move from `javac` to the Dag read, or to run time for rows from an XCom, while the
  in-place marker already covers `partial` and `expand` with every argument checked by `javac`, and a
  structured parameter covers `expand_kwargs` (decision 8). It would also give each task a second
  spelling of a mapped call.
- **Mapping on the interface surface now**, such as a `dag.mapped(id, Class)` that takes the
  `Args.of` form above, whose names `InputTask<I>` would bind to a `TaskInput`'s fields as it does
  today. Rejected: `DagDef.task(id, Class)` wires no data, so a mapped task there would need data
  inputs designed first (decision 15). That design can take this shape up.
- **Deprecating `mapIndexTemplate` before removing it.** Rejected: nothing has ever rendered it, so a
  warning period would only keep a setting that does nothing.
