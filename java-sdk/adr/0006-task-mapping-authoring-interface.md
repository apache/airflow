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

Amends [ADR-0003](0003-task-loop-authoring-interface.md): `XComSequence<E>` gains `slice` and becomes
`Iterable<E>` (decision 11).

## Context

What a mapped task is, what each process does with it, and the authoring rules every SDK follows are
in [`airflow-core/adr/lang-sdk/0016`](../../airflow-core/adr/lang-sdk/0016-mapped-tasks-across-lang-sdks.md).
This ADR records the Java spelling of them, on the annotation surface
[ADR-0002](0002-native-dag-interface.md) defines: what an author writes, and what `javac` and the
Dag read check. What the SDK then writes for the Dag processor, and what its runtime exchanges with
the supervisor, are in ADR-0016 and, for the choices it leaves to the Java SDK, in
[ADR-0017](0017-task-mapping-core-interface.md). That includes
how a null result, a literal map's key order and the instance label behave at run time.

A Python Dag whose stub task is mapped needs no new spelling from a Java task handler's author. The
handler receives one finished value per parameter, bound as [ADR-0001](0001-mixed-lang-dag-interface.md)
binds any stub's, and declares `XComSequence<E>` for a parameter or `TaskInput` field that reads a
mapped upstream's whole output. The runtime pieces below, the instance count, the label and
`AirflowSkipException`, serve a task handler as they serve a Dag definition's own task.

Three facts about the Java SDK shape it.

- **A wiring call binds by position.** `transform(rows, lit(0.9))` fills the task method's data
  parameters in order, through the generated `<Dag>Deps` view. ADR-0016 (*Authoring interface*) has an
  SDK that cannot split arguments by keyword mark each expanded argument in place, and treat every
  unmarked argument as a `partial` one. A call that binds by position cannot say which parameter an
  argument after the call fills, so the marker has to sit on the argument itself.
- **The processor already generates the wiring view from annotations.** It generates one wiring
  method per task method, and `@Airflow.If` and `@Airflow.Switch` already change what that method
  takes and returns. A mapped task's wiring method is generated code too, not a new runtime
  mechanism.
- **ADR-0003 already gives a reduce a type.** It defines `XComSequence<E>`, ADR-0016's lazy sequence,
  and generates an `Arg<XComSequence<E>>` wiring parameter for it. A mapped task's whole output is
  the same sequence. Neither is in the SDK yet, so this ADR builds on ADR-0003's design, not on
  shipped code.

Every name below is Airflow core's name for the same thing, in Java's casing, which ADR-0016's
*Authoring interface* asks of every SDK: `expand` for an argument that
varies, `map`, `zip`, `concat` and `fillValue` for the transforms, `expandKwargs` for what this ADR
leaves out, `AirflowSkipException`, `renderedMapIndex` and `expandedTiCount`. A mapped
task is what core calls a mapped task. Only what Java's types force differs from Python: an argument
is marked in place because Java binds by position, and maps take `expandEntries` because of type
erasure (decision 4).

A mapped task runs many times where its call reads as one, so the task says so outside its
arguments, which ADR-0016 asks: `@Airflow.Mapped` beside `@Airflow.Task` says the task is mapped, as
`@Airflow.Result` says its value is part of the Dag result, and `expand(...)` on an argument says that
it varies, as passing it to Python's `.expand(...)` does.

## Decision

1. **`@Airflow.Mapped` on an `@Airflow.Task` method marks a mapped task, and `expand(...)` marks each
   argument that varies.** A task method is one task with one ID, so being mapped belongs to the
   method. A mapped task is still a task, so it is declared as one: `@Airflow.Mapped` takes no
   attributes and sits beside `@Airflow.Task`, as `@Airflow.Result` does in
   [ADR-0010](0010-dag-result-authoring-interface.md), and `@Airflow.Task` keeps every setting, such
   as `id` and `maxActiveTisPerDagrun`. The processor accepts it only beside `@Airflow.Task` for now.
   The same annotation can later mark a setup or teardown task or a task group, in the ADRs that map
   those. In a call to a mapped task, `expand(...)` marks an expanded argument in place, and every
   other argument is the same at every instance, as an argument of Python's `partial()` is. Two
   expanded arguments make a cross product, as two keys of Python's `expand()` do. Python's
   `transform.partial(region="eu").expand(row=rows)` is `transform(lit("eu"), expand(rows))`, where
   `transform` is marked `@Airflow.Mapped`. `expand` and `expandEntries` are inherited from `Deps`, as
   `lit` is. The processor adds them to the view names it reserves, as it reserves `lit`, so no task
   method can shadow them.
2. **A mapped task's wiring method takes sources and returns a `MappedTaskRef`.** For a method marked
   `@Airflow.Mapped`, the `<Dag>Deps` method of the same name takes `MapInput<? extends T>` for each
   data parameter, the sealed supertype of `Arg<T>` and of every source, and returns a
   `MappedTaskRef<R>`. A plain task's method does not change: it takes `Arg<? extends T>`, so every
   call written today compiles as it does, and a source passed to it does not compile. So whether a
   task is mapped is written on its method and in the type of its result, never left to overload
   resolution. A call to a mapped task with no `expand` in it fails when the Dag is read. The
   processor rejects `@Airflow.Mapped` on a method with no data parameter, which has nothing to
   expand, and on one that returns a `TriggerDagRun`. A decider cannot be mapped (decision 14);
   [core ADR-0017](../../airflow-core/adr/lang-sdk/0017-task-loops-across-lang-sdks.md) (decision 3) refuses
   a mapped gate. A task in a loop body or a task group is mapped the same way, and its method on the
   loop accessor's or the group's view is generated the same way (decision 12).
3. **A `MappedTaskRef<E>` is an `Arg<XComSequence<E>>`, not a `TaskRef<E>`.** Passed plainly to a
   wiring call, it is a reduce, accepted only for a parameter declared `XComSequence<E>`, as Go's
   ADR 12 accepts one only for an `airflow.XComSequence` parameter. `javac` also lets it through to a
   supertype such as `Iterable<E>` or `Object`, so the Dag read rejects it there rather than hand that
   parameter a sequence it did not declare. ADR-0003's `Arg<XComSequence<E>>` wiring parameter already
   takes it, as ADR-0003 foresaw for a sequence fed by a mapped task. It carries `before` and `after`
   like any `Flow`, and goes into `expand` for one instance per upstream instance that pushed a
   result, null included. `Then`, `Else` and `Case` gain an overload that takes it, since a branch
   runs or skips a mapped task as a whole.
4. **`expand` and `expandEntries` give each instance a typed element.**

   | Argument | Each instance receives |
   |---|---|
   | `expand(TaskRef<? extends List<? extends E>>)` | an `E` |
   | `expand(MappedTaskRef<E>)` | an `E`, one per upstream instance |
   | `expand(List<E>)`, a literal | an `E` |
   | `expandEntries(TaskRef<? extends Map<String, V>>)` | a `Map.Entry<String, V>` |
   | `expandEntries(Map<String, V>)`, a literal | a `Map.Entry<String, V>` |

   ADR-0016 gives each instance of a dict expansion a `[key, value]` pair, and `Map.Entry` is Java's
   name for one. `expandEntries` is `expand` over a dict, one entry per instance. It is not Python's
   `expand_kwargs`, which spreads each instance's dict into named arguments; decision 8 covers that.
   Maps take a second name because `expand(TaskRef<List<…>>)` and `expand(TaskRef<Map<…>>)` erase to the
   same signature. A literal map could take `expand`, since `expand(List)` and `expand(Map)` do not clash,
   but it takes `expandEntries` too, so one name means one kind of element. A literal must be JSON, as a
   `lit` value must.

   A mapped producer whose return type is boxed can push null, and a primitive
   parameter cannot take it. So an `expand` over such a producer into a primitive parameter, such as
   `Long` into `long`, fails when the Dag is read, since `javac` sees both as `Long`. The check covers
   only that case. A null that reaches a primitive parameter any other way, such as an item of a
   `List<Long>`, a `map` result or a `fillValue(null)`, fails its instance when it runs, as a null
   argument does today.

   An unmapped producer that a later `expand` reads must return a list or a map, not null; the
   supervisor fails it otherwise (ADR-0016, decision 3).
5. **`map`, `zip` and `concat` are methods of the source `expand` returns, each returning its own
   type**, so the shapes ADR-0016 decision 4 rejects do not compile:
   - **`map` stays outermost.** A `MapSource` offers only `map`, and chained calls add callables to one
     wrapper.
   - **No `zip` inside a `zip`.** A `ZipSource` offers only `map` and `fillValue`, and is not a
     `ListSource`, which is what `zip` and `concat` take.
   - **No whole-argument use.** Only a mapped task's wiring method takes a source, where it is always
     an expanded argument, so it cannot reach a task as one value or as a `partial` argument.
   - **No `map`, `zip` or `concat` over a literal.** `expand(List)` and `expandEntries(Map)` return a
     `LiteralSource`, which offers none of them and is not a `ListSource`. Core reads every argument
     of a `map`, `zip` or `concat` as a reference to an XCom, and a literal has no task to read, just
     as Python's `map()` exists only on an `XComArg`.

   A `ConcatSource<E>` offers `map` and `concat`, and is a `ListSource`, so `a.concat(b).concat(c)` and
   `a.zip(b.concat(c))` both compile. This SDK leaves out Python's `a.concat(b).zip(c)` and
   `a.zip(b).concat(c)` for now, as the TypeScript SDK does.

   ADR-0016 puts these methods on a reference, or on the expanded argument
   in an SDK whose types cannot name a reference's element type. Java is such an SDK: it has no way to
   name the element type of a `TaskRef<T>` whose `T` is a `List`, and `expand` has already named it, so
   they sit on the source that `expand` returns. They still chain in declaration order.

   `expandEntries` returns an `EntrySource`, which offers only `map` and is not a `ListSource`, so a map
   cannot go into `zip` or `concat`. Resolution there is Python's, where `concat()` gives a dict's
   keys and `zip()` looks each index up as a key (ADR-0016, *What the sidecar resolves*), not the
   `Map.Entry` pairs a Java author gets from a map everywhere else.
6. **A `map` callable is a `MapFn<T, U>`**, Java's spelling of a function of one element. It runs in
   the task's own runtime, found by the binding's name (ADR-0016, *map()*), which for Java is the task
   method's parameter name, so a lambda is fine. It skips its instance by throwing
   `AirflowSkipException`, a new unchecked exception named as core names it. Any other exception fails
   the instance. `apply` declares `throws Exception`, so a callable that does checked I/O needs no
   wrapping. `MapFn` is `Serializable`, so the SDK can name the method it runs in the Dag it writes.
   How it is named and how its element is decoded are in ADR-0017. A lambda or method reference gets
   its element decoded into its parameter's erased class, so one that needs a parameterized type, such
   as `List<Row>`, takes its element through a typed task parameter instead. A named class that
   implements `MapFn` keeps the type arguments it gives.
7. **A `zip` element is a `List<Object>`** of the parts in zip order, so the parameter that takes it
   declares `List<Object>`. Java has no tuple type, and Jackson decodes an array into a record only
   with a shape annotation on the record. `fillValue(v)` makes the zip as long as its longest part, with
   `v` standing in for the missing items, as Python's `fillvalue` does; without it the zip is as long
   as its shortest part. `v` is a JSON value, as for `lit` (ADR-0016, *What the Dag serialization carries*).
   `fillValue(null)` pads with null. The parts arrive as Jackson's untyped values, so a number is an
   `Integer`, a `Long` or a `Double` by its size; a handler reads one as a `Number`, or a `map`
   callable turns the element into a typed value first.
8. **There is no `expandKwargs`.** ADR-0016 lets an SDK that binds by position offer `expandKwargs`
   for a handler whose parameter names it can read, and the processor can read a task method's, so
   Java could offer it. A `kwargs` entry exists so that a runtime can spread each instance's dict into
   a handler's named arguments, letting the handler's defaults fill the keys the dict leaves out. A
   Java method declares no defaults, so a key a dict leaves out could only fail the instance, and the
   keys and their value types would be checked when the Dag is read, or when the task runs for a dict
   from an XCom, not by `javac`. A parameter whose type is a record, a class Jackson decodes into, or a
   `TaskInput` ([ADR-0001](0001-mixed-lang-dag-interface.md)) already takes a whole object field by
   field, and `javac` checks its type. So `expand` over a list of objects into such a parameter is the
   Java spelling: each instance gets one object, decoded as any structured argument is today, except
   that a key the object leaves out fails the instance, as Python fails a missing argument, and so
   does null for a primitive field. The runtime decodes this path with Jackson's
   `FAIL_ON_MISSING_CREATOR_PROPERTIES` and `FAIL_ON_NULL_FOR_PRIMITIVES`, so a record, or any class
   Jackson builds through its constructor, gets the check. A Python Dag that calls `expand_kwargs()` on a stub with a Java task handler needs nothing here: the
   handler receives one value per stub parameter, as for any stub.
9. **The instance label is a client call, and `mapIndexTemplate` is deprecated until 2.0.**
   `client.setRenderedMapIndex(label)` labels the instance (ADR-0016, decision 7). Nothing renders the
   Jinja `map_index_template` holds, but `mapIndexTemplate` shipped as a generated `@Airflow.Task`
   attribute in `java-sdk/1.0.0`, so removing it would break compilation in a minor release. Until 2.0
   it stays as a no-op: the generated attribute is `@Deprecated`, `config("map_index_template", …)` is
   still accepted, and either value is dropped with a warning that names `setRenderedMapIndex`. 2.0
   adds `map_index_template` to the generator's excluded task keys. `maxActiveTisPerDagrun` stays, an
   ordinary task setting. Jinja templating needs an equivalent in each task language, for this field
   and every other one Python templates; a later ADR specifies it for every SDK.
10. **`context.ti` gains `expandedTiCount`**, an `Integer` beside `mapIndex`, for "instance 3 of 10".
    It is null for a task that is not mapped, as Python's count is `None` and the TypeScript SDK's is
    `null`. A count has no sentinel the way a map index has `-1`, which
    [ADR-0018](../../airflow-core/adr/lang-sdk/0018-task-execution-context-across-lang-sdks.md) gives
    `mapIndex`. It is never used to resolve arguments (ADR-0016, *Acting on
    `expanded_ti_count`*). It is a field of the task instance, where ADR-0018 puts what a task knows
    about itself. `TaskInstance` is a data class that shipped in `java-sdk/1.0.0`, so the field is a
    property declared in its body, not a constructor parameter: the 1.0.0 constructor, `copy` and
    `equals` stay as they are. The runtime sets it after the object is built, so it has an internal
    setter, and Java reads it through `getExpandedTiCount()` rather than as a field like `mapIndex`.
11. **`XComSequence<E>` gains `slice(start, stop)` and becomes `Iterable<E>`**, for ADR-0016's
    `GetXComSequenceSlice` and a for-each loop, beside ADR-0003's `length()` and `get(offset)`. Its
    elements are in map-index order. An instance that pushed no value is not one of them, and a null
    result is one. `slice` takes `stop` exclusive, as `List.subList` does, but clamps a bound past the
    end, as a Python slice and the server do; `get` past the end throws `IndexOutOfBoundsException`,
    and neither takes a negative offset. A for-each reads through `slice` in pages, not one `get` per
    element. A for-each into a primitive, such as `for (long s : seq)`, throws on a null element, so a
    sequence that can hold null is read as `Long`. It is valid only in the task call that received it,
    because it reads through that call's client.
12. **A mapped task in a loop body is a `MappedTaskRef<E>` too.** A body task marked
    `@Airflow.Mapped` is mapped, and `refine().score(expand(files))` wires it. Inside the loop,
    `expand` reads one iteration's instances, and a reduce reads that iteration's sequence. From
    outside the loop, a reduce reads every instance of every iteration, ordered by iteration, then by
    map index (ADR-0016, *Reduce*). Both readings take an `XComSequence<E>` parameter, so unlike
    ADR-0003's `LoopTaskRef<T>` a mapped body task needs no type of its own. An `expand` over a body
    task from outside its loop fails when the Dag is read, which is [core ADR-0017](../../airflow-core/adr/lang-sdk/0017-task-loops-across-lang-sdks.md) decision 3 checked early.
13. **`triggerRule = "always"` is rejected on a task that expands over another task's output**, when
    the Dag is read, as Python rejects it: `always` runs the task even when that upstream failed and
    left nothing to expand over.
14. **Four things are not mapped.** Three have their own capability flag (ADR-0016, decision 4),
    declared unsupported in `capabilities.yaml` from the start, with the names the Go SDK uses for the
    same kinds. The interface surface has no flag: the `mapped-tasks` note says it.
    - **Task groups (`mapped-task-groups`).** `@Airflow.TaskGroup` takes no inputs, so there is
      nothing to expand. A later ADR designs groups that take inputs, together with ADR-0016's rules
      for them: no mapped task inside a mapped group, no loop inside one, and the deeper-nesting rule.
    - **Tasks that start a Dag run (`mapped-operator-tasks`).** A method that returns a
      `TriggerDagRun` takes no arguments, so the processor rejects `@Airflow.Mapped` on it.
    - **Deciders (`mapped-deciders`).** The processor rejects `@Airflow.Mapped` on a method that is
      not an `@Airflow.Task`, so `@Airflow.Mapped` beside `@Airflow.If`, `@Airflow.Switch` or
      `@Airflow.Until` does not compile.
    - **The interface surface.** `DagDef.task(id, Class)` wires no data, so
      it has nothing to expand. A task written against `Task` can still read a mapped task's output
      with `client.getXComSequence(E.class, taskId)` (ADR-0003) and label itself with
      `client.setRenderedMapIndex`. When that surface gains data inputs, `DagDef` can take
      `dag.mappedTask(...)` beside `dag.task(...)`, as Go's `dag.MappedTask` sits beside `dag.Task`.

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
  @Airflow.Mapped
  @Airflow.Task(id = "measure_file", maxActiveTisPerDagrun = 2)
  public long measureFile(String bucket, String path) { return bucket.length() + path.length(); }

  @Airflow.Mapped
  @Airflow.Task(id = "measure_grid")
  public long measureGrid(String bucket, String path) { return bucket.length() + path.length(); }

  // A null result pushes null, which a later expand or a reduce receives as null.
  @Airflow.Mapped
  @Airflow.Task(id = "size_if_large")
  public Long sizeIfLarge(String path) { return path.length() >= 5 ? (long) path.length() : null; }

  // A task method skips its own instance by throwing AirflowSkipException.
  @Airflow.Mapped
  @Airflow.Task(id = "audit")
  public void audit(Context context, Client client, long size) {
    if (size == 0) throw new AirflowSkipException("empty file");
    client.setRenderedMapIndex("size " + size);
    log.log(INFO, "size {0}, one of {1}", size, context.ti.getExpandedTiCount());
  }

  @Airflow.Mapped
  @Airflow.Task(id = "tag")
  public void tag(Map.Entry<String, String> entry) { log.log(INFO, "{0}={1}", entry.getKey(), entry.getValue()); }

  @Airflow.Mapped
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

  @Airflow.Mapped
  @Airflow.Task(id = "report")
  public void report(XComSequence<Long> sizes, String format) { log.log(INFO, "{0}: {1}", format, sizes.length()); }

  @Airflow.Mapped
  @Airflow.Task(id = "measure_trimmed")
  public long measureTrimmed(String bucket, String path) { return bucket.length() + path.length(); }

  @Airflow.Mapped
  @Airflow.Task(id = "measure_all")
  public long measureAll(String bucket, String path) { return bucket.length() + path.length(); }

  @Airflow.Mapped
  @Airflow.Task(id = "label_owner")
  public void labelOwner(String label) { log.log(INFO, "owner {0}", label); }

  @Airflow.Mapped
  @Airflow.Task(id = "label_pair")
  public void labelPair(String label) { log.log(INFO, "pair {0}", label); }

  // A zip element. Either part may be padded, so both slots can be null.
  @Airflow.Mapped
  @Airflow.Task(id = "pair")
  public void pair(List<Object> p) { log.log(INFO, "{0} has size {1}", p.get(0), p.get(1)); }

  // map callables: one skips its instance, and one does checked I/O.
  static String stripOrSkip(String path) {
    if (path.isBlank()) throw new AirflowSkipException("blank path");
    return path.strip();
  }

  static String encoded(String path) throws UnsupportedEncodingException {
    return URLEncoder.encode(path, "UTF-8");
  }

  // A loop body with a mapped task. "refine.score", "refine.best", "refine.good_enough".
  @Airflow.Loop(id = "refine", maxIterations = 3)
  static class Refine {

    @Airflow.Mapped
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

      // measure_file is a mapped task. "raw" is the same at every instance, as partial() is in
      // Python, and expand(files) gives every instance one file.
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
      pair(expand(files).zip(expand(sizes)).fillValue(null));
      labelPair(expand(files).zip(expand(otherFiles).concat(expand(moreFiles)))
          .map(p -> p.get(0) + " and " + p.get(1)));
      var all = measureAll(lit("raw"),
          expand(files).concat(expand(otherFiles)).concat(expand(moreFiles)).map(MappingExample::encoded));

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

`measureFile(lit("raw"), expand(files))` compiles against the wiring method the processor generates
for a mapped task:

```java
// Generated by the Airflow Java SDK annotation processor. Do not edit.
interface MappingExampleDeps extends Deps {
  default TaskRef<List<String>> listFiles() { return Refs.node("", new TaskDef("list_files", ...)); }

  // @Airflow.Mapped: each data parameter takes a MapInput, and the call returns a MappedTaskRef.
  default MappedTaskRef<Long> measureFile(MapInput<? extends String> bucket, MapInput<? extends String> path) {
    return Refs.callMapped("", new TaskDef("measure_file", ...), List.of("bucket", "path"), bucket, path);
  }

  // A plain task's method is unchanged. A reduce parameter: MappedTaskRef<Long> is an Arg<XComSequence<Long>>.
  default TaskRef<Void> summarize(Arg<? extends XComSequence<Long>> sizes) { ... }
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

public final class Airflow {
  // ...

  /** Marks an {@code @Airflow.Task} method as a mapped task. */
  @Target(ElementType.METHOD)
  public @interface Mapped {}
}

/** What a mapped task's wiring parameter takes: an Arg, the same at every instance, or a source. */
public abstract sealed class MapInput<T> permits Arg, Source {}

/** Arg, today a sealed class of TaskRef and LiteralArg, implements MapInput and gains MappedTaskRef. */
public abstract sealed class Arg<T> extends MapInput<T> permits TaskRef, LiteralArg, MappedTaskRef {}

/** A mapped task. It goes on edges and into expand; passed plainly, only as a reduce. */
public final class MappedTaskRef<E> extends Arg<XComSequence<E>> implements Deps.Flow {
  @Override public MappedTaskRef<E> before(Deps.Flow... next);
  @Override public MappedTaskRef<E> after(Deps.Flow... previous);
}

/** A source of elements of type E, accepted only by a mapped task's wiring method. */
public abstract sealed class Source<E> extends MapInput<E>
    permits ExpandSource, MapSource, ZipSource, ConcatSource, EntrySource, LiteralSource {}

/** What zip and concat take: a source over a task's list, or a concat of such sources. */
public abstract sealed class ListSource<E> extends Source<E> permits ExpandSource, ConcatSource {}

/** A literal list or map to expand over. It offers no map, zip or concat, and is not a ListSource. */
public final class LiteralSource<E> extends Source<E> {}

public final class ExpandSource<E> extends ListSource<E> {
  public <U> MapSource<U> map(MapFn<? super E, ? extends U> fn);
  public ZipSource zip(ListSource<?>... others);
  public ConcatSource<E> concat(ListSource<? extends E> other);
}

public final class MapSource<E> extends Source<E> {
  public <U> MapSource<U> map(MapFn<? super E, ? extends U> fn);
}

/** Its element is the parts in zip order. */
public final class ZipSource extends Source<List<Object>> {
  public <U> MapSource<U> map(MapFn<? super List<Object>, ? extends U> fn);

  /** The longest zip, with value standing in for the missing items. A JSON value; call at most once. */
  public ZipSource fillValue(Object value);
}

public final class ConcatSource<E> extends ListSource<E> {
  public <U> MapSource<U> map(MapFn<? super E, ? extends U> fn);
  public ConcatSource<E> concat(ListSource<? extends E> other);
}

public final class EntrySource<K, V> extends Source<Map.Entry<K, V>> {
  public <U> MapSource<U> map(MapFn<? super Map.Entry<K, V>, ? extends U> fn);
}

/** A map callable. Serializable so the SDK can name the method it runs. */
@FunctionalInterface
public interface MapFn<T, U> extends Serializable {
  U apply(T value) throws Exception;
}

/** Thrown from a task method or a map callable to skip this instance. */
public class AirflowSkipException extends RuntimeException {
  public AirflowSkipException(String message);
}

/** ADR-0003's lazy sequence, read on demand. Valid only in the task call that received it. */
public interface XComSequence<E> extends Iterable<E> {
  int length();
  E get(int offset);

  /** The elements from start up to stop. */
  List<E> slice(int start, int stop);
}

// Kotlin: a property in the data class body, outside the 1.0.0 constructor.
public final class TaskInstance {
  // ...
  public final Integer mapIndex;

  /** How many instances this task's expansion has; null for a task that is not mapped. */
  public Integer getExpandedTiCount();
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

Every sealed type above is a Kotlin `sealed class`, as `Arg` already is, which Java cannot extend. They
are classes, not interfaces, because JVM 11 does not enforce a sealed interface. `concat` takes one source and chains, `a.concat(b).concat(c)`, because a generic varargs
parameter would give an unchecked warning at every Java call site. `zip` keeps its varargs, since
`ListSource<?>` is reifiable.

## Implementation notes

The processor reads `@Airflow.Mapped` as a flag on an `@Airflow.Task` method, as it reads
`@Airflow.Result`, and rejects it on any other method. The generated task class is a plain task's, and only the wiring method differs: it
takes a `MapInput` per data parameter and calls a new `Refs.callMapped`, which records the call as
`Refs.call` does, marks the task mapped, adds an edge for each task a source reads, and fails when no
argument is a source. `MappedTaskRef` joins the sealed `Arg`, and each `Arg` type carries its
own serialization and resolution, so code that handles an `Arg` does not grow a branch per type. The
recorder runs the checks of decisions 3, 4, 7, 12 and 13 when it reads the Dag, where ADR-0002's
recorder already checks cycles. For decision 4's primitive check, the processor records whether each
task method's return type and data parameters are primitive, which the generic `MappedTaskRef<Long>`
does not carry, and for decision 3's, whether each data parameter is declared `XComSequence`. `RESERVED_VIEW_NAMES` in `AirflowProcessor.kt`, which holds `depends`, `lit` and
`Object`'s methods today, gains `expand` and `expandEntries` (decision 1).

What the serializer writes for a mapped task, and what the runtime does with it, are in ADR-0017.

## Consequences

- **A mapped task says so on its method.** `@Airflow.Mapped` marks it where it is declared, as
  `@Airflow.Result` marks a result task, and `MappedTaskRef` is its call's result, so `javac` sees a mapped
  task without reading its arguments. In the wiring, the `expand` markers and the result's type show
  it; nothing sits in front of the call.
- **Most mistakes fail in `javac`.** That covers:
  - an element that does not fit the parameter, or expanding over something that has no elements;
  - a mapped task passed as one value to a parameter that is not an `XComSequence` or a supertype of
    one;
  - a source passed to an unmapped task, or used whole;
  - a mapped decider or gate, a mapped task with no data parameter, and a mapped task that returns a
    `TriggerDagRun`;
  - a `map` callable whose parameter does not take the element;
  - every shape ADR-0016 decision 4 rejects, apart from the group rule that decision 14 defers, a map
    source in `zip` or `concat`, and `map`, `zip` or `concat` over a literal;
  - a task method or group named `expand` or `expandEntries`, which the processor rejects as it
    rejects one named `lit`.

  Seven are left to the Dag read:
  - a call to a mapped task with no `expand` in it, since every `Arg` is a `MapInput`;
  - an `expand` over a producer whose return type is boxed into a primitive parameter;
  - a literal that is not JSON, as for `lit`;
  - a `fillValue` set twice. A filled zip could be a type of its own that offers only `map`, so that
    `javac` catches this, but that adds a public type for a rare mistake the Dag read still reports;
  - `triggerRule = "always"` with an upstream to expand over;
  - an `expand` over a loop body task from outside its loop;
  - a mapped task passed plainly to an `Iterable` or `Object` parameter.
- **Whether a task is mapped is fixed by its method.** In Python one `@task` function can be called
  plainly and through `.expand(...)`, adding two tasks. A Java task method is one task with one ID, so
  a mapped and an unmapped use need two methods. Every plain task's wiring method, and every call
  written against it today, does not change.
- **A mapped task cannot reduce a plain loop body task.** ADR-0003 reads every iteration of a body
  task through a `LoopTaskRef<E>` overload, and a mapped task's `MapInput<? extends
  XComSequence<E>>` parameter does not take one. Reading it there needs one more method per such
  parameter, left out until a Dag needs it, as ADR-0003 narrows its own pair.
- **A structured parameter replaces `expandKwargs`, with one difference from Python.** A key that the
  parameter's type does not declare fails the instance, as the SDK's decode fails any unknown field
  today, and a key the object leaves out fails it too, as Python fails an unknown keyword or a
  missing argument. But no `partial` value can fill one of the object's fields, so there is no merge with `partial()` and no
  "mapping already partial" error: a value that every instance shares goes into each object, or into
  a parameter of its own.
- **Maps take a second marker name.** Type erasure forces `expandEntries` for an upstream's map, and the
  literal form takes it too, so that each name gives one kind of element.
- **`mapIndexTemplate` warns until 2.0.** A Dag that sets it keeps compiling, and the value, which
  nothing has ever rendered, is dropped with a warning when the Dag is read. 2.0 removes it.
- **`AirflowSkipException` is the runtime's first general skip.** Until now only a task that returns a
  `TriggerDagRun` ended itself `skipped`, when its run already existed.

## Alternatives

- **`expand` chained after the call**, such as `measureFile(lit("raw")).expand(files)`, the closest
  Java spelling of Python's `.partial(...).expand(...)` and the TypeScript SDK's. Rejected: a call that
  binds by position cannot say which parameter an argument after the call fills, so `expand(files)`
  could only fill the parameters left over, and every expanded parameter would have to come last in
  its method. Typing the chain also needs a generated partial-call type per task and per split point.
  `@Airflow.Mapped` keeps what the chained form is for, a task that reads as mapped, and leaves
  every argument where `javac` checks it.
- **Named builders**, such as `measureFile().partial().bucket(lit("raw")).mapped().path(files)`. The
  processor knows each parameter's name, so it could generate them. Rejected: a builder type per task
  and per phase, for what one annotation and one marker already say.
- **A generated `mapped()` view**, `mapped().measureFile(lit("raw"), expand(files))`, returning a
  nested `<Dag>Deps.Mapped` view with a mapped method per task, as an earlier draft of this ADR had.
  It put the mark in front of the call. Rejected: a task method is one task with one ID, so being
  mapped belongs to the method, as `@Airflow.If` marks a decider and Go's `dag.MappedTask` adds a
  mapped task. The view also needed a reserved `mapped` name, and a nested view and accessor in every
  group and loop view.
- **A marker on the argument alone, with no mark on the task**, through a mapped overload of each
  method on the wiring view, as an earlier draft of this ADR had. Rejected: nothing outside the call's
  arguments said the task was mapped, and with both overloads on one view, `javac`'s overload choice
  decided whether a call was mapped. `@Airflow.Mapped` gives each method one signature.
- **A task annotation of its own, `@Airflow.MappedTask`**, taking `@Airflow.Task`'s attributes, as an
  earlier draft of this ADR had. Rejected: it copied every task setting into a second annotation for
  a task that is still a task. `@Airflow.Mapped` beside `@Airflow.Task` follows `@Airflow.Result`, and
  can later mark a setup or teardown task or a task group without a new annotation for each.
- **`MappedTaskRef<E>` as a `TaskRef<E>`, with a call such as `all()` for the reduce**, as a loop body's
  ref is. Rejected: a loop body's ref has a one-iteration reading inside the loop, which is why the
  outside reading has to be written. A mapped task has no one-instance reading anywhere but `expand`,
  and as a `TaskRef<E>` it would compile as an `Arg<? extends E>`, so passing it as one value would
  compile.
- **`map`, `zip` and `concat` as methods of `TaskRef<T>`.** Rejected: Java cannot read a list's
  element type off `T`, so the methods could not type their callable or their result.
- **One `expand` for lists and maps.** Rejected: `TaskRef<List<…>>` and `TaskRef<Map<…>>` erase to the
  same signature, so the overloads cannot both exist.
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
  arguments move from `javac` to the Dag read, or to run time for rows from an XCom, while
  `@Airflow.Mapped` and `expand` already cover `partial` and `expand` with every argument checked
  by `javac`, and a structured parameter covers `expand_kwargs` (decision 8). It would also give each task a
  second spelling of a mapped call.
- **`expand()` in front of the call and `each(...)` on each argument that varies**, such as
  `expand().getSize(each(files), "eu")`, as proposed in review. Taken in part: the marker sits on each
  argument that varies, as there, with core's name for it, `expand`, and `@Airflow.Mapped` says
  the task is mapped.
- **Mapping on the interface surface now**, such as a `dag.mappedTask(id, Class)` that takes the
  `Args.of` form above, whose names `InputTask<I>` would bind to a `TaskInput`'s fields as it does
  today. Rejected: `DagDef.task(id, Class)` wires no data, so a mapped task there would need data
  inputs designed first (decision 14). That design can take this shape up.
- **Removing `mapIndexTemplate` in 1.x.** Rejected: it shipped in `java-sdk/1.0.0`, so removing it
  would break compilation in a minor release, for a setting that has never done anything.
