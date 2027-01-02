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

# 12. Task mapping authoring interface

Date: 2026-12-03

## Status

Proposed.

## Context

What a mapped task is, what each process does with it, and the authoring rules every SDK follows are
in [`airflow-core/adr/lang-sdk/0016`](../../airflow-core/adr/lang-sdk/0016-mapped-tasks-across-lang-sdks.md).
This ADR records the Go spelling of them, for a Dag definition
([ADR 8](0008-native-dag-interface.md)): what an author writes, and what the compiler and `dag.MappedTask`
check. What the SDK then writes for the Dag processor, and what its runtime exchanges with the
supervisor, are in [ADR 22](0022-task-mapping-core-interface.md).

A Python Dag whose stub task is mapped needs no new spelling from a Go task handler's author. The
handler receives one finished value per parameter, bound as
[ADR 7](0007-mixed-lang-task-handler-interface.md) binds any stub's, and declares
`airflow.XComSequence` for a parameter that reads a mapped upstream's whole output. The runtime pieces
below, the instance count, the label and `airflow.SkipTask`, serve a task handler as they serve a Dag
definition's own task.

Three facts about the Go SDK shape it.

- **A Go task binds by position.** `airflow.Inputs` fills the parameters after the `airflow.Context`
  in order, and package reflect cannot read a Go function's parameter names, so `_arg_bindings` names
  them `arg0`, `arg1`, …. ADR-0016 (*Authoring interface*) has an SDK that cannot split arguments by
  keyword mark each expanded argument in place, and treat every unmarked argument as a `partial` one.
  A call that binds by position cannot say which parameter an argument after the call fills, so the
  marker has to sit on the input itself.
- **`*airflow.TaskRef` is not generic.** A handler registers as `fn any`, and a `TaskRef` records its
  result type as a `reflect.Type`. Go methods cannot take type parameters either. So, as in ADR 8 and
  [ADR 9](0009-task-loop-authoring-interface.md), what an argument receives is checked when the task is
  added, and a mismatch panics there with a message that names the task and the parameter. Only the
  shapes of decision 5 are kept out by the compiler.
- **A reduce already has a type.** ADR 9 defines `airflow.XComSequence`, ADR-0016's lazy sequence, for
  every iteration of a loop task read from outside the loop. A mapped task's whole output is the same
  sequence.

Every name below is Airflow core's name for the same thing, in Go's casing: `Expand` for an input
that varies, `Map`, `Zip`, `Concat` and `FillValue` for the transforms, `ExpandKwargs` for what this
ADR leaves out, `SetRenderedMapIndex` and `ExpandedTICount`. A mapped task is what core calls a
mapped task. Only what Go forces differs from Python: an input is marked in place because Go binds by
position, and an instance skips itself by returning `airflow.SkipTask`, Go's sentinel-error form of
`AirflowSkipException`, named as the SDK already names `sdk.TaskTimeout`.

A mapped task runs many times where the call reads as one, so the call says so where a reader looks
first, and not only inside its inputs: `dag.MappedTask` adds it, as `dag.If` and `dag.Switch` add
the other kinds of task that run differently, and `airflow.Expand` on an input says that it varies,
as passing it to Python's `.expand(...)` does.

## Decision

1. **`dag.MappedTask` adds a mapped task, and `airflow.Expand(in)` marks each input that varies.**
   `dag.MappedTask` takes what `dag.Task` takes and returns a `*TaskRef`; `TaskGroupRef` gains the
   same method. Inside its `airflow.Inputs`, `airflow.Expand(in)` marks an expanded argument in place.
   `in` is an `airflow.Expandable`: a `*TaskRef`, or the value `airflow.Literal` returns. Every other
   input is the same at every instance, as an argument of Python's `partial()` is. Two expanded inputs
   make a cross product, as two keys of Python's `expand()` do. Python's
   `transform.partial(region="eu").expand(row=rows)` is
   `dag.MappedTask(transform, airflow.Inputs(airflow.Literal("eu"), airflow.Expand(rows)))`.
   `dag.Task` with an `Expand` among its inputs panics with a message that names `dag.MappedTask`,
   and so does `dag.MappedTask` with none, so the method a task is added with always says whether it
   is mapped.
2. **A mapped task is still a `*TaskRef`.** The SDK records that the task is mapped and checks each
   later use of it, as ADR 9 does for a loop body task. A mapped `*TaskRef` goes on an edge (`Before`,
   `After`), into `IfRef.Then`, `IfRef.Else` and `SwitchRef.Case`, since a branch runs or skips a
   mapped task as a whole, and into `airflow.Expand` for one instance per upstream instance that pushed a
   result, nil included (ADR-0016, *Read path*). Passed plainly to `airflow.Inputs`, it is a reduce, and
   it is accepted only for an `airflow.XComSequence` parameter.
3. **What each instance receives is checked against its parameter when the task is added.** The
   element of an `Expand` is:
   - the element type, for an unmapped task whose result type is a slice or an array, other than a
     `[]byte` or a type with its own `MarshalJSON` or `MarshalText`, which `encoding/json` does not
     write as an array;
   - a key and its value, for an unmapped task whose result type is a map with string keys
     (decision 4);
   - the result type, for a mapped task. A nil result reaches its downstream instance as null
     (ADR-0016, *Read path*), so for a result type that can push null, a pointer, an interface or a type
     with its own `MarshalJSON` or `MarshalText`, the parameter must hold nil too. A nil slice or map
     pushes an empty one, not null, so it needs no such parameter. The SDK checks that when the task is added, as it checks `FillValue(nil)` (decision 7),
     rather than leave the binder to fail each instance that receives null;
   - each item, for a literal slice, and each `Entry`, for a literal map. An item must decode into
     the parameter as an `airflow.Literal` must today.

   A literal is checked by its Go type under the same rules as a producer's result type, below, so
   one value expands the same way whether a task returns it or a Dag writes it. `Literal("x")`,
   `Literal(42)` and `Literal([]byte{…})`, which `encoding/json` writes as a base64 string, panic, as
   Python rejects a value it cannot map when the Dag is parsed. A pointer to a slice, an array or a
   map is checked as the type it points to. A result type that is an interface,
   such as `any`, says nothing about its elements, so those are checked when the task runs, and the
   supervisor fails a producer whose value is not a list or a dict (ADR-0016, decision 3).

   Any other result type panics. For a string, a `[]byte` or a number, that is Python's rule:
   `is_mappable_value` rejects it. For a map whose keys are not strings, a struct, or a type with its
   own `MarshalJSON` or `MarshalText`, it is a Go choice, stricter than `is_mappable_value`, which
   accepts anything written as a list or a dict. `encoding/json` turns a `map[int]V`'s keys into
   strings, a struct into an object of its fields, and a custom marshaler's value into whatever it
   writes, so the SDK cannot name the element a parameter must take, and checking it is what this
   decision is for. A producer that needs one of them returns a slice or a `map[string]V`, or
   declares `any` to be checked when the task runs.
4. **A map expands into key and value pairs, which `airflow.Entry[V]` names.** ADR-0016 gives each
   instance of a dict expansion a `[key, value]` pair, which a runtime receives as a two-item array.
   `Entry` decodes from that array into named fields, so a handler reads `entry.Key` and `entry.Value`
   rather than indexing the pair and asserting both halves. `Key` is a `string`, since a JSON object's
   keys always are and decision 3 expands only a map with string keys. A map with a named string key
   type, such as `map[Region]int`, still expands, and its key arrives as a `string`. When the task is
   added, an `Entry` parameter's `V` is checked against the map's value type. A parameter that a
   two-item array decodes into, such as `[2]any` or `[]any`, also takes the pair, and is checked as a
   `Zip` element is (decision 7). `Entry` is a generic struct, not an interface: the runtime decodes into
   the parameter type the handler declares, which reflection can do for any instantiated type, unlike
   ADR 9's `XComSequence`, which the runtime has to construct. `Entry` only decodes. A task whose
   result type is or holds an `Entry` panics when it is added: an XCom is written as `encoding/json`
   writes it, and `Entry` has no `MarshalJSON`, so the pair would be pushed as an object.

   A literal map's keys are written sorted, as `encoding/json` writes them, so every instance reads
   one order (ADR 22).
5. **`Map`, `Zip` and `Concat` are methods of the source `Expand` returns, each returning its own
   type**, so the shapes ADR-0016 decision 4 rejects do not compile:
   - **`Map` stays outermost.** A `*MapRef` offers only `Map`, and chained calls add callables to one
     wrapper.
   - **No `Zip` inside a `Zip`.** A `*ZipRef` offers only `Map` and `FillValue`, and is not an
     `airflow.ListSource`, which is what `Zip` and `Concat` take.
   - **No whole-argument use.** A source is only ever an argument to `Inputs`, where it is always an
     expanded one, so it cannot reach a task as one value or as a `partial` argument. A source is not
     an `airflow.Expandable` either, so `Expand` cannot wrap one.

   `Map`, `Zip` and `Concat` work only over another task's output. Core reads every argument of a
   `map`, `zip` or `concat` as a reference to an XCom, and a literal has no task to read, just as
   Python's `map()` exists only on an `XComArg`. `Expand` has one return type whether it wraps a
   `*TaskRef` or a literal, since Go has no overloading. So `Map`,
   `Zip` and `Concat` on an `Expand` of a literal, and a literal's `Expand` passed to `Zip` or
   `Concat`, panic when the task is added rather than failing to compile.

   A `*ConcatRef` offers `Map` and `Concat`, and is a `ListSource`, so `a.Concat(b).Concat(c)` and
   `a.Zip(b.Concat(c))` both work. This SDK leaves out Python's `a.concat(b).zip(c)` and
   `a.zip(b).concat(c)` for now, as the TypeScript SDK does.

   ADR-0016 puts these methods on a reference. Here they sit on the source that `Expand` returns,
   because a `*TaskRef` has no element type a method could check, and `Expand` is where the element is
   named. They still chain in declaration order, which is what the rule asks for.

   `Map` works over a map, with each `Entry` as its element. `Zip` and `Concat` do not: a `ListSource`
   over a map panics when the task is added. Resolution there is Python's, where `concat()` gives a
   dict's keys and `zip()` looks each index up as a key (ADR-0016, *What the sidecar resolves*), not
   the `Entry` pairs a Go author gets from a map everywhere else. A producer whose result type is an
   interface is not checked, so a map it returns reaches them as Python reads it.
6. **A `Map` callable is a `func(T) (U, error)`.** `T` takes the element, which is checked when the
   task is added, and `U` is the element the task receives after it. In a chain, each callable's `T`
   takes the `U` before it, and the last `U` must be assignable to the parameter. After a `Zip`, `T`
   takes the zip element as decision 7's parameter does. The runtime decodes the element into the
   first callable's `T` as it decodes an argument, and hands each `U` on as a Go value. The callable
   runs in the task's own runtime, found by the binding's name (ADR-0016, *map()*), so a function
   literal is fine. It skips its instance by returning `airflow.SkipTask`, or an error that wraps it,
   and fails the instance with any other error. How it is named in the Dag the SDK writes, and how a
   failure or a panic in it ends the instance, are in ADR 22 and ADR-0016 (*Runtime steps*).
7. **A `Zip` element is a slice of the parts in zip order.** The parameter that takes it is a slice
   or an array whose element type every part's element can be assigned to, so `[]any` always works
   and `[]string` works for parts that are all strings. An array's length must equal the number of
   parts. `encoding/json` decodes an array into a slice or an array, never into a struct, which is why
   the element is not a struct. A `Concat` element is one part's element, so the parameter's type must
   take every part's element. `FillValue(v)` makes the zip as long as its longest part, with `v`
   standing in for the missing items, as Python's `fillvalue` does; without it the zip is as long as
   its shortest part. `v` is a JSON value, as for `airflow.Literal`, written bare (ADR-0016, *What the Dag serialization carries*). When the
   task is added, the SDK decodes `v` into the element type of the parameter, so
   `Expand(a).Zip(Expand(b)).FillValue(123)` into a `[]string` parameter panics there, rather than
   failing only the padded instances, and only when the parts differ in length. `FillValue(nil)` pads
   with null, which needs an element type that can hold nil, such as `any` or a pointer. The SDK
   checks that too, because `encoding/json` would quietly decode null into a `string` element as
   `""`.
8. **There is no `ExpandKwargs`.** ADR-0016 lets Go offer `expandKwargs` only for a handler whose
   parameter names it can read, such as the fields of a struct argument. A `kwargs` entry exists so
   that a runtime can spread each instance's dict into a handler's named arguments, letting the
   handler's defaults fill the keys the dict leaves out. A Go function has no defaults, and for a struct
   handler, spreading a dict into the struct's fields is what decoding the dict into the struct already
   does. So `Expand` over a list of objects into a struct parameter is the Go spelling: each instance
   gets one object, decoded as any struct argument is. Unlike decoding elsewhere, a key the object
   leaves out fails the instance, as Python fails a missing argument, unless its field is tagged
   `omitempty` or `omitzero`, which is how a Go struct says a field is optional. A Python Dag that
   calls `expand_kwargs()` on a stub with a Go task handler needs nothing here: the handler receives
   one value per stub parameter, as for any stub.
9. **The instance label is a function, and `MapIndexTemplate` is deprecated until 2.0.**
   `airflow.SetRenderedMapIndex(actx, label)` labels the instance (ADR-0016, decision 7), and
   the supervisor keeps the label when the task ends (ADR-0016, *Runtime steps*). Nothing renders the Jinja
   `map_index_template` holds, but `TaskSpec`, which is generated from the serialization schema (ADR 8,
   decision 12), shipped `MapIndexTemplate` in `go-sdk/v1.0.0`, so removing it would break
   compilation in a minor release. Until 2.0 it stays as a deprecated no-op: its doc comment starts
   `Deprecated:` and names `SetRenderedMapIndex`, and the value is dropped with a warning when the task is added. 2.0 adds `map_index_template` to the generate step's exclusion list. `TaskSpec`
   keeps `MaxActiveTisPerDagrun`, an ordinary task setting. The label is a package function, not a
   new method of `sdk.Client`, because `sdk.Client` is an interface that shipped in `go-sdk/v1.0.0`:
   a new method would break every type that implements it, test fakes included. The method goes in
   a new interface of its own, `sdk.RenderedMapIndexClient`, beside `sdk.VariableClient` and the
   other narrow clients but not embedded in `sdk.Client`. The SDK's own client implements it, and the
   function asserts it on `actx.Client()`. For a client that does not implement it, such as a fake
   built for a unit test with `airflow.NewContext`, the function logs a warning and returns nil: a
   missing label does not fail the task. A fake that should record the label adds the one method.
   The function returns an error only when the SDK's client fails to send the label. Jinja templating needs an equivalent in each task language, for this field and every other
   one Python templates; a later ADR specifies it for every SDK.
10. **`airflow.TaskInstance` gains `ExpandedTICount *int`**, beside `MapIndex`, for "instance 3 of 10".
    It is nil for a task that is not mapped, as Python's count is `None` and the TypeScript SDK's is
    `null`. A count has no sentinel the way a map index has `-1`, which
    [ADR-0018](../../airflow-core/adr/lang-sdk/0018-task-execution-context-across-lang-sdks.md) gives
    `MapIndex` in place of today's nil. It is never used to resolve arguments (ADR-0016, *Acting on
    `expanded_ti_count`*). It is a field of the task instance, where ADR-0018 puts what a task knows
    about itself.
11. **`airflow.XComSequence` gains `Slice`, `UnmarshalSlice` and `All`**, for ADR-0016's
    `GetXComSequenceSlice` and a range-over-func loop, beside ADR 9's `Len`, `At` and `UnmarshalAt`.
    `All` returns an `iter.Seq2[any, error]` that reads in pages. Its elements are in map-index order. An instance
    that pushed no value is not one of them, and a nil result is one, read as null. `Slice` takes
    `stop` exclusive, as a slice expression does, but clamps a bound past the end, as a Python slice
    and the server do. `At` past the end, and a negative offset or bound, return an error rather than
    panic. It is valid only in the handler call that received it, because it
    reads through that call's client.
12. **A mapped instance whose result is nil is an element like any other** (ADR-0016, *Read path*).
    For a result type that can push null, the parameter a later `Expand` fills must hold nil too,
    which decision 3 checks. An unmapped task that a later `Expand` reads must return a slice, an array or a
    map (decision 3).
13. **A mapped task in a loop body is still a `*TaskRef`.** `refine.MappedTask(score, …)` adds one to the
    loop's task group. Inside the loop, `Expand` reads one iteration's instances, and a reduce reads that iteration's sequence. From outside the loop, a
    reduce reads every instance of every iteration, ordered by iteration, then by map index (ADR-0016,
    *Reduce*). An `Expand` over a body task from outside its loop panics when the task is added, which
    is [core ADR-0017](../../airflow-core/adr/lang-sdk/0017-task-loops-across-lang-sdks.md) decision 3 checked early.
14. **`airflow.TriggerRuleAlways` is rejected on a task that expands over another task's output**,
    when the task is added, as Python rejects it when the Dag is read: `always` runs the task even
    when that upstream failed and left nothing to expand over.
15. **Three things are not mapped, each behind its own capability flag** (ADR-0016, decision 4),
    declared unsupported in `capabilities.yaml` from the start, under the names the Java SDK uses for
    the same kinds:
    - **Task groups (`mapped-task-groups`).** ADR 8 has a mapped task group come through a method of
      its own, not through `TaskGroup`'s variadic, and `TaskGroup` takes no `Inputs` today. A later ADR
      designs it, with ADR-0016's rules for groups: no mapped task inside a mapped group, no loop
      inside one, and the deeper-nesting rule.
    - **Tasks from `airflow.TriggerDagRun` (`mapped-operator-tasks`).** They take no `Inputs`, and
      `dag.MappedTask` panics on one, as `dag.Task` already does, so there is nothing to expand.
    - **Deciders (`mapped-deciders`).** `If` and `Switch`, on a Dag or a task group, panic on an
      `Expand` among their inputs, and so does a loop's `airflow.Until` gate, which
      [core ADR-0017](../../airflow-core/adr/lang-sdk/0017-task-loops-across-lang-sdks.md)
      (decision 3) refuses when it is mapped.

## Example

```go
func listFiles(actx airflow.Context) ([]string, error)      { return []string{"a.csv", "b.csv"}, nil }
func listOtherFiles(actx airflow.Context) ([]string, error) { return []string{"c.csv"}, nil }
func listMoreFiles(actx airflow.Context) ([]string, error)  { return []string{"d.csv"}, nil }

func listOwners(actx airflow.Context) (map[string]string, error) {
    return map[string]string{"raw": "data", "eu": "platform"}, nil
}

func measure(actx airflow.Context, bucket string, path string) (int, error) {
    return len(bucket) + len(path), nil
}

// A nil result pushes null, which a later Expand or a reduce receives as null.
func sizeIfLarge(actx airflow.Context, path string) (*int, error) {
    if len(path) < 5 {
        return nil, nil
    }
    size := len(path)
    return &size, nil
}

// A handler skips its own instance by returning airflow.SkipTask.
func audit(actx airflow.Context, size int) error {
    if size == 0 {
        return airflow.SkipTask
    }
    if err := airflow.SetRenderedMapIndex(actx, fmt.Sprintf("size %d", size)); err != nil {
        return err
    }
    if n := actx.TaskInstance().ExpandedTICount; n != nil {
        actx.Logger().InfoContext(actx, "auditing", "size", size, "instances", *n)
    }
    return nil
}

func tag(actx airflow.Context, entry airflow.Entry[string]) error {
    actx.Logger().InfoContext(actx, "tagging", "key", entry.Key, "value", entry.Value)
    return nil
}

func label(actx airflow.Context, text string) error {
    actx.Logger().InfoContext(actx, "label", "text", text)
    return nil
}

// Each instance decodes one object into the struct, the Go spelling of expand_kwargs (decision 8).
type copyJob struct {
    Src  string `json:"src"`
    Dst  string `json:"dst"`
    Mode string `json:"mode"`
}

func listCopyJobs(actx airflow.Context) ([]copyJob, error) {
    return []copyJob{
        {Src: "a.csv", Dst: "b.csv", Mode: "overwrite"},
        {Src: "c.csv", Dst: "d.csv", Mode: "append"},
    }, nil
}

func copyFile(actx airflow.Context, job copyJob) error {
    actx.Logger().InfoContext(actx, "copying", "src", job.Src, "dst", job.Dst, "mode", job.Mode)
    return nil
}

func summarize(actx airflow.Context, sizes airflow.XComSequence) error {
    n, err := sizes.Len()
    if err != nil {
        return err
    }
    var all []int
    if err := sizes.UnmarshalSlice(0, n, &all); err != nil {
        return err
    }
    actx.Logger().InfoContext(actx, "sizes", "count", n, "values", all)
    return nil
}

// A reduce over sizeIfLarge. A null element is a file that was too small.
func countLarge(actx airflow.Context, sizes airflow.XComSequence) error {
    n, err := sizes.Len()
    if err != nil {
        return err
    }
    var all []*int
    if err := sizes.UnmarshalSlice(0, n, &all); err != nil {
        return err
    }
    large := 0
    for _, size := range all {
        if size != nil {
            large++
        }
    }
    actx.Logger().InfoContext(actx, "large files", "large", large, "of", n)
    return nil
}

func report(actx airflow.Context, sizes airflow.XComSequence, format string) error {
    n, err := sizes.Len()
    if err != nil {
        return err
    }
    actx.Logger().InfoContext(actx, "report", "format", format, "count", n)
    return nil
}

// A Zip element. Either part may be padded, so the element type holds nil.
func pair(actx airflow.Context, p []any) error {
    actx.Logger().InfoContext(actx, "pair", "path", p[0], "size", p[1])
    return nil
}

// Map callables. Returning airflow.SkipTask skips the instance.
func trimmed(path string) (string, error) {
    if strings.TrimSpace(path) == "" {
        return "", fmt.Errorf("%w: blank path", airflow.SkipTask)
    }
    return strings.TrimSpace(path), nil
}

func lower(path string) (string, error) { return strings.ToLower(path), nil }

func describe(p []any) (string, error) { return fmt.Sprintf("%v and %v", p[0], p[1]), nil }

// A Map callable over a map takes each Entry.
func ownerLabel(entry airflow.Entry[string]) (string, error) {
    return entry.Key + "=" + entry.Value, nil
}

// A loop body: one score per file in each iteration, and the best of them for the gate.
func score(actx airflow.Context, path string) (int, error) { return len(path), nil }

func best(actx airflow.Context, scores airflow.XComSequence) (int, error) {
    n, err := scores.Len()
    if err != nil {
        return 0, err
    }
    var all []int
    if err := scores.UnmarshalSlice(0, n, &all); err != nil {
        return 0, err
    }
    top := 0
    for _, s := range all {
        top = max(top, s)
    }
    return top, nil
}

func goodEnough(actx airflow.Context, top int) (airflow.LoopDecision, error) {
    return airflow.LoopDecision{Stop: top >= 5, Reason: fmt.Sprintf("best %d", top)}, nil
}

func hasFiles(actx airflow.Context, paths []string) (bool, error) { return len(paths) > 0, nil }
func cleanup(actx airflow.Context) error                          { return nil }
```

```go
dag := airflow.Dag("mapping_example", airflow.DagSpec{Schedule: "@daily"})

files := dag.Task(listFiles)
otherFiles := dag.Task(listOtherFiles)
moreFiles := dag.Task(listMoreFiles)
owners := dag.Task(listOwners)

// dag.MappedTask adds a mapped task. "raw" is the same at every instance, as partial() is in Python,
// and Expand(files) gives every instance one file. At most two instances run at once in one Dag run.
sizes := dag.MappedTask(measure, airflow.TaskSpec{TaskID: "measure_file", MaxActiveTisPerDagrun: 2},
    airflow.Inputs(airflow.Literal("raw"), airflow.Expand(files)))

// Two expanded arguments: a cross product, four instances.
dag.MappedTask(measure, airflow.TaskSpec{TaskID: "measure_grid"}, airflow.Inputs(
    airflow.Expand(airflow.Literal([]string{"raw", "eu"})),
    airflow.Expand(airflow.Literal([]string{"a.csv", "b.csv"})),
))

// One audit per measure_file instance.
dag.MappedTask(audit, airflow.Inputs(airflow.Expand(sizes)))

// One airflow.Entry per key. Every instance reads the keys sorted.
dag.MappedTask(tag, airflow.Inputs(airflow.Expand(airflow.Literal(map[string]string{"team": "data", "env": "prod"}))))

// One object per instance, decoded into a struct parameter.
dag.MappedTask(copyFile, airflow.Inputs(airflow.Expand(dag.Task(listCopyJobs))))

// A reduce: the mapped task passed plainly, to an airflow.XComSequence parameter.
dag.Task(summarize, airflow.Inputs(sizes))
dag.MappedTask(report, airflow.Inputs(sizes, airflow.Expand(airflow.Literal([]string{"csv", "pdf"}))))

// A nil result is an element: countLarge reads it as null.
large := dag.MappedTask(sizeIfLarge, airflow.Inputs(airflow.Expand(files)))
dag.Task(countLarge, airflow.Inputs(large))

// Sources built with Map, Zip and Concat, over task outputs only.
dag.MappedTask(measure, airflow.TaskSpec{TaskID: "measure_trimmed"},
    airflow.Inputs(airflow.Literal("raw"), airflow.Expand(files).Map(trimmed).Map(lower)))
dag.MappedTask(label, airflow.TaskSpec{TaskID: "label_owner"},
    airflow.Inputs(airflow.Expand(owners).Map(ownerLabel)))
dag.MappedTask(pair, airflow.Inputs(airflow.Expand(files).Zip(airflow.Expand(sizes)).FillValue(nil)))
rest := airflow.Expand(otherFiles).Concat(airflow.Expand(moreFiles))
dag.MappedTask(label, airflow.TaskSpec{TaskID: "label_pair"},
    airflow.Inputs(airflow.Expand(files).Zip(rest).Map(describe)))
all := airflow.Expand(files).Concat(airflow.Expand(otherFiles)).Concat(airflow.Expand(moreFiles))
dag.MappedTask(measure, airflow.TaskSpec{TaskID: "measure_all"},
    airflow.Inputs(airflow.Literal("raw"), all.Map(trimmed)))

// A mapped task in a loop body. Inside the loop, Expand and a reduce read one iteration.
refine := dag.TaskGroup("refine")
scores := refine.MappedTask(score, airflow.Inputs(airflow.Expand(files)))
top := refine.Task(best, airflow.Inputs(scores))
refine.Loop(3, airflow.Until(goodEnough, airflow.Inputs(top)))

// From outside the loop, a reduce reads every instance of every iteration.
dag.Task(summarize, airflow.TaskSpec{TaskID: "summarize_scores"}, airflow.Inputs(scores))

// A mapped task as a branch target, and as an ordering node.
dag.If(hasFiles, airflow.Inputs(files)).Then(sizes)
sizes.Before(dag.Task(cleanup))
```

`measure`, `label` and `summarize` each back several tasks, so every task after a function's first
sets its own task_id: `dag.Task` and `dag.MappedTask` panic on a task_id the Dag already has.

## Signature

```go
package airflow

// MappedTask adds a mapped task: fn runs once per element of the inputs marked with Expand. It takes
// the options Task takes, and panics, naming the task, when no input is marked with Expand.
func (d *DagRef) MappedTask(fn any, opts ...TaskOption) *TaskRef
func (g *TaskGroupRef) MappedTask(fn any, opts ...TaskOption) *TaskRef

// Expandable is what Expand takes: a *TaskRef, or the value Literal returns. It is sealed, and no
// source implements it, so Expand cannot wrap a source.
type Expandable interface {
    Input
    expandable()
}

// Literal returns an Expandable instead of an Input. An Expandable is an Input, so every call that
// passes a literal to Inputs compiles as before.
func Literal(value any) Expandable

// Expand marks the input it wraps as an expanded argument of a task added with MappedTask: each
// instance receives one element of in.
func Expand(in Expandable) *ExpandRef

// ExpandRef, MapRef, ZipRef and ConcatRef are sources. Every one implements Input, so it goes into
// Inputs, where it is always an expanded argument, and offers only the methods that keep
// ADR-0016 decision 4's shapes out.
type ExpandRef struct{ /* unexported */ }
type MapRef struct{ /* unexported */ }
type ZipRef struct{ /* unexported */ }
type ConcatRef struct{ /* unexported */ }

// ListSource is what Zip and Concat take: an *ExpandRef or a *ConcatRef. It is sealed.
type ListSource interface {
    Input
    listSource()
}

// fn is a func(T) (U, error). T takes the source's element and U is the element after it.
func (e *ExpandRef) Map(fn any) *MapRef
func (e *ExpandRef) Zip(others ...ListSource) *ZipRef
func (e *ExpandRef) Concat(others ...ListSource) *ConcatRef

func (m *MapRef) Map(fn any) *MapRef

func (z *ZipRef) Map(fn any) *MapRef

// FillValue makes the zip as long as its longest part, with value standing in for the missing
// items. value is a JSON value, as for Literal. Call it at most once.
func (z *ZipRef) FillValue(value any) *ZipRef

func (c *ConcatRef) Map(fn any) *MapRef
func (c *ConcatRef) Concat(others ...ListSource) *ConcatRef

// Entry is one key and its value, from a map that a task expands over. It decodes from the
// two-item array a runtime receives for a dict element. It only decodes: a task cannot return one.
type Entry[V any] struct {
    Key   string
    Value V
}

func (e *Entry[V]) UnmarshalJSON(data []byte) error

// SkipTask ends the task instance as skipped when a handler or a Map callable returns it, or an
// error that wraps it: errors.Is(err, airflow.SkipTask). It is named as fs.SkipDir is, a
// sentinel that tells the caller what to do next.
var SkipTask = errors.New("skip this task instance")

// XComSequence is ADR 9's lazy sequence. Its elements are in map-index order. For a loop body
// task read from outside the loop they are in iteration order, then map-index order. It is valid
// only in the handler call that received it.
type XComSequence interface {
    Len() (int, error)
    At(offset int) (any, error)
    UnmarshalAt(offset int, out any) error

    // Slice returns the elements from start up to stop, as they arrived.
    Slice(start, stop int) ([]any, error)

    // UnmarshalSlice decodes the elements from start up to stop into out, a pointer to a slice.
    UnmarshalSlice(start, stop int, out any) error

    // All yields every element in order, reading in pages through GetXComSequenceSlice.
    All() iter.Seq2[any, error]
}
```

```go
package sdk

type TaskInstance struct {
    // ...
    MapIndex *int // as today; ADR-0018 makes it an int that is -1 for a task that is not mapped

    // ExpandedTICount is how many instances this task's expansion has, or nil for a task that is
    // not mapped.
    ExpandedTICount *int
}

```

```go
package airflow

// SetRenderedMapIndex labels this instance in the UI, as map_index_template does for a Python
// task. If ctx.Client() is not an sdk.RenderedMapIndexClient, it logs a warning and returns nil.
func SetRenderedMapIndex(ctx Context, label string) error
```

```go
package sdk

// RenderedMapIndexClient sends the label of a mapped task instance. It is not part of Client, so
// a type that implements Client, such as a test fake, does not have to change.
type RenderedMapIndexClient interface {
    SetRenderedMapIndex(ctx context.Context, label string) error
}
```

## Implementation notes

The checks of decisions 1, 3 to 7, 13 and 14 run when a task is added, as ADR 9's do, and panic with a
message that names the task and the parameter. The check of decision 4 runs in package `airflow`,
which can recognize an `Entry` instantiation by asserting an unexported interface that `Entry`
implements, and read its `V` through it. The same assertion is the test `airflow` registers with
`pkg/binding`, which cannot import package `airflow`, so that the runtime decodes an `Entry` as one
value (ADR 22, decision 4).

What the serializer writes for a mapped task, and what the runtime does with it, are in ADR 22.

## Consequences

- **A mapped task says so first.** It is added with `dag.MappedTask`, so a reader sees a mapped task
  before reading its inputs, and `Expand` sits on each input that varies.
- **The rejected shapes fail to compile.** `Expandable`, `ListSource` and the method sets of decision 5
  keep a `Map` that is not outermost, a `Zip` inside a `Zip`, a source wrapped in `Expand`, and a source
  used whole out of the language.
- **Everything else fails when the task is added**, with a panic that names the task and the
  parameter:
  - an `Expand` among the inputs of a task added with `dag.Task`, and a task added with `dag.MappedTask`
    with no `Expand`;
  - an element that the parameter cannot take, a producer whose result cannot be expanded, or a
    literal whose JSON copy is neither an array nor an object;
  - a parameter that cannot hold nil for a mapped producer whose result can be nil;
  - a task whose result type is or holds an `airflow.Entry`;
  - a mapped task passed plainly to a parameter that is not an `airflow.XComSequence`;
  - a `Map` callable of the wrong shape, or whose `T` does not take the element;
  - `Map`, `Zip` or `Concat` over a literal;
  - a `ListSource` over a map, a `FillValue` value that does not decode into the element type,
    `FillValue` called twice, and `FillValue(nil)` with an element type that cannot hold nil;
  - an `Expand` in a decider's or a loop gate's inputs, `TriggerRuleAlways` with an upstream to expand
    over, and an `Expand` over a loop body task from outside its loop.

  Go has no type that says a task is mapped, so none of these is a compile error, as none of ADR 9's
  is. A stub task handler with an `airflow.XComSequence` struct field fails when it registers.
- **Some types Python can map are refused.** A producer that returns a `map[int]V`, a struct or a
  type with a custom marshaler cannot be expanded over (decision 3); it returns a slice or a
  `map[string]V`, or declares `any`.
- **A struct parameter replaces `ExpandKwargs`, with one difference from Python.** A key that the
  struct does not declare fails the instance, as the binder's strict decode fails any unknown field
  today, and a key the object leaves out fails it too unless its field is `omitempty` or `omitzero`, as Python
  fails an unknown keyword or a missing argument. But no `partial` value can fill one of the struct's fields, so there is no merge with `partial()` and no
  "mapping already partial" error: a value that every instance shares goes into each object, or into
  a parameter of its own.
- **`DagRef` and `TaskGroupRef` gain `MappedTask`, and `Literal` returns `Expandable` instead of
  `Input`.** Every existing call compiles unchanged, since an `Expandable` is an `Input`. Only code
  that names `Literal`'s type, such as a `func(any) airflow.Input` variable, has to change.
- **`sdk.Client` does not change.** `airflow.SetRenderedMapIndex` is a package function, and the
  method it needs is in the separate `sdk.RenderedMapIndexClient`, so no type that implements
  `sdk.Client` has to change. A handler that labels its instance still passes a test with a fake
  client that lacks the method, since the label is then skipped with a warning.
- **`MapIndexTemplate` warns until 2.0.** A Dag that sets it keeps compiling, and the value, which
  nothing has ever rendered, is dropped with a warning when the task is added. 2.0 removes it.
- **`SkipTask` is the runtime's first general skip.** Until now only a task from
  `airflow.TriggerDagRun` ended `skipped`.

## Alternatives

- **`Expand` chained after the task**, such as `dag.Task(fn, airflow.Inputs(a)).Expand(b)`, the
  closest Go spelling of Python's `.partial(...).expand(...)` and the TypeScript SDK's. Rejected:
  `Inputs` fills parameters by position, so `Expand(b)` could only fill the parameters left over, and
  every expanded parameter would have to come last in its function. `dag.Task` has also already added
  an unmapped task by the time `Expand` runs, so the chain would change a task that other code may
  already hold. `dag.MappedTask` keeps what the chained form is for, a call that reads as mapped first,
  and adds the task once.
- **A `Partial` and an `Expand` call that split inputs by keyword.** Rejected: a split by keyword
  needs names Go does not have, or positions written out.
- **A marker on the input alone**, `dag.Task(fn, airflow.Inputs(a, airflow.Expand(b)))`, as an earlier
  draft of this ADR had. Rejected: a mapped task read like an unmapped one apart from one input.
- **A `*MappedTaskRef` returned by `dag.MappedTask`.** Rejected: `Inputs` takes the `Input` interface,
  which both types would implement, so a second type would catch nothing more when the code compiles,
  and every check would still run when the task is added. ADR 9 keeps a loop body task a `*TaskRef`
  for the same reason.
- **`Expand` taking any `Input`, leaving `Literal`'s return type alone.** Rejected: every source has to
  be an `Input` to go into `Inputs`, so `Expand(x.Map(f))` and `Expand(a.Zip(b))` would compile, and the
  shapes ADR-0016 rejects would fail only when the task is added.
- **Generic sources, such as `airflow.Expand[T]` and `Map[T, U]`.** Rejected: a `Map` method cannot take
  type parameters, and a `*TaskRef` knows its result type only at run time, so a type parameter on
  `Expand` could not be inferred from one.
- **`Map`, `Zip` and `Concat` as package functions, `airflow.Zip(a, b)`.** Rejected by ADR-0016,
  *Authoring interface*: methods chain in declaration order. Method sets are also what make the
  rejected shapes fail to compile.
- **`Zip` and `Concat` taking a `*TaskRef` or a literal directly**, as `Expand` does. Rejected: every
  source a task expands over is then written with `Expand`, which is one rule for a reader.
- **A struct for a `Zip` element.** Rejected: `encoding/json` decodes an array into a slice or an
  array, never into a struct, and a generic tuple type per arity would add types for little use.
- **Only `[2]any` for a map's pair, with no `airflow.Entry`.** Rejected: a handler would index the
  pair and assert both halves. `Entry` names them and decodes each into its own type.
- **`Entry[K, V]` with a key type parameter, `K ~string`.** Rejected: a JSON object's keys are
  always strings, so `K` would admit only named string types, and it would cost a second check when
  the task is added. A handler converts the `string` key itself.
- **A separate function to expand a literal, returning a source without `Map`, `Zip` and `Concat`.**
  It would make decision 5's literal rule a compile error. Rejected: `Literal` is already how a Go Dag
  writes a literal input, so `Expand(Literal(…))` combines two things a reader already knows, where a
  second function would be a third. The check it would move to the compiler already runs when the
  task is added.
- **An `ExpandKwargs` over a struct parameter, written as ADR-0016's `kwargs` entry.** Rejected by
  decision 8: a Go function has no defaults for the entry to let through, and decoding into a struct
  parameter already spreads each object into its fields.
- **A `Map` callable of shape `func(T) U`.** Rejected: it would have no way to skip or fail its
  instance except a panic.
- **Wrapping each argument instead of the task, with no marker on the call**, such as
  `expand().getSize(each(files), "eu")`, as proposed in review. Taken in part: the marker sits on each
  input that varies, as there, with core's name for it, `Expand`, and `dag.MappedTask` says the task is
  mapped, as a call-level marker does there.
- **Negative offsets on `XComSequence`.** Rejected: no Go indexing takes one, and the TypeScript
  SDK takes them only because JavaScript's `Array.prototype.at` does.
- **Removing `MapIndexTemplate` in 1.x.** Rejected: it shipped in `go-sdk/v1.0.0`, so removing it
  would break compilation in a minor release, for a setting that has never done anything.
