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
([ADR 8](0008-native-dag-interface.md)).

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
  keyword mark each expanded argument in place, under one marker name shared by every such SDK, and
  treat every unmarked argument as a `partial` one. The Go marker is `airflow.Expand`, and the Java
  SDK's mapping ADR, proposed alongside this one, uses the same name, `expand`.
- **`*airflow.TaskRef` is not generic.** A handler registers as `fn any`, and a `TaskRef` records its
  result type as a `reflect.Type`. Go methods cannot take type parameters either. So, as in ADR 8 and
  [ADR 9](0009-task-loop-authoring-interface.md), what an argument receives is checked when the task is
  added, and a mismatch panics there with a message that names the task and the parameter. Only the
  shapes of decision 5 are kept out by the compiler.
- **A reduce already has a type.** ADR 9 defines `airflow.XComSequence`, ADR-0016's lazy sequence, for
  every iteration of a loop task read from outside the loop. A mapped task's whole output is the same
  sequence.

## Decision

1. **`airflow.Expand(in)` marks an expanded argument in place, inside `airflow.Inputs`.** `in` is an
   `airflow.Expandable`: a `*TaskRef`, or the value `airflow.Literal` returns. Every other input is the
   same at every instance, as an argument of Python's `partial()` is. A task with at least one `Expand`
   among its inputs is mapped, and two make a cross product, as two keys of Python's `expand()` do.
   Python's `transform.partial(region="eu").expand(row=rows)` is
   `dag.Task(transform, airflow.Inputs(airflow.Literal("eu"), airflow.Expand(rows)))`.
2. **A mapped task is still a `*TaskRef`.** `dag.Task` has one return type, so the SDK records that the
   task is mapped and checks each later use of it, as ADR 9 does for a loop body task. A mapped
   `*TaskRef` goes on an edge (`Before`, `After`), into `IfRef.Then`, `IfRef.Else` and `SwitchRef.Case`,
   since a branch runs or skips a mapped task as a whole, and into `airflow.Expand` for one instance per
   upstream instance that pushed a result, nil included (decision 12). Passed plainly to
   `airflow.Inputs`, it is a reduce, and it is accepted only for an `airflow.XComSequence` parameter.
3. **What each instance receives is checked against its parameter when the task is added.** The
   element of an `Expand` is:
   - the element type, for an unmapped task whose result type is a slice or an array, other than a
     `[]byte` or a type with its own `MarshalJSON` or `MarshalText`, which `encoding/json` does not
     write as an array;
   - a key and its value, for an unmapped task whose result type is a map with string keys
     (decision 4);
   - the result type, for a mapped task. A nil result reaches its downstream instance as null
     (decision 12), so for a result type that can be nil, such as a pointer, the parameter must hold
     nil too. The SDK checks that when the task is added, as it checks `Padding(nil)` (decision 7),
     rather than leave the binder to fail each instance that receives null;
   - each item, for a literal slice, and each `Entry`, for a literal map. An item must decode into
     the parameter as an `airflow.Literal` must today.

   A result type that is an interface, such as `any`, says nothing about its elements, so those are
   checked when the task runs. Any other result type, such as a string, panics: Python's
   `is_mappable_value` rejects it, and the supervisor would fail the producer at run time.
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

   ADR-0016 needs every instance of a task to read a literal map's keys in the same order: two orders
   could give two instances the same combination of a cross product. Resolution reads key order from
   the Dag the worker sends, never from storage (ADR-0016, *What the sidecar resolves*), so every
   instance reads the order the SDK writes. ADR-0016 has an SDK write insertion order, which a Go map
   does not keep, so the SDK writes the keys sorted, as `encoding/json` does. The stored Dag may list
   them in another order, since on Postgres it is JSONB, but nothing resolves from it.
5. **`Map`, `Zip` and `Concat` are methods of the source `Expand` returns, each returning its own
   type**, so the shapes ADR-0016 decision 4 rejects do not compile:
   - **`Map` stays outermost.** A `*MapRef` offers only `Map`, and chained calls add callables to one
     wrapper.
   - **No `Zip` inside a `Zip`.** A `*ZipRef` offers only `Map` and `Padding`, and is not an
     `airflow.ListSource`, which is what `Zip` and `Concat` take.
   - **No whole-argument use.** A source is only ever an argument to `Inputs`, where it is always an
     expanded one, so it cannot reach a task as one value or as a `partial` argument. A source is not
     an `airflow.Expandable` either, so `Expand` cannot wrap one.

   `Map`, `Zip` and `Concat` work only over another task's output. Core reads every argument of a
   `map`, `zip` or `concat` as a reference to an XCom, and a literal has no task to read, just as
   Python's `map()` exists only on an `XComArg`. `Expand` has one return type whether it wraps a
   `*TaskRef` or a literal, since Go has no overloading and ADR-0016 wants one marker name. So `Map`,
   `Zip` and `Concat` on an `Expand` of a literal, and a literal's `Expand` passed to `Zip` or
   `Concat`, panic when the task is added rather than failing to compile.

   A `*ConcatRef` offers `Map` and `Concat`, and is a `ListSource`, so `a.Concat(b).Concat(c)` and
   `a.Zip(b.Concat(c))` both work. This SDK leaves out Python's `a.concat(b).zip(c)` and
   `a.zip(b).concat(c)` for now, as the TypeScript SDK does.

   ADR-0016 puts these methods on a reference. Here they sit on the source that `Expand` returns,
   because a `*TaskRef` has no element type a method could check, and `Expand` is where the element is
   named. They still chain in declaration order, which is what the rule asks for.

   `Map` works over a map, with each `Entry` as its element. `Zip` and `Concat` do not: a `ListSource`
   over a map panics when the task is added. Inside `zip()` and `concat()` a dict does not give its
   pairs: `concat()` gives its keys, and `zip()` looks each index up as a key (ADR-0016, *What the
   sidecar resolves*), which no Go author reading `Entry` pairs elsewhere would expect. A producer whose
   result type is an interface is not checked, so a map it returns reaches them as Python reads it.
   This differs from the TypeScript SDK, whose `zip` and `concat` take a record and give its
   `[key, value]` pairs.
6. **A `Map` callable is a `func(T) (U, error)`.** `T` takes the element, which is checked when the
   task is added, and `U` is the element the task receives after it. In a chain, each callable's `T`
   takes the `U` before it, and the last `U` must be assignable to the parameter. After a `Zip`, `T`
   takes the zip element as decision 7's parameter does. The runtime decodes the element into the
   first callable's `T` as it decodes an argument, and hands each `U` on as a Go value. The callable
   runs in the task's own runtime, found by the binding's name (ADR-0016, *map()*), so a function
   literal is fine. It skips its instance by returning `airflow.SkipTask`, or an error that wraps it,
   and fails the instance with any other error. It is serialized as its name from `runtime.FuncForPC`,
   such as `main.trimRow` or `main.main.func1`, because a compiled Go function keeps no source, and
   core reads the string only to show the transform.
7. **A `Zip` element is a slice of the parts in zip order.** The parameter that takes it is a slice
   or an array whose element type every part's element can be assigned to, so `[]any` always works
   and `[]string` works for parts that are all strings. An array's length must equal the number of
   parts. `encoding/json` decodes an array into a slice or an array, never into a struct, which is why
   the element is not a struct. A `Concat` element is one part's element, so the parameter's type must
   take every part's element. `Padding(v)` makes the zip as long as its longest part, with `v`
   standing in for the missing items, as Python's `fillvalue` does; without it the zip is as long as
   its shortest part. `v` is a JSON value, as for `airflow.Literal`, and is serialized as `fillvalue`.
   `Padding(nil)` pads with null, which needs an element type that can hold nil, such as `any` or a
   pointer. The SDK checks that when the task is added, because `encoding/json` would quietly decode
   null into a `string` element as `""`.
8. **There is no `ExpandKwargs`.** ADR-0016 lets Go offer `expandKwargs` only for a handler whose
   parameter names it can read, such as the fields of a struct argument. A `kwargs` entry exists so
   that a runtime can spread each instance's dict into a handler's named arguments, letting the
   handler's defaults fill the keys the dict leaves out. A Go function has no defaults, and for a struct
   handler, spreading a dict into the struct's fields is what decoding the dict into the struct already
   does. So `Expand` over a list of objects into a struct parameter is the Go spelling: each instance
   gets one object, decoded as any struct argument is. A Python Dag that calls `expand_kwargs()` on a
   stub with a Go task handler needs nothing here: the handler receives one value per stub parameter,
   as for any stub.
9. **The instance label is a client call, and `MapIndexTemplate` leaves `TaskSpec`.**
   `actx.Client().SetRenderedMapIndex(actx, label)` sends `SetRenderedMapIndex` (ADR-0016, decision 7).
   `TaskSpec` is generated from the serialization schema (ADR 8, decision 12), and the generate step adds
   `map_index_template` to its exclusion list, since nothing renders the Jinja it holds. A Dag that
   still sets the field no longer compiles. `TaskSpec` keeps `MaxActiveTisPerDagrun`, an ordinary task
   setting. Jinja templating needs an equivalent in each task language, for this field and every other
   one Python templates; a later ADR specifies it for every SDK.
10. **`airflow.TaskInstance` gains `ExpandedTICount *int`**, beside `MapIndex`, for "instance 3 of 10".
    It is nil for a task that is not mapped, as Python's count is `None` and the TypeScript SDK's is
    `null`. A count has no sentinel the way a map index has `-1`, which
    [ADR-0018](../../airflow-core/adr/lang-sdk/0018-task-execution-context-across-lang-sdks.md) gives
    `MapIndex` in place of today's nil. It is never used to resolve arguments (ADR-0016, *Acting on
    `expanded_ti_count`*). It is a field of the task instance, where ADR-0018 puts what a task knows
    about itself.
11. **`airflow.XComSequence` gains `Slice` and `UnmarshalSlice`**, for ADR-0016's `GetXComSequenceSlice`,
    beside ADR 9's `Len`, `At` and `UnmarshalAt`. Its elements are in map-index order. An instance
    that pushed no value is not one of them, and a nil result is one, read as null. An offset runs
    from 0 to `Len() - 1`: Go slices take no negative index, so neither does the sequence. `At`, and
    `Slice` with bounds a Go slice expression would reject, return an error rather than panic. It is valid
    only in the handler call that received it, because it reads through that call's client.
12. **A mapped instance whose result is nil is an element like any other.** A function that returns a
    nil pointer, a nil interface or a nil `any` pushes null
    ([#77281](https://github.com/apache/airflow/pull/77281)). A later `Expand` gives that instance's
    downstream instance null, and a reduce reads it as null, as ADR-0016 (*Read path*) specifies for a
    null the producer stores. This differs from Python, where a task that returns `None` writes no row
    and so gives no downstream instance. A Go function with a result writes a row whenever it
    returns without an error, even for a nil result. A nil slice or map pushes an empty one (also
    #77281), so it gives an instance with an empty value; a type with its own `MarshalJSON` or
    `MarshalText` pushes what that method writes. The TypeScript SDK's ADR-0004 leaves such an instance out, as Python does; this ADR
    follows ADR-0016 (*Read path*). An unmapped task that a later `Expand`
    reads must return a slice, an array or a map (decision 3).
13. **A mapped task in a loop body is still a `*TaskRef`.** Inside the loop, `Expand` reads one
    iteration's instances, and a reduce reads that iteration's sequence. From outside the loop, a
    reduce reads every instance of every iteration, ordered by iteration, then by map index (ADR-0016,
    *Reduce*). An `Expand` over a body task from outside its loop panics when the task is added, which
    is ADR-0017 decision 3 checked early.
14. **`airflow.TriggerRuleAlways` is rejected on a task that expands over another task's output**,
    when the task is added, as Python rejects it when the Dag is read: `always` runs the task even
    when that upstream failed and left nothing to expand over.
15. **Three things are not mapped, each behind its own capability flag** (ADR-0016, decision 4):
    - **Task groups.** ADR 8 has a mapped task group come through a method of its own, not through
      `TaskGroup`'s variadic, and `TaskGroup` takes no `Inputs` today. A later ADR designs it, with
      ADR-0016's rules for groups: no `Expand` inside a mapped group, no loop inside one, and the
      deeper-nesting rule.
    - **Tasks from `airflow.TriggerDagRun`.** They take no `Inputs`, and `dag.Task` already panics on
      one, so there is nothing to expand.
    - **Deciders.** `If` and `Switch`, on a Dag or a task group, panic on an `Expand` among their
      inputs, and so does a loop's `airflow.Until` gate, which ADR-0017 (decision 3) refuses when it
      is mapped.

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
    if err := actx.Client().SetRenderedMapIndex(actx, fmt.Sprintf("size %d", size)); err != nil {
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

// Expand over an upstream's slice. "raw" is the same at every instance, as partial() is in Python.
// At most two instances run at once in one Dag run.
sizes := dag.Task(measure, airflow.TaskSpec{TaskID: "measure_file", MaxActiveTisPerDagrun: 2},
    airflow.Inputs(airflow.Literal("raw"), airflow.Expand(files)))

// Two expanded arguments: a cross product, four instances.
dag.Task(measure, airflow.TaskSpec{TaskID: "measure_grid"}, airflow.Inputs(
    airflow.Expand(airflow.Literal([]string{"raw", "eu"})),
    airflow.Expand(airflow.Literal([]string{"a.csv", "b.csv"})),
))

// One audit per measure_file instance.
dag.Task(audit, airflow.Inputs(airflow.Expand(sizes)))

// One airflow.Entry per key. Every instance reads the keys sorted.
dag.Task(tag, airflow.Inputs(airflow.Expand(airflow.Literal(map[string]string{"team": "data", "env": "prod"}))))

// One object per instance, decoded into a struct parameter.
dag.Task(copyFile, airflow.Inputs(airflow.Expand(dag.Task(listCopyJobs))))

// A reduce: the mapped task passed plainly, to an airflow.XComSequence parameter.
dag.Task(summarize, airflow.Inputs(sizes))
dag.Task(report, airflow.Inputs(sizes, airflow.Expand(airflow.Literal([]string{"csv", "pdf"}))))

// A nil result is an element: countLarge reads it as null.
large := dag.Task(sizeIfLarge, airflow.Inputs(airflow.Expand(files)))
dag.Task(countLarge, airflow.Inputs(large))

// Sources built with Map, Zip and Concat, over task outputs only.
dag.Task(measure, airflow.TaskSpec{TaskID: "measure_trimmed"},
    airflow.Inputs(airflow.Literal("raw"), airflow.Expand(files).Map(trimmed).Map(lower)))
dag.Task(label, airflow.TaskSpec{TaskID: "label_owner"},
    airflow.Inputs(airflow.Expand(owners).Map(ownerLabel)))
dag.Task(pair, airflow.Inputs(airflow.Expand(files).Zip(airflow.Expand(sizes)).Padding(nil)))
rest := airflow.Expand(otherFiles).Concat(airflow.Expand(moreFiles))
dag.Task(label, airflow.TaskSpec{TaskID: "label_pair"},
    airflow.Inputs(airflow.Expand(files).Zip(rest).Map(describe)))
all := airflow.Expand(files).Concat(airflow.Expand(otherFiles)).Concat(airflow.Expand(moreFiles))
dag.Task(measure, airflow.TaskSpec{TaskID: "measure_all"},
    airflow.Inputs(airflow.Literal("raw"), all.Map(trimmed)))

// A mapped task in a loop body. Inside the loop, Expand and a reduce read one iteration.
refine := dag.TaskGroup("refine")
scores := refine.Task(score, airflow.Inputs(airflow.Expand(files)))
top := refine.Task(best, airflow.Inputs(scores))
refine.Loop(3, airflow.Until(goodEnough, airflow.Inputs(top)))

// From outside the loop, a reduce reads every instance of every iteration.
dag.Task(summarize, airflow.TaskSpec{TaskID: "summarize_scores"}, airflow.Inputs(scores))

// A mapped task as a branch target, and as an ordering node.
dag.If(hasFiles, airflow.Inputs(files)).Then(sizes)
sizes.Before(dag.Task(cleanup))
```

`measure`, `label` and `summarize` each back several tasks, so every task after a function's first
sets its own task_id: `dag.Task` panics on a task_id the Dag already has.

## Signature

```go
package airflow

// Expandable is what Expand takes: a *TaskRef, or the value Literal returns. It is sealed, and no
// source implements it, so Expand cannot wrap a source.
type Expandable interface {
    Input
    expandable()
}

// Literal returns an Expandable instead of an Input. An Expandable is an Input, so every call that
// passes a literal to Inputs compiles as before.
func Literal(value any) Expandable

// Expand marks the input it wraps as an expanded argument: the task is mapped, and each instance
// receives one element of in.
func Expand(in Expandable) *ExpandRef

// ExpandRef, MapRef, ZipRef and ConcatRef are sources. Each implements Input, so it goes into
// Inputs, where it is always an expanded argument. Each offers only the methods that keep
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

// Padding makes the zip as long as its longest part, with value standing in for the missing
// items. value is a JSON value, as for Literal. Call it at most once.
func (z *ZipRef) Padding(value any) *ZipRef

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

type Client interface {
    // ...

    // SetRenderedMapIndex labels this instance in the UI, as map_index_template does for a
    // Python task.
    SetRenderedMapIndex(ctx context.Context, label string) error
}
```

## Implementation notes

Every task of a Go Dag is written with `is_stub: true`, since the Go runtime runs it, so a mapped one
is what ADR-0016 calls a mapped stub task. What it writes matches what `serialize_mapped_operator`
writes for a decorated Python task, so core reads one shape. It is also the shape the TypeScript
SDK's ADR-0004 specifies for its own mapped tasks, which that SDK does not write yet:

- `_is_mapped: true`, with the task's settings under `partial_kwargs` instead of at the top level,
  and `_expand_input_attr: "op_kwargs_expand_input"` and `_disallow_kwargs_override: false`, as
  `expand()` writes them. Core reads both without a default.
- The expand input under `op_kwargs_expand_input`, as `dict-of-lists`, one key per `Expand`, named
  after its parameter: `arg1` for the second parameter after the `Context`. A `*TaskRef` is an
  `xcomref` and a literal is its items, in Python's `{__type, __var}` encoding (ADR-0016, decision
  2), every dict inside an item included: core reads `op_kwargs_expand_input` with
  `BaseSerialization.deserialize`, which fails on a bare dict. This differs from `_arg_bindings`,
  whose literals `serializeArgBindings` writes bare.
- Every other input under `partial_kwargs.op_kwargs`, under the same `argN` names and in the same
  encoding, since Python serializes every `partial_kwargs` value. A `*TaskRef` there
  is an `xcomref` too. A mapped one, as `report` takes `sizes` above, reaches the handler as a
  `sequence` binding: Python's resolution of a mapped upstream's whole output gives a lazy sequence,
  which ADR-0016 (*What the sidecar resolves*) returns as a `sequence` binding.
- `_arg_bindings` with one `param` entry per parameter after the `Context`, in declaration order,
  named `arg0`, `arg1`, …. Order is all a Go runtime binds by, so it is the order of the function's
  parameters. No entry carries `default`, since a Go function declares none. No entry carries
  `value_schema` either, as the Go serializer writes none today; the runtime decodes into the
  parameter's own type.
- Each `Map` callable as its `runtime.FuncForPC` name, and a `Padding` value as `fillvalue`.

`Literal` copies a value through `encoding/json` into a `map[string]any`, and the frame encoder
writes a Go map in Go's random order today. So the frame encoder sorts map keys
(`SetSortMapKeys`), which keeps decision 4's one order in every Dag the runtime sends.

An unmapped task that reduces a mapped one writes a `sequence` entry for that parameter, with the
producer's `task_id`, beside its ordinary `literal` and `xcom` entries. `serializeArgBindings` writes
only those two kinds today. A `sequence` entry needs the Execution API version that ADR-0016 adds,
like every other part of mapping.

At run time, a task with a map index of 0 or more follows ADR-0016's *Runtime steps*, including its
rule that a binding kind or field the runtime does not know fails the task before the handler runs,
without retry. Today, an argument the runtime cannot convert fails the task with a retry.
It takes its arguments from the bindings resolution returns, not from its own `Inputs`. Its own
`Inputs` supply only the `Map` callables: for a binding with `apply_map`, the runtime finds the source
that fills that binding's `argN` parameter and applies its callables in order. It then binds the
values by position, as `binding.AnalyzePositional` binds a Dag definition's task today.

`pkg/binding` changes in four places:

- `classifyParam` rejects an interface with methods today. It accepts `airflow.XComSequence`, which ADR 9
  needs too. `pkg/binding` cannot import package `airflow`, so `airflow` registers the type and the
  constructor that builds one from a `sequence` binding, as it registers `NewContext` through
  `binding.RegisterTaskContext` today, and `binding.Arg`, sealed to `XComArg` and `LiteralArg` today,
  gains a sequence kind.
- `collectStructFields` skips an untagged field whose type it cannot decode, so an
  `airflow.XComSequence` field would register and then stay nil. It rejects such a field, tagged or
  not, when the handler registers: a reduce reaches a handler only as a parameter of its own.
- `Analyze`, which binds a stub task handler, treats a lone struct parameter as fields to fill by
  name. It leaves an `Entry` to decode as one value, so a task handler can take an `Entry` too. Only
  an `Entry`: any other lone struct, one with `UnmarshalJSON` included, is still bound by field, so no
  handler that registers today binds differently. `pkg/binding` cannot import package `airflow`, so
  `airflow` registers the test that recognizes an `Entry`, as it registers `XComSequence`.
- A returned `airflow.SkipTask` ends the task with `TaskState` skipped, which the runtime sends today
  only for a task from `airflow.TriggerDagRun`.

The check of decision 4 runs in package `airflow`, which can recognize an `Entry` instantiation by
asserting an unexported interface that `Entry` implements, and read its `V` through it. That
assertion is the test it registers with `pkg/binding`.

ADR-0016, as amended by [#70570](https://github.com/apache/airflow/pull/70570), has the runtime send
`ResolveArgBindings` with its serialized Dag before it binds anything. Apart from decision 4's key
order, which every serialization keeps the same, nothing in this ADR depends on which process
resolves the bindings.

`capabilities.yaml` keeps `mapped-tasks` unsupported in both authoring modes until the serializer and
the runtime above ship, and adds a flag for each part of decision 15 when it is designed.

## Consequences

- **The rejected shapes fail to compile.** `Expandable`, `ListSource` and the method sets of decision 5
  keep a `Map` that is not outermost, a `Zip` inside a `Zip`, a source wrapped in `Expand`, and a
  source used whole out of the language.
- **Everything else fails when the task is added**, with a panic that names the task and the
  parameter:
  - an element that the parameter cannot take, or a producer whose result cannot be expanded;
  - a parameter that cannot hold nil for a mapped producer whose result can be nil;
  - a task whose result type is or holds an `airflow.Entry`;
  - a mapped task passed plainly to a parameter that is not an `airflow.XComSequence`;
  - a `Map` callable of the wrong shape, or whose `T` does not take the element;
  - `Map`, `Zip` or `Concat` over a literal;
  - a `ListSource` over a map, a `Padding` value that is not JSON, `Padding` called twice, and
    `Padding(nil)` with an element type that cannot hold nil;
  - an `Expand` in a decider's or a loop gate's inputs, `TriggerRuleAlways` with an upstream to
    expand over, and an `Expand` over a loop body task from outside its loop.

  Go has no type that says a task is mapped, so none of these is a compile error, as none of ADR 9's
  is. A stub task handler with an `airflow.XComSequence` struct field fails when it registers.
- **A nil result reaches its consumer, where Python's `None` does not.** A Python task that returns
  `None` writes no row, so it gives no downstream instance. A Go function with a result writes a row
  whenever it returns without an error, even for a nil result, so a downstream instance receives null
  and has to handle it.
- **Nothing in Go carries the element type of a reduce.** ADR 9 already says so for a loop:
  `UnmarshalAt` and `UnmarshalSlice` name the type at the read.
- **A struct parameter replaces `ExpandKwargs`, with two differences from Python.** A key that the
  struct does not declare fails the instance, as the binder's strict decode fails any unknown field
  today, and as Python fails an unknown keyword. But a key the object leaves out gives its field the
  zero value, where Python's `expand_kwargs()` fails a missing argument that has no default. And no
  `partial` value can fill one of the struct's fields, so there is no merge with `partial()` and no
  "mapping already partial" error: a value that every instance shares goes into each object, or into
  a parameter of its own.
- **`Literal` returns `Expandable` instead of `Input`.** Every existing call compiles unchanged, since
  an `Expandable` is an `Input`. Only code that names the function's type, such as a
  `func(any) airflow.Input` variable, has to change.
- **`sdk.Client` gains a method.** Code that implements the interface itself, such as a test fake,
  has to add `SetRenderedMapIndex`.
- **Removing `MapIndexTemplate` from `TaskSpec` breaks a Dag that sets it.** It no longer compiles.
  Today that Dag serializes a template nothing renders, so the break surfaces a setting that never
  worked.
- **`SkipTask` is the runtime's first general skip.** Until now only a task from
  `airflow.TriggerDagRun` ended `skipped`.

## Alternatives

- **A `Partial` and an `Expand` call on the task, as Python and the TypeScript SDK spell them.**
  Rejected: `Inputs` fills parameters by position, so a split by keyword would need positions written
  out or names Go does not have. ADR-0016 has an SDK that binds by position mark expanded arguments in
  place, under a marker shared with every other such SDK.
- **A `dag.MappedTask` method that returns a `*MappedTaskRef`.** Rejected: `Inputs` takes the `Input`
  interface, which both types would implement, so a second type would catch nothing more when the code
  compiles, and every check would still run when the task is added. It would also give a Dag two ways
  to add a task. ADR 9 keeps a loop body task a `*TaskRef` for the same reason.
- **`Expand` taking any `Input`, leaving `Literal`'s return type alone.** Rejected: every source has to
  be an `Input` to go into `Inputs`, so `Expand(x.Map(f))` and `Expand(a.Zip(b))` would compile, and the
  shapes ADR-0016 rejects would fail only when the task is added.
- **Generic sources, such as `airflow.Expand[T]` and `Map[T, U]`.** Rejected: a `Map` method cannot
  take type parameters, and a `*TaskRef` knows its result type only at run time, so a type parameter
  on `Expand` could not be inferred from one.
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
  It would make decision 5's literal rule a compile error. Rejected: ADR-0016 has every SDK that
  binds by position mark an expanded argument under one shared name, and Go has no overloading to
  give `Expand` two return types.
- **An `ExpandKwargs` over a struct parameter, written as ADR-0016's `kwargs` entry.** Rejected by
  decision 8: a Go function has no defaults for the entry to let through, and decoding into a struct
  parameter already spreads each object into its fields.
- **A `Map` callable of shape `func(T) U`.** Rejected: it would have no way to skip or fail its
  instance except a panic.
- **Negative offsets on `XComSequence`.** Rejected: no Go indexing takes one, and the TypeScript
  SDK takes them only because JavaScript's `Array.prototype.at` does.
- **Deprecating `MapIndexTemplate` before removing it.** Rejected: nothing has ever rendered it, so a
  warning period would only keep a setting that does nothing.
