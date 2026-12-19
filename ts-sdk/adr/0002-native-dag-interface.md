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

# ADR-0002: Native TypeScript Dag — Interface Design

## Status

Accepted. Revised after the review on #72047, again as it was implemented, and again after the
feedback on #76370: `dag.task` now declares and places a task in one call.

## Decision

1. **`dag.task(handler, inputs)` declares a task, places it and returns its reference, and the task
   id is optional.** With no id the task takes the handler's function name (`dag.task(extract)` →
   task `"extract"`); `dag.task(taskId, handler, inputs)` sets it explicitly, which an anonymous
   handler must do. A handler takes one object of named arguments, and the inputs name each one
   (`dag.task(load, { total })`) — the shape Python TaskFlow uses for `load(total=total)`.
2. **The call graph is the task graph.** `tsc` checks every named input against the handler's own
   argument type, and a `TaskRef` exists only once its producing call has returned, so a cycle
   through arguments is unrepresentable rather than rejected by a validator.
3. **A task holds one place in the Dag.** Declaring it is what places it, so no task can be declared
   and left out of the graph.
4. **`before` and `after` draw order-only edges** — the TypeScript pair for `>>` and `<<`, both
   variadic so one call fans out.
5. **The Dag file owns Dag-level and task-level configuration.** `new Dag(dagId, spec)` carries the
   schedule and the rest of `DagSpec`; `dag.task(handler, inputs, spec)` — or
   `dag.task(taskId, handler, inputs, spec)` — carries per-task options such as retries, with
   `undefined` for the inputs of a handler that takes none. Python owns both in the mixed-language case
   ([ADR-0001](0001-mixed-lang-dag-interface.md)), which is the difference between the two modes.
6. **A handler is a plain function of its own data**; `getContext()` and `getClient()` supply the rest.
7. **One registration verb**: `bundle.register(dag)`, the same call that takes task handlers, with
   `await bundle.serve()` starting the runtime ([ADR-0001](0001-mixed-lang-dag-interface.md)).

## Context

A Dag authored with no Python stub file has no `@task.stub` call site to declare its graph, so
TypeScript itself must express everything Python would otherwise own: the schedule and the rest of
the Dag-level configuration, each task's own options, the graph, and the task bodies. This ADR covers only what that
call site looks like for a user. `Dag` here is exclusively the native case; the mixed-language case
registers task handlers instead ([ADR-0001](0001-mixed-lang-dag-interface.md)). Both share the
protocol substrate recorded in
[`airflow-core/adr/lang-sdk/0007`](../../airflow-core/adr/lang-sdk/0007-taskflow-across-language-boundary.md).

## Example

```ts
import { Bundle, Dag, getClient } from "@apache-airflow/ts-sdk";

const dag = new Dag("ts_etl", { schedule: "@daily", catchup: false, tags: ["etl"] });

const extract = async (): Promise<number> => 42;
const transform = async ({ extracted }: { extracted: number }) => extracted * 2;
const load = async ({ transformed }: { transformed: number }) => {
  await getClient().setXCom({ key: "loaded", value: transformed });
};

const extracted = dag.task("extract", extract);
const transformed = dag.task("transform", transform, { extracted });
const loaded = dag.task("load", load, { transformed }, { retries: 2 });

const bundle = new Bundle();
bundle.register(dag);
await bundle.serve();
```

The schedule on the `Dag` and the retries on `load` are the point of a native Dag: nothing outside
this file declares them. A mixed-language handler cannot carry either, because the Python Dag it
belongs to already does.

The task bodies are plain functions, declared apart from the Dag and testable on their own; the
`dag.task` calls lay the Dag out. One statement per task, with each ref named, is the form to write.
Nesting the calls (`dag.task("load", load, { transformed: dag.task("transform", transform, ...) })`)
is legal and equivalent, but it is shorthand for a two-task chain, not the general shape: a Dag of twenty tasks reads as twenty flat
statements, never as a twenty-deep expression.

### Omitting the task id

A native task defaults its id to the handler's function name, so a named handler needs none:

```ts
const extracted = dag.task(async function extract(): Promise<number> {
  return 42;
});
// task id "extract"
```

The id is the handler's `name`, which `airflow-ts-pack` keeps through minification (see
Implementation Notes). A handler with no name, such as a bare anonymous arrow passed inline,
`dag.task(async () => 42)`, has nothing to take an id from and fails when the Dag is declared until
given an explicit id. This default is for native Dags, where both ends of every name are
TypeScript; a mixed-language handler names the Python-owned task explicitly and does not default
from the handler's function name ([ADR-0001](0001-mixed-lang-dag-interface.md), decision 3).

The `TaskSpec` also carries the task id, so it can be set alongside the other task options:

```ts
const extracted = dag.task(async () => 42, undefined, { taskId: "extract", retries: 2 });
```

### Order-only edges: `>>` and `<<`

An edge that carries no data has no key to put in the wiring object, so it is drawn directly between
refs:

```ts
const cleaned = dag.task(cleanup);

cleaned.after(loaded, transformed); // [loaded, transformed] >> cleaned
loaded.before(cleaned); // loaded >> cleaned
```

Both return their own receiver, since a fan-out has no single "next" ref to hand back. Fan-*in* with
data is the inputs object itself — `dag.task(summarize, { north, south })` — so
`[a, b] >> c` has an answer in each direction: named keys when values flow, `after` when only order
does. This matches `Before`/`After` in the Go SDK's native Dag interface, spelled to TypeScript
convention.

### Conditional branching: `if`, `whenTrue` and `whenFalse`

`dag.if(handler)` is TypeScript's spelling of the construct
[`airflow-core/adr/lang-sdk/0008`](../../airflow-core/adr/lang-sdk/0008-control-flow-constructs.md)
names after the host language's control flow:

```ts
async function hasRows({ rows }: { rows: number }): Promise<boolean> {
  return rows > 0;
}

const gate = dag.if("has_rows", hasRows, { rows: validated });
gate.whenTrue(loadIfReady).whenFalse(loadFallback);
```

**The condition is a handler, declared and wired in one call.** That ADR writes
`dag.If(hasRows, airflow.Inputs(validated), airflow.TaskSpec{...})` in Go, and
`dag.if("has_rows", hasRows, { rows: validated }, { ... })` reads the same way: inputs, then an
optional `TaskSpec`. As with `dag.task`, the deciding task takes its id from the first argument, or
from the function's name when it is left out; the spec's `taskId` is the other way to set it, and the
spec carries its other options, such as `queue` and `retries`. The compiler checks that
the handler returns a `boolean`, and that the inputs match its argument.

**A condition is a node.** What `dag.if` returns carries `before` and `after`, and stands at the
other end of an edge as the deciding task, so `notified.after(gate)` reads as Go's `.After(gate)`. It
is also a valid branch of another condition.

**The branches are named `whenTrue` and `whenFalse`, so a condition is not a thenable.** They were
first named `then` and `else`. An object with a callable `then` is a *thenable*: had the condition
`dag.if` returns reached an `await`, the runtime would have handed its `then` a resolve function where
a task reference belongs, which took a guard to report, and `dag.if(...).then(...)` read as promise
code. Naming the branches after the outcome removes both: awaiting a condition hands it back, and a
condition can be returned from an `async` function. As Go's `Then` and `Else` do, both methods are on
the condition and return it, so they can be called in either order. `whenTrue` is required, as Go
requires `Then`: a condition without it is reported when the Dag is read, which `airflow-ts-pack` does
before the bundle is deployed.

**A branch is a real branch to Airflow.** The control edges serialize as ordinary order-only edges
and carry no branch-candidate field, as that ADR's consequences require. The condition task is
serialized with `_can_skip_downstream`, and it writes the `skipmixin_key` XCom alongside the skip, so
clearing a skipped branch re-skips it the way a Python `@task.branch` does rather than running the
side the condition rejected.

A one-sided `if` is a branch with one candidate — it skips `whenTrue` and follows nothing — rather than a
`ShortCircuitOperator`, which would also skip the whole downstream closure and ignore trigger rules.
A guarded task takes no argument for the control edge: a condition's boolean is a signal, not data.

### Multi-way branching: `switch` and `case`

`dag.switch(pickPath)` follows
[`airflow-core/adr/lang-sdk/0008`](../../airflow-core/adr/lang-sdk/0008-control-flow-constructs.md)
decision 2 without divergence: a case **is** the reference the SDK handed back, not a label kept in
step with one. The decider is a handler, declared and wired in one call as `dag.if` declares a condition, as
Go's `dag.Switch(pickPath)` does.

```ts
async function pickPath({ rows }: { rows: number }): Promise<TaskRef> {
  return rows > 1000 ? handleLong : handleShort;
}

dag.switch("pick_path", pickPath, { rows: extracted }).case(handleLong).case(handleShort);
```

A case is a task, never a condition or a branch: what the decider returns is the task it chose to
run.

An earlier draft selected a case by a string label the author writes, on the grounds that a handler's
function name does not survive bundling. That concern does not apply: a `TaskRef` carries the task's
own id, which the SDK fixed when the task was declared and esbuild never touches. Selecting by
reference keeps the compiler checking that a candidate exists, which a label cannot.

The cases chain, as they do in Go. `case` reads the candidate list when the task runs rather than
when it is declared, which is what lets the chain follow the `dag.switch` call.

**No default case**, per decision 3, and **exactly one case is selected**, the limitation that ADR
records for every Lang SDK. A branch with no case at all decides nothing, and is rejected when the
Dag is read.

## Consequences

- One authoring call (`dag.task()`) covers the graph and each task's arguments, and
  `before`/`after` cover edges that carry nothing.
- Handlers are unit-testable as plain functions of their data, with no SDK fixture to construct.
- `DagSpec` and `TaskSpec` carry the fields of Airflow's own serialized-Dag JSON schema, generated
  from it the way `src/generated/supervisor.ts` is, so every field is optional and a misspelled one is
  a compile error. This ADR does not choose those fields; it fixes where an author writes them. `queue`
  is the one hand-written Dag field: the schema has no Dag-level queue, but every task of a native Dag
  runs on the same coordinator, so the queue that routes them there belongs on the Dag.
- `TaskOptions` carries the task's spec and nothing else: the names on the wire are the keys of the
  call itself. With the inputs in their own argument, `inputs` is not an option, so the last argument
  is the spec's own fields.
- A native Dag's tasks serialize as stub tasks (`is_stub`, with `_arg_bindings`), which is how the API
  server resolves each argument per task instance and hands it to a foreign runtime. So the wiring an
  author writes is the same mechanism a `@task.stub` call already uses, rather than a second one.
- `TaskHandlerArgs` is removed from the public API, `DagRegistry` becomes `Bundle`, and
  `serveDags(registry)` becomes `bundle.serve()`, which breaks
  0.1.0-beta1 authors; see [ADR-0001](0001-mixed-lang-dag-interface.md) for the shipped call sites
  that change.

## Alternatives

- **Positional handlers**, `async (rows: number, region: string) => ...`, offered first and then
  dropped: a positional parameter list has no names on the wire unless the SDK reads them out of the
  handler's source, and a single object of named arguments is what a TypeScript library takes
  anyway.
- **Injected `ctx`/`client` arguments**, mimicking the Python signature. Rejected, per the above and
  because feeling native to TypeScript matters more than matching Python's parameter list.
- **A factory, called once to place the task** (`const load = dag.task(fn); load({ total })`), the
  earlier shape of decision 1, mirroring how a TaskFlow function is called. Dropped after the
  feedback on #76370: every task was named three times (handler, factory, reference), the trailing
  `()` that placed a task with no inputs read as running it, and a factory declared but never called
  needed a check of its own when the Dag was read.

## Appendix: Implementation Notes

- **`getClient()` and `getContext()` read from an `AsyncLocalStorage`** (`node:async_hooks`) store
  that the runtime wraps around the handler call, at the single dispatch site in
  `ts-sdk/src/coordinator/runtime.ts`. The store propagates across every `await` and every promise
  created inside that scope by construction. What it does not cover is work that outlives the
  handler: a floating promise still calling `getClient()` after the handler resolved runs after the
  task's success has been reported, which is equally true of a closed-over client today.
- **A handler's parameter type is exactly its own data.** An earlier draft merged `ctx`/`client` into
  the same object, which forced every typed handler to declare `TArgs & TaskHandlerArgs` and left the
  top-level argument namespace open to collisions with an author's own parameter names. Getters close
  both.
- **The spec argument already has its slot.** `dag.task(taskId, handler, inputs, options)` reads the
  options and checks each key against the generated `TaskSpec` fields (`ts-sdk/src/sdk/dag.ts`), so
  task fields land on a path that exists rather than a new one.
- **A `TaskRef` is inert** — a handle for wiring, not a promise. Nothing in a Dag file executes a task
  body.
- **A defaulted task id is read off the handler itself.** The pack step (`ts-sdk/src/cli/pack.ts`)
  minifies and passes esbuild's `keepNames`, so `handler.name` is the author's in a packed bundle as
  much as in one run from source. Rewriting the call at pack time was tried first and dropped: it
  needed a TypeScript parser in the packer to tell a real `.task(` from one inside a string or a
  comment, and it could not see a handler declared in another module. A handler with no name leaves
  nothing to read, which is why an anonymous handler must state its id.
- **`JsonCompatible` finds non-JSON members by key.** Inputs are now checked while `tsc` still
  infers the handler's argument type, and comparing an object literal against a mapped type of
  itself there is exponential, so an object that holds a `Date` or a method is reduced to `never`
  by looking for a member that maps to `never` instead.
- **`withArgNames` and the name folding behind it** ([ADR-0001](0001-mixed-lang-dag-interface.md))
  exist for the mixed-language case and are never needed here: both ends of every name are
  TypeScript, so `tsc` checks the wiring end to end and there is no foreign name to reconcile.
- **`bundle.register(...)` takes any number of Dags and task handlers**, since each carries its own
  ids; the earlier `registerDag`/`registerTaskHandler` split is recorded as a rejected alternative in
  [ADR-0001](0001-mixed-lang-dag-interface.md).
