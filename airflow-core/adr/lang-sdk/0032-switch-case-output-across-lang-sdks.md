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

# ADR-0032: Switch Case Output Across Lang SDKs

## Status

Proposed.

Amends [ADR-0007](0007-taskflow-across-language-boundary.md) with a binding kind, and
[ADR-0008](0008-control-flow-constructs.md), whose switch gains a way to pass on the output of the
case it chose.

## Context

A switch ([ADR-0008](0008-control-flow-constructs.md)) runs a decider that returns one of its cases.
The SDK skips every other case and pushes the chosen case's task_id as the decider's `return_value`.
TypeScript, Go and Java all do this.

A task that runs after the switch and needs the chosen case's output has no input to take it from.
Every binding names one upstream task_id that is fixed when the Dag is built, and here the upstream
is only known once the decider runs. The author has to wire three things by hand:

1. an edge from every case to the task, with `after()`;
2. a trigger rule that runs the task when every other case is skipped, such as
   `none_failed_min_one_success`, because the default `all_success` skips it;
3. inside the task, a read of the decider's XCom to find the chosen case, then a read of that case's
   XCom.

The Go and Java SDKs explain steps 1 and 2 in the documentation of their switch. Step 3 restates
the Dag's structure inside task code, which is what ADR-0007 set out to remove. The TypeScript SDK
feedback (#76370, F-15) asks for this to be a single input.

## Decision

1. **A new binding kind, `case`, names a switch and its cases.** It joins `TaskArgBinding`:

   ```json
   {
     "name": "report",
     "kind": "case",
     "switch_task_id": "pick_cadence",
     "task_ids": ["publish_daily", "publish_weekly"],
     "value_schema": null
   }
   ```

   `task_ids` lists the switch's cases, in the order the author declared them. `value_schema`
   follows each SDK's rule for an `xcom` binding.
2. **The SDK writes the binding, and the Dag processor checks it.** It rejects a Dag where:
   - `switch_task_id` is not a task that skips its downstream tasks (`_can_skip_downstream`);
   - `task_ids` is empty, or names a task that is not downstream of the switch;
   - the consumer is not downstream of every case, or is itself one of the cases;
   - the consumer's trigger rule is neither `none_failed_min_one_success` nor `one_success`, the
     only two rules that run it after one case succeeds and every other case is skipped;
   - a case is mapped, because its output is then many values, not one.

   An `xcom` binding to a case would face the same loop-boundary rules
   ([ADR-0017](0017-task-loops-across-lang-sdks.md)), so a `case` binding faces them too.
3. **`ti_run` forwards the binding unchanged, behind a new Execution API version.** As
   [ADR-0016](0016-mapped-tasks-across-lang-sdks.md) decided, `ti_run` resolves no binding and reads
   no XCom value. A client older than the new version cannot read the kind. So `ti_run` fails the
   task instance through `bindings_need_newer_client`, as it does for a `sequence` binding today,
   and a retry can run on an upgraded worker.
4. **The runtime resolves the binding with two XCom reads.** It reads the `return_value` of
   `switch_task_id`, which holds the task_id of the chosen case, and then that case's
   `return_value`. The task fails before its code runs if:
   - the switch pushed nothing;
   - the switch's value is not one of `task_ids`;
   - the chosen case pushed nothing. The message is the same one an `xcom` binding gives.

   The reads go through the XCom backend in the same way as any other `xcom` read, so a custom
   backend needs no change.
5. **The author passes the switch itself as the task's input, as they pass any upstream task.** As
   an input, a switch stands for the output of the case it chose, in the way a switch expression's
   value is the value of its chosen branch. The decider's own `return_value`, the task_id it chose,
   only drives the skipping and is not something a task can take as an input. Passing the switch:
   - writes the `case` binding;
   - adds an edge from every case to the task;
   - writes `none_failed_min_one_success` when the task sets no trigger rule. A task that sets a
     different rule throws where the Dag is built, before the Dag processor sees it.

   | SDK | Spelling |
   |---|---|
   | TypeScript | `{ report: picked }` in the task's inputs ([`ts-sdk/adr/0016`](../../../ts-sdk/adr/0016-switch-case-output-authoring-interface.md)) |
   | Go | `airflow.Inputs(pick)` ([`go-sdk/adr/0023`](../../../go-sdk/adr/0023-switch-case-output-authoring-interface.md)) |
   | Java | `picked.output()`, passed to a wiring method of an `@Airflow.Deps` class ([`java-sdk/adr/0018`](../../../java-sdk/adr/0018-switch-case-output-authoring-interface.md)) |

   Java uses a method because a data parameter takes an `Arg<T>`, and a switch has no `T` that
   javac could check or infer. Its name is `output()`, the value this decision gives a switch, and
   never `result()`, which means a Dag result ([ADR-0024](0024-dag-result-across-lang-sdks.md)).

```
SDK, where the Dag is built --> _arg_bindings: {kind: "case", switch_task_id, task_ids}
                                edges case -> consumer, trigger rule none_failed_min_one_success
Dag processor               --> checks decision 2
ti_run                      --> forwards the binding (new Execution API version)
runtime                     --> XCom(switch).return_value = "publish_weekly"
                                XCom("publish_weekly").return_value --> the consumer's input
```

## Consequences

- An author passes the chosen case's output as one input. The edges, the trigger rule and the two
  reads come from the binding, so they no longer have to be kept in step by hand.
- ADR-0008 said nothing beyond the cases reaches the Dag JSON. That changes: a consumer's
  `_arg_bindings` now repeats its switch's cases. The switch's own downstream tasks cannot stand in
  for that list, because `before()` can add downstream tasks that are not cases.
- Each runtime implements the kind. A runtime that does not know it already fails the task and names
  the kind, as the TypeScript runtime does for any kind it cannot bind, instead of leaving the input
  empty.
- A switch passed as an input never means its decider's own XCom. No SDK accepted a switch as an
  input before, so no Dag changes meaning.
- Python Dags are unchanged. A Python branch has no case list to write, and `@task.stub` never writes
  the kind.
- A switch still chooses exactly one case and has no default case (ADR-0008), so the binding always
  resolves to one value.

## Alternatives considered

- **`ti_run` rewrites the binding into an `xcom` binding for the chosen case.** This needs no
  runtime change. It is rejected because it breaks ADR-0016's rule that `ti_run` neither resolves a
  binding nor reads an XCom value, and because finding the chosen case would need a query of task
  states per request.
- **The supervisor rewrites the binding before `StartupDetails`.** This also needs no runtime
  change. It is rejected because the Java SDK resolves arguments from its own Dag, not from the
  delivered spec (ADR-0007 G), so Java would need its own resolution anyway, and the two paths could
  disagree.
- **Find the chosen case from task states instead of the switch's XCom.** The switch's XCom is the
  record of the choice that every SDK already writes (ADR-0008 decision 2). Task states would need a
  new runtime request. If only the consumer is cleared, it reads the same XCom again. If the switch
  is cleared, the switch rewrites its XCom and skips again.
- **A method on the switch that returns the input, such as `picked.output()`.** Every other upstream
  task is passed by its reference, so the switch would be the one upstream that needs a call. The
  name is also hard to pick: `result()` already means a Dag result
  ([ADR-0024](0024-dag-result-across-lang-sdks.md)), and Python's `operator.output` is an
  operator's own XCom, which for a switch is the task_id it chose.
