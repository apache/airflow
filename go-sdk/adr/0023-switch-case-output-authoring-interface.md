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

# 23. Switch case output authoring interface

Date: 2026-12-30

## Status

Proposed.

## Context

A task after a `dag.Switch` often needs the output of whichever case ran. The `case` binding that
carries it, the checks the Dag processor runs on it, and how a runtime resolves it are in
[`airflow-core/adr/lang-sdk/0032`](../../airflow-core/adr/lang-sdk/0032-switch-case-output-across-lang-sdks.md).
This ADR records the Go spelling.

Today the documentation of `DagRef.Switch` tells the author to give the joining task a
`TriggerRuleNoneFailedMinOneSuccess` trigger rule and to order it `After` every case. The task then
reads the switch's XCom and the chosen case's XCom through the client.

## Decision

1. **`*SwitchRef` implements `airflow.Input`, and stands for the chosen case's result.** It goes in
   `airflow.Inputs` wherever a `*TaskRef` can, so an author passes a switch as they pass any
   upstream task. The serializer writes it as the `case` binding of ADR-0032 decision 1. The
   decider's own XCom, the task_id it chose, is not something a task can take as an input.
2. **Passing it wires the join.** The task gets an edge from every case. When its `TaskSpec` sets no
   `TriggerRule`, the task gets `TriggerRuleNoneFailedMinOneSuccess`.
3. **The method that adds the task panics** when the task takes a switch and its `TaskSpec` sets a
   `TriggerRule` other than `TriggerRuleNoneFailedMinOneSuccess` or `TriggerRuleOneSuccess`.
4. **`BundleRef.Register` checks types.** It panics unless the result type of every case is
   assignable to the parameter that the switch fills. `checkInputs` checks a `*TaskRef` when
   `Inputs` is called, but a switch is checked at registration, because `Case` can add cases after
   the task that takes the switch is added.
5. **The runtime binds the `case` kind** next to `xcom` and `literal` in `convertArgBindings`
   (`pkg/execution/task_runner.go`), with the two reads of ADR-0032 decision 4. It decodes the
   chosen case's result into the parameter type, as it does for an `xcom` binding.

## Signature

```go
// airflow/inputs.go
func (*SwitchRef) input() {}
```

## Example

```go
type cadences struct{ daily, weekly *airflow.TaskRef }

func (c *cadences) pickCadence(actx airflow.Context) (*airflow.TaskRef, error) {
    cadence, err := actx.Client().GetVariable(actx, "cadence")
    if err != nil {
        return nil, err
    }
    if cadence == "weekly" {
        return c.weekly, nil
    }
    return c.daily, nil
}

func send(_ airflow.Context, report Report) error { return sendEmail(report) }

func newReportsDag() *airflow.DagRef {
    dag := airflow.Dag("go_reports", airflow.DagSpec{Schedule: "@daily"})
    c := &cadences{daily: dag.Task(buildDaily), weekly: dag.Task(buildWeekly)}
    pick := dag.Switch(c.pickCadence).Case(c.daily).Case(c.weekly)
    dag.Task(send, airflow.Inputs(pick))
    return dag
}
```

## Consequences

- The hand-wired join becomes one input, passed like any other upstream task. The paragraph of the
  `DagRef.Switch` documentation on joining after the cases shrinks to a pointer to passing the
  switch in `airflow.Inputs`.
- `Input` stays sealed. `*SwitchRef` joins `*TaskRef` and the literal type as its implementations.
