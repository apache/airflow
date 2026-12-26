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

# 14. Dag params authoring interface

Date: 2026-12-14

## Status

Proposed.

## Context

Under [`airflow-core/adr/lang-sdk/0018`](../../airflow-core/adr/lang-sdk/0018-task-execution-context-across-lang-sdks.md),
a Dag definition serializes its params, and the worker resolves them for each task. The generated
`DagSpec` has no params field.

## Decision

1. `DagSpec.Params` and `TaskSpec.Params` take a `[]airflow.Param`. Each `Param` carries its `Name`.
   A slice keeps the order the trigger form shows, which a map would lose. The `Param` type is
   hand-written, and the two `Params` fields are generated into `spec.gen.go` from overrides in
   `internal/genspec`, like the rest of each spec.
2. `Required: true` marks a param with no default, which the run's conf must supply. Airflow checks the conf
   against the Dag's params only, so a run that leaves out a required param of a task is still created, and the
   worker fails that task before it starts, with "Invalid params". Without it, a nil
   `Value` is a null default. Setting `Required` with a non-nil `Value` panics when the Dag is
   defined, as other invalid specs do.
3. A task reads the resolved values from `actx.TaskInstance().Params`, or decodes them with
   `UnmarshalParams`, the same way `DagRun.UnmarshalConf` decodes conf. Both work in a stub
   TaskHandler too. The SDK does not implement this decision: the worker sends the resolved params to the
   runtime, but the SDK does not pass them to the task. The examples below show the API decided here.

## Signature

```go
// Param is one Dag or task param, as Python's Param holds it.
type Param struct {
    Name string
    // Value is the default. A nil Value is a null default unless Required is set.
    Value any
    // Required means the param has no default, so the run's conf must supply it.
    Required    bool
    Description string
    // Schema holds JSON Schema keys, such as "type", "enum" and "minimum".
    Schema map[string]any
}

// Added to the generated specs.
type DagSpec struct {
    Params []Param
    // ...
}
type TaskSpec struct {
    Params []Param
    // ...
}

// Added to sdk.TaskInstance, which airflow.TaskInstance aliases.
type TaskInstance struct {
    Params map[string]any
    // ...
}

func (t TaskInstance) UnmarshalParams(target any) error
```

## Example

```go
func report(actx airflow.Context) error {
    var p struct {
        Region string `json:"region"`
        Days   int    `json:"days"`
    }
    if err := actx.TaskInstance().UnmarshalParams(&p); err != nil {
        return err
    }
    actx.Logger().InfoContext(actx, "Reporting", "region", p.Region, "days", p.Days)
    return nil
}

func main() {
    dag := airflow.Dag("report", airflow.DagSpec{
        Params: []airflow.Param{
            {Name: "region", Value: "us", Schema: map[string]any{"enum": []string{"us", "eu"}}},
            {Name: "days", Value: 7, Description: "Days to report", Schema: map[string]any{"type": "integer", "minimum": 1}},
            {Name: "owner", Required: true, Schema: map[string]any{"type": "string"}},
        },
    })
    dag.Task(report, airflow.TaskSpec{
        Params: []airflow.Param{{Name: "dry_run", Value: false}},
    })
}
```

## Consequences

The serializer writes params in Python's `[name, { __class, default, description, schema, source }]`
shape, so the trigger form and conf validation work with no server change.
