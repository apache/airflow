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

[`airflow-core/adr/lang-sdk/0018`](../../airflow-core/adr/lang-sdk/0018-task-execution-context-across-lang-sdks.md)
has a Dag definition serialize its params and has the server resolve them for each task. Go Dag
serialization writes `"params": []` today, and the generated `DagSpec` leaves params out because a
param carries a schema of its own.

## Decision

1. `airflow.DagSpec.Params` and `airflow.TaskSpec.Params` take an `airflow.Params`, a map from name
   to `airflow.ParamSpec{Default, Description, Schema}`. `Schema` holds JSON Schema keys, as in
   Python's `Param`. These two fields are written by hand; the rest of the spec stays generated.
2. A task reads the resolved values from `ctx.TaskInstance().Params`, a `map[string]any`, or
   decodes them with `TaskInstance.UnmarshalParams(&target)`, the same way `DagRun.UnmarshalConf`
   decodes conf. This also works in a stub TaskHandler, whose params come from the Python Dag.
3. Only the server validates params.

## Example

```go
dag := airflow.Dag("report", airflow.DagSpec{
    Params: airflow.Params{
        "region": {Default: "us", Schema: airflow.Schema{"enum": []string{"us", "eu"}}},
        "days":   {Default: 7, Description: "Days to report", Schema: airflow.Schema{"type": "integer", "minimum": 1}},
    },
})

func Report(ctx airflow.Context) error {
    var p struct {
        Region string `json:"region"`
        Days   int    `json:"days"`
    }
    return ctx.TaskInstance().UnmarshalParams(&p)
}
```

## Consequences

The serializer writes params in Python's `[name, { __class, default, description, schema, source }]`
shape, so the trigger form and `conf` validation work without server changes.
