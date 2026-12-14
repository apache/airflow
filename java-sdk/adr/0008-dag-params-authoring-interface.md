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

# ADR-0008: Dag Params Java Authoring Interface

## Status

Proposed.

## Context

[`airflow-core/adr/lang-sdk/0018`](../../airflow-core/adr/lang-sdk/0018-task-execution-context-across-lang-sdks.md)
has a Dag definition serialize its params and has the server resolve them for each task. Java Dag
serialization writes empty params today, so a Dag definition has no trigger form or validation.

## Decision

1. `@Airflow.Param` is repeatable on a Dag class and on a task method, with `name`, `defaultValue`,
   `description` and `schema`. Annotation values must be constants, so `defaultValue` and `schema`
   are JSON strings. The builder API takes the same through `DagDef.param(name, Param)` and
   `TaskDef.param(name, Param)`.
2. A task reads the resolved values from `context.ti.params`, a `Map<String, Object>`, or binds them
   with `context.ti.getParams(Class<T>)`, the same way `DagRun.getConf` binds conf. This also works
   in a stub TaskHandler, whose params come from the Python Dag.
3. Only the server validates params.

## Example

```java
@Airflow.Dag(id = "report", schedule = "@daily")
@Airflow.Param(name = "region", defaultValue = "\"us\"", schema = "{\"enum\": [\"us\", \"eu\"]}")
@Airflow.Param(name = "days", defaultValue = "7", schema = "{\"type\": \"integer\", \"minimum\": 1}")
public class Report {
  public record ReportParams(String region, int days) {}

  @Airflow.Task(id = "report")
  public void report(Context context) {
    ReportParams params = context.ti.getParams(ReportParams.class);
  }
}
```

## Consequences

The serializer writes params in Python's `[name, { __class, default, description, schema, source }]`
shape, so the trigger form and `conf` validation work without server changes. The annotation
processor checks that each `defaultValue` and `schema` is valid JSON.
