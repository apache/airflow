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


# ADR-0010: Dag Result Java Authoring Interface

## Status

Proposed.

## Context

A Dag result is the set of task return values a Dag run reports. What it means, and how the flag
reaches a running task, are in
[`airflow-core/adr/lang-sdk/0024`](../../airflow-core/adr/lang-sdk/0024-dag-result-across-lang-sdks.md).
This ADR records the Java spelling.

## Decision

1. **`returnsDagResult = true` on `@Airflow.Task` marks a result task.** It is the generated
   attribute for `returns_dag_result`, removed from `excludedTaskKeys`. The interface surface
   writes `.config("returns_dag_result", true)`.
2. **The runtime sets `dag_result` on the task's XCom pushes** when `ti_context.returns_dag_result`
   is true. `Client.setXCom` does not take the flag.

## Example

```java
@Airflow.Dag(id = "java_sales", schedule = "@daily")
public class Sales {
  @Airflow.Task(id = "extract")
  public long extract() {
    return 8L;
  }

  @Airflow.Task(id = "total", returnsDagResult = true)
  public long total(long rows) {
    return rows * 2;
  }

  @Airflow.Deps
  static class Wiring implements SalesDeps {
    void depends() {
      total(extract());
    }
  }
}
```

The `/wait` endpoint then returns `{"total": 16}` as the run's result.

## Consequences

A Python Dag that marks a `@task.stub` with `@result` needs no Java change beyond the runtime.
