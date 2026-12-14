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

# ADR-0012: Operator Interface, Java

## Status

Proposed.

## Context

The operator interface and its lifecycle are in
[`airflow-core/adr/lang-sdk/0026`](../../airflow-core/adr/lang-sdk/0026-operator-interface-and-lifecycle-across-lang-sdks.md). This ADR records the Java spelling.

## Decision

1. **An operator implements `Operator<R>`.** `execute(OperatorContext)` is abstract. `preExecute(OperatorContext)`,
   `postExecute(OperatorContext, R)` and `onKill(OperatorContext)` are default methods that do nothing.
   Arguments are `@Param` fields, filled before `preExecute`.
2. **`onKill` keeps the `StoppableTask` contract.** The SDK makes `Context.isCancelled` return true, then calls
   `onKill` once on a thread of its own.
3. **A task is wrapped as an operator.** An `@Airflow.Task` method or a `Task` becomes `execute`, and an
   `@Airflow.OnKill` method or a `StoppableTask` becomes `onKill`. Its authoring shape stays as
   [ADR-0002](0002-native-dag-interface.md) defines it.

```java
public final class RunJobOperator implements Operator<String> {
  @Param(required = true, templated = true)
  public String name;

  private volatile String jobId;

  @Override
  public String execute(OperatorContext context) throws Exception {
    jobId = submit(name);
    return waitFor(jobId);
  }

  @Override
  public void onKill(OperatorContext context) {
    if (jobId != null) cancel(jobId);
  }
}
```

## Consequences

- Existing operators keep working, since every new method has a default.
- `onKill` runs while `execute` may still run, so shared fields must be safe across threads, as for
  `StoppableTask`.
