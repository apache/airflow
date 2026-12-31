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

1. **`@Airflow.Result` on a task method marks a result task**, as `@result` does on a Python `@task`.
   It goes beside the annotation that declares the task: `@Airflow.Task`, `@Airflow.Setup` or
   `@Airflow.Teardown`. The build fails when it stands alone, beside `@Airflow.If`, `@Airflow.Switch` or
   `@Airflow.Until`, on an `@Airflow.TaskHandler` method, whose task a Python Dag marks with `@result`, on
   a method that returns a `TriggerDagRun`, which returns no value, or on a method inside an
   `@Airflow.Loop` class, as Python's `@result` refuses a task in a loop.
2. **The interface style calls `result()` on the task's handle.** `TaskRef` and `TaskDef` have it;
   `ConditionRef` and `SwitchRef` do not, and `result()` on a condition, a switch, the gate a loop's
   `until` returns or a task from `TriggerDagRun` throws `IllegalStateException`. `Bundle.register`
   throws `IllegalArgumentException` for a result task in a loop's body. Only the interface style offers it. In an
   annotation-style wiring class, `result()` throws `IllegalStateException` naming `@Airflow.Result`, so
   an annotation-style Dag has one spelling.
3. **`returns_dag_result` stays in `excludedTaskKeys`**, so it is neither an `@Airflow.Task`
   attribute nor a `config()` key. Each style has one spelling.
4. **The runtime sets `dag_result` on the task's XCom pushes** when `ti_context.returns_dag_result`
   is true. `Client.setXCom` does not take the flag.

## Signature

```java
public final class Airflow {
  /** Marks a task method whose return value is part of the Dag run's result. */
  @Target(ElementType.METHOD)
  public @interface Result {}
}

public class TaskRef<T> extends Arg<T> implements Deps.Flow {
  /**
   * Marks this task's return value as part of the Dag run's result. Interface style only; in an
   * annotation-style wiring class it throws {@link IllegalStateException}.
   */
  public TaskRef<T> result();
}

// TaskDef has the same method, returning itself.
public final class TaskDef {
  public TaskDef result();
}
```

## Example

Annotation style:

```java
@Airflow.Dag(id = "java_sales", schedule = "@daily")
public class Sales {
  @Airflow.Task(id = "extract")
  public long extract() {
    return 8L;
  }

  @Airflow.Result
  @Airflow.Task(id = "total")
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

Interface style:

```java
public static DagDef build() {
  var dag = new DagDef("java_sales").config("schedule", "@daily");
  var extract = dag.task("extract", Extract.class);
  dag.task("total", Total.class).result().after(extract);
  return dag;
}
```

`/wait` then returns `{"state": "success", "results": {"total": 16}}`.

## Consequences

A Python Dag that marks a `@task.stub` with `@result` needs no Java change beyond the runtime.
