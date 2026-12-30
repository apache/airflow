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

Under [`airflow-core/adr/lang-sdk/0018`](../../airflow-core/adr/lang-sdk/0018-task-execution-context-across-lang-sdks.md),
a Dag definition serializes its params, and the worker resolves them for each task. Java Dag
serialization writes empty params today, so a Dag definition gets no trigger form and no validation.

## Decision

1. `Param` is an immutable value: `Param.of(value)` or `Param.required()`, then `.description(...)` and
   `.schema(Map<String, Object>)`. The schema is an ordinary `Map`, not a JSON string. `Param.required()` has no
   default, so a run fails validation unless its conf sets the param, as a Python `Param` with no default does.
   Airflow checks the conf against the Dag's params when it creates a run, and the worker fails a task before it
   starts when the conf leaves out a required param of that task.
2. Interface style: `DagDef.param(name, Param)` and `TaskRef.param(name, Param)`.
3. Annotation style: attribute values have to be compile-time constants, so a `Map` can't go in
   one. Instead, `@Airflow.Params` marks a static method that returns `Map<String, Param>`, and the
   generated builder calls that method. Without `task`, the method gives the Dag's params. With
   `task = "<task id>"`, it gives that task's own params, which override the Dag's for that task.
   The trigger form lists params in the map's iteration order, and the Dag's version hash depends on that
   order. A `LinkedHashMap` or `SortedMap` keeps its order. Any other map is sorted by name, including a wrapper
   such as `Collections.unmodifiableMap(linked)`. The iteration order of a map such as `Map.of` can change from
   one JVM run to the next, and a Dag could otherwise get a new version on every parse. Sorting, rather than
   rejecting the map, never fails a Dag that would otherwise work. Use a `LinkedHashMap` to choose the order.
4. A task reads `context.ti.params` as a `Map<String, Object>`, or binds it with
   `context.ti.getParams(Class<T>)`, the same way `DagRun.getConf` binds conf. Both work in a stub
   TaskHandler too. The SDK does not implement this decision: the worker sends the resolved params to the
   runtime, but the SDK does not hand them to the task, so a task cannot read its params. The examples below
   show the API decided here.
5. A param name is not empty, as in the Go and TypeScript SDKs, although Python allows one. `DagDef.param`,
   `TaskRef.param` and the `@Airflow.Params` path reject one with an `IllegalArgumentException`. A blank name is
   accepted, as in Python.
6. A Dag with a schedule cannot have a required param, as in Python: the scheduler creates runs without a conf,
   so every scheduled run would fail validation. Serializing such a Dag fails, and the Dag shows as an import
   error. Python also rejects, when the Dag has a schedule, a default that does not match its schema. The SDK
   does not, because it has no JSON Schema validator. Airflow checks the Dag's params when it creates a run: the
   scheduler logs "Failed creating DagRun" and creates none, and a manual trigger without a valid value is
   refused with a 400.

## Signature

```java
public final class Param {
  public static Param of(Object value);
  public static Param required();
  public Param description(String description);
  public Param schema(Map<String, Object> schema);
}

public final class DagDef {
  public DagDef param(String name, Param param);
}

public final class TaskRef<T> {
  public TaskRef<T> param(String name, Param param);
}

public final class Airflow {
  @Target(ElementType.METHOD)
  public @interface Params {
    String task() default "";
  }
}

public final class TaskInstance {
  public final Map<String, Object> params;
  public <T> T getParams(Class<T> type);
}
```

## Example

Annotation style:

```java
@Airflow.Dag(id = "report")
public class Report {
  public static class ReportParams {
    public String region;
    public int days;
    public String owner;
    public boolean dryRun;
  }

  @Airflow.Params
  static Map<String, Param> params() {
    var params = new LinkedHashMap<String, Param>();
    params.put("region", Param.of("us").schema(Map.of("enum", List.of("us", "eu"))));
    params.put("days", Param.of(7).description("Days to report").schema(Map.of("type", "integer", "minimum", 1)));
    params.put("owner", Param.required().schema(Map.of("type", "string")));
    return params;
  }

  @Airflow.Params(task = "report")
  static Map<String, Param> reportParams() {
    // One entry, so the order is fixed. Use a LinkedHashMap for two or more.
    return Map.of("dry_run", Param.of(false));
  }

  @Airflow.Task(id = "report")
  public void report(Context context) {
    ReportParams params = context.ti.getParams(ReportParams.class);
  }
}
```

Interface style:

```java
public class ReportInterface {
  public static class ReportParams {
    public String region;
    public int days;
    public String owner;
    public boolean dryRun;
  }

  public static class Report implements Task {
    @Override
    public void execute(Context context, Client client) {
      ReportParams params = context.ti.getParams(ReportParams.class);
    }
  }

  public static DagDef build() {
    var dag =
        new DagDef("report")
            .param("region", Param.of("us").schema(Map.of("enum", List.of("us", "eu"))))
            .param("days", Param.of(7).description("Days to report").schema(Map.of("type", "integer", "minimum", 1)))
            .param("owner", Param.required().schema(Map.of("type", "string")));
    dag.task("report", Report.class).param("dry_run", Param.of(false));
    return dag;
  }
}
```

## Consequences

The serializer writes params in Python's `[name, { __class, default, description, schema, source }]`
shape, so the trigger form and conf validation work with no server change. `Param.of` takes JSON
values only (String, Number, Boolean, List, Map or null), and the builder checks this when the Dag
is built.
