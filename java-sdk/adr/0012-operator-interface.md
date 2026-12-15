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

Core ADR-0027 defines the operator interface and its lifecycle. This ADR records the Java spelling, for the
annotation style and the interface style of [ADR-0002](0002-native-dag-interface.md). On main, a task is a `Task`
or `StoppableTask`, or a method the annotation processor turns into one, and the generated code pushes a method's
value with `client.setXCom`.

## Decision

1. An operator implements `Operator<R>`. `execute` is abstract. `preExecute`, `postExecute` and `onKill` are
   default methods that do nothing.
2. Arguments are `@Param` fields, filled before `preExecute`. `@Param(templated = true)` marks a template field.
3. `onKill` keeps the `StoppableTask` contract. `Context.isCancelled` returns true first, then `onKill` runs once
   on its own thread, while `execute` may still run.
4. Scheduling arguments are set where the task is added: `@Airflow.Task(retries = 2)` in the annotation style,
   `.config("retries", 2)` in the interface style.
5. In the annotation style, a `@Airflow.Task` method that returns `OperatorTask<R>` adds a provider operator
   task. It runs when the Dag is built, as a method that returns `TriggerDagRun` does.
6. Methods get an `OperatorContext`, which holds the `Context` and `Client` that `Task.execute` gets. They are
   wrapped because `Operator.execute` returns `R` and `Task.execute` returns `void`, so a class such as `BaseSensor`
   (ADR-0013) could not implement both if they took the same parameters.
7. `TaskOperator` runs every normal task and is an `Operator<Object>`. For a `@Airflow.Task` or
   `@Airflow.TaskHandler` method, the processor generates a `ValueTask` whose `call` returns the method's value.
   `execute` returns it and the runner pushes it as `return_value`, so the generated code no longer calls
   `client.setXCom`. A hand-written `Task` returns nothing, so `execute` returns null and no XCom is pushed,
   as Python pushes nothing for `None`. Such a task can still call `client.setXCom`.

## Signature

```java
package org.apache.airflow.sdk.provider;

public interface Operator<R> {
  R execute(OperatorContext context) throws Exception;

  default void preExecute(OperatorContext context) throws Exception {}

  default void postExecute(OperatorContext context) throws Exception {}

  default void onKill(OperatorContext context) throws Exception {}
}

// Kotlin class, as Java sees it
public final class OperatorContext {
  public final Context context;
  public final Client client;
}

@Retention(RetentionPolicy.RUNTIME) @Target(ElementType.TYPE)
public @interface ProviderOperator {
  String module();
  String name() default "";
  String description() default "";
  boolean canSkipDownstream() default false;
}

@Retention(RetentionPolicy.RUNTIME) @Target(ElementType.FIELD)
public @interface Param {
  String name() default "";
  boolean required() default false;
  boolean templated() default false;
  String description() default "";
  String[] choices() default {};
}
```

## Tasks as operators

```java
package org.apache.airflow.sdk.internal;

import org.apache.airflow.sdk.Client;
import org.apache.airflow.sdk.Context;
import org.apache.airflow.sdk.Task;

// Generated for an @Airflow.Task or @Airflow.TaskHandler method. call returns the method's value.
public interface ValueTask extends Task {
  Object call(Context context, Client client) throws Exception;

  @Override
  default void execute(Context context, Client client) throws Exception {
    call(context, client);
  }
}
```

```java
package org.apache.airflow.sdk.execution;

import org.apache.airflow.sdk.StoppableTask;
import org.apache.airflow.sdk.Task;
import org.apache.airflow.sdk.internal.ValueTask;
import org.apache.airflow.sdk.provider.Operator;
import org.apache.airflow.sdk.provider.OperatorContext;

// Runs a normal task as an Operator.
final class TaskOperator implements Operator<Object> {
  private final Task task;

  TaskOperator(Task task) {
    this.task = task;
  }

  @Override
  public Object execute(OperatorContext context) throws Exception {
    if (task instanceof ValueTask) return ((ValueTask) task).call(context.context, context.client);
    task.execute(context.context, context.client);
    return null;
  }

  @Override
  public void onKill(OperatorContext context) throws Exception {
    if (task instanceof StoppableTask) ((StoppableTask) task).onKill(context.context);
  }
}
```

| Task | Becomes |
|---|---|
| `Task` / `StoppableTask` (interface style) | `new TaskOperator(task)`, which returns null |
| `@Airflow.Task`, with `@Airflow.OnKill` (annotation style) | the generated `ValueTask`, also a `StoppableTask`, then `TaskOperator` |
| `@Airflow.TaskHandler` | the generated `ValueTask`, then `TaskOperator` |
| `@ProviderOperator` class | the class itself |

`runTask` in `execution/Task.kt` becomes the one runner of the ADR-0027 steps.

## Reference implementations

```java
package org.apache.airflow.providers.java.example.operators;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import org.apache.airflow.sdk.provider.Operator;
import org.apache.airflow.sdk.provider.OperatorContext;
import org.apache.airflow.sdk.provider.Param;
import org.apache.airflow.sdk.provider.ProviderOperator;

@ProviderOperator(module = "airflow.providers.java.example.operators", name = "BashOperator")
public class Bash implements Operator<String> {
  @Param(required = true, templated = true)
  public String bashCommand;

  @Param(templated = true)
  public Map<String, String> env = Map.of();

  private volatile Process process;

  @Override
  public String execute(OperatorContext context) throws Exception {
    var builder = new ProcessBuilder("bash", "-c", bashCommand).redirectErrorStream(true);
    builder.environment().putAll(env);
    process = builder.start();
    String last = "";
    try (var out = new BufferedReader(new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8))) {
      for (String line; (line = out.readLine()) != null; ) last = line;
    }
    int code = process.waitFor();
    if (code != 0) throw new IllegalStateException("Bash command failed with exit code " + code);
    return last;
  }

  @Override
  public void onKill(OperatorContext context) {
    Process running = process;
    if (running != null) running.destroy();
  }
}
```

```java
package org.apache.airflow.providers.java.example.operators;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import org.apache.airflow.sdk.Connection;
import org.apache.airflow.sdk.provider.Operator;
import org.apache.airflow.sdk.provider.OperatorContext;
import org.apache.airflow.sdk.provider.Param;
import org.apache.airflow.sdk.provider.ProviderOperator;

@ProviderOperator(module = "airflow.providers.java.example.operators", name = "SubmitJobOperator")
public class SubmitJob implements Operator<String> {
  @Param public String connId = "job_default";

  @Param(required = true, templated = true)
  public String job;

  private final HttpClient http = HttpClient.newHttpClient();
  private String baseUrl;
  private volatile String jobId;

  @Override
  public void preExecute(OperatorContext context) {
    Connection conn = context.client.getConnection(connId);
    baseUrl = "https://" + conn.host + ":" + conn.port;
  }

  @Override
  public String execute(OperatorContext context) throws Exception {
    var submit = HttpRequest.newBuilder(URI.create(baseUrl + "/jobs?wait=true"))
        .POST(HttpRequest.BodyPublishers.ofString(job))
        .build();
    String[] idAndState = http.send(submit, HttpResponse.BodyHandlers.ofString()).body().split(" ", 2);
    jobId = idAndState[0];
    return idAndState[1];
  }

  @Override
  public void onKill(OperatorContext context) throws Exception {
    if (jobId == null) return;
    http.send(HttpRequest.newBuilder(URI.create(baseUrl + "/jobs/" + jobId)).DELETE().build(),
        HttpResponse.BodyHandlers.discarding());
  }
}
```

The spec generator writes the Dag-side binding, `org.apache.airflow.providers.java.example.operators.BashOperator`,
with a builder per `@Param`. Both Dag styles use it.

Interface style:

```java
package org.apache.airflow.example;

import org.apache.airflow.providers.java.example.operators.BashOperator;
import org.apache.airflow.sdk.Client;
import org.apache.airflow.sdk.Context;
import org.apache.airflow.sdk.DagDef;
import org.apache.airflow.sdk.StoppableTask;

public class ReferenceInterfaceDag {
  // A StoppableTask runs as an Operator: execute is execute, onKill is onKill.
  public static class Report implements StoppableTask {
    @Override
    public void execute(Context context, Client client) {
      client.setXCom("done");
    }

    @Override
    public void onKill(Context context) {}
  }

  public static DagDef build() {
    var dag = new DagDef("reference_interface").config("queue", "java");
    var hello =
        dag.task("hello", BashOperator.builder().bashCommand("echo {{ run_id }}").build())
            .config("retries", 2);
    dag.task("report", Report.class).after(hello);
    return dag;
  }
}
```

Annotation style:

```java
package org.apache.airflow.example;

import org.apache.airflow.providers.java.example.operators.BashOperator;
import org.apache.airflow.sdk.Airflow;
import org.apache.airflow.sdk.provider.OperatorTask;

@Airflow.Dag(id = "reference_annotation", queue = "java")
public class ReferenceAnnotationDag {
  // Runs when the Dag is built, as a TriggerDagRun task method does, and returns the operator task.
  @Airflow.Task(id = "hello", retries = 2)
  public OperatorTask<String> hello() {
    return BashOperator.builder().bashCommand("echo {{ run_id }}").build();
  }

  // The processor generates a ValueTask and StoppableTask from these two methods. The runner pushes "done".
  @Airflow.Task(id = "report")
  public String report() {
    return "done";
  }

  @Airflow.OnKill(task = "report")
  public void stopReport() {}
}
```

## Consequences

- An operator implements only `execute`, since every other method has a default.
- A task method's value is pushed by the runner. A hand-written `Task` keeps pushing its own XComs.
- Fields shared by `execute` and `onKill` must be safe across threads, as for `StoppableTask`.
