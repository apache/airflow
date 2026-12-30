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

1. An operator implements `Operator<R>`. `execute` is abstract. `preExecute` and `postExecute` are default methods
   that do nothing. An operator with an `onKill` implements `StoppableOperator<R>`, as a task with one implements
   `StoppableTask`. An operator without a result implements `Operator<Void>`, and pushes no `return_value`. The runner
   reads this from the return type of the class's `execute` method.
2. Arguments are `@Param` fields, filled before `preExecute`. `@Param(templated = true)` marks a template field.
3. `onKill` keeps the `StoppableTask` contract. `Context.isCancelled` returns true first, then `onKill` runs once
   on its own thread, while `execute` may still run. The runner waits for it before it reports the final state, as it
   does today. The runner catches SIGTERM only for a `StoppableOperator`. A `StoppableTask`, and a `@Airflow.Task` or
   `@Airflow.TaskHandler` method with an `@Airflow.OnKill` method, are wrapped in one (decision 7). The JVM of any
   other task still exits on SIGTERM, and `Context.isCancelled` throws for it.
4. Scheduling arguments are set where the task is added: `@Airflow.Task(retries = 2)` in the annotation style,
   `.config("retries", 2)` in the interface style.
5. In the annotation style, a `@Airflow.Task` method that returns `OperatorTask<R>` adds a provider operator
   task. It runs when the Dag is built, as a method that returns `TriggerDagRun` does.
6. Methods take the `Context` and `Client` that `Task.execute` takes. A class implements `Operator` or `Task`, never
   both, because the two `execute` methods differ only in their return type.
7. `TaskOperator` runs every normal task and is an `Operator<Object>`. `TaskOperator.wrap` picks the adapter once,
   when it wraps the task, so the runner never checks the task's type. A `StoppableTask` becomes a
   `StoppableTaskOperator`, and any other task a plain `TaskOperator`.
8. For a `@Airflow.Task` or `@Airflow.TaskHandler` method that returns a value, the processor generates a `ValueTask`
   whose `call` returns it. The runner pushes that value as `return_value`, null included, so the generated code no
   longer calls `client.setXCom`. A `void` method and a hand-written `Task` have no result, so nothing is pushed. A
   hand-written `Task` can still call `client.setXCom`.

## Signature

```java
package org.apache.airflow.sdk.provider;

public interface Operator<R> {
  R execute(Context context, Client client) throws Exception;

  default void preExecute(Context context, Client client) throws Exception {}

  default void postExecute(Context context, Client client, R result) throws Exception {}
}

public interface StoppableOperator<R> extends Operator<R> {
  void onKill(Context context, Client client) throws Exception;
}

@Retention(RetentionPolicy.RUNTIME) @Target(ElementType.TYPE)
public @interface ProviderOperator {
  String module();
  String name();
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

// Generated for an @Airflow.Task or @Airflow.TaskHandler method that returns a value, which call returns.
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

import org.apache.airflow.sdk.Client;
import org.apache.airflow.sdk.Context;
import org.apache.airflow.sdk.StoppableTask;
import org.apache.airflow.sdk.Task;
import org.apache.airflow.sdk.internal.ValueTask;
import org.apache.airflow.sdk.provider.Operator;
import org.apache.airflow.sdk.provider.StoppableOperator;

// Runs a normal task as an Operator.
class TaskOperator implements Operator<Object> {
  // What execute returns for a task without a result. The runner does not push it.
  static final Object NO_RESULT = new Object();

  interface Body {
    Object run(Context context, Client client) throws Exception;
  }

  private final Body body;

  TaskOperator(Body body) {
    this.body = body;
  }

  static Operator<Object> wrap(Task task) {
    Body body =
        task instanceof ValueTask
            ? ((ValueTask) task)::call
            : (context, client) -> {
              task.execute(context, client);
              return NO_RESULT;
            };
    return task instanceof StoppableTask
        ? new StoppableTaskOperator(body, (StoppableTask) task)
        : new TaskOperator(body);
  }

  @Override
  public Object execute(Context context, Client client) throws Exception {
    return body.run(context, client);
  }
}

final class StoppableTaskOperator extends TaskOperator implements StoppableOperator<Object> {
  private final StoppableTask task;

  StoppableTaskOperator(Body body, StoppableTask task) {
    super(body);
    this.task = task;
  }

  @Override
  public void onKill(Context context, Client client) throws Exception {
    task.onKill(context);
  }
}
```

| Task | Becomes |
|---|---|
| `Task` (interface style) | `TaskOperator`, without a result |
| `StoppableTask` (interface style) | `StoppableTaskOperator`, without a result |
| `@Airflow.Task` or `@Airflow.TaskHandler`, without `@Airflow.OnKill` | the generated `ValueTask`, or `Task` for a `void` method, then `TaskOperator` |
| `@Airflow.Task` or `@Airflow.TaskHandler`, with `@Airflow.OnKill` | the same, also a `StoppableTask`, then `StoppableTaskOperator` |
| `@ProviderOperator` class | the class itself |

`runTask` in `execution/Task.kt` becomes the one runner of the ADR-0027 steps.

## Reference implementations

```java
package org.apache.airflow.providers.example.operators;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import org.apache.airflow.sdk.Client;
import org.apache.airflow.sdk.Context;
import org.apache.airflow.sdk.provider.Param;
import org.apache.airflow.sdk.provider.ProviderOperator;
import org.apache.airflow.sdk.provider.StoppableOperator;

@ProviderOperator(module = "airflow.providers.java.example.operators", name = "BashOperator")
public class Bash implements StoppableOperator<String> {
  @Param(required = true, templated = true)
  public String bashCommand;

  @Param(templated = true)
  public Map<String, String> env = Map.of();

  private volatile Process process;

  @Override
  public String execute(Context context, Client client) throws Exception {
    var builder = new ProcessBuilder("bash", "-c", bashCommand).redirectErrorStream(true);
    if (!env.isEmpty()) {
      builder.environment().clear();
      builder.environment().putAll(env);
    }
    process = builder.start();
    if (context.isCancelled()) {
      process.destroy();
      throw new IllegalStateException("Bash command cancelled");
    }
    String last = "";
    try (var out = new BufferedReader(new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8))) {
      for (String line; (line = out.readLine()) != null; ) last = line;
    }
    int code = process.waitFor();
    if (code != 0) throw new IllegalStateException("Bash command failed with exit code " + code);
    return last;
  }

  @Override
  public void onKill(Context context, Client client) {
    Process running = process;
    if (running != null) running.destroy();
  }
}
```

```java
package org.apache.airflow.providers.example.operators;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import org.apache.airflow.sdk.Client;
import org.apache.airflow.sdk.Context;
import org.apache.airflow.sdk.Connection;
import org.apache.airflow.sdk.provider.Param;
import org.apache.airflow.sdk.provider.ProviderOperator;
import org.apache.airflow.sdk.provider.StoppableOperator;

@ProviderOperator(module = "airflow.providers.java.example.operators", name = "SubmitJobOperator")
public class SubmitJob implements StoppableOperator<String> {
  @Param public String connId = "job_default";

  @Param(required = true, templated = true)
  public String job;

  private final HttpClient http = HttpClient.newHttpClient();
  private String baseUrl;
  private volatile String jobId;

  @Override
  public void preExecute(Context context, Client client) {
    Connection conn = client.getConnection(connId);
    baseUrl = "https://" + conn.host + ":" + conn.port;
  }

  @Override
  public String execute(Context context, Client client) throws Exception {
    var submit = HttpRequest.newBuilder(URI.create(baseUrl + "/jobs"))
        .POST(HttpRequest.BodyPublishers.ofString(job))
        .build();
    var submitted = http.send(submit, HttpResponse.BodyHandlers.ofString());
    if (submitted.statusCode() >= 400) {
      throw new IllegalStateException("Job submit failed with status " + submitted.statusCode());
    }
    jobId = submitted.body();
    // onKill may have run before jobId was stored, so cancel here too.
    if (context.isCancelled()) {
      cancelJob();
      throw new IllegalStateException("Job cancelled");
    }
    var status = HttpRequest.newBuilder(URI.create(baseUrl + "/jobs/" + jobId + "?wait=true")).build();
    var ended = http.send(status, HttpResponse.BodyHandlers.ofString());
    if (ended.statusCode() >= 400) {
      throw new IllegalStateException("Job wait failed with status " + ended.statusCode());
    }
    return ended.body();
  }

  @Override
  public void onKill(Context context, Client client) throws Exception {
    cancelJob();
  }

  private void cancelJob() throws Exception {
    String id = jobId;
    if (id == null) return;
    http.send(HttpRequest.newBuilder(URI.create(baseUrl + "/jobs/" + id)).DELETE().build(),
        HttpResponse.BodyHandlers.discarding());
  }
}
```

The spec generator writes the Dag-side binding, `org.apache.airflow.providers.example.operators.BashOperator`,
with a builder per `@Param`. Both Dag styles use it. `@ProviderOperator.name` is required, and the binding takes it
as its class name, so the implementing class needs another simple name, such as `Bash` for `BashOperator`.

Interface style:

```java
package org.apache.airflow.example;

import org.apache.airflow.providers.example.operators.BashOperator;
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

import org.apache.airflow.providers.example.operators.BashOperator;
import org.apache.airflow.sdk.Airflow;
import org.apache.airflow.sdk.OperatorTask;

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
- `onKill` does not interrupt `execute`. It has to end what `execute` waits on, such as the process or the remote job, or
  `execute` has to check `Context.isCancelled`. Otherwise `execute` runs until the supervisor sends SIGKILL.
- `onKill` can run before `execute` has stored the job ID, so `execute` checks `Context.isCancelled` right after it
  stores the ID and cancels the job itself. The job may be cancelled twice, which has to be harmless.
- Fields shared by `execute` and `onKill` must be safe across threads, as for `StoppableTask`.
