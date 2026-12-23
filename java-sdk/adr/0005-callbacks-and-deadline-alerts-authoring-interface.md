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

# ADR-0005: Java Authoring Interface for Callbacks and Deadline Alerts

## Status

Proposed.

## Context

The shared contract for callbacks, deadline alerts and listeners is in
[`airflow-core/adr/lang-sdk/0020`](../../airflow-core/adr/lang-sdk/0020-callbacks-deadline-alerts-and-listeners-across-lang-sdks.md).
This ADR records the Java spelling of it on the interface surface (`DagDef`) and on the generated
`@Airflow` annotation surface, beside the existing `@Airflow.OnKill`. Listeners have no Java API.

## Decision

1. **Callbacks are methods on `DagDef` and `TaskRef`.** `DagDef` gets `onSuccessCallback` and
   `onFailureCallback`; `TaskRef` gets `onExecuteCallback`, `onSuccessCallback`,
   `onFailureCallback`, `onRetryCallback` and `onSkippedCallback`. Each call appends, so `Callback`s
   run in the order of the calls, and a `PythonCallback` runs apart (core ADR-0020 decision 1). Each has a `Callback...` overload and a `PythonCallback...`
   overload, since a lambda only converts to a functional interface.
2. **`Callback` is a functional interface** taking a `CallbackContext` and a `Client`, as
   `Task.execute` takes a `Context` and a `Client`. An exception it throws is logged; through
   `execute_callback` it also fails the run (core ADR-0020 decision 5). `CallbackContext` follows
   core ADR-0020's shape, which follows ADR-0018: `ti`, with its nested `dagRun`, is set only for a
   task callback, and the top-level `dagRun` only for a Dag or deadline callback. Each is null
   otherwise, and `ti.dagRun` is null when the request has no run context, as for a task that ended
   in the triggerer. `Client` gets a second internal constructor over a callback scope, for a
   callback that runs through `execute_callback`: `getXCom` takes its Dag and run defaults from the
   startup message's `dag_id` and `run_id`, it serves what the callback supervisor serves (core
   ADR-0020 decision 5), and task-scoped calls such as XCom writes and the task state store throw.
3. **`DagDef.deadline(DeadlineAlert...)` adds deadline alerts.** Built-in references come from
   `org.apache.airflow.sdk.deadline.Deadlines`, and a custom reference is
   `Python.deadlineReferenceRef`. `Callback` extends `Serializable`, so for an alert's SDK callback
   the SDK reads the method that a method reference names from its `SerializedLambda`, such as
   `com.example.Reports.escalate` for `Reports::escalate` (core ADR-0020 decision 10). It rejects at
   registration a lambda, a method reference bound to an object, any other `Callback` without a
   `SerializedLambda`, such as an anonymous class, and a method with an overload, which the name
   cannot tell apart. A nested class is named by its binary name, such as
   `com.example.Reports$Alerts.escalate`. An `@Airflow.Deadline` method is named by its class and
   method. The alert's name is optional.
4. **`Python` adds `callbackRef`, `asyncCallbackRef` and `deadlineReferenceRef`.** `PythonCallback`
   and `PythonAsyncCallback` are final classes, not functional interfaces, so a lambda or method
   reference resolves to the `Callback` overload only. `PythonAsyncCallback` is accepted only by
   `DeadlineAlert`, so the compiler rejects it elsewhere. A call with no arguments does not compile,
   since both overloads match, and it would set nothing. The `executor` argument of `callbackRef` is
   rejected at registration outside a deadline alert.
5. **The annotation surface has one annotation per callback.** `@Airflow.OnSuccessCallback` and
   `@Airflow.OnFailureCallback` on a method of the Dag class are Dag callbacks; with `task` they are
   task callbacks. `@Airflow.OnExecuteCallback`, `@Airflow.OnRetryCallback` and
   `@Airflow.OnSkippedCallback` require `task`. `@Airflow.Deadline` marks a method as an alert's
   callback. The method takes the same arguments as `Callback.call`. Methods carrying the same
   annotation run in source order. Python references on the annotation surface are left to a
   follow-up, since an annotation attribute cannot hold a `Map` of kwargs. Custom deadline
   references are left to the same follow-up.
6. **Tasks get no email.** Core ADR-0020 adds no task email, so the serializer keeps omitting
   `email_on_failure` and `email_on_retry`. A failure or retry email is
   `Python.callbackRef("airflow.providers.smtp.notifications.smtp.SmtpNotifier", ...)`.

## Signatures

```java
// org.apache.airflow.sdk
@FunctionalInterface
interface Callback extends java.io.Serializable {
  void call(CallbackContext context, Client client) throws Exception;
}
enum CallbackSource { TASK, DAG, DEADLINE }
final class CallbackContext {
  public final CallbackSource source;
  public final TaskInstance ti;          // task callbacks, otherwise null; ADR-0018's ti with a nested dagRun
  public final DagRun dagRun;            // Dag and deadline callbacks, otherwise null
  public final String error;             // failure and retry callbacks, otherwise null
  public final String reason;            // Dag callbacks, otherwise null
  public final DeadlineInfo deadline;    // deadline callbacks, otherwise null
}
final class DeadlineInfo {
  public final String id;
  public final OffsetDateTime deadlineTime;
}
final class PythonCallback {}            // no public members, built by Python.callbackRef
final class PythonAsyncCallback {}       // no public members, built by Python.asyncCallbackRef
final class DeadlineReference {}         // no public members, built by Deadlines or Python.deadlineReferenceRef

// New DagDef methods
DagDef onSuccessCallback(Callback... callbacks);
DagDef onSuccessCallback(PythonCallback... callbacks);
DagDef onFailureCallback(Callback... callbacks);
DagDef onFailureCallback(PythonCallback... callbacks);
DagDef deadline(DeadlineAlert... alerts);

// New TaskRef methods
TaskRef<T> onExecuteCallback(Callback... callbacks);
TaskRef<T> onExecuteCallback(PythonCallback... callbacks);
TaskRef<T> onSuccessCallback(Callback... callbacks);
TaskRef<T> onSuccessCallback(PythonCallback... callbacks);
TaskRef<T> onFailureCallback(Callback... callbacks);
TaskRef<T> onFailureCallback(PythonCallback... callbacks);
TaskRef<T> onRetryCallback(Callback... callbacks);
TaskRef<T> onRetryCallback(PythonCallback... callbacks);
TaskRef<T> onSkippedCallback(Callback... callbacks);
TaskRef<T> onSkippedCallback(PythonCallback... callbacks);

final class DeadlineAlert {
  DeadlineAlert(DeadlineReference reference, Duration interval, Callback callback);   // a static method reference
  DeadlineAlert(String name, DeadlineReference reference, Duration interval, Callback callback);
  DeadlineAlert(DeadlineReference reference, Duration interval, PythonCallback callback);
  DeadlineAlert(String name, DeadlineReference reference, Duration interval, PythonCallback callback);
  DeadlineAlert(DeadlineReference reference, Duration interval, PythonAsyncCallback callback);
  DeadlineAlert(String name, DeadlineReference reference, Duration interval, PythonAsyncCallback callback);
}

// org.apache.airflow.sdk.deadline.Deadlines
static DeadlineReference dagRunLogicalDate();
static DeadlineReference dagRunQueuedAt();
static DeadlineReference fixedDatetime(OffsetDateTime at);
static DeadlineReference averageRuntime();
static DeadlineReference averageRuntime(int maxRuns);
static DeadlineReference averageRuntime(int maxRuns, int minRuns);

// org.apache.airflow.sdk.python.Python
static PythonCallback callbackRef(String path, Map<String, Object> kwargs);
static PythonCallback callbackRef(String path, Map<String, Object> kwargs, String executor);   // deadline alerts only
static PythonAsyncCallback asyncCallbackRef(String path, Map<String, Object> kwargs);
static PythonAsyncCallback asyncCallbackRef(String path, Map<String, Object> kwargs, String queue);
static DeadlineReference deadlineReferenceRef(String path, Map<String, Object> kwargs);

// org.apache.airflow.sdk.Airflow (annotation surface)
@interface OnSuccessCallback { String task() default ""; }   // "" means a Dag callback
@interface OnFailureCallback { String task() default ""; }
@interface OnExecuteCallback { String task(); }
@interface OnRetryCallback { String task(); }
@interface OnSkippedCallback { String task(); }
enum DeadlineRef { DAG_RUN_LOGICAL_DATE, DAG_RUN_QUEUED_AT, FIXED_DATETIME, AVERAGE_RUNTIME }
@interface Deadline {
  String name() default "";              // optional
  DeadlineRef reference();
  String interval();                     // ISO 8601 duration, such as "PT1H"
  String at() default "";                // FIXED_DATETIME only, with an offset
  int maxRuns() default 0;               // AVERAGE_RUNTIME only; 0 takes Python's default
  int minRuns() default 0;
}
```

## Example

```java
import static org.apache.airflow.sdk.deadline.Deadlines.*;

import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.Map;
import org.apache.airflow.sdk.*;
import org.apache.airflow.sdk.python.Python;

public class Reports {
  static void notifyTeam(CallbackContext context, Client client) {
    var channel = client.getVariable("ops_channel");
    System.out.printf("%s %s succeeded, notifying %s%n", context.dagRun.dagId, context.dagRun.runId, channel);
  }

  static void page(CallbackContext context, Client client) {
    System.err.printf("%s failed: %s%n", context.dagRun.dagId, context.reason);
  }

  static void pageTask(CallbackContext context, Client client) {
    System.err.printf("%s try %d failed: %s%n", context.ti.taskId, context.ti.tryNumber, context.error);
  }

  static void escalate(CallbackContext context, Client client) {
    System.err.printf("%s missed %s%n", context.dagRun.dagId, context.deadline.deadlineTime);
  }

  public static DagDef dag() {
    var dag = new DagDef("daily_report").config("queue", "java")
        .onSuccessCallback(Reports::notifyTeam)
        .onSuccessCallback(Python.callbackRef("my_plugin.alerts.notify", Map.of("channel", "#ops")))
        .onFailureCallback(Reports::page)
        .deadline(
            new DeadlineAlert("sla", dagRunQueuedAt(), Duration.ofHours(1), Reports::escalate),
            new DeadlineAlert(dagRunLogicalDate(), Duration.ofHours(2),
                Python.callbackRef("my_plugin.alerts.page", Map.of(), "CeleryExecutor")),
            new DeadlineAlert(fixedDatetime(OffsetDateTime.parse("2026-12-31T00:00:00+01:00")), Duration.ZERO,
                Python.asyncCallbackRef("my_plugin.alerts.slack", Map.of("channel", "#ops"), "default")),
            new DeadlineAlert("slow", averageRuntime(10, 3), Duration.ofMinutes(10), Reports::escalate),
            new DeadlineAlert("batch",
                Python.deadlineReferenceRef("my_plugin.deadlines.UpstreamBatchLanded", Map.of("batch", "eu")),
                Duration.ofMinutes(30), Reports::escalate));
    // A lambda is fine outside a deadline alert.
    dag.task("load", Load.class)
        .onExecuteCallback((context, client) -> System.out.println("starting try " + context.ti.tryNumber))
        .onFailureCallback(Reports::pageTask)
        .onFailureCallback(Python.callbackRef("airflow.providers.smtp.notifications.smtp.SmtpNotifier",
            Map.of("to", "oncall@example.com")))
        .onRetryCallback(Reports::pageTask)
        .onSkippedCallback((context, client) -> System.out.println(context.ti.taskId + " skipped"));
    return dag;
  }

  public static class Load implements Task {
    @Override
    public void execute(Context context, Client client) { /* ... */ }
  }
}
```

The annotation surface:

```java
@Airflow.Dag(id = "daily_report_annotated", queue = "java")
public class DailyReport {
  @Airflow.Task(id = "load")
  public void load(Client client) { /* ... */ }

  @Airflow.OnSuccessCallback
  public void notifyTeam(CallbackContext context, Client client) { /* ... */ }

  @Airflow.OnFailureCallback
  public void page(CallbackContext context, Client client) { /* ... */ }

  @Airflow.OnFailureCallback(task = "load")
  @Airflow.OnRetryCallback(task = "load")
  public void pageTask(CallbackContext context, Client client) { /* ... */ }

  @Airflow.OnExecuteCallback(task = "load")
  @Airflow.OnSkippedCallback(task = "load")
  public void trace(CallbackContext context, Client client) { /* ... */ }

  @Airflow.Deadline(name = "sla", reference = Airflow.DeadlineRef.DAG_RUN_QUEUED_AT, interval = "PT1H")
  @Airflow.Deadline(name = "new_year", reference = Airflow.DeadlineRef.FIXED_DATETIME, interval = "PT0S",
      at = "2026-12-31T00:00:00+01:00")
  @Airflow.Deadline(name = "slow", reference = Airflow.DeadlineRef.AVERAGE_RUNTIME, interval = "PT10M",
      maxRuns = 10, minRuns = 3)
  public void escalate(CallbackContext context, Client client) { /* ... */ }

  @Airflow.Deps
  static class Wiring implements DailyReportDeps {
    void depends() {
      load();
    }
  }
}
```

## Consequences

- The annotations are `@Repeatable` and target methods, and are added in `GenerateDagDslTask` in
  `sdk/build.gradle.kts`. The processor finds methods by each annotation and by its generated
  container, both listed in `@SupportedAnnotationTypes`, since a repeated annotation appears only as
  its container, and reads them with `getAnnotationsByType`. It rejects a `task` that names no task
  of the Dag and a callback method with other arguments.
- The serializer writes `has_on_*_callback` from these calls and the deadline alerts into
  `deadline`, which it writes as `null` today.
- The runtime handles the callback startup messages of core ADR-0020 beside `StartupDetails`, and
  sends `TaskStarted`, with the task's metadata, as its first message. `TaskState` and `RetryTask`
  carry the failure message in their new `error`.
- `capabilities.yaml` marks `dag-callbacks`, the `dag-definition` entry of `task-callbacks` and
  `listeners`, through Python listeners, as supported. The `stub-task-handler` entry of
  `task-callbacks` stays unsupported. The new
  `deadline-alerts` capability goes into `CAPABILITY_DIMENSIONS` of the compat matrix script with
  its group and tier, and is marked supported for Python references only until ADR-0022 lands.
