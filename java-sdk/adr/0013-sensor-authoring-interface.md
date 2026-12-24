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

# ADR-0013: Java Sensor Authoring Interface

## Status

Proposed.

## Context

Core ADR-0028 defines sensors and reschedule mode. A sensor is an ADR-0027 operator whose `execute` runs the poke
loop. This ADR records the Java spelling on both surfaces of [ADR-0002](0002-native-dag-interface.md).

## Decision

1. **`@Airflow.Task.Sensor` is `@task.sensor`.** In a Dag class it takes the place of `@Airflow.Task`, with the
   same task attributes plus the sensor settings. The method body is the poke, and it returns `boolean` or
   `PokeResult<T>`. The processor generates a `BaseSensor` subclass where it would generate a `Task`, so the author
   never writes `execute`. The wiring view ([ADR-0002](0002-native-dag-interface.md)) unwraps the return type, so a
   `PokeResult<T>` gives a `TaskRef<T>`. A `boolean` poke gives a `TaskRef<Void>`, since it pushes no XCom, as in
   Python.
2. **`@Airflow.TaskHandler.Sensor` is a stub sensor.** It takes `dag` and `task`, as `@Airflow.TaskHandler` does,
   plus the sensor settings. It has no task attributes such as `retries`, because a stub task's attributes live on
   the Python stub. The generated sensor registers as a task handler, so the handler lookup does not change.
3. **Both are nested annotation classes**, generated with the rest of the `Airflow` class in
   `java-sdk/sdk/build.gradle.kts`. Kotlin allows declarations inside an annotation class, and Java sees them as
   `Airflow.Task.Sensor` and `Airflow.TaskHandler.Sensor`.
4. **`BaseSensor<R>` is `BaseSensorOperator`.** It implements `Operator<R>` from Java ADR-0012. Its `execute` is
   the poke loop and is final, so the author writes only `poke`. On the interface surface, a class extends
   `BaseSensor` and overrides `settings()` to change a default.
5. **`dag.task(id, Class)` and `bundle.register(dagId, taskId, Class)` also take an interface-style sensor.** A
   sensor is not a `Task`, because the two `execute` methods differ only in their return type (Java ADR-0012). Java
   cannot add an overload for it either, because `Class<? extends Task>` and `Class<? extends BaseSensor<?>>` have the
   same erasure. So both methods, and `TaskGroupRef.task`, take a `Class<? extends TaskDefinition>`, a new marker
   interface that `Task` extends and `BaseSensor` implements. The runtime runs the sensor as an operator, so the poke
   value becomes `return_value`.
6. **A provider sensor is a `@ProviderOperator` class that extends `BaseSensor`.** The spec generator marks it a
   sensor and writes its Dag-side binding, as for any provider operator. Its defaults are `sensorDefaults` in the
   annotation, not `settings()`, which the processor cannot run. The processor writes them into the operator spec.
7. **Settings are Python's sensor arguments.** Durations are ISO-8601 strings in the annotations, as `retryDelay`
   is, and `Duration` values in `SensorSettings`.
8. **`config(...)` overrides a sensor's settings.** On a sensor task it takes Python's sensor argument names, with
   `Duration` and `SensorMode` values, such as `config("poke_interval", Duration.ofMinutes(2))`. It wins over
   `sensorDefaults` and `settings()`. On any other task these keys throw, as an unknown key does.

## Signature

```java
package org.apache.airflow.sdk.provider;

/** BaseSensorOperator: an Operator whose execute runs the poke loop. */
public abstract class BaseSensor<R> implements Operator<R>, TaskDefinition {
  /** What the author writes in place of execute. */
  public abstract PokeResult<R> poke(Context context, Client client) throws Exception;

  /** Override to change a default. A provider sensor sets `sensorDefaults` instead. */
  public SensorSettings settings();

  /** The poke loop. */
  @Override
  public final R execute(Context context, Client client) throws Exception;
}
```

```java
package org.apache.airflow.sdk;

/** A class that dag.task and bundle.register take: a Task or a BaseSensor. */
public interface TaskDefinition {}

/** Existing; now extends TaskDefinition. */
public interface Task extends TaskDefinition {
  void execute(Context context, Client client) throws Exception;
}

/** Widened from Class<? extends Task>; TaskGroupRef.task changes the same way. */
public final class DagDef {
  public <T> TaskRef<T> task(String id, Class<? extends TaskDefinition> definition);
}

public final class Bundle {
  public Bundle register(String dagId, String taskId, Class<? extends TaskDefinition> definition);
}
```

```java
package org.apache.airflow.sdk;

/** Python's PokeReturnValue. */
public final class PokeResult<T> {
  public static <T> PokeResult<T> done(T value);
  public static <T> PokeResult<T> notDone();
  public boolean isDone();
  public T value();
}

/** Python's sensor arguments. Every setter returns a copy. */
public final class SensorSettings {
  public static SensorSettings defaults();
  public SensorSettings mode(SensorMode mode);
  public SensorSettings pokeInterval(Duration pokeInterval);
  public SensorSettings timeout(Duration timeout);
  public SensorSettings maxWait(Duration maxWait);
  public SensorSettings exponentialBackoff(boolean on);
  public SensorSettings softFail(boolean on);
  public SensorSettings neverFail(boolean on);
  public SensorSettings silentFail(boolean on);
}

public enum SensorMode { POKE, RESCHEDULE }

// The generated Airflow class, as Java sees it
public final class Airflow {
  public @interface Task {
    String id() default "";
    // and the other generated task attributes

    /** @task.sensor: the method is the poke. */
    @Target(ElementType.METHOD)
    @interface Sensor {
      String id() default "";
      int retries() default -1;
      // and the other generated task attributes
      SensorMode mode() default SensorMode.POKE;
      String pokeInterval() default "PT1M";
      String timeout() default "";
      String maxWait() default "";
      boolean exponentialBackoff() default false;
      boolean softFail() default false;
      boolean neverFail() default false;
      boolean silentFail() default false;
    }
  }

  public @interface TaskHandler {
    String dag();
    String task() default "";

    /** A stub sensor: the method is the poke. */
    @Target(ElementType.METHOD)
    @interface Sensor {
      String dag();
      String task() default "";
      SensorMode mode() default SensorMode.POKE;
      String pokeInterval() default "PT1M";
      String timeout() default "";
      String maxWait() default "";
      boolean exponentialBackoff() default false;
      boolean softFail() default false;
      boolean neverFail() default false;
      boolean silentFail() default false;
    }
  }
}
```

```java
package org.apache.airflow.sdk.provider;

/** The type of the new `SensorDefaults sensorDefaults() default @SensorDefaults;` member of @ProviderOperator. */
public @interface SensorDefaults {
  SensorMode mode() default SensorMode.POKE;
  String pokeInterval() default "PT1M";
  String timeout() default "";
  String maxWait() default "";
  boolean exponentialBackoff() default false;
  boolean softFail() default false;
  boolean neverFail() default false;
  boolean silentFail() default false;
}
```

Method bodies are left out.

## Example

Annotation surface, in a Dag definition and as a stub task handler:

```java
@Airflow.Dag(id = "reports", schedule = "@daily")
public class Reports {
  @Airflow.Task.Sensor(
      id = "wait_for_report_file",
      retries = 1,
      mode = SensorMode.RESCHEDULE,
      pokeInterval = "PT5M",
      timeout = "PT6H")
  public PokeResult<String> waitForReport(Client client) {
    var path = (String) client.getVariable("report_path");
    return Files.exists(Path.of(path)) ? PokeResult.done(path) : PokeResult.notDone();
  }
}

public class ReportHandlers {
  @Airflow.TaskHandler.Sensor(
      dag = "reports",
      task = "wait_for_report_file",
      mode = SensorMode.RESCHEDULE,
      pokeInterval = "PT5M",
      timeout = "PT6H")
  public PokeResult<String> waitForReport(Client client) {
    var path = (String) client.getVariable("report_path");
    return Files.exists(Path.of(path)) ? PokeResult.done(path) : PokeResult.notDone();
  }
}
```

Interface surface:

```java
public class InterfaceReports {
  public static class WaitForReport extends BaseSensor<String> {
    @Override
    public PokeResult<String> poke(Context context, Client client) {
      var path = (String) client.getVariable("report_path");
      return Files.exists(Path.of(path)) ? PokeResult.done(path) : PokeResult.notDone();
    }

    @Override
    public SensorSettings settings() {
      return SensorSettings.defaults()
          .mode(SensorMode.RESCHEDULE)
          .pokeInterval(Duration.ofMinutes(5))
          .timeout(Duration.ofHours(6));
    }
  }

  public static DagDef build() {
    var dag = new DagDef("reports").config("schedule", "@daily");
    dag.task("wait_for_report_file", WaitForReport.class).config("retries", 1);
    return dag;
  }

  public static void registerHandlers(Bundle bundle) {
    bundle.register("reports", "wait_for_report_file", WaitForReport.class);
  }
}
```

A provider sensor. The processor generates the `S3KeySensor` binding, so the class has another name:

```java
@ProviderOperator(
    module = "airflow.providers.java.amazon.sensors.s3",
    name = "S3KeySensor",
    sensorDefaults = @SensorDefaults(mode = SensorMode.RESCHEDULE))
public class S3KeySensorImpl extends BaseSensor<String> {
  @Param(required = true, templated = true)
  public String bucketName;

  @Param(required = true, templated = true)
  public String bucketKey;

  @Override
  public PokeResult<String> poke(Context context, Client client) {
    return headObject(bucketName, bucketKey) ? PokeResult.done(bucketKey) : PokeResult.notDone();
  }
}
```

A Dag adds the binding and overrides a default with `config`:

```java
dag.task("wait_for_key", S3KeySensor.builder().bucketName("data").bucketKey("{{ ds }}/in.csv").build())
    .config("poke_interval", Duration.ofMinutes(2));
```

## Consequences

The annotation processor learns the two nested `Sensor` annotations, and the runtime gains the poke loop and the
`RescheduleTask` outcome. The SDK creates an interface-style sensor while it reads the Dag, to get `settings()`.
Each reschedule starts a new JVM, so short poke intervals fit poke mode better.
