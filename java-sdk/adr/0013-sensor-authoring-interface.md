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

Core ADR-0027 defines sensors and reschedule mode. A sensor is an ADR-0026 operator whose `execute` runs the poke
loop. This ADR records the Java spelling on both surfaces of [ADR-0002](0002-native-dag-interface.md).

## Decision

1. **`BaseSensor<R>` is `BaseSensorOperator`.** It implements `Operator<R>` from Java ADR-0012. Its `execute` is
   the poke loop and is final, so the author writes only `poke`.
2. **`BaseSensor` is also a `Task`.** Its final `execute(Context, Client)` runs the same loop, so the existing
   `dag.task(id, Class)`, `bundle.register(dagId, taskId, Class)` and `TaskOperator` take a sensor class unchanged.
   There is no sensor-specific handler.
3. **On the annotation surface, `@Airflow.Sensor` is its own task annotation.** In a Dag class it takes the place
   of `@Airflow.Task`. It has the same generated task attributes plus the sensor settings, and the method body is
   the poke. The method returns `boolean` or `PokeResult<T>`. The processor generates a `BaseSensor` subclass
   where it would generate a `Task`, so the author never writes `execute`.
4. **A stub sensor is still an `@Airflow.TaskHandler`.** `@Airflow.Sensor` next to it marks the method as the poke
   and holds the settings. Task attributes such as `retries` are rejected there, because a stub task's
   attributes live on the Python stub. Keeping `@Airflow.TaskHandler` as the only way to register a stub task
   means the handler lookup does not change.
5. **On the interface surface, a class extends `BaseSensor`** and overrides `settings()` to change a default.
6. **A provider sensor is a `@ProviderOperator` class that extends `BaseSensor`.** The spec generator marks it a
   sensor and writes its Dag-side binding, as for any provider operator.
7. **Settings are Python's sensor arguments.** Durations are ISO-8601 strings in the annotation, as `retryDelay`
   is, and `Duration` values in `SensorSettings`.

## Signature

```java
package org.apache.airflow.sdk.provider;

/** BaseSensorOperator: an Operator whose execute runs the poke loop. */
public abstract class BaseSensor<R> implements Operator<R>, Task {
  /** What the author writes in place of execute. */
  public abstract PokeResult<R> poke(OperatorContext context) throws Exception;

  /** Override to change a default. */
  public SensorSettings settings();

  /** The poke loop. */
  @Override
  public final R execute(OperatorContext context) throws Exception;

  /** Lets dag.task(id, Class) and bundle.register(dagId, taskId, Class) take a sensor class. */
  @Override
  public final void execute(Context context, Client client) throws Exception;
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

// In Airflow, generated like @Airflow.Task
/** A sensor task: the method is the poke. Next to @Airflow.TaskHandler, only the sensor settings apply. */
@Retention(RetentionPolicy.SOURCE) @Target(ElementType.METHOD)
public @interface Sensor {
  String id() default "";
  int retries() default -1;
  String queue() default "";
  // and the other generated @Airflow.Task attributes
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
  @Airflow.Sensor(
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
  @Airflow.TaskHandler(dag = "reports", task = "wait_for_report_file")
  @Airflow.Sensor(mode = SensorMode.RESCHEDULE, pokeInterval = "PT5M", timeout = "PT6H")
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
    public PokeResult<String> poke(OperatorContext context) {
      var path = (String) context.client.getVariable("report_path");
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

A provider sensor:

```java
@ProviderOperator(module = "airflow.providers.java.amazon.sensors.s3")
public class S3KeySensor extends BaseSensor<String> {
  @Param(required = true, templated = true)
  public String bucketName;

  @Param(required = true, templated = true)
  public String bucketKey;

  @Override
  public PokeResult<String> poke(OperatorContext context) {
    return headObject(bucketName, bucketKey) ? PokeResult.done(bucketKey) : PokeResult.notDone();
  }
}
```

## Consequences

The annotation processor learns `@Airflow.Sensor`, and the runtime gains the poke loop and the `RescheduleTask`
outcome. The SDK creates an interface-style sensor while it reads the Dag, to get `settings()`. Each reschedule
starts a new JVM, so short poke intervals fit poke mode better.
