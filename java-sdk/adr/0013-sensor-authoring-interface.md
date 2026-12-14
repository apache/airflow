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

What a sensor is, and how reschedule mode works, are in
[`airflow-core/adr/lang-sdk/0027`](../../airflow-core/adr/lang-sdk/0027-sensors-and-reschedule-mode-across-lang-sdks.md).
This ADR records the Java spelling on both surfaces of [ADR-0002](0002-native-dag-interface.md).

## Decision

1. **`@Airflow.Sensor` marks a poke method** on the annotation surface, where `@Airflow.Task` marks
   a task method. It takes the same injected arguments and data parameters.
2. **A poke method returns `boolean` or `PokeResult<T>`.** `PokeResult.done(value)` pushes `value`
   as `return_value`, and `PokeResult.notDone()` pokes again.
3. **The annotation holds the sensor settings:** `pokeInterval`, `timeout` and `maxWait` as duration
   strings like `retryDelay`, `mode` as `SensorMode.POKE` or `SensorMode.RESCHEDULE`, and
   `exponentialBackoff`, `softFail`, `neverFail` and `silentFail`.
4. **On the interface surface, a class implements `SensorTask`**, whose `poke(Context, Client)`
   returns a `PokeResult<?>`, and `dag.sensor(id, WaitForReport.class)` declares it. Its settings
   go through `config(...)` under Python's names, as `ConditionRef.config` does.
5. **`@Airflow.SensorHandler(dag, task, ...)` is the stub-task form**, next to
   `@Airflow.TaskHandler`, for a Python Dag.
6. **A provider sensor implements ADR-0026's operator interface with `poke` in place of
   `execute`.**

## Example

```java
@Airflow.Sensor(
    id = "wait_for_report_file",
    mode = SensorMode.RESCHEDULE,
    pokeInterval = "PT5M",
    timeout = "PT6H")
public PokeResult<String> waitForReport(Client client) {
  var path = (String) client.getVariable("report_path");
  return Files.exists(Path.of(path)) ? PokeResult.done(path) : PokeResult.notDone();
}

@Airflow.Task(id = "load")
public void load(String path) { /* ... */ }

// In @Airflow.Deps: load(waitForReport());
```

## Consequences

The annotation processor learns `@Airflow.Sensor` and `@Airflow.SensorHandler`, and the runtime
gains the poke loop and the `RescheduleTask` outcome. Each reschedule starts a new JVM, so short
`pokeInterval` values fit poke mode better.
