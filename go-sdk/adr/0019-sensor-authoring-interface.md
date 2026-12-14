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

# 19. Sensor authoring interface

Date: 2026-12-14

## Status

Proposed.

## Context

What a sensor is, and how reschedule mode works, are in
[`airflow-core/adr/lang-sdk/0027`](../../airflow-core/adr/lang-sdk/0027-sensors-and-reschedule-mode-across-lang-sdks.md).
This ADR records the Go spelling.

## Decision

1. **`DagRef.Sensor(poke, opts...)` declares a sensor**, with the same options as `DagRef.Task`
   plus one `SensorSpec`, and returns a `*TaskRef`. `TaskGroupRef` gets the same method.
   `DagRef.Task` panics when it gets a `SensorSpec`.
2. **`poke` is a task function that returns `(bool, error)` or `(T, bool, error)`.** The bool says
   whether the sensor is done, and `T` is pushed as `return_value` only when it is. A non-nil error
   fails the poke.
3. **`SensorSpec` holds the sensor settings:** `PokeInterval`, `Timeout` and `MaxWait` as
   `time.Duration`, `Mode` as `SensorModePoke` or `SensorModeReschedule`, and `ExponentialBackoff`,
   `SoftFail`, `NeverFail` and `SilentFail` as bools. A zero field takes Python's default.
4. **`SensorHandler(dagID, taskID, poke, spec)` is the stub-task form**, next to `TaskHandler`, for
   a Python Dag.
5. **A provider sensor implements ADR-0026's operator interface with `Poke` in place of
   `Execute`**, and `DagRef.Sensor` takes it in place of a function.

## Example

```go
func waitForReport(actx airflow.Context) (string, bool, error) {
    path, err := actx.Client().GetVariable(actx, "report_path")
    if err != nil {
        return "", false, err
    }
    found, err := exists(actx, path)
    return path, found, err
}

dag := airflow.Dag("wait_for_report", airflow.DagSpec{Schedule: "@daily"})
report := dag.Sensor(waitForReport, airflow.SensorSpec{
    Mode:         airflow.SensorModeReschedule,
    PokeInterval: 5 * time.Minute,
    Timeout:      6 * time.Hour,
})
dag.Task(loadReport, airflow.Inputs(report))
```

## Consequences

The runtime gains the poke loop and the `RescheduleTask` outcome. Each reschedule starts the
bundle executable again, which is cheap for Go.
