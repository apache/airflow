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

# ADR-0013: TypeScript Sensor Authoring Interface

## Status

Proposed.

## Context

What a sensor is, and how reschedule mode works, are in
[`airflow-core/adr/lang-sdk/0027`](../../airflow-core/adr/lang-sdk/0027-sensors-and-reschedule-mode-across-lang-sdks.md). This ADR records the TypeScript spelling.

## Decision

1. **`dag.sensor(taskId, poke, options?)` declares a sensor.** It takes the same arguments as
   `dag.task` and returns the same task factory, so a sensor is wired like any task. Task groups
   get the same method.
2. **`poke` is a handler that returns `boolean` or `{ done: boolean; value?: T }`**, sync or async.
   A `value` returned with `done: true` is pushed as `return_value`.
3. **Sensor settings sit in the task options, camel-cased:** `pokeInterval`, `timeout`, `mode`
   (`"poke"` or `"reschedule"`), `exponentialBackoff`, `maxWait`, `softFail`, `neverFail` and
   `silentFail`. Durations are seconds, like `executionTimeout`.
4. **`new SensorHandler(dagId, taskId, poke, options?)` is the stub-task form**, next to
   `TaskHandler`, for a Python Dag. It takes only the sensor settings; the Python Dag owns the rest.
5. **A provider sensor implements ADR-0026's operator interface with `poke` in place of
   `execute`**, and `dag.sensor` takes it in place of a function.

## Example

```ts
import { Dag, getClient } from "@apache-airflow/ts-sdk";

const dag = new Dag("wait_for_report", { schedule: "@daily" });

const waitForReport = dag.sensor(
  "wait_for_report_file",
  async () => {
    const path = await getClient().getVariableOrThrow("report_path");
    return (await exists(path)) ? { done: true, value: path } : false;
  },
  { mode: "reschedule", pokeInterval: 300, timeout: 6 * 3600 },
);

const load = dag.task("load", async ({ path }: { path: string }) => loadReport(path));
load({ path: waitForReport() });
```

## Consequences

The runtime gains the poke loop and the `RescheduleTask` outcome. `dag.task` is unchanged.
