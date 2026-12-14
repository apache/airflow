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

Core ADR-0027 defines sensors and reschedule mode. A sensor is an ADR-0026 operator whose `execute` runs the poke
loop. This ADR records the TypeScript spelling.

## Decision

1. **`BaseSensor` is `BaseSensorOperator`.** It extends `BaseOperator` from TS ADR-0012, and its `execute` is the
   SDK's poke loop. An author writes `poke` and the settings, and `defineSensor` adds `execute`.
2. **`defineSensor` is also `@task.sensor`.** A Dag author passes a poke function and gets a `BaseSensor`.
3. **A provider sensor is a provider operator.** Its `defineProviderOperator` definition sets `isSensor: true`
   and spreads a `defineSensor(...)`.
4. **`dag.task` and `TaskHandler` take a `BaseSensor` as well as a function.** The runtime uses the sensor as the
   operator instead of wrapping a function with `operatorOfTask`. There is no sensor-specific handler.
5. **Settings are Python's sensor arguments, camel-cased.** Durations are seconds, like `executionTimeout`.

## Signature

```ts
// @apache-airflow/ts-sdk
import type { BaseOperator } from "@apache-airflow/ts-sdk/provider";

/** `true` or `{ done: true }` ends the sensor; `false` or `{ done: false }` pokes again. */
export type PokeResult<TValue = unknown> = boolean | { readonly done: boolean; readonly value?: TValue };

/** Python's sensor arguments, camel-cased. Durations are seconds. */
export interface SensorSettings {
  readonly pokeInterval?: number;
  readonly timeout?: number;
  readonly mode?: "poke" | "reschedule";
  readonly exponentialBackoff?: boolean;
  readonly maxWait?: number;
  readonly softFail?: boolean;
  readonly neverFail?: boolean;
  readonly silentFail?: boolean;
}

/** BaseSensorOperator: a BaseOperator whose `execute` is the SDK's poke loop. */
export interface BaseSensor<TArgs = void, TValue = unknown> extends BaseOperator<TArgs, TValue | undefined> {
  /** Reads the context with `getContext()` and the client with `getClient()`, as `execute` does. */
  readonly poke: (args: TArgs) => PokeResult<TValue> | Promise<PokeResult<TValue>>;
  readonly settings: SensorSettings;
}

/** What an author writes: `poke`, the settings, and any optional BaseOperator method except `execute`. */
export interface SensorDefinition<TArgs = void, TValue = unknown>
  extends Omit<BaseOperator<TArgs, TValue | undefined>, "execute"> {
  readonly poke: BaseSensor<TArgs, TValue>["poke"];
  readonly settings?: SensorSettings;
}

/** Adds `execute`, the poke loop. */
export function defineSensor<TArgs = void, TValue = unknown>(
  definition: SensorDefinition<TArgs, TValue>,
): BaseSensor<TArgs, TValue>;

// Overloads added to the existing classes
class Dag {
  task<TArgs extends object | void = void, TValue = unknown>(
    taskId: string,
    sensor: BaseSensor<TArgs, TValue>,
    options?: TaskOptions,
  ): TaskFactory<TArgs, TValue | undefined>;
}

class TaskHandler<TArgs = void, TReturn = unknown> {
  constructor(dagId: string, taskId: string, sensor: BaseSensor<TArgs, TReturn>);
}
```

## Example

```ts
import { Bundle, Dag, TaskHandler, defineSensor, getClient } from "@apache-airflow/ts-sdk";
import { defineProviderOperator, type Templated } from "@apache-airflow/ts-sdk/provider";

// @task.sensor
const waitForReport = defineSensor({
  poke: async () => {
    const path = await getClient().getVariableOrThrow("report_path");
    return (await exists(path)) ? { done: true, value: path } : false;
  },
  settings: { mode: "reschedule", pokeInterval: 300, timeout: 6 * 3600 },
});

// Dag definition
const dag = new Dag("reports", { schedule: "@daily" });
const report = dag.task("wait_for_report_file", waitForReport, { retries: 1 })();
dag.task("load", async ({ path }: { path: string | undefined }) => loadReport(path ?? ""))({ path: report });

// Python Dag with a stub task
new Bundle().register(new TaskHandler("reports", "wait_for_report_file", waitForReport));

// A provider sensor
export interface S3KeySensorArgs {
  readonly bucketName: Templated<string>;
  readonly bucketKey: Templated<string>;
}

export const S3KeySensor = defineProviderOperator<S3KeySensorArgs, string | undefined>({
  module: "airflow.providers.ts.amazon.sensors.s3",
  className: "S3KeySensor",
  params: {
    bucketName: { name: "bucket_name", required: true },
    bucketKey: { name: "bucket_key", required: true },
  },
  templateFields: ["bucket_name", "bucket_key"],
  isSensor: true,
  ...defineSensor({
    poke: async ({ bucketName, bucketKey }: { bucketName: string; bucketKey: string }) =>
      (await headObject(bucketName, bucketKey)) ? { done: true, value: bucketKey } : false,
    settings: { mode: "reschedule" },
  }),
});

dag.task("wait_for_key", S3KeySensor({ bucketName: "data", bucketKey: "{{ ds }}/in.csv" }));
```

## Consequences

The runtime gains the poke loop and the `RescheduleTask` outcome. `dag.task` and `TaskHandler` gain one overload
each, so a sensor needs no API of its own to be registered.
