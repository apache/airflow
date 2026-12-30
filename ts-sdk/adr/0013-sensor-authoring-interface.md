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

Core ADR-0028 defines sensors and reschedule mode. A sensor is an ADR-0027 operator whose `execute` runs the poke
loop. This ADR records the TypeScript spelling.

## Decision

1. **`dag.sensor` is `@task.sensor`.** It takes an optional task ID, a poke function, inputs and options, as
   `dag.task` takes a task function, and returns a `TaskRef`. The poke function takes the same arguments as a task
   function. The options are the task options plus the sensor settings. `TaskGroupRef` gets the same method.
2. **`TaskHandler.sensor` is a stub sensor.** It returns a `TaskHandler`, so a bundle registers it like any other
   handler, and there is no sensor-specific handler.
3. **`BaseSensor` is `BaseSensorOperator`.** It is an abstract class that extends `BaseOperator` from TS ADR-0012.
   Its `execute` is the poke loop. A subclass writes `poke`. `dag.sensor` and `TaskHandler.sensor` build one from
   the poke function.
4. **A provider sensor is a `BaseSensor` subclass declared with `defineProviderOperator`**, with `isSensor: true`
   and its defaults in `sensorDefaults` in its meta. Its task options take the sensor settings too, which override
   those defaults. Sensor settings on a task that is not a sensor fail when the Dag is built.
5. **Settings are Python's sensor arguments, camel-cased.** Durations are seconds, like `executionTimeout`.

## Signature

```ts
// @apache-airflow/ts-sdk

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

export type SensorOptions = TaskOptions & SensorSettings;

/** `TaskArgs` with the options widened to take sensor settings. */
export type SensorArgs<TArgs extends object | void> = [TArgs] extends [void]
  ? [inputs?: undefined, options?: SensorOptions]
  : [inputs: TaskInputs<TArgs>, options?: SensorOptions];

export type PokeFunction<TArgs, TValue> = (args: TArgs) => PokeResult<TValue> | Promise<PokeResult<TValue>>;

/** BaseSensorOperator: a BaseOperator whose `execute` is the SDK's poke loop. */
export abstract class BaseSensor<TArgs = void, TValue = unknown> extends BaseOperator<TArgs, TValue | undefined> {
  /** Reads the context with `getContext()` and the client with `getClient()`, as `execute` does. */
  abstract poke(args: TArgs): PokeResult<TValue> | Promise<PokeResult<TValue>>;
  /** The poke loop. Subclasses do not override it. */
  execute(args: TArgs): Promise<TValue | undefined>;
}

// Added to ProviderOperatorMeta (TS ADR-0011), next to `isSensor`
interface ProviderOperatorMeta<TArgs extends object> {
  /** A provider sensor's defaults, exported in the operator spec. Task options override them. */
  readonly sensorDefaults?: SensorSettings;
}

// Added to the existing classes
class Dag {
  sensor<TArgs extends object | void = void, TValue = unknown>(
    taskId: string,
    poke: PokeFunction<TArgs, TValue>,
    ...args: SensorArgs<NoInfer<TArgs>>
  ): TaskRef<TValue | undefined>;
  /** The ID is the function's name, as for `task`. */
  sensor<TArgs extends object | void = void, TValue = unknown>(
    poke: PokeFunction<TArgs, TValue>,
    ...args: SensorArgs<NoInfer<TArgs>>
  ): TaskRef<TValue | undefined>;
  /** The provider-operator overload of `task` (TS ADR-0011), with options widened to take sensor settings. */
  task<TArgs extends object, TResult>(
    taskId: string,
    operator: ProviderOperator<TArgs, TResult>,
    inputs: OperatorInputs<TArgs>,
    options?: SensorOptions,
  ): TaskRef<TResult>;
}

class TaskHandler<TArgs = void, TReturn = unknown> {
  static sensor<TArgs = void, TValue = unknown>(
    dagId: string,
    taskId: string,
    poke: PokeFunction<TArgs, TValue>,
    settings?: SensorSettings,
  ): TaskHandler<TArgs, TValue | undefined>;
}
```

## Example

```ts
import {
  BaseSensor,
  Bundle,
  Dag,
  TaskHandler,
  defineProviderOperator,
  getClient,
  type PokeResult,
  type SensorSettings,
} from "@apache-airflow/ts-sdk";

async function waitForReport(): Promise<PokeResult<string>> {
  const path = await getClient().getVariableOrThrow("report_path");
  return (await exists(path)) ? { done: true, value: path } : false;
}

const settings: SensorSettings = { mode: "reschedule", pokeInterval: 300, timeout: 6 * 3600 };

// Dag definition
const dag = new Dag("reports", { schedule: "@daily" });
const report = dag.sensor("wait_for_report_file", waitForReport, undefined, { ...settings, retries: 1 });
dag.task("load", async ({ path }: { path: string | undefined }) => loadReport(path ?? ""), { path: report });

// Python Dag with a stub task
new Bundle().register(TaskHandler.sensor("reports", "wait_for_report_file", waitForReport, settings));

// A provider sensor
export interface S3KeySensorArgs {
  readonly bucketName: string;
  readonly bucketKey: string;
}

class S3KeySensorOperator extends BaseSensor<S3KeySensorArgs, string> {
  async poke({ bucketName, bucketKey }: S3KeySensorArgs): Promise<PokeResult<string>> {
    return (await headObject(bucketName, bucketKey)) ? { done: true, value: bucketKey } : false;
  }
}

export const S3KeySensor = defineProviderOperator<S3KeySensorArgs, string | undefined>(
  {
    module: "airflow.providers.ts.amazon.sensors.s3",
    className: "S3KeySensor",
    params: {
      bucketName: { name: "bucket_name", required: true },
      bucketKey: { name: "bucket_key", required: true },
    },
    templateFields: ["bucket_name", "bucket_key"],
    isSensor: true,
    sensorDefaults: { mode: "reschedule" },
  },
  S3KeySensorOperator,
);

dag.task("wait_for_key", S3KeySensor, { bucketName: "data", bucketKey: "{{ ds }}/in.csv" }, { pokeInterval: 120 });
```

## Consequences

The runtime gains the poke loop and the `RescheduleTask` outcome. A function sensor reads like a task function, and
a provider sensor like any provider operator.
