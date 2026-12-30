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

# ADR-0028: Sensors and Reschedule Mode Across Lang SDKs

## Status

Proposed.

## Context

A Python sensor is a `BaseSensorOperator` whose author writes `poke`. The base class runs the loop
in `execute`: it pokes, sleeps or reschedules, applies `timeout` and backoff, and turns failures
into skips when `soft_fail` or `never_fail` is set. `@task.sensor` does the same for a function.

Core already handles reschedule mode. The supervisor protocol has `RescheduleTask`, which moves the
task instance to `up_for_reschedule` until `reschedule_date`, and the run context carries
`task_reschedule_count` and `first_task_reschedule_start_date`. No Lang SDK has a sensor yet.

## Decision

1. **A sensor is an operator (ADR-0027), as `BaseSensorOperator` is a `BaseOperator`.** Each SDK has a base
   sensor whose `execute` runs the poke loop, and the author writes only `poke`. A function sensor, like
   `@task.sensor`, is a base sensor made from a poke function. A provider sensor is a provider operator built
   on the base sensor.
2. **`poke` returns done or not done, and may carry a value when done.** The value is pushed as
   `return_value`, as with `PokeReturnValue`.
3. **Sensor settings keep Python's names, defaults and meaning:** `poke_interval` (60 seconds),
   `timeout`, `mode` (`poke` or `reschedule`), `exponential_backoff`, `max_wait`, `soft_fail`,
   `never_fail` and `silent_fail`. Setting both `soft_fail` and `never_fail` fails when the Dag is
   read. With no `timeout`, the SDK uses `[sensors] default_timeout`, which the coordinator passes
   as `AIRFLOW__SENSORS__DEFAULT_TIMEOUT`, the way it already passes `default_deferrable`. The flags act on a
   failure by where it comes from, as in [Python](https://github.com/apache/airflow/blob/ce43c1301395a8224508aac4335252bcbecb4472/task-sdk/src/airflow/sdk/bases/sensor.py#L206-L243):
   - The sensor's own `timeout`: `soft_fail` skips the task. `never_fail` does not apply, so otherwise the task fails
     without retry.
   - An `execution_timeout` that fires during a poke, or the SDK's fail-fast error from `poke` (ADR-0021): `soft_fail`
     and `never_fail` each skip the task. Without either flag, `execution_timeout` fails the task and retries apply,
     and the fail-fast error fails it without retry. If `execution_timeout` fires while the sensor waits between
     pokes, no flag applies and the task fails.
   - A skip from `poke`, the SDK's form of `AirflowSkipException` (Go's `airflow.SkipTask`), skips the task
     whatever the flags. `silent_fail` does not catch it.
   - Any other error from `poke`: `silent_fail` is checked first, so the sensor logs the error and pokes again, even
     when `never_fail` is set. Without `silent_fail`, `never_fail` skips the task. With `soft_fail` or no
     flag, the task fails and retries apply.

   TypeScript and Go stop a task at `execution_timeout` themselves (ADR-0021), so their poke loops see it during a
   poke. The Java runtime does not stop a task at `execution_timeout` yet, so a Java sensor skips on it only after
   that changes.
4. **In reschedule mode, a poke that is not done ends the run.** The runtime sends `RescheduleTask`
   with the next poke time and exits, and the scheduler runs the task again after that time. Each
   run is a new process, so a sensor keeps nothing in memory between pokes.
5. **In reschedule mode, `timeout` counts from the first run of each try.** When `task_reschedule_count` is above
   zero, the start is `first_task_reschedule_start_date`, or `GetTaskRescheduleStartDate` when the run context
   lacks it, as in [Python](https://github.com/apache/airflow/blob/ce43c1301395a8224508aac4335252bcbecb4472/task-sdk/src/airflow/sdk/bases/sensor.py#L186-L200). Both cover only the current try, so a retry
   starts the clock again in either mode, as in the Python runtime on `main`. The user docs say a retry does not
   reset `timeout`; that gap is in core and out of scope here. A timeout fails the task without retry, or skips it
   with `soft_fail`.
   `execution_timeout` still bounds each run. Only the runtime reads `task_reschedule_count`. Unlike Python's
   context, the task context does not expose it to authors.
6. **Backoff follows Python's formula**, capped by `max_wait` and by the time left before `timeout`.
   In reschedule mode the poke count comes from the elapsed time, as in Python. The jitter does not
   have to match Python's.
7. **A sensor goes wherever a task goes, with Python's spelling.** A Dag definition adds a function sensor with
   `dag.sensor` in TypeScript, `dag.Sensor` in Go and `@Airflow.Task.Sensor` in Java, as Python does with
   `@task.sensor`. A stub sensor is still a TaskHandler: `TaskHandler.sensor`, `airflow.TaskHandler` given
   `airflow.Sensor`, and `@Airflow.TaskHandler.Sensor`. There is no separate sensor handler. A Dag definition
   writes `_is_sensor: true` and `reschedule` on the task, as Python does. A Python stub task needs no flag: the
   scheduler checks `reschedule_date` for every task instance in `up_for_reschedule`, and reads `reschedule` only
   to skip that check for a task in no state.
8. **A provider sensor declares its defaults in its provider meta.** The meta carries `sensorDefaults`
   (`mode`, `poke_interval`, ...), and the operator spec exports them, so a Dag, or a binding in another
   language, reads the default `mode` there without loading the sensor. A task's options override them with
   fields that can be unset. The effective value is Python's default, then `sensorDefaults`, then the task's
   options. The Dag resolves every setting when it is built and serializes each one as a task field under its
   Python name, as it does `retries`. `TIRunContext.provider_operator` (ADR-0025) carries them with the task's
   BaseOperator arguments, and the runtime gives them to the sensor; a Python one passes them to the constructor.
   `BaseSensorOperator.SENSOR_ARGS` names them. Python sensors still serialize only `reschedule` and `_is_sensor`.
   A `useOperator` task cannot read a sensor's defaults, so it serializes only the settings it is given, and
   writes `_is_sensor` and `reschedule` only when `mode` is set.

Deferrable sensors are out of scope (ADR-0029).

## Consequences

Each SDK runtime gets the poke loop, and the coordinator passes one more config value. The
scheduler and the Execution API do not change. Python's `BaseSensorOperator` gains only `SENSOR_ARGS`.
A reschedule-mode sensor starts a new runtime process for every poke, which costs more for the JVM than
for Go, so short `poke_interval` values fit poke mode better. The TypeScript and Go runtimes change so that a sensor with `soft_fail` or `never_fail` ends
skipped when `execution_timeout` fires during a poke. Today they fail a timed-out task whatever it returns.
