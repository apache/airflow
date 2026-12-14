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

Core ADR-0027 defines sensors and reschedule mode. A sensor is an ADR-0026 operator whose `Execute` runs the poke
loop. This ADR records the Go spelling.

## Decision

1. **`BaseSensor[A, V]` is `BaseSensorOperator`.** It implements `airflow.Operator[A, V]` from Go ADR 18. Its
   `Execute` runs the poke loop over a `Poker`, which the author writes in place of `Execute`.
2. **`Sensor(poke, spec)` is `@task.sensor`.** It returns a `BaseSensor` made from a poke function.
3. **A provider sensor is a provider operator.** `provider.DefineOperator` returns a new `BaseSensor` from its
   constructor, and `provider.Meta` sets `IsSensor`.
4. **`DagRef.Task`, `TaskGroupRef.Task` and `TaskHandler` take a `*BaseSensor` in place of a task function.** The
   runtime uses it as the operator instead of the internal `funcOperator`. There is no sensor-specific handler.
5. **`SensorSpec` holds Python's sensor arguments.** A zero field takes Python's default.

## Signature

```go
package airflow

// SensorMode is Python's mode argument.
type SensorMode string

const (
    SensorModePoke       SensorMode = "poke"
    SensorModeReschedule SensorMode = "reschedule"
)

// SensorSpec holds Python's sensor arguments. A zero field takes Python's default.
type SensorSpec struct {
    PokeInterval       time.Duration
    Timeout            time.Duration
    MaxWait            time.Duration
    Mode               SensorMode
    ExponentialBackoff bool
    SoftFail           bool
    NeverFail          bool
    SilentFail         bool
}

// Poker is what a sensor author writes in place of Execute.
type Poker[A, V any] interface {
    Poke(actx Context, args A) (value V, done bool, err error)
}

// PokeFunc makes a function a Poker.
type PokeFunc[A, V any] func(actx Context, args A) (V, bool, error)

func (f PokeFunc[A, V]) Poke(actx Context, args A) (V, bool, error)

// BaseSensor is BaseSensorOperator: an Operator[A, V] whose Execute runs the poke loop.
type BaseSensor[A, V any] struct {
    Poker Poker[A, V]
    Spec  SensorSpec
}

func (s *BaseSensor[A, V]) Execute(actx Context, args A) (V, error)

// Sensor is @task.sensor: a BaseSensor made from a poke function.
func Sensor[A, V any](poke PokeFunc[A, V], spec SensorSpec) *BaseSensor[A, V]
```

## Example

```go
// @task.sensor
func waitForReport(actx airflow.Context, _ struct{}) (string, bool, error) {
    path, err := actx.Client().GetVariable(actx, "report_path")
    if err != nil {
        return "", false, err
    }
    found, err := exists(actx, path)
    return path, found, err
}

var reportSensor = airflow.Sensor(waitForReport, airflow.SensorSpec{
    Mode:         airflow.SensorModeReschedule,
    PokeInterval: 5 * time.Minute,
    Timeout:      6 * time.Hour,
})

// A provider sensor
type S3KeySensorArgs struct {
    BucketName airflow.Templated[string] `airflow:"bucket_name,required"`
    BucketKey  airflow.Templated[string] `airflow:"bucket_key,required"`
}

type s3KeyPoker struct{}

func (s3KeyPoker) Poke(actx airflow.Context, args S3KeySensorArgs) (string, bool, error) {
    found, err := headObject(actx, args.BucketName.Value(), args.BucketKey.Value())
    return args.BucketKey.Value(), found, err
}

var S3KeySensor = provider.DefineOperator(provider.Meta{
    Module: "airflow.providers.go.amazon.sensors.s3", ClassName: "S3KeySensor", IsSensor: true,
}, func() airflow.Operator[S3KeySensorArgs, string] {
    return &airflow.BaseSensor[S3KeySensorArgs, string]{
        Poker: s3KeyPoker{},
        Spec:  airflow.SensorSpec{Mode: airflow.SensorModeReschedule},
    }
})

// Dag definition
func reportsDag() *airflow.DagRef {
    dag := airflow.Dag("reports", airflow.DagSpec{Schedule: "@daily"})
    dag.Task(reportSensor, airflow.TaskSpec{TaskID: "wait_for_report_file"})
    dag.Task(
        S3KeySensor(S3KeySensorArgs{BucketName: airflow.Of("data"), BucketKey: airflow.Of("{{ ds }}/in.csv")}),
        airflow.TaskSpec{TaskID: "wait_for_key"},
    )
    return dag
}

// Python Dag with a stub task
func registerHandlers(bundle *airflow.BundleRef) {
    bundle.Register(airflow.TaskHandler("reports", "wait_for_report_file", reportSensor))
}
```

## Consequences

The runtime gains the poke loop and the `RescheduleTask` outcome. Each reschedule starts the bundle executable
again, which is cheap for Go. A sensor with no inputs takes `_ struct{}`, as an operator with no arguments does.
