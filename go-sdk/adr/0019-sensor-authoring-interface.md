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

Core ADR-0028 defines sensors and reschedule mode. A sensor is an ADR-0027 operator whose `Execute` runs the poke
loop. This ADR records the Go spelling.

## Decision

1. **`DagRef.Sensor` is `@task.sensor`.** `poke` has the shape of a function given to `DagRef.Task`: a `Context`
   first, then the inputs. It returns `(bool, error)`, or `(V, bool, error)` to push `V` when done. The task ID
   comes from the function name, as for `Task`. `TaskGroupRef.Sensor` is the same.
2. **`SensorSpec` is a `TaskOption`.** It holds Python's sensor arguments as pointers, as `TaskSpec.RetryDelay` is.
   A nil field is unset and takes the sensor's default, so a task can set `Timeout` to 0 or turn a flag off. `Sensor`
   takes it next to `TaskSpec` and `Inputs`. `Task` takes it only for a provider sensor, where it overrides
   `provider.Meta.SensorDefaults`, and panics for any other task.
3. **A stub sensor is `airflow.TaskHandler(dagID, taskID, airflow.Sensor(poke, spec))`.** `TaskHandler` takes the
   `SensorFunc` that `Sensor` returns in place of a task function, so there is no sensor-specific handler.
4. **`BaseSensor[A, V]` is `BaseSensorOperator`.** It implements `airflow.Operator[A, V]` from Go ADR 18, and its
   `Execute` runs the poke loop over a `Poker`. A provider sensor is a `BaseSensor` that `provider.Define`
   returns from its constructor, with `IsSensor` and its defaults in `SensorDefaults` set in `provider.Meta`. The
   operator spec exports the defaults, so the Dag, or a binding in another language, reads them without calling
   the constructor.
5. **`BaseSensor` forwards `PreExecute`, `PostExecute` and `OnKill` to the `Poker`.** The runtime finds them with a
   type assertion on the operator (Go ADR 18), and the operator is the `BaseSensor`, so a method that only the
   `Poker` has would never run. `BaseSensor` implements all three. Each calls the `Poker` when it implements
   `PreExecuter`, `PostExecuter` or `Killer`, and does nothing otherwise.

## Signature

```go
package airflow

// SensorMode is Python's mode argument.
type SensorMode string

const (
    SensorModePoke       SensorMode = "poke"
    SensorModeReschedule SensorMode = "reschedule"
)

// SensorSpec holds Python's sensor arguments. A nil field is unset and takes the sensor's default.
// It is a TaskOption.
type SensorSpec struct {
    PokeInterval       *time.Duration
    Timeout            *time.Duration
    MaxWait            *time.Duration
    Mode               *SensorMode
    ExponentialBackoff *bool
    SoftFail           *bool
    NeverFail          *bool
    SilentFail         *bool
}

// Sensor adds a sensor task. poke returns (bool, error) or (V, bool, error). It panics where Task would.
func (d *DagRef) Sensor(poke any, opts ...TaskOption) *TaskRef

func (g *TaskGroupRef) Sensor(poke any, opts ...TaskOption) *TaskRef

// SensorFunc is a poke function with its settings. TaskHandler takes it in place of a task function.
type SensorFunc struct {
    // contains filtered or unexported fields
}

// Sensor makes poke a stub sensor for TaskHandler. poke has the shape that DagRef.Sensor takes.
func Sensor(poke any, spec SensorSpec) SensorFunc

// Poker is what a provider sensor writes in place of Execute. It may also implement PreExecuter[A],
// PostExecuter[A, V] and Killer (Go ADR 18), which BaseSensor calls.
type Poker[A, V any] interface {
    Poke(actx Context, args A) (value V, done bool, err error)
}

// BaseSensor is BaseSensorOperator: an Operator[A, V] whose Execute runs the poke loop.
type BaseSensor[A, V any] struct {
    Poker Poker[A, V]
}

// Execute runs the poke loop with the task's effective settings.
func (s *BaseSensor[A, V]) Execute(actx Context, args A) (V, error)

// PreExecute, PostExecute and OnKill make BaseSensor a PreExecuter, a PostExecuter and a Killer, which is what
// the runtime looks for. Each calls the Poker when it implements the interface, and does nothing otherwise.
func (s *BaseSensor[A, V]) PreExecute(actx Context, args A) error
func (s *BaseSensor[A, V]) PostExecute(actx Context, args A, result V) error
func (s *BaseSensor[A, V]) OnKill(ctx context.Context)
```

```go
package provider

// Added to Meta (Go ADR 17), next to IsSensor.
type Meta struct {
    // SensorDefaults are a provider sensor's defaults, exported in the operator spec. SensorSpec overrides them.
    SensorDefaults airflow.SensorSpec
}
```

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

func load(actx airflow.Context, path string) error { return loadReport(actx, path) }

func ptr[T any](v T) *T { return &v }

var reportSpec = airflow.SensorSpec{
    Mode:         ptr(airflow.SensorModeReschedule),
    PokeInterval: ptr(5 * time.Minute),
    Timeout:      ptr(6 * time.Hour),
}

// Dag definition
func reportsDag() *airflow.DagRef {
    dag := airflow.Dag("reports", airflow.DagSpec{Schedule: "@daily"})
    report := dag.Sensor(waitForReport, reportSpec, airflow.TaskSpec{TaskID: "wait_for_report_file", Retries: 1})
    dag.Task(load, airflow.Inputs(report))
    dag.Task(
        S3KeySensor(S3KeySensorArgs{BucketName: airflow.Of("data"), BucketKey: airflow.Of("{{ ds }}/in.csv")}),
        airflow.TaskSpec{TaskID: "wait_for_key"},
        airflow.SensorSpec{PokeInterval: ptr(2 * time.Minute)},
    )
    return dag
}

// Python Dag with a stub task
func registerHandlers(bundle *airflow.BundleRef) {
    bundle.Register(airflow.TaskHandler("reports", "wait_for_report_file", airflow.Sensor(waitForReport, reportSpec)))
}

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

var S3KeySensor = provider.Define(provider.Meta{
    Module: "airflow.providers.go.amazon.sensors.s3", ClassName: "S3KeySensor", IsSensor: true,
    SensorDefaults: airflow.SensorSpec{Mode: ptr(airflow.SensorModeReschedule)},
}, func() airflow.Operator[S3KeySensorArgs, string] {
    return &airflow.BaseSensor[S3KeySensorArgs, string]{Poker: s3KeyPoker{}}
})
```

## Consequences

The runtime gains the poke loop and the `RescheduleTask` outcome. Each reschedule starts the bundle executable
again, which is cheap for Go.
