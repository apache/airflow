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

# 17. Providers and hooks interface

Date: 2026-12-14

## Status

Proposed. It records the Go spelling of core ADR-0026.

## Context

Go cannot load code at run time. A Dag definition's executable links the providers it imports. A task of a Python
Dag runs a provider through the provider's own executable in `go_providers_path`.

## Decision

1. `airflow.Hook` is a struct to embed. It lives in package `airflow`, because `Connection` takes an
   `airflow.Context`. Every hook implements `airflow.ConnHook[C]`, whose `Conn` returns the library client, as
   `getConn()` does in TypeScript and Java.
2. A provider is its own Go module, `github.com/apache/airflow/go-sdk/providers/<name>`, so the SDK module depends on
   no provider. Its root package calls `provider.Register` in `init()`. Importing a hooks or operators package
   directly links only that package.
3. `provider.Define(meta, newOperator)` declares an operator under its Python class path and returns the function a
   Dag calls to add it as a task. `newOperator` runs once per task run, so each run gets a fresh operator (Go
   ADR 18). With a nil `newOperator`, the result binds an operator that Python or another SDK implements (core
   ADR-0025). Argument struct fields carry the Python name in an `airflow:"name[,required]"` tag.
4. The registry is internal. A provider executable prints its registrations when run with `--airflow-metadata`,
   so the coordinator learns which executable has which operator without starting a task. No factory runs. The
   output includes each operator's argument schema, read from the argument struct by reflection, so it is also the
   provider's operator spec (core ADR-0026).
5. `go_providers_path` has the same layout as Java's `java_providers_path`: one directory per provider, named after
   the provider. The SDK's `airflow-provider-runner` sits at the root. For a task that no bundle declares, the
   runner reads `--airflow-metadata` from each provider executable and starts the one that registers the task's
   class path.
6. `airflow.UseOperator(classpath, kwargs)` is the untyped escape hatch of core ADR-0025, in package
   `github.com/apache/airflow/go-sdk/airflow`, because the class path can name an operator implemented in any
   language. `kwargs` takes the Python argument names. A value is a JSON value, a
   `time.Time`, a `time.Duration`, or what `dag.Task` returned for another task.

## Signature

```go
package airflow

// Hook turns an Airflow connection into a client. A provider's hook embeds it.
type Hook struct {
    // ConnID names the connection, such as "aws_default".
    ConnID string
    // ConnTypes lists the Python conn_type values the hook accepts.
    ConnTypes []string
    // contains filtered or unexported fields
}

// Connection reads the hook's connection through actx.Client(), once per hook.
func (h *Hook) Connection(actx Context) (sdk.Connection, error)

// ConnHook is what every hook implements.
type ConnHook[C any] interface {
    // Conn returns the library client, as Python's get_conn() does.
    Conn(actx Context) (C, error)
}
```

```go
package provider

// Meta names an operator's Python class.
type Meta struct {
    Module    string
    ClassName string
    IsSensor  bool
}

// Define declares an operator. newOperator runs once per task run. A nil newOperator binds an operator
// implemented elsewhere.
func Define[A, R any](meta Meta, newOperator func() airflow.Operator[A, R]) func(args A) airflow.OperatorTask

// Registration is what a provider package registers from init(). Each factory runs on first use.
type Registration struct {
    // ID is the provider ID, such as "go.amazon".
    ID string
    // PythonPackage is the Python wrapper distribution, or empty when there is none.
    PythonPackage string
    // Operators is keyed by the operator's Python class path. A factory returns what Define returned.
    Operators map[string]func() any
    // Hooks is keyed by conn_type. A factory takes the connection ID, or "" for the hook's default.
    Hooks map[string]func(connID string) any
    // Storage is keyed by URL scheme (core ADR-0031).
    Storage map[string]func() any
}

// Register adds a provider. Call it from the provider package's init().
func Register(r Registration)

// Serve is the main of a provider executable. With --airflow-metadata it prints the registrations and exits.
// Otherwise it runs the task the provider runner started it for, as a bundle executable does.
func Serve()
```

```go
package airflow

// UseOperator adds any operator by its Python class path. The arguments take their Python names and are not
// checked.
func UseOperator(classpath string, kwargs map[string]any) OperatorTask
```

```go
dag.Task(airflow.UseOperator("airflow.providers.amazon.aws.operators.s3.S3CreateObjectOperator", map[string]any{
    "s3_bucket": "reports",
    "s3_key":    "runs/{{ run_id }}.json",
    "data":      report,
}), airflow.TaskSpec{TaskID: "write_report"})
```

Internal to the runtime, in `internal/providers`:

```go
// Registry looks up what the linked providers registered. A lookup that matches nothing returns an
// error that names the module to import.
type Registry interface {
    // List returns every registration. It runs no factory.
    List() []provider.Registration
    Operator(classpath string) (any, error)
    Hook(connType, connID string) (any, error)
    StorageBackend(scheme string) (any, error)
}
```

## Example

The provider registers itself and exports the hook and the operator:

```go
// github.com/apache/airflow/go-sdk/providers/amazon
func init() {
    provider.Register(provider.Registration{
        ID:            "go.amazon",
        PythonPackage: "apache-airflow-providers-go-amazon",
        Operators: map[string]func() any{
            "airflow.providers.go.amazon.operators.s3.S3ListOperator": func() any { return operators.S3ListOperator },
        },
        Hooks: map[string]func(string) any{"aws": func(id string) any { return hooks.NewS3Hook(id) }},
    })
}
```

```go
// github.com/apache/airflow/go-sdk/providers/amazon/hooks
type S3Hook struct{ airflow.Hook }

var _ airflow.ConnHook[*s3.Client] = (*S3Hook)(nil)

// NewS3Hook returns a hook for connID, or for "aws_default" when connID is "".
func NewS3Hook(connID string) *S3Hook {
    if connID == "" {
        connID = "aws_default"
    }
    return &S3Hook{airflow.Hook{ConnID: connID, ConnTypes: []string{"aws"}}}
}

func (h *S3Hook) Conn(actx airflow.Context) (*s3.Client, error) {
    conn, err := h.Connection(actx)
    if err != nil {
        return nil, err
    }
    region, _ := conn.Extra["region_name"].(string)
    login, password := "", ""
    if conn.Login != nil {
        login = *conn.Login
    }
    if conn.Password != nil {
        password = *conn.Password
    }
    return s3.New(s3.Options{
        Region:      region,
        Credentials: credentials.NewStaticCredentialsProvider(login, password, ""),
    }), nil
}
```

```go
// github.com/apache/airflow/go-sdk/providers/amazon/operators
type S3ListOperatorArgs struct {
    Bucket    airflow.Templated[string] `airflow:"bucket,required"`
    Prefix    airflow.Templated[string] `airflow:"prefix"`
    AwsConnID string                    `airflow:"aws_conn_id"`
}

type s3List struct{}

func (s3List) Execute(actx airflow.Context, args S3ListOperatorArgs) ([]string, error) {
    client, err := hooks.NewS3Hook(args.AwsConnID).Conn(actx)
    if err != nil {
        return nil, err
    }
    out, err := client.ListObjectsV2(actx, &s3.ListObjectsV2Input{
        Bucket: aws.String(args.Bucket.Value()),
        Prefix: aws.String(args.Prefix.Value()),
    })
    if err != nil {
        return nil, err
    }
    keys := make([]string, 0, len(out.Contents))
    for _, object := range out.Contents {
        keys = append(keys, aws.ToString(object.Key))
    }
    return keys, nil
}

var S3ListOperator = provider.Define(provider.Meta{
    Module: "airflow.providers.go.amazon.operators.s3", ClassName: "S3ListOperator",
}, func() airflow.Operator[S3ListOperatorArgs, []string] { return s3List{} })
```

A Dag definition adds it with `go get github.com/apache/airflow/go-sdk/providers/amazon` and imports what it uses.
The provider is linked into the bundle executable, so workers need nothing more:

```go
func countReports(actx airflow.Context) (int32, error) {
    client, err := hooks.NewS3Hook("").Conn(actx)
    if err != nil {
        return 0, err
    }
    out, err := client.ListObjectsV2(actx, &s3.ListObjectsV2Input{
        Bucket: aws.String("reports"),
        Prefix: aws.String("daily/"),
    })
    if err != nil {
        return 0, err
    }
    return *out.KeyCount, nil
}

func main() {
    dag := airflow.Dag("s3_report", airflow.DagSpec{Schedule: "@daily"})
    dag.Task(operators.S3ListOperator(operators.S3ListOperatorArgs{
        Bucket: airflow.Of("reports"),
        Prefix: airflow.Of("daily/{{ ds }}/"),
    }), airflow.TaskSpec{TaskID: "list_reports"})
    dag.Task(countReports)

    bundle := airflow.Bundle()
    bundle.Register(dag)
    if err := bundle.Serve(); err != nil {
        log.Fatal(err)
    }
}
```

## Provider runner

`airflow-provider-runner` is a command of the Go SDK, built from `cmd/airflow-provider-runner`. A provider executable
is a `main` package that blank-imports the provider and calls `provider.Serve()`. For Python Dags and other SDKs, the
worker image holds the runner and one directory per provider under `go_providers_path`:

```
/opt/airflow/go-providers/airflow-provider-runner
/opt/airflow/go-providers/amazon/airflow-provider-amazon
```

```
Go coordinator      no bundle declares the task
  <go_providers_path>/airflow-provider-runner
    run each provider executable with --airflow-metadata     it prints its class paths, no factory runs
    start the one that registers TIRunContext.provider_operator's class path
      provider.Serve()                                       runs the operator as Go ADR 18 describes
```

## Open questions

- Can the runner find which executable has an operator without starting any process? Each provider directory could
  ship the provider's `operator-spec.json` next to the executable, or the executable could carry its registrations in
  a section that the runner reads from the file.

## Consequences

- A Python Dag's task can only use providers whose executables are in `go_providers_path`.
- A hook factory must not dial any service. It only builds the hook.
