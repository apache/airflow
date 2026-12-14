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

Proposed. It records the Go spelling of core ADR-0025.

## Context

Go cannot load code at run time. A Dag definition's executable links the providers it imports. A task of a Python
Dag runs a provider through its plugin executable in `go_providers_path`.

## Decision

1. `airflow.Hook` is a struct to embed. It lives in package `airflow`, because `Connection` takes an
   `airflow.Context`.
2. A provider is its own Go module, `github.com/apache/airflow/go-sdk/providers/<name>`, so the SDK module depends on
   no provider. Its root package calls `provider.Register` in `init()`. Importing a hooks or operators package
   directly links only that package.
3. The registry is internal. A Dag executable and a provider plugin both print their registrations as part of
   `--airflow-metadata`, so the coordinator can read them without running a task.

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
```

```go
package provider

// Registration is what a provider package registers from init(). Each factory runs on first use.
type Registration struct {
    // ID is the provider ID, such as "go.amazon".
    ID string
    // PythonPackage is the Python wrapper distribution, or empty when there is none.
    PythonPackage string
    // Operators is keyed by the operator's Python class path (ADR-0026).
    Operators map[string]func() any
    // Hooks is keyed by conn_type. A factory takes the connection ID, or "" for the hook's default.
    Hooks map[string]func(connID string) any
    // Storage is keyed by URL scheme (ADR-0030).
    Storage map[string]func() any
}

// Register adds a provider. Call it from the provider package's init().
func Register(r Registration)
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

The provider registers itself and exports the hook:

```go
// github.com/apache/airflow/go-sdk/providers/amazon
func init() {
    provider.Register(provider.Registration{
        ID:            "go.amazon",
        PythonPackage: "apache-airflow-providers-go-amazon",
        Hooks:         map[string]func(string) any{"aws": func(id string) any { return hooks.NewS3Hook(id) }},
    })
}
```

```go
// github.com/apache/airflow/go-sdk/providers/amazon/hooks
type S3Hook struct{ airflow.Hook }

// NewS3Hook returns a hook for connID, or for "aws_default" when connID is "".
func NewS3Hook(connID string) *S3Hook {
    if connID == "" {
        connID = "aws_default"
    }
    return &S3Hook{airflow.Hook{ConnID: connID, ConnTypes: []string{"aws"}}}
}

// Conn returns an S3 client, as Python's get_conn() does.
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
    dag.Task(countReports)

    bundle := airflow.Bundle()
    bundle.Register(dag)
    if err := bundle.Serve(); err != nil {
        log.Fatal(err)
    }
}
```

For Python Dags and other SDKs, the worker image holds the provider runner and the provider's plugin executable
under `go_providers_path`:

```
/opt/airflow/go-providers/airflow-provider-runner
/opt/airflow/go-providers/plugins/airflow-provider-go-amazon
```

## Consequences

- A Python Dag's task can only use providers that are installed as plugin executables.
- A hook factory must not dial any service. It only builds the hook.
