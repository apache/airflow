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
   ADR-0025). Argument struct fields carry the Python name in an `airflow:"name[,required]"` tag. A field without
   `required` is optional, so it is a pointer, a slice or a map. A nil one is left out of the arguments, and the
   operator takes Python's default.
4. The registry is internal. A provider executable prints its registrations when run with `--airflow-metadata`,
   so the coordinator learns which executable has which operator without starting a task. No factory runs. The
   output includes each operator's argument schema, read from the argument struct by reflection, so it is also the
   provider's operator spec (core ADR-0026).
5. `go_providers_path` has the same layout as Java's `java_providers_path`: one directory per provider, named after
   the provider. The SDK's `airflow-provider-runner` sits at the root. Each provider directory also holds the
   executable's `operator-spec.json`, written at build time from `--airflow-metadata`. For a task whose run context
   has `provider_operator`, the runner reads each spec and starts the executable that registers its class path, and
   hands it the supervisor's sockets and the startup message. When an executable is newer than its spec, the runner
   runs it with `--airflow-metadata` instead.
6. `airflow.UseOperator(classpath, kwargs)` is the untyped escape hatch of core ADR-0025, in package
   `github.com/apache/airflow/go-sdk/airflow`, because the class path can name an operator implemented in any
   language. `kwargs` takes the Python argument names. A value is a JSON value, a
   `time.Time`, a `time.Duration`, or what `dag.Task` returned for another task.

## Signature

```go
package airflow

// Hook turns an Airflow connection into a client. A provider's hook embeds it.
type Hook struct {
    // ConnID names the connection, such as "kubernetes_default".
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
    // ID is the provider ID, such as "go.helm".
    ID string
    // PythonPackage is the Python binding distribution, or empty when there is none.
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
// Otherwise it runs the task on the sockets and the startup message that the provider runner hands it.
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

The provider registers itself and exports the hook and the operator. The hook reads the `kubernetes` connection that
the Python `cncf.kubernetes` provider defines:

```go
// github.com/apache/airflow/go-sdk/providers/helm
func init() {
    provider.Register(provider.Registration{
        ID:            "go.helm",
        PythonPackage: "apache-airflow-providers-go-helm",
        Operators: map[string]func() any{
            "airflow.providers.go.helm.operators.helm.HelmUpgradeOperator": func() any { return operators.HelmUpgradeOperator },
        },
        Hooks: map[string]func(string) any{"kubernetes": func(id string) any { return hooks.NewHelmHook(id) }},
    })
}
```

```go
// github.com/apache/airflow/go-sdk/providers/helm/hooks
type HelmHook struct{ airflow.Hook }

var _ airflow.ConnHook[*action.Configuration] = (*HelmHook)(nil)

// NewHelmHook returns a hook for connID, or for "kubernetes_default" when connID is "".
func NewHelmHook(connID string) *HelmHook {
    if connID == "" {
        connID = "kubernetes_default"
    }
    return &HelmHook{airflow.Hook{ConnID: connID, ConnTypes: []string{"kubernetes"}}}
}

func (h *HelmHook) Conn(actx airflow.Context) (*action.Configuration, error) {
    conn, err := h.Connection(actx)
    if err != nil {
        return nil, err
    }
    kubeConfig, _ := conn.Extra["kube_config_path"].(string)
    namespace, _ := conn.Extra["namespace"].(string)
    flags := genericclioptions.NewConfigFlags(false)
    flags.KubeConfig, flags.Namespace = &kubeConfig, &namespace
    cfg := new(action.Configuration)
    if err := cfg.Init(flags, namespace, "secret", func(string, ...any) {}); err != nil {
        return nil, err
    }
    return cfg, nil
}
```

```go
// github.com/apache/airflow/go-sdk/providers/helm/operators
type HelmUpgradeOperatorArgs struct {
    Release          airflow.Templated[string] `airflow:"release,required"`
    Chart            airflow.Templated[string] `airflow:"chart,required"`
    Values           map[string]any            `airflow:"values"`
    KubernetesConnID *string                   `airflow:"kubernetes_conn_id"`
}

type helmUpgrade struct{}

// Execute upgrades the release to the local chart, rolls back if the upgrade fails, and returns the new revision.
func (helmUpgrade) Execute(actx airflow.Context, args HelmUpgradeOperatorArgs) (int, error) {
    connID := ""
    if args.KubernetesConnID != nil {
        connID = *args.KubernetesConnID
    }
    cfg, err := hooks.NewHelmHook(connID).Conn(actx)
    if err != nil {
        return 0, err
    }
    chart, err := loader.Load(args.Chart.Value())
    if err != nil {
        return 0, err
    }
    upgrade := action.NewUpgrade(cfg)
    upgrade.Atomic = true
    rel, err := upgrade.Run(args.Release.Value(), chart, args.Values)
    if err != nil {
        return 0, err
    }
    return rel.Version, nil
}

var HelmUpgradeOperator = provider.Define(provider.Meta{
    Module: "airflow.providers.go.helm.operators.helm", ClassName: "HelmUpgradeOperator",
}, func() airflow.Operator[HelmUpgradeOperatorArgs, int] { return helmUpgrade{} })
```

A Dag definition adds it with `go get github.com/apache/airflow/go-sdk/providers/helm` and imports what it uses. The
provider is linked into the bundle executable, so workers need nothing more:

```go
func countReleases(actx airflow.Context) (int, error) {
    cfg, err := hooks.NewHelmHook("").Conn(actx)
    if err != nil {
        return 0, err
    }
    releases, err := action.NewList(cfg).Run()
    if err != nil {
        return 0, err
    }
    return len(releases), nil
}

func main() {
    dag := airflow.Dag("deploy_shop", airflow.DagSpec{Schedule: "@daily"})
    dag.Task(operators.HelmUpgradeOperator(operators.HelmUpgradeOperatorArgs{
        Release: airflow.Of("shop"),
        Chart:   airflow.Of("/opt/charts/shop"),
        Values:  map[string]any{"image": map[string]any{"tag": "1.4.2"}},
    }), airflow.TaskSpec{TaskID: "upgrade_shop"})
    dag.Task(countReleases)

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
/opt/airflow/go-providers/helm/airflow-provider-helm
/opt/airflow/go-providers/helm/operator-spec.json
```

```
Go coordinator      TIRunContext.provider_operator is set
  <go_providers_path>/airflow-provider-runner
    dial the comm and logs sockets, read StartupDetails      as a bundle executable does
    read each provider's operator-spec.json                  no process starts, no factory runs
      or run the executable with --airflow-metadata          when it is newer than its spec
    start the one that registers provider_operator's class path
      file descriptors 3 and 4  the comm and logs sockets    exec.Cmd.ExtraFiles
      stdin                     the StartupDetails frame     already read
      provider.Serve()          runs the operator as Go ADR 18 describes
```

The class path is in the startup message, which the runner reads only after it has connected, and the supervisor
accepts one connection on each socket. So the executable cannot dial again. It takes the two connections from file
descriptors 3 and 4, and the startup message from stdin. A bundle executable dials the two sockets and reads the
first frame the same way
([server.go#L106-L134](https://github.com/apache/airflow/blob/ce43c1301395a8224508aac4335252bcbecb4472/go-sdk/pkg/execution/server.go#L106-L134)).

## Consequences

- A Python Dag's task can only use providers whose executables are in `go_providers_path`.
- A hook factory must not dial any service. It only builds the hook.
- A Dag executable links one version of each library major. When two providers need incompatible versions inside one
  major, one Dag executable cannot link both. Provider executables in `go_providers_path` link their own versions.
