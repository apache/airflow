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

# ADR-0024: Hooks, Operators and Provider Packages Across Lang SDKs

## Status

Proposed. The discovery format and the package layout stay open until the spike below reports.

## Context

Python providers rely on three pieces that the Lang SDKs do not have:

- **Hooks.** `BaseHook.get_connection(conn_id)` reads a connection, and a hook subclass turns it into a client.
- **The operator lifecycle.** The task runner renders template fields, then calls `pre_execute`, `execute` and
  `post_execute`, and `on_kill` when the task is terminated. `defer` and `resume_execution` hand a task to the
  triggerer and back.
- **Discovery.** A provider registers the `apache_airflow_provider` entry point. Its `get_provider_info()` lists
  hooks, connection types and filesystems as metadata. The providers manager reads that metadata and imports a
  module only when it is used.

Each Lang SDK has `getConnection`, but no hook type. [ADR-0009](0009-provider-operators-as-generated-dsl.md) lets a
Lang SDK Dag use a Python operator. A draft ADR lets a provider operator be implemented in a Lang SDK, and its
runtime imports the operator by module (TypeScript), links it or starts a plugin executable (Go), or loads it from
the classpath (Java). Object storage ([ADR-0023](0023-object-storage-across-lang-sdks.md)) needs all three pieces,
as do resumable tasks later.

## Decision

1. **A hook turns a connection into a client.** A hook has a `connId` (with a default such as `aws_default`), the
   Python `conn_type` values it accepts, a `getConnection()` that reads the connection once per task through the
   task's client, and a method that returns the client. A hook keeps no state between tasks. Connection types and
   their UI forms stay defined by Python providers.
2. **Every operator runs through one lifecycle.** The runtime runs an operator from a Dag definition, a stub
   TaskHandler or a provider package the same way:

   ```
   resolve       find the implementation by Python class path            (decision 4)
   construct     decode the argument bindings into typed arguments       (ADR-0007)
   render        send template fields in RenderTemplateFields, read back the rendered values
   preExecute    optional
   execute       execute(context, args) -> result
   postExecute   optional, receives the result
   report        push the return_value XCom, then SucceedTask, RetryTask or TaskState
   onKill        optional; runs when the task is terminated, after the SDK's cancel signal fires
   ```

   `execute` is the only required method. An operator also declares its class path, parameters and template fields.
   Scheduling arguments, such as `retries`, `pool` and `queue`, stay in the serialized task and are not part of the
   runtime interface. `defer`, `resume_execution` and resumable jobs are left out. A later ADR adds them to this
   interface.
3. **A provider package declares its contents as metadata that can be read without running its code.** The
   metadata names the provider and lists its operators (class path to export), hooks (`conn_type` to export) and
   storage backends (scheme to export). This mirrors `get_provider_info()`.
4. **Code loads on first use.** The runtime reads the metadata when it starts, and loads a module only when a task
   needs an operator, a hook or a backend from it.
5. **Provider packages are optional.** An SDK's core package depends on no provider. A Dag definition carries its
   providers in its bundle. A Python Dag that uses a Lang SDK provider finds it in the coordinator's provider
   directory, as the draft provider-operator ADR describes. When a package is missing, the task fails with an error
   naming the package.

## Spike

The spike runs in each SDK, together with the ADR-0023 spike, using an `amazon` provider with an S3 hook, an S3
backend and one operator:

1. **Metadata format.** Candidates are an `airflow` field in `package.json` (TypeScript), a ServiceLoader service
   plus a resource file (Java), and an `init()` registry (Go, which cannot load code at run time). Check that each
   one can be read from a bundle and from the provider directory.
2. **Hook access to the client.** Check how a hook reaches the task's client: `getClient()` in TypeScript,
   `airflow.Context` in Go, the injected `Client` in Java.
3. **Isolation.** Check whether two providers that need different versions of a cloud SDK can share one runtime.
   This means one classloader per provider in Java, and deduplicated packages in a single `node_modules` in
   TypeScript.
4. **Layout.** Compare one package per provider, such as `amazon` with its hooks, backends and operators, against one
   object storage package per SDK.

The per-SDK ADRs record the results.

## Consequences

- One lifecycle covers Dag definition tasks, stub TaskHandlers and provider operators, so cancellation, retries and
  the `return_value` XCom work the same way for all three.
- Connection types stay in Python. A Lang SDK hook cannot add a new connection form to the UI.
- Deferrable and resumable operators wait for a follow-up ADR, which will extend decision 2.
- Each SDK keeps its own discovery mechanism, but the metadata lists the same things in every SDK.
