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


# ADR-0025: Providers and Hooks Across Lang SDKs

## Status

Proposed. The metadata format and the package layout stay open until the spike below reports.

## Context

A Python provider is a pip distribution. Its `apache_airflow_provider` entry point returns
`get_provider_info()`, which lists operators, hooks, connection types and filesystems as metadata. The providers
manager reads that metadata at start-up and imports a module only when it is used. A hook reads a connection with
`BaseHook.get_connection(conn_id)` and turns it into a client.

The Lang SDKs reach providers in two directions. [ADR-0009](0009-provider-operators-as-generated-dsl.md) lets a
Lang SDK Dag use a Python provider operator through a generated binding, and the task runs on a Python worker. A
draft ADR lets a provider operator be implemented in a Lang SDK and used from any Dag through a generated wrapper.
This ADR adds what neither covers: hooks, how a Lang SDK finds a provider's code, and what a user installs.
The operator interface is in ADR-0026 and storage backends are in ADR-0030.

## Decision

1. **A provider is implemented once, in one language, and named by its Python class paths everywhere.**

   ```
                       implemented in Python            implemented in a Lang SDK
   Python Dag          the operator itself              generated Python wrapper (a stub)
   Lang SDK Dag        generated binding (ADR-0009)     the native package, or a generated binding
   task runs on        a Python worker                  the implementing SDK's runtime
   ```

   A Lang SDK task cannot call a Python hook. A Lang SDK hook reads the same Airflow connection instead.
2. **A hook turns a connection into a client.** It has a `connId` with a default, such as `aws_default`, the Python
   `conn_type` values it accepts, and a method that returns the client. It reads the connection through the task's
   client, once per task, and keeps no state between tasks.
3. **Connection types and their UI forms stay in Python.** A Lang SDK provider that needs a new connection type
   declares it in its Python wrapper distribution, which also carries its operator wrappers. Both are released
   with the same version.
4. **A provider package declares its contents as metadata that can be read without running its code.** The
   metadata lists the provider name, its operators (class path to export), its hooks (`conn_type` to export) and
   its storage backends (scheme to export), as `get_provider_info()` does.
5. **Code loads on first use.** The runtime reads the metadata when it starts and loads a module only when a task
   needs something from it.
6. **Provider packages are optional.** An SDK's core package depends on no provider, and a provider depends on the
   SDK as a peer, so the runtime and its providers share one copy of the SDK.
7. **Users install a provider where its tasks run:**

   | Provider | Used from | Install |
   |---|---|---|
   | Python | Python Dag | pip, into the worker image |
   | Python | Lang SDK Dag | pip, into the worker image, plus the generated binding as a Dag dependency |
   | Lang SDK | Dag definition in the same SDK | a dependency of the Dag, carried in its bundle |
   | Lang SDK | Python Dag, or another SDK's Dag | pip for the wrapper, plus the native package in the coordinator's providers path (`node_modules_path`, `go_providers_path`, `java_providers_path`) |

   When a package is missing, the task fails with an error that names the package and where to install it.

## Spike

Run in each SDK, using an `amazon` provider with one hook and one operator:

1. **Metadata format.** Read it from a bundle and from the providers path.
2. **Hook access to the client.** Check that a hook built inside a task reaches the task's client.
3. **Isolation.** Run two providers that need different versions of one library in the same runtime.
4. **Layout.** Compare one package per Python provider, such as `amazon` with its hooks, operators and storage
   backends, against narrower packages, such as one storage package per SDK.

The per-SDK ADRs record the candidates and the results.

## Consequences

- A Dag author installs a provider in the language it is implemented in. The other side only gets a generated
  wrapper or binding.
- A Lang SDK hook cannot add a connection form on its own. It has to ship a Python wrapper distribution.
- Each SDK keeps its own way to find code, but the metadata lists the same things in every SDK.
