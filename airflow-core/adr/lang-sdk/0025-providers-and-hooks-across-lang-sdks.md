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

Proposed. Package layout and isolation wait for the open spike items below.

## Context

A Python provider is a pip distribution. Its `apache_airflow_provider` entry point returns `get_provider_info()`,
which lists operators, hooks, connection types and filesystems. `ProvidersManager` reads that list at start-up and
imports a module only when it is used. A hook reads a connection with `BaseHook.get_connection(conn_id)` and turns it
into a client.

[ADR-0009](0009-provider-operators-as-generated-dsl.md) lets a Lang SDK Dag use a Python provider operator through a
generated binding. A draft ADR lets a provider operator be implemented in a Lang SDK and used from any Dag through a
generated Python wrapper. This ADR covers what neither does: hooks, how a runtime finds a provider's code, naming, and
installation. It also names how a provider declares an operator: TypeScript `defineProviderOperator`, Go
`provider.Define` and `provider.DefineOperator`, and Java `@ProviderOperator`. ADR-0026 defines the operator
interface these declarations implement and its render step (`RenderTemplateFields`). Storage backends are in
ADR-0030.

## Decision

1. **A provider is implemented once, in one language, and named by its Python class paths everywhere.**

   ```
                       implemented in Python            implemented in a Lang SDK
   Python Dag          the operator itself              generated Python wrapper (a stub)
   Lang SDK Dag        generated binding (ADR-0009)     the native package, or a generated binding
   task runs on        a Python worker                  the implementing SDK's runtime
   ```

   A Lang SDK task cannot call a Python hook. It uses a Lang SDK hook that reads the same Airflow connection.

2. **Names follow the language prefix of the provider ID.** A provider implemented in a Lang SDK gets the ID
   `<lang>.<name>`, as the `ts.localfile`, `go.localfile` and `java.localfile` proofs of concept do:

   | | Python wrapper | TypeScript | Go | Java |
   |---|---|---|---|---|
   | Package | `apache-airflow-providers-ts-amazon` | `@apache-airflow/providers-ts-amazon` | module `github.com/apache/airflow/go-sdk/providers/amazon` | `org.apache.airflow:airflow-provider-java-amazon` |
   | Code | `airflow.providers.ts.amazon` | subpaths `hooks/s3`, `operators/s3` | packages `amazon/hooks`, `amazon/operators` | `org.apache.airflow.providers.java.amazon` |
   | Providers path entry | | the package in `node_modules_path` | `<go_providers_path>/plugins/airflow-provider-go-amazon` | `<java_providers_path>/java-amazon/` |

   Hook and operator class names match Python's, such as `S3Hook`. A provider needs the Python wrapper only when
   Python Dags or other SDKs use its operators, or when it adds a connection type.

3. **A hook turns a connection into a client.**

   ```
   Hook<Client>
     connId           the connection ID, with a default such as "aws_default"
     connTypes        the Python conn_type values it accepts
     getConnection()  reads the connection through the task's client, once per hook
     getConn()        returns the library client
   ```

   A task builds a hook when it needs one. A hook keeps no state between tasks.

4. **Connection types and their UI forms stay in Python.** A Lang SDK provider that adds a connection type declares
   it in its Python wrapper, released with the same version as the native package.

5. **Each runtime has a provider registry, which plays the role of `ProvidersManager`.** It is internal, and Dag
   authors never call it. A provider registers its ID, its Python wrapper, and three maps of lazy entries: operators
   by Python class path, hooks by `conn_type`, and storage backends by scheme. The registry reads providers from two
   places:

   ```
   linked into the Dag's artifact      registers when imported (TS module, Go init(), Java jar on the classpath)
   in the coordinator providers path   listed when the runtime starts, from node_modules_path,
                                       go_providers_path or java_providers_path
   ```

   Listing a provider loads no client or library code. A lookup loads the entry on first use. A lookup that matches
   nothing fails the task with an error naming the package and where to install it.

6. **Provider packages are optional.** An SDK's core package depends on no provider. A provider depends on the SDK
   as a peer, so the runtime and its providers share one copy of the SDK.

7. **Users install a provider where its tasks run.**

   | Provider | Used from | Install |
   |---|---|---|
   | Python | Python Dag | pip, into the worker image |
   | Python | Lang SDK Dag | pip into the worker image, plus the generated binding as a Dag dependency |
   | Lang SDK | Dag definition in the same SDK | a dependency of the Dag project, built into its bundle. Workers need nothing more |
   | Lang SDK | Python Dag, or another SDK's Dag | pip for the wrapper, plus the native package in the coordinator's providers path, set in `[sdk] coordinators` |

## Spike results

Each SDK ran a local check with a fake `amazon` provider and no cloud services:

| | Linked into the Dag's artifact | Coordinator providers path |
|---|---|---|
| TypeScript | An entry module that calls `registerProvider()` survives esbuild bundling, and its `import()` entries stay lazy | The provider runner imports the entry of each package whose `package.json` has an `airflow` field. Provider imports of `@apache-airflow/ts-sdk` resolve to the runner's copy |
| Go | Blank imports fill the registry in `init()`, and the hook factory runs only on lookup | A built executable lists its registry from a flag without running a task |
| Java | `META-INF/airflow/provider.json` is read from every jar on the classpath | The same resource is read through a `URLClassLoader` per provider directory. Neither the resource read nor `ServiceLoader.stream()` initializes provider classes |

Still open: two providers that need different versions of one library in one runtime, and one package per Python
provider against narrower packages, such as one storage package per SDK.

## Consequences

- A Dag author installs a provider in the language it is implemented in. Other languages get a generated wrapper or
  binding.
- A Lang SDK hook cannot add a connection form on its own. It needs a Python wrapper.
- Each SDK finds code its own way, but every registry holds the same three maps.
