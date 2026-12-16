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


# ADR-0026: Providers and Hooks Across Lang SDKs

## Status

Proposed. Package layout and isolation wait for the open spike items below.

## Context

A Python provider is a pip distribution. Its `apache_airflow_provider` entry point returns `get_provider_info()`,
which lists operators, hooks, connection types and filesystems. `ProvidersManager` reads that list at start-up and
imports a module only when it is used. A hook reads a connection with `BaseHook.get_connection(conn_id)` and turns it
into a client.

Some integrations need a library that only exists in another language. This ADR covers a provider implemented in a
Lang SDK: how it declares operators and hooks, how a runtime finds its code, naming, and installation. ADR-0025 covers
Python providers used from a Lang SDK Dag. ADR-0027 defines the operator interface, and ADR-0031 storage backends.

Amazon in this ADR is an example. Airflow does not reimplement its Python providers in Lang SDKs. A Lang SDK provider
is added only where that language's library gives users something the Python provider cannot.

## Candidates

| SDK | Priority | Candidate (library) | Python today | Win over Python | Why users care |
|---|---|---|---|---|---|
| TS | P1 | Browser automation (Playwright) | No provider | Node is Playwright's main runtime, and TS test code runs as-is | Reuse existing E2E suites and page objects for scraping, synthetic checks or deploy gates |
| TS | P2 | AI agents (Vercel AI SDK) | `common.ai` (pydantic-ai) | Runs agents and tools the app team already wrote in TS | No porting of agent code to Python just to schedule it |
| Java | P1 | Enterprise databases (JDBC) | `jdbc` through JayDeBeApi and JPype | Native JDBC, with no Python-to-JVM bridge or JPype wheel issues | Oracle, DB2 (z/OS), Teradata and SAP HANA work with the vendor driver jar |
| Java | P2 | Kafka (kafka-clients and Schema Registry serdes) | `apache.kafka` on confluent-kafka, with a user-written callback to produce or consume | Reference client, with built-in Avro and Protobuf serdes and transactions | Typed, schema-checked, exactly-once produce without hand-written serialization |
| Java | P2 | Iceberg maintenance (iceberg-core) | `apache.iceberg`: a hook and a snapshot trigger only | Reference implementation with maintenance APIs | Scheduled snapshot expiry, compaction and orphan cleanup in plain Dags |
| Go | P1 | Kubernetes apply and wait (client-go server-side apply, kstatus, Kustomize) | `cncf.kubernetes`: create only, a guessed CRD plural, no readiness wait | Idempotent apply, real discovery, and readiness for any kind, CRDs included | "Deploy this and tell me when it's healthy", with safe retries |
| Go | P1 | Helm releases (Helm SDK) | None, users shell out to `helm` | In-process install, upgrade, rollback and test, with atomic upgrades | Release history and rollback as Dag tasks, with no CLI in the image |
| Go | P2 | Storage sync (rclone) | Per-cloud transfer operators | One operator across 70+ backends | Move data between any two clouds or on-premises storage with one config |
| Go | P3 | Cluster operations (kubectl drain, rollout status) | None | PDB-aware drain and rollout gating as libraries | Scheduled node maintenance and post-deploy gates |

## Decision

1. **A provider is implemented once, in one Lang SDK, and named by its Python class paths everywhere.**

   ```
   used from                 gets
   Dag in the same SDK       the native package
   Python Dag                the generated Python wrapper
   Dag in another SDK        a binding generated from the provider's spec
   ```

   The task always runs on the implementing SDK's runtime. A Lang SDK task cannot call a Python hook. It uses a Lang
   SDK hook that reads the same Airflow connection.

2. **A native package has no language segment. A wrapper or binding names the language that implements the
   provider.** A provider implemented in a Lang SDK gets the ID `<lang>.<name>`. For an `amazon` provider implemented
   in Go, and the Python `common.ai` provider (ADR-0025):

   | Implemented in | Python | TypeScript | Go | Java |
   |---|---|---|---|---|
   | Go | `apache-airflow-providers-go-amazon` | `@apache-airflow/providers-go-amazon` | `github.com/apache/airflow/go-sdk/providers/amazon` | `org.apache.airflow:airflow-provider-go-amazon` |
   | Python | `apache-airflow-providers-common-ai` | `@apache-airflow/providers-python-common-ai` | `github.com/apache/airflow/go-sdk/providers/python/common/ai` | `org.apache.airflow:airflow-provider-python-common-ai` |

   The Python wrapper's code is `airflow.providers.<lang>.<name>`, and every operator class path starts with it. A
   native package's code and its entry in the coordinator providers path:

   | | TypeScript | Go | Java |
   |---|---|---|---|
   | Code | subpaths `hooks/s3`, `operators/s3` | packages `amazon/hooks`, `amazon/operators` | `org.apache.airflow.providers.amazon` |
   | Providers path entry | `node_modules_path/@apache-airflow/providers-amazon/` | `<go_providers_path>/amazon/` | `<java_providers_path>/amazon/` |

   Hook and operator class names match Python's, such as `S3Hook`. A provider needs the Python wrapper only when
   Python Dags or other SDKs use its operators, or when it adds a connection type.

3. **A provider declares each operator with its Python class path.** TypeScript has `defineProviderOperator(meta,
   OperatorClass)`, Go `provider.Define(meta, newOperator)`, and Java a class annotated with `@ProviderOperator`. The
   per-SDK ADRs show the signatures, and ADR-0027 defines the operator they implement.

4. **The Python wrapper and other SDKs' bindings are generated from the provider's operator spec.** A prek hook
   exports the spec from the provider's declarations, in the format of ADR-0025. A Python generator writes the
   wrapper, one operator class per declaration, which serializes its arguments as ADR-0025's bindings do. The SDK
   generators of ADR-0025 write the bindings. Everything generated is committed, and prek fails when it drifts:

   ```
   go-sdk/providers/amazon/                       provider.Define(meta, newOperator), with airflow:"..." field tags
     prek: spec export    TypeScript   airflow-ts-provider-spec reads TArgs with the TypeScript compiler
                          Go           the provider executable's --airflow-metadata, from the argument struct
                          Java         the annotation processor, from @Param fields
   go-sdk/providers/amazon/operator-spec.json
     prek: Python generator  -> providers/go/amazon/                  apache-airflow-providers-go-amazon
     prek: TS generator      -> ts-sdk/providers/go/amazon/           @apache-airflow/providers-go-amazon
     prek: Java generator    -> java-sdk/providers/go/amazon/         org.apache.airflow:airflow-provider-go-amazon
   ```

   The generated Python class keeps the class name and argument names:

   ```python
   class S3ListOperator(LangSdkBinding):
       template_fields = ("bucket", "prefix")

       def __init__(self, *, bucket: str, prefix: str = "", aws_conn_id: str = "aws_default", **kwargs): ...
   ```

   `LangSdkBinding` is a Task SDK base class, internal and not exported from `airflow.sdk`. It writes `task_type`,
   `_task_module`, `_operator_kwargs` and `is_stub`, as ADR-0025's bindings do, and runs nothing in Python. A
   generated class extends it and fills in the class path. A Python Dag uses `use_operator` from `airflow.sdk`, the
   Python spelling of ADR-0025's `useOperator`, for an operator implemented in a Lang SDK without installing the
   Python wrapper:

   ```python
   def use_operator(
       classpath: str, kwargs: dict[str, Any] | None = None, *, task_id: str, **task_kwargs
   ) -> BaseOperator: ...


   use_operator(
       "airflow.providers.ts.playwright.operators.test.PlaywrightTestOperator",
       {"test_dir": "e2e", "grep": "@checkout"},
       task_id="smoke_checkout",
       queue="typescript",
   )
   ```

   `task_kwargs` takes the usual task arguments, such as `queue` and `retries`. Nothing checks `classpath` or
   `kwargs` before the task runs.

5. **A hook turns a connection into a client.**

   ```
   Hook<Client>
     connId           the connection ID, with a default such as "aws_default"
     connTypes        the Python conn_type values it accepts
     getConnection()  reads the connection through the task's client, once per hook
     getConn()        returns the library client
   ```

   A task builds a hook when it needs one. A hook keeps no state between tasks.

6. **Connection types and their UI forms stay in Python.** A Lang SDK provider that adds a connection type declares
   it in its Python wrapper, released with the same version as the native package.

7. **Each runtime has a provider registry, which plays the role of `ProvidersManager`.** It is internal, and Dag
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

8. **Each SDK ships a provider runner, a second entry point next to the Dag bundle.** A task from a Python Dag, or
   from another SDK's Dag, that uses a Lang SDK provider operator has no bundle in the implementing SDK. For a task
   that no bundle declares, the coordinator starts the provider runner in place of a bundle:

   ```
   Python Dag        S3ListOperator(...)            the Python wrapper writes the class path and arguments
   worker            coordinator of the implementing SDK, no bundle declares the task
     provider runner   lists the providers path     loads no provider code
                       looks up the class path      loads only that operator
                       builds the operator from TIRunContext.provider_operator and runs it (ADR-0027)
   ```

   The per-SDK ADRs show how each runner is shipped and started.

9. **Provider packages are optional.** An SDK's core package depends on no provider. A provider depends on the SDK
   as a peer, so the runtime and its providers share one copy of the SDK.

10. **Users install a provider where its tasks run.**

   | Used from | Install |
   |---|---|
   | Dag definition in the same SDK | a dependency of the Dag project, built into its bundle. Workers need nothing more |
   | Python Dag, or another SDK's Dag | pip for the wrapper, plus the native package in the coordinator's providers path, set in `[sdk] coordinators` |

11. **The Provider Registry lists a provider once, with one package per language.** Its data model has one PyPI
    package per provider today, and each module has a Python import path. Lines marked `+` are new, and `~` is an
    existing field with a new source. `binding` covers the Python wrapper and the SDK bindings:

    ```
      Provider                     one entry per provider, id "amazon" or "ts.playwright"
    +   implementation_language    python | typescript | go | java
    +   packages[]                 language, kind (native | binding), package name, index URL, version, install command
        Module                     id is the Python class path
          type                     operator | hook | sensor | ...
    +     languages                import statement per language where the module is usable
    ~     parameters               read from operator-spec.json, with types shown per language
    ```

    The extraction reads two new inputs next to `provider.yaml`. Every Lang SDK provider has a `provider.yaml` through
    its Python wrapper, so `provider.yaml` stays the Registry's single source of providers:

    ```
    providers/*/provider.yaml           (Python providers and Python wrappers) ┐
    providers/**/operator-spec.json                                            ├─> extract ─> providers.json   + implementation_language, packages[]
    generated bindings in each SDK                                             ┘              modules.json     + languages
                                                                                              versions/{id}/{version}/parameters.json
    ```

    The Registry changes in this order:

    1. Add `implementation_language`, `packages[]` and `Module.languages` to the contract models.
    2. Read `operator-spec.json` and the generated bindings in the extraction scripts, for per-language imports and
       parameters.
    3. Match the release filter, which keeps only versions with a `providers-<id>/<version>` tag, to the tags of
       bindings and native packages, once their release process is decided.
    4. Add a language filter to the provider list, and language tabs for install commands and imports to the
       provider page.
    5. Show download counts where the package index has a stats API, PyPI and npm. Maven Central and Go modules show
       none.

## Spike results

Each SDK ran a local check with a fake `amazon` provider and no cloud services:

| | Linked into the Dag's artifact | Coordinator providers path |
|---|---|---|
| TypeScript | An entry module that calls `registerProvider()` survives esbuild bundling, and its `import()` entries stay lazy | The provider runner imports the entry of each package in `node_modules_path` whose `package.json` has an `airflow` field. The provider's import of `@apache-airflow/ts-sdk` resolves to the runner's copy |
| Go | Blank imports fill the registry in `init()`, and the hook factory runs only on lookup | Each provider executable prints its registrations when run with `--airflow-metadata`, so the coordinator learns which executable has which operator without starting a task. No factory runs |
| Java | `META-INF/airflow/provider.json` is read from every jar on the classpath | The same resource is read through a `URLClassLoader` per provider directory. Neither the resource read nor `ServiceLoader.stream()` initializes provider classes |

In Java's providers path, two providers in different directories also loaded different versions of one library.
Still open: two providers that need different versions of one library in one bundle, or in TypeScript or Go, and
one package per Python provider against narrower packages, such as one storage package per SDK.

## Consequences

- A provider is installed in the language it is implemented in. Other languages get a generated wrapper or binding.
- A Lang SDK hook cannot add a connection form on its own. It needs a Python wrapper.
- Each SDK finds code its own way, but every registry holds the same three maps.
