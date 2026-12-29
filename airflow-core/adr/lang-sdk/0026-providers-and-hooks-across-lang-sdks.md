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

Proposed.

## Context

A Python provider is a pip distribution. Its `apache_airflow_provider` entry point returns `get_provider_info()`,
which lists operators, hooks, connection types and filesystems. `ProvidersManager` reads that list at start-up and
imports a module only when it is used. A hook reads a connection with `BaseHook.get_connection(conn_id)` and turns it
into a client.

Some integrations need a library that only exists in another language. This ADR covers a provider implemented in a
Lang SDK: how it declares operators and hooks, how a runtime finds its code, naming, and installation. ADR-0025 covers
Python providers used from a Lang SDK Dag. ADR-0027 defines the operator interface, and ADR-0031 storage backends.

Airflow does not reimplement its Python providers in Lang SDKs. A Lang SDK provider is added only where that
language's library gives users something the Python provider cannot. The examples use a TypeScript Playwright
provider, and the per-SDK ADRs use each SDK's first candidate below.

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
   Python Dag                the generated Python binding
   Dag in another SDK        a binding generated from the provider's spec
   ```

   The task always runs on the implementing SDK's runtime. A Lang SDK task cannot call a Python hook. It uses a Lang
   SDK hook that reads the same Airflow connection.

2. **A native package has no language segment. A binding names the language that implements the provider.** A
   provider implemented in a Lang SDK gets the ID `<lang>.<name>`. For the Python `amazon` provider (ADR-0025), and a
   `playwright` provider implemented in TypeScript:

   | Implemented in | Python | TypeScript | Go | Java |
   |---|---|---|---|---|
   | Python (`amazon`) | `apache-airflow-providers-amazon` (native) | `@apache-airflow/providers-python-amazon` | `github.com/apache/airflow/go-sdk/providers/python/amazon/v9` | `org.apache.airflow:airflow-provider-python-amazon` |
   | TypeScript (`playwright`) | `apache-airflow-providers-ts-playwright` | `@apache-airflow/providers-playwright` (native) | `github.com/apache/airflow/go-sdk/providers/ts/playwright` | `org.apache.airflow:airflow-provider-ts-playwright` |

   A binding has the provider's version, so a Go binding's path ends in `/vN` from major version 2 (ADR-0025). The
   Python binding's code is `airflow.providers.<lang>.<name>`, and every operator class path starts with it. A
   native package's code and its entry in the coordinator providers path, for each SDK's first candidate:

   | | TypeScript (`playwright`) | Go (`helm`) | Java (`jdbc`) |
   |---|---|---|---|
   | Code | subpaths `hooks/playwright`, `operators/test` | packages `helm/hooks`, `helm/operators` | `org.apache.airflow.providers.jdbc` |
   | Providers path entry | `node_modules_path/@apache-airflow/providers-playwright/` | `<go_providers_path>/helm/` | `<java_providers_path>/jdbc/` |

   A hook or operator has the same class name in every language, such as `PlaywrightTestOperator`. A provider needs
   the Python binding only when Python Dags or other SDKs use its operators, or when it adds a connection type.

3. **A provider declares each operator with its Python class path.** TypeScript has `defineProviderOperator(meta,
   OperatorClass)`, Go `provider.Define(meta, newOperator)`, and Java a class annotated with `@ProviderOperator`. The
   per-SDK ADRs show the signatures, and ADR-0027 defines the operator they implement.

4. **The Python binding and other SDKs' bindings are generated from the provider's operator spec.** A prek hook
   exports the spec from the provider's declarations, in the format of ADR-0025. A Python generator writes the
   Python binding, one operator class per declaration, which serializes its arguments as ADR-0025's bindings do. The
   SDK generators of ADR-0025 write the other bindings. Everything generated is committed, and prek fails when it
   drifts:

   ```
   ts-sdk/providers/playwright/                   defineProviderOperator(meta, OperatorClass)
     prek: spec export    TypeScript   airflow-ts-provider-spec reads TArgs with the TypeScript compiler
                          Go           the provider executable's --airflow-metadata, from the argument struct
                          Java         the annotation processor, from @Param fields
   ts-sdk/providers/playwright/operator-spec.json
     prek: Python generator  -> providers/ts/playwright/                apache-airflow-providers-ts-playwright
     prek: Go generator      -> go-sdk/providers/ts/playwright/         package playwright
     prek: Java generator    -> java-sdk/providers/ts/playwright/       org.apache.airflow:airflow-provider-ts-playwright
   ```

   The generated Python class keeps the class name and argument names:

   ```python
   class PlaywrightTestOperator(LangSdkBinding):
       template_fields = ("test_dir", "grep", "base_url")

       def __init__(self, *, test_dir: str, grep: str | None = None, base_url: str | None = None, **kwargs): ...
   ```

   `LangSdkBinding` is a public base class of the Task SDK, exported from `airflow.sdk`, for generated bindings only.
   A hand-written operator extends `BaseOperator`. `LangSdkBinding` writes `task_type`, `_task_module`,
   `_operator_kwargs`, `is_stub` and the `provider_operator` marker, as ADR-0025's bindings do, and runs nothing in
   Python. A generated class extends it and fills in the class path, so a Python binding stays a class. Its
   constructor follows the Task SDK's compatibility rules. A Python Dag uses `use_operator` from `airflow.sdk`, the
   Python spelling of ADR-0025's `useOperator`, for an operator implemented in a Lang SDK without installing the
   Python binding:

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
     connId           the connection ID, with a default such as "playwright_default"
     connTypes        the Python conn_type values it accepts
     getConnection()  reads the connection through the task's client, once per hook
     getConn()        returns the library client
   ```

   A task builds a hook when it needs one. A hook keeps no state between tasks.

6. **Connection types and their UI forms stay in Python.** A Lang SDK provider that adds a connection type declares
   it in its Python binding, released with the same version as the native package. The API server shows that
   connection form only when the Python binding is installed there. Without it, `airflow connections add
   --conn-type` replaces the unknown type with `generic`
   ([connection_command.py#L319-L329](https://github.com/apache/airflow/blob/ce43c1301395a8224508aac4335252bcbecb4472/airflow-core/src/airflow/cli/commands/connection_command.py#L319-L329)).
   Users create the connection with `--conn-json`, the REST API or an environment variable instead, which keep the
   type, and tasks read it as usual.

7. **Each runtime has a provider registry, which plays the role of `ProvidersManager`.** It is internal, and Dag
   authors never call it. A provider registers its ID, its Python binding, and three maps of lazy entries: operators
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
   from another SDK's Dag, that uses a Lang SDK provider operator has no bundle in the implementing SDK. ADR-0014
   keeps no task IDs in the bundle metadata, so a coordinator cannot tell which bundle declares a task. It starts the
   provider runner, in place of looking for a bundle, when `TIRunContext.provider_operator` is set:

   ```
   Python Dag        PlaywrightTestOperator(...)    the Python binding writes the class path and arguments
   worker            coordinator of the implementing SDK, TIRunContext.provider_operator is set
     provider runner   lists the providers path     loads no provider code
                       looks up the class path      loads only that operator
                       builds the operator from TIRunContext.provider_operator and runs it (ADR-0027)
   ```

   The per-SDK ADRs show how each runner is shipped and started.

9. **Provider packages are optional.** An SDK's core package depends on no provider. A provider depends on the SDK
   as a peer, so the runtime and its providers share one copy of the SDK. It depends on its libraries as regular
   dependencies, never as peers. Two providers that need different versions of one library work as each ecosystem
   allows:

   | | One Dag bundle | Coordinator providers path |
   |---|---|---|
   | TypeScript | Each provider gets its own version from its nested `node_modules`, and the bundle carries both copies | Each provider resolves its own nested `node_modules` |
   | Go | One version per major: the build picks the highest version required. A breaking change inside one major fails the build | Each provider executable links its own versions |
   | Java | One classpath: the first jar wins, and the other provider fails with `NoSuchMethodError` when it calls a missing method. The Dag project's build relocates one copy, as any Java application does | A `URLClassLoader` per provider directory loads its own versions |

10. **Users install a provider where its tasks run.**

   | Used from | Install |
   |---|---|
   | Dag definition in the same SDK | a dependency of the Dag project, built into its bundle. Workers need nothing more |
   | Python Dag, or another SDK's Dag | the binding in the Dag project, plus the native package in the coordinator's providers path on the workers that run its tasks, set in `[sdk] coordinators` |

11. **The Provider Registry lists a provider once, with one package per language.** Its data model has one PyPI
    package per provider today, and each module has a Python import path. Lines marked `+` are new, and `~` is an
    existing field with a new source:

    ```
      Provider                     one entry per provider, id "amazon" or "ts.playwright"
    +   implementation_language    python | typescript | go | java
    +   packages[]                 language, kind (native | binding), package name, index URL, version, install command
        Module
          import_path              the Python class path
          type                     operator | hook | sensor | ...
    +     import_statements        the import statement for each language the module can be used from
    ~     parameters               read from operator-spec.json, with types shown per language
    ```

    A Python operator in `modules.json`, other fields left out:

    ```json
    {
      "import_path": "airflow.providers.amazon.aws.operators.s3.S3CreateObjectOperator",
      "type": "operator",
      "import_statements": {
        "python": "from airflow.providers.amazon.aws.operators.s3 import S3CreateObjectOperator",
        "typescript": "import { S3CreateObjectOperator } from \"@apache-airflow/providers-python-amazon/aws/operators/s3\";",
        "go": "import \"github.com/apache/airflow/go-sdk/providers/python/amazon/v9\"",
        "java": "import org.apache.airflow.providers.python.amazon.aws.operators.s3.S3CreateObjectOperator;"
      }
    }
    ```

    The extraction reads two new inputs. It scans `providers/` for `provider.yaml`
    ([extract_metadata.py#L576](https://github.com/apache/airflow/blob/ce43c1301395a8224508aac4335252bcbecb4472/dev/registry/extract_metadata.py#L576)),
    and a Lang SDK provider's spec is outside it, under `<sdk>/providers/`. Every Lang SDK provider has a
    `provider.yaml` through its Python binding, so `provider.yaml` stays the Registry's single source of providers:

    ```
    providers/*/provider.yaml                          (Python providers and Python bindings) ┐
    providers/**/operator-spec.json                    (Python providers)                     │
    {ts,go,java}-sdk/providers/**/operator-spec.json   (Lang SDK providers)                   ├─> extract ─> providers.json   + implementation_language, packages[]
    generated bindings in each SDK                                                            ┘              modules.json     + import_statements
                                                                                                             versions/{id}/{version}/parameters.json
    ```

    The Registry changes in this order:

    1. Add `implementation_language`, `packages[]` and `Module.import_statements` to the contract models.
    2. Read `operator-spec.json` and the generated bindings in the extraction scripts, for per-language imports and
       parameters.
    3. Match the release filter, which keeps only versions with a `providers-<id>/<version>` tag, to the tags of
       bindings and native packages, once their release process is decided.
    4. Add a language filter to the provider list, and language tabs for install commands and imports to the
       provider page.
    5. Show download counts where the package index has a stats API, PyPI and npm. Maven Central and Go modules show
       none.

## Spike results

Each SDK ran a local check with a fake provider and no external services:

| | Linked into the Dag's artifact | Coordinator providers path |
|---|---|---|
| TypeScript | An entry module that calls `registerProvider()` survives esbuild bundling, and its `import()` entries stay lazy | The provider runner imports the entry of each package in `node_modules_path` whose `package.json` has an `airflow` field. The provider's import of `@apache-airflow/ts-sdk` resolves to the runner's copy |
| Go | Blank imports fill the registry in `init()`, and the hook factory runs only on lookup | Each provider executable prints its registrations when run with `--airflow-metadata`, so the coordinator learns which executable has which operator without starting a task. No factory runs |
| Java | `META-INF/airflow/provider.json` is read from every jar on the classpath | The same resource is read through a `URLClassLoader` per provider directory. Neither the resource read nor `ServiceLoader.stream()` initializes provider classes |

Library versions, with two providers that need different versions of one library (decision 9):

| | One Dag bundle | Coordinator providers path |
|---|---|---|
| TypeScript | npm nested the second major under one provider. Each provider ran its own version, and a second 48 KB copy doubled the bundle. As a peer dependency, npm refused the install, and with `--force` one provider ran against the wrong major | Each provider ran its own version |
| Go | Compatible minors resolved to the highest version for both providers. A function removed in the higher minor failed the build. `lib` and `lib/v2` both linked into one executable | Each provider executable linked its own version, even for the breaking minor |
| Java | The first jar on the classpath won, and the other provider failed with `NoSuchMethodError`. Relocating one copy into the provider's own package made both work | Each directory's class loader loaded its own version |

Package layout, with a binding of the Amazon provider's 300 operators and sensors in 97 modules. A Dag that uses one
operator pays for that operator only, so each SDK keeps one binding package per provider (ADR-0025):

| | Package | Dag that uses one operator | What keeps it small |
|---|---|---|---|
| TypeScript | 350 KiB installed | Bundle grows by about 670 bytes, by subpath or from the root barrel | `"sideEffects": false` and `/* @__PURE__ */` on each operator. Without both, one operator from the barrel pulls in 181 KB |
| Go | Compiles in about 0.1 s | Executable grows by 952 bytes, as the linker drops unused operators | No registration in `init()`. Registering all 300 operators keeps them, adding 245 KB and 300 registrations at start-up |
| Java | 486 KiB jar, compiles in about 1 s | Loads 2 binding classes, with no measurable start-up cost | Classes load on first use |

Go provider discovery, over 10 provider executables of 30 operators each. Running each executable with
`--airflow-metadata` took up to 18 ms. Reading an `operator-spec.json` next to each executable took about 2 ms, and
falling back to running the executable when it is newer than its spec caught a stale spec. Go ADR 17 uses that.

## Consequences

- A provider is installed in the language it is implemented in. Other languages get a generated binding.
- A Lang SDK hook cannot add a connection form on its own. It needs a Python binding.
- Each SDK finds code its own way, but every registry holds the same three maps.
