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

# Architectural Decision Records — Language SDKs and coordinators

These ADRs record the cross-cutting architecture decisions behind running non-Python tasks in
Airflow ([AIP-108](https://cwiki.apache.org/confluence/x/pY4mGQ)): the coordinator layer, workload
execution, packaging, and how Lang SDKs touch Airflow core surfaces (Dag parsing, `DagCode`, the
REST API, and the UI). They originated in `java-sdk/adr/` and were moved here following the review
discussion on [apache/airflow#70059](https://github.com/apache/airflow/pull/70059), because they
bind core interfaces and apply to every language SDK, not just the Java SDK.

- [ADR-0001](0001-java-sdk-airflow-integration.md): Java SDK / Airflow integration and the coordinator extension point.
- [ADR-0002](0002-workload-execution.md): workload execution through coordinators.
- [ADR-0003](0003-pure-java-dags.md): pure Java Dags — build-time packaging and code visibility.
- [ADR-0004](0004-dag-parsing.md): language-specific Dag file processing.
- [ADR-0005](0005-coordinator-packaging.md): coordinator packaging, module layout, and registration.
- [ADR-0006](0006-no-lang-sdk-source-display.md): no Lang-SDK source display for mixed-language (`@task.stub`) Dags.
- [ADR-0007](0007-taskflow-across-language-boundary.md): TaskFlow across the language boundary — argument binding for Lang-SDK tasks.
- [ADR-0008](0008-control-flow-constructs.md): control-flow constructs — grouping, conditional skipping, branching, and triggering a Dag run.
- [ADR-0009](0009-provider-operators-as-generated-dsl.md): provider operators as generated, serialization-only DSL in every Lang SDK.
- [ADR-0010](0010-native-dag-processing.md): native Dag processing — DagImporter registration and routing.
- [ADR-0011](0011-mixed-language-dag-processing.md): mixed-language Dag processing — task handlers are not Dags.
- [ADR-0012](0012-lang-sdk-parse-protocol.md): Lang-SDK parse protocol — task handler messages and coordinator verbs.
- [ADR-0013](0013-persisted-task-handler-bindings.md): persisted task-handler bindings — resolving Lang-SDK artifacts at parse time.
- [ADR-0014](0014-bundle-metadata-and-cache-digest.md): bundle metadata — dropping the Dag inventory, adding a cache digest.
- [ADR-0015](0015-per-dag-source-in-bundle-artifact.md): per-Dag source in the bundle artifact — de-duplicated by path, with an entrypoint fallback.
- [ADR-0016](0016-mapped-tasks-across-lang-sdks.md): mapped tasks across Lang SDKs — expansion stays in the scheduler, SDKs emit an expand input and consume one element.
- [ADR-0017](0017-task-loops-across-lang-sdks.md): task loops across Lang SDKs — iteration creation stays in core, SDKs emit a loop group and run the gate's callable.
- [ADR-0018](0018-task-execution-context-across-lang-sdks.md): task execution context across Lang SDKs — one read-only `ti` with a nested `dagRun`, every value stored once.
- [ADR-0019](0019-assets-and-timetables-across-lang-sdks.md): assets and timetables across Lang SDKs, with existing serialized formats, URIs normalized in a Python sidecar and Python references in a `python` module.
- [ADR-0020](0020-callbacks-deadline-alerts-and-listeners-across-lang-sdks.md): callbacks, deadline alerts and listeners across Lang SDKs: SDK functions and Python references, one coordinator launch path, Python listeners in the sidecar.
- [ADR-0021](0021-retry-policies-across-lang-sdks.md): retry policies across Lang SDKs, evaluated by the runtime, with Python policies run in the Python sidecar.
- [ADR-0022](0022-callback-routing-across-lang-sdks.md): callback routing across Lang SDKs: a Dag-level `executor`, `callback_queue` and `callback_executor`, and a queue and executor per Python reference and deadline callback.
- [ADR-0023](0023-setup-and-teardown-across-lang-sdks.md): setup and teardown across Lang SDKs, Dag definitions write Python's setup and teardown fields and core runs them unchanged.
- [ADR-0024](0024-dag-result-across-lang-sdks.md): Dag result across Lang SDKs: the server sends `returns_dag_result` to stub tasks, SDKs flag their XCom pushes.
- [ADR-0027](0027-operator-interface-and-lifecycle-across-lang-sdks.md): operator interface and lifecycle across Lang SDKs. One lifecycle with `execute` required, and every normal task runs as a `TaskOperator`.
- [ADR-0028](0028-sensors-and-reschedule-mode-across-lang-sdks.md): sensors and reschedule mode across Lang SDKs: the SDK runs the poke loop, reschedule ends the run with `RescheduleTask`.
- [ADR-0029](0029-lang-sdk-tasks-cannot-defer-yet.md): Lang SDK tasks cannot defer yet; built-in operators such as `TriggerDagRun` keep deferring to a fixed Python trigger.
- [ADR-0030](0030-resumable-jobs-across-lang-sdks.md): resumable jobs across Lang SDKs: a helper stores the external job ID in the task state store so a retry reconnects to the job.
- [ADR-0031](0031-object-storage-across-lang-sdks.md): object storage across Lang SDKs: an `ObjectStoragePath` in each SDK, the Python XCom envelope, and a filesystem interface for storage backends.
- [ADR-0032](0032-switch-case-output-across-lang-sdks.md): switch case output across Lang SDKs: a `case` binding names the switch and its cases, and the runtime reads the chosen case's output.

Decisions specific to a single SDK stay next to that SDK — for example, the Go SDK's bundle-format
decisions live in [`go-sdk/adr/`](../../../go-sdk/adr). Java-SDK-only interface-design decisions —
the Java call-site syntax itself, rather than anything binding a core surface — live in
[`java-sdk/adr/`](../../../java-sdk/adr), distinct from the cross-cutting ADRs kept here.
