<!-- SPDX-License-Identifier: Apache-2.0
     https://www.apache.org/licenses/LICENSE-2.0 -->

# Java SDK: Agent Instructions

Review conventions for this SDK. The root `AGENTS.md` covers setup and commands.

## Shared review conventions

- Compare each change with the same feature in the other two SDKs and in the Python Task SDK. Names, defaults, validation and rejected inputs should match, unless the feature's ADR gives a reason.
- Model a special kind of task the way Python does: one boolean per kind (`is_setup`, `is_teardown`), false by default. Avoid a new enum such as `role`. Specs and fixtures use the serialized key names.
- Keep the public authoring types apart from serialization. Serialization code lives with the other serializers listed below.
- Write error messages in this SDK's spelling, not Python's. A hint names the method the user called.
- Fail early with a clear message: a clashing explicit task ID, a cycle, a declared type that cannot hold the value. Do not renumber the ID, drop the edge, or leave it to a later cast error. A malformed result from user code fails once, without a retry.
- Do not hard-code the default of an Airflow config option in the SDK. The value is set on the worker and reaches the runtime through the coordinator's startup environment as `AIRFLOW__<SECTION>__<KEY>`, as `AIRFLOW__OPERATORS__DEFAULT_DEFERRABLE` does. The SDK reads it from there.
- Export only what a Dag author calls. Helpers that only the runtime uses stay internal or unexported, including a method on a type that a public alias exposes.
- Pass a value to a function once. When a struct already holds `details`, the client or the logger, do not pass them again beside it. Name a runtime type for what it is, and use the same name for the same concept in the three SDKs.
- User code that the runtime calls when a task ends, such as a retry policy, runs once per failure. Evaluate it outside the wrapper that enforces `execution_timeout`.
- A new serialized feature updates `scripts/ci/lang_sdk_serialization/test_dags.yaml`, `compare.py` and its `test_compare.py`, each SDK's conformance serializer, the skips in `check_<sdk>_sdk.py`, `<sdk>-sdk/capabilities.yaml`, and the native fixture in `airflow-core/tests/unit/dag_processing/lang_sdk_fixtures/`.
- Test the failure paths too: a failed upstream, an explicit null, a nested null. An example Dag that fails on purpose says so in its `description`.
- User docs in `airflow-core/docs/authoring-and-scheduling/language-sdks/` are written for Dag authors. Give the general rule in the body, edge cases for one library in a `.. note::`, and details in the API reference. Keep a feature's section short: details of the language's interface, such as matching rules, message formats and signal timing, go in the GoDoc, KDoc or TSDoc. Update Limitations when a feature lands.
- An SDK ADR keeps only its own decisions and links `airflow-core/adr/lang-sdk/` for the rest. Its Example uses every method in its Signature and shows the equivalent Python Dag.
- When a change depends on a core PR that has not merged, leave a `TODO` that names what the core PR will clean up, and mark an e2e test that needs it as `xfail`. Do not describe the gap in an ADR or the user docs.

## Java SDK

- Authoring types live in `sdk/src/main/kotlin/org/apache/airflow/sdk/` (`DagDef.kt`, `Bundle.kt`). Serialization lives in `execution/Serde.kt`.
- Error messages use the `config` key and value, such as `trigger_rule` and `'all_success'`, not Python's `ALL_SUCCESS`.
- A generated view name, such as a new factory method, goes into `RESERVED_VIEW_NAMES` in `processor/.../AirflowProcessor.kt`, so a task method with that name does not clash.
- A read through a `Class` token loses type arguments, so `getXCom(List.class, ...)` gets `LinkedHashMap` items. Read a parameterized type through `TypeRef`, as generated task arguments do, or check the element type at the read.
- Code that changes the Dag and rolls back on failure catches every exception, not only `IllegalArgumentException`.
- KDoc and docs state the guarantee in general terms. Name a library such as Scala or a Jackson module only in a note.
