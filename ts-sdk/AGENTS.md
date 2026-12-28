<!-- SPDX-License-Identifier: Apache-2.0
     https://www.apache.org/licenses/LICENSE-2.0 -->

# TypeScript SDK: Agent Instructions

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

## TypeScript SDK

- Authoring types live in `src/sdk/` (`dag.ts`, `loop.ts`). Serialization lives in `src/coordinator/serde.ts`.
- Error messages use the option name and its string value, such as `triggerRule` and `"all_success"`, not Python's `ALL_SUCCESS`.
- Give a new rule in `validateDagSpec` its own named function, as `rejectBlankQueue` does.
- Export one public name per concept. Skip aliases such as a plural type for a record of the singular one. `tests/public-api.test.ts` checks the exports.
- A field that is always set when it is read is required, not optional. Build the object once, when its parts exist.
- Tests control the clock with `vi.useFakeTimers()`. Do not add a `now` parameter for them.
- Name a local for what it holds: `retrySettings`, not `settings`.
- Code examples avoid placeholders such as a bare `undefined` argument. Use a real input, or say what the value means.
