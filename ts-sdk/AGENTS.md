<!-- SPDX-License-Identifier: Apache-2.0
     https://www.apache.org/licenses/LICENSE-2.0 -->

# TypeScript SDK: Agent Instructions

Review conventions for this SDK. The root `AGENTS.md` covers setup and commands.

## Shared review conventions

- Compare each change with the same feature in the other two SDKs and in the Python Task SDK. Names, defaults, validation and rejected inputs should match, unless the ADR gives a reason.
- Model a special kind of task the way Python does: one boolean per kind (`is_setup`, `is_teardown`), false by default. Avoid a new enum such as `role`. Specs and fixtures use the serialized key names.
- Keep the public authoring types apart from serialization. Serialization code lives with the other serializers listed below.
- Write error messages in this SDK's spelling (`TriggerRuleAllSuccess`, `"all_success"`), not Python's (`ALL_SUCCESS`). A hint names the method the user called.
- Fail early with a clear message: a clashing explicit task ID, a cycle, a declared type that cannot hold the value. Do not renumber the ID, drop the edge, or leave it to a later cast error. A malformed result from user code fails once, without a retry.
- A new serialized feature updates `scripts/ci/lang_sdk_serialization/test_dags.yaml`, `compare.py` and its `test_compare.py`, each SDK's conformance serializer, the skips in `check_<sdk>_sdk.py`, `capabilities.yaml`, and the native fixture in `airflow-core/tests/unit/dag_processing/lang_sdk_fixtures/`.
- Test the failure paths too: a failed upstream, an explicit null, a nested null. An example Dag that fails on purpose says so in its `description`.
- User docs in `airflow-core/docs/authoring-and-scheduling/language-sdks/` are written for Dag authors. Give the general rule in the body, edge cases for one library (such as Scala) in a `.. note::`, and details in the API reference. Update Limitations when a feature lands.
- An SDK ADR keeps only its own decisions and links `airflow-core/adr/lang-sdk/` for the rest. Its Example uses every method in its Signature and shows the equivalent Python Dag.

## TypeScript SDK

- Authoring types live in `src/sdk/` (`dag.ts`, `loop.ts`). Serialization lives in `src/coordinator/serde.ts`.
- Keep `validateDagSpec` a list of calls. A new rule gets its own named function.
- Export one public name per concept. Skip aliases such as a plural type for a record of the singular one. `tests/public-api.test.ts` checks the exports.
- Code examples avoid placeholders such as a bare `undefined` argument. Use a real input, or say what the value means.
