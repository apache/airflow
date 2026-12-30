---
name: airflow-core-api-routes
description: Rules for changing the Airflow core REST API. Use whenever a task adds or changes anything under airflow-core/src/airflow/api_fastapi/core_api or api_fastapi/common, such as a public /api/v2 or private /ui route, a datamodel, a query parameter or filter, a service, a security dependency, a write path of an object such as a pool, or their tests, and when deciding between a public and a /ui route. Covers the generated spec and clients, keeping database work off the event loop, the "~" wildcard, objects with special rules such as default_pool, and where the tests go.
---

<!-- SPDX-License-Identifier: Apache-2.0
     https://www.apache.org/licenses/LICENSE-2.0 -->

# Change a core REST API route

`core_api` serves the public REST API under `/api/v2` and the private routes of the UI under `/ui`.
A route change there is more than a FastAPI handler: clients are generated from the spec, every
request shares one event loop, and some parameters and objects have rules that only the existing
code and tests show. For the basic steps (public or UI, the route, the Pydantic models), follow
[Adding a New API Endpoint](../../../contributing-docs/16_adding_api_endpoints.rst). To check a
change against a running Airflow, use the [runtime verification skill](../airflow-runtime-verification/SKILL.md)
with the [Core API section](../../../airflow-core/src/airflow/api_fastapi/core_api/AGENTS.md#runtime-verification).
The Execution API has its own rules in
[its `AGENTS.md`](../../../airflow-core/src/airflow/api_fastapi/execution_api/AGENTS.md).

## Generated files

Regenerate them with the hooks; never edit them by hand.

- A change to a route, a query parameter or a model under `api_fastapi/` changes
  `core_api/openapi/v2-rest-api-generated.yaml` and `core_api/openapi/_private_ui.yaml`. The
  `generate-openapi-spec` prek hook writes both. It runs through breeze, so it needs Docker.
- The `ts-compile-lint-ui` hook regenerates `airflow-core/src/airflow/ui/openapi-gen/` with
  `pnpm codegen`, but only when a spec file is among the files it checks: stage the new spec and
  run it again. `ts-compile-lint-simple-auth-manager-ui` does the same for the simple auth manager UI.
- A change under `core_api/datamodels/` also changes
  `airflow-ctl/src/airflowctl/api/datamodels/generated.py`, which the `generate-airflowctl-datamodels`
  hook writes. A change to query parameters alone does not.
- Declare every status a handler raises in its `responses=`, with
  `create_openapi_http_exception_doc`. `check-openapi-exception-doc-in-sync` fails on an undeclared
  status; `401`, `403` and `422` are exempt.

## The event loop

- Route handlers in `core_api/routes` are sync `def` functions that take `SessionDep`, and FastAPI
  runs them in its threadpool. Write new ones the same way. `AsyncSessionDep` (next to `SessionDep`
  in `api_fastapi/common/db/common.py`) is used by the Execution API, not yet by a core_api route;
  an `async def` handler must take it and make no sync session call.
- Async dependencies such as the checks in `core_api/security.py`, the middlewares and response
  serialization run on the event loop. Run no sync SQL there, and load in the query any
  relationship a response model reads, so serialization does not query.
- `airflow-core/tests/unit/api_fastapi/test_event_loop_blocking.py` sends a request to every route.
  `TestNoSyncDbOnEventLoop` fails when a route runs sync SQL on the event loop. Fix the route; do not
  paste it into `known_sync_db_on_event_loop.txt`, even though the failure message offers that. The
  list tracks offenders older than the test, as strict xfails.
- Do not move a sync call off the loop with `run_in_threadpool`, `asyncio.to_thread` or
  `run_in_executor`: `TestNoThreadpoolOffload` fails on any offload that is not already listed.
- The sweep sends `1` for every path parameter and `{}` as the body, so it misses a route that
  rejects that input before its first query. Cover such a route with the `event_loop_queries`
  fixture, as `TestGetPools::test_should_not_query_on_event_loop` in `test_pools.py` does.

## The `~` wildcard

- `dag_id` and `dag_run_id` in a path (and `task_id` for XComs) accept `~` for all Dags, all runs or
  all tasks. The route compares the value with `"~"` and skips that filter.
- In `*_pattern` query parameters, `transform_aliases` in `api_fastapi/common/parameters/search.py`
  turns `~` into `""` or `%`. Test such a value with `is not None`, not for truthiness: the empty
  string once skipped a join that the filter still needed
  ([#74814](https://github.com/apache/airflow/issues/74814)).
- A filter that only makes sense for one Dag or one Dag run returns `400` when it gets `~`, before
  it runs. Copy the `loop_id` check in `get_task_instances` and the `partition_date_gte` check in
  `get_dag_runs`. A filter that raises instead becomes a `500`
  ([#78643](https://github.com/apache/airflow/issues/78643)). Declare the `400` in `responses=`.

## Objects with special rules

- `default_pool` cannot be deleted, and only its `slots` and `include_deferred` can change. The checks
  are in `core_api/services/public/pools.py` (`update_orm_from_pydantic`, used by `PATCH` and bulk
  update, and `BulkPoolService.handle_bulk_delete`) and in `delete_pool` in `routes/public/pools.py`.
- A rule for such an object has to hold on every write path: `POST`, `PATCH`, `DELETE`, and the bulk
  `PATCH` actions `create` (with `action_on_existence` `fail`, `skip` or `overwrite`), `update` and
  `delete`. Bulk `create` with `overwrite` writes existing rows and is the path that gets missed
  ([#78920](https://github.com/apache/airflow/issues/78920)).
- Refuse with `400` and the existing message. In a bulk action, the `HTTPException` lands in that
  action's `errors`, as for the other checks. Test each path, as
  `TestBulkPools::test_bulk_delete_rejects_default_pool` in `test_pools.py` does.

## Public or `/ui`

- `/ui` routes (`routes/ui/`, `ui_router`) are private: `include_in_schema=False` keeps them out of
  the public spec, and they change freely. Public routes are documented and backward compatible.
- If a public `/api/v2` route already returns the data the UI needs, or would with one more filter
  or field, the UI calls that route, extended if needed. Do not add a `/ui` route for it, even for
  one form or when the task proposes one ([#77941](https://github.com/apache/airflow/pull/77941),
  [#78965](https://github.com/apache/airflow/pull/78965)). Search `core_api/routes/public/` first;
  a `/ui` route is for data no public route can return.
- Prove a claim about the public API on `/api/v2`, in the `routes/public` tests.

## Tests

- Tests mirror the source: `core_api/routes/public/<name>.py` is tested in
  `airflow-core/tests/unit/api_fastapi/core_api/routes/public/test_<name>.py`, and `routes/ui/` and
  `services/` the same way. `get_api_path` in `airflow-core/tests/unit/api_fastapi/conftest.py` sets
  the client's base URL from the folder, `/api/v2` under `public` and `/ui` under `ui`, so request
  paths in tests leave it out.
- Follow the file you add to: a base class that clears the tables it uses, one class per route,
  `test_client`, `unauthenticated_test_client` (`401`) and `unauthorized_test_client` (`403`),
  `@pytest.mark.parametrize` over the request and the expected status and body, and `check_last_log`
  for routes that write the audit log.
