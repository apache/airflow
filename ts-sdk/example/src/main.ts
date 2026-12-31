/*!
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

// The bundle entry point: one bundle, both authoring modes.
//
// The Dags in `dags/` are declared in Python with `@task.stub` tasks routed to the Node
// coordinator, so this side only supplies their task bodies. The native Dags, such as the one in
// `native.ts`, are declared in TypeScript outright — graph, schedule and all. `dynamic.ts` adds a
// native Dag for each entry of a YAML file next to the bundle.

import { Bundle, getClient, getContext, NEVER_EXPIRE, TaskHandler } from "@apache-airflow/ts-sdk";

import { dag as dagResultDag, summarizeResult } from "./dag-result.js";
import { loadDynamicDags } from "./dynamic.js";
import { dag as loopDag } from "./loop.js";
import { mappedStubHandlers } from "./mapped-stubs.js";
import { mappedDag, mappedFailuresDag, mappedLoopDag } from "./mapped-tasks.js";
import { dag as nativeDag } from "./native.js";
import { dag as paramsDag } from "./params.js";
import {
  dag as setupTeardownDag,
  strictDag as setupTeardownStrictDag,
  workFailsDag as setupTeardownWorkFailsDag,
} from "./setup-teardown.js";
import { buildSummaryMessage, report, summarize } from "./taskflow.js";

export async function buildMessage() {
  const client = getClient();
  const upstream = await client.getXCom<string>({ taskId: "python_start" });
  const greeting = await client.getVariable("typescript_example_greeting");
  const message = `${greeting ?? "hello from TypeScript"}; upstream=${upstream ?? "missing"}`;

  await client.setXCom({ key: "typescript_message", value: message });

  return {
    message,
    upstream,
  };
}

/** Records the run that last wrote it, so a later run can see it changed. */
const LAST_RUN_VARIABLE = "typescript_example_last_run";
/** Written and deleted within the same task, to show both write directions. */
const SCRATCH_VARIABLE = "typescript_example_scratch";

export async function writeAndDeleteVariable() {
  const client = getClient();
  const { runId } = getContext();

  await client.setVariable(LAST_RUN_VARIABLE, runId, "Run id of the last typescript_example run");
  await client.setVariable(SCRATCH_VARIABLE, runId);
  await client.deleteVariable(SCRATCH_VARIABLE);
}

const JOB_ID_KEY = "typescript_example_job_id";
const STATE_SCRATCH_KEY = "typescript_example_scratch";

export async function writeAndReadTaskState() {
  const store = getClient().taskStateStore;
  const { runId, tryNumber } = getContext();

  await store.set(JOB_ID_KEY, runId, { retention: NEVER_EXPIRE });
  await store.set(STATE_SCRATCH_KEY, { attempt: tryNumber });

  const jobId = await store.get<string>(JOB_ID_KEY);
  const scratchBeforeDelete = await store.get(STATE_SCRATCH_KEY);

  await store.delete(STATE_SCRATCH_KEY);
  const scratchAfterDelete = await store.get(STATE_SCRATCH_KEY);

  return { jobId, scratchBeforeDelete, scratchAfterDelete };
}

export async function clearTaskState() {
  const store = getClient().taskStateStore;

  await store.set(JOB_ID_KEY, "placeholder");
  await store.set(STATE_SCRATCH_KEY, { attempt: 1 });

  await store.clear();

  const afterClear = await store.get(JOB_ID_KEY);

  return { afterClear };
}

export async function readConnection() {
  const connection = await getClient().getConnection("typescript_example_http");

  return {
    id: connection?.id ?? null,
    type: connection?.type ?? null,
    host: connection?.host ?? null,
    login: connection?.login ?? null,
    hasPassword: connection?.password != null,
  };
}

// One register call lists everything this bundle provides.
// `build_message` appears under both Dags: two different handlers, told apart by the dag_id each
// is bound to and never by the task_id alone.
//
// One bundle serves both authoring modes: handlers for the Dags a Python file declares, and the
// natively declared Dags from `native.ts`, `loop.ts`, `params.ts`, `setup-teardown.ts`,
// `mapped-tasks.ts` and `dag-result.ts`, whose graphs this side owns outright. It also serves the native
// Dags `dynamic.ts` generates from a YAML file next to the bundle, when there is one.
const bundle = new Bundle();
bundle.register(
  nativeDag,
  loopDag,
  paramsDag,
  dagResultDag,
  setupTeardownDag,
  setupTeardownStrictDag,
  setupTeardownWorkFailsDag,
  mappedDag,
  mappedFailuresDag,
  mappedLoopDag,
  ...loadDynamicDags(),
  new TaskHandler("typescript_example", "build_message", buildMessage),
  new TaskHandler("typescript_example", "read_connection", readConnection),
  new TaskHandler("typescript_example", "write_and_delete_variable", writeAndDeleteVariable),
  new TaskHandler("typescript_example", "write_and_read_task_state", writeAndReadTaskState),
  new TaskHandler("typescript_example", "clear_task_state", clearTaskState),
  new TaskHandler("typescript_taskflow_example", "summarize", summarize),
  new TaskHandler("typescript_taskflow_example", "report", report),
  new TaskHandler("typescript_taskflow_example", "build_message", buildSummaryMessage),
  ...mappedStubHandlers,
  new TaskHandler("typescript_dag_result_stub_example", "summarize", summarizeResult),
);
await bundle.serve();
