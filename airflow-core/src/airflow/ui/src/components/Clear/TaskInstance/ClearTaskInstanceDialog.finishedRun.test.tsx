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
import "@testing-library/jest-dom/vitest";
import { render, screen, waitFor } from "@testing-library/react";
import { http, HttpResponse } from "msw";
import { describe, expect, it, vi } from "vitest";

import type { TaskInstanceResponse } from "openapi/requests/types.gen";

import { server } from "src/mocks/server";
import { Wrapper } from "src/utils/Wrapper";

import ClearTaskInstanceDialog from "./ClearTaskInstanceDialog";

const DAG_ID = "test_dag";
const DAG_RUN_ID = "run_1";

const taskInstance: TaskInstanceResponse = {
  dag_display_name: "Test DAG",
  dag_id: DAG_ID,
  dag_run_id: DAG_RUN_ID,
  dag_version: null,
  duration: null,
  end_date: null,
  executor: null,
  executor_config: "{}",
  hostname: null,
  id: "test_task_instance",
  in_loop: false,
  logical_date: "2025-01-01T00:00:00Z",
  map_index: -1,
  max_tries: 0,
  note: null,
  operator: "EmptyOperator",
  operator_name: "EmptyOperator",
  pid: null,
  pool: "default_pool",
  pool_slots: 1,
  priority_weight: 1,
  queue: "default",
  queued_when: null,
  rendered_fields: {},
  rendered_map_index: null,
  start_date: null,
  state: "success",
  task_display_name: "task_1",
  task_id: "task_1",
  trigger: null,
  triggerer_job: null,
  try_number: 1,
  unixname: "airflow",
} as unknown as TaskInstanceResponse;

describe("ClearTaskInstanceDialog finished run warning", () => {
  it.each([
    { expected: true, state: "success" },
    { expected: true, state: "failed" },
    { expected: false, state: "running" },
  ])("shows finished run warning=$expected when dagRun.state=$state", async ({ expected, state }) => {
    server.use(
      http.get(`/api/v2/dags/${DAG_ID}/details`, () => HttpResponse.json({})),
      http.get(`/api/v2/dags/${DAG_ID}/dagRuns/${DAG_RUN_ID}`, () =>
        HttpResponse.json({
          bundle_version: null,
          dag_id: DAG_ID,
          dag_run_id: DAG_RUN_ID,
          dag_versions: [],
          state,
        }),
      ),
      http.post(`/api/v2/dags/${DAG_ID}/clearTaskInstances`, () =>
        HttpResponse.json({ task_instances: [taskInstance], total_entries: 1 }),
      ),
    );

    render(<ClearTaskInstanceDialog onClose={vi.fn()} open taskInstance={taskInstance} />, {
      wrapper: Wrapper,
    });

    await waitFor(() => expect(screen.getByRole("button", { name: /confirm/iu })).toBeEnabled());

    const warning = screen.queryByText(/finishedRunWarning/iu);

    if (expected) {
      expect(warning).toBeVisible();
    } else {
      expect(warning).toBeNull();
    }
  });

  it("shows finished runs warning when bulk clearing tasks across multiple runs and at least one run has finished", async () => {
    const secondTaskInstance: TaskInstanceResponse = {
      ...taskInstance,
      dag_run_id: "run_2",
      id: "test_task_instance_2",
    };

    server.use(
      http.get(`/api/v2/dags/${DAG_ID}/dagRuns/${DAG_RUN_ID}`, () =>
        HttpResponse.json({
          bundle_version: null,
          dag_id: DAG_ID,
          dag_run_id: DAG_RUN_ID,
          dag_versions: [],
          state: "success",
        }),
      ),
      http.get(`/api/v2/dags/${DAG_ID}/dagRuns/run_2`, () =>
        HttpResponse.json({
          bundle_version: null,
          dag_id: DAG_ID,
          dag_run_id: "run_2",
          dag_versions: [],
          state: "running",
        }),
      ),
      http.post(`/api/v2/dags/${DAG_ID}/clearTaskInstances`, () =>
        HttpResponse.json({ task_instances: [taskInstance], total_entries: 1 }),
      ),
    );

    render(
      <ClearTaskInstanceDialog onClose={vi.fn()} open taskInstances={[taskInstance, secondTaskInstance]} />,
      { wrapper: Wrapper },
    );

    await waitFor(() => expect(screen.getByRole("button", { name: /confirm/iu })).toBeEnabled());

    expect(await screen.findByText(/finishedRunsWarning/iu)).toBeVisible();
  });

  it("does not show finished runs warning when bulk clearing tasks only in running runs", async () => {
    const secondTaskInstance: TaskInstanceResponse = {
      ...taskInstance,
      dag_run_id: "run_2",
      id: "test_task_instance_2",
    };

    server.use(
      http.get(`/api/v2/dags/${DAG_ID}/dagRuns/${DAG_RUN_ID}`, () =>
        HttpResponse.json({
          bundle_version: null,
          dag_id: DAG_ID,
          dag_run_id: DAG_RUN_ID,
          dag_versions: [],
          state: "running",
        }),
      ),
      http.get(`/api/v2/dags/${DAG_ID}/dagRuns/run_2`, () =>
        HttpResponse.json({
          bundle_version: null,
          dag_id: DAG_ID,
          dag_run_id: "run_2",
          dag_versions: [],
          state: "queued",
        }),
      ),
      http.post(`/api/v2/dags/${DAG_ID}/clearTaskInstances`, () =>
        HttpResponse.json({ task_instances: [taskInstance], total_entries: 1 }),
      ),
    );

    render(
      <ClearTaskInstanceDialog onClose={vi.fn()} open taskInstances={[taskInstance, secondTaskInstance]} />,
      { wrapper: Wrapper },
    );

    await waitFor(() => expect(screen.getByRole("button", { name: /confirm/iu })).toBeEnabled());

    expect(screen.queryByText(/finishedRun/iu)).toBeNull();
  });
});
