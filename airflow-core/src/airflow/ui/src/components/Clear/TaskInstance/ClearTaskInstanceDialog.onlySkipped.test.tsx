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
import { fireEvent, render, screen, waitFor } from "@testing-library/react";
import { http, HttpResponse } from "msw";
import { MemoryRouter, Route, Routes } from "react-router-dom";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import type { LightGridTaskInstanceSummary, TaskInstanceResponse } from "openapi/requests/types.gen";

import { server } from "src/mocks/server";
import { BaseWrapper, Wrapper } from "src/utils/Wrapper";

import { ClearGroupTaskInstanceDialog } from "./ClearGroupTaskInstanceDialog";
import ClearTaskInstanceDialog from "./ClearTaskInstanceDialog";

const DAG_ID = "test_dag";
const DAG_RUN_ID = "run_1";

const taskInstance: TaskInstanceResponse = {
  dag_display_name: DAG_ID,
  dag_id: DAG_ID,
  dag_run_id: DAG_RUN_ID,
  dag_version: null,
  duration: null,
  end_date: null,
  executor: null,
  executor_config: "{}",
  hostname: null,
  id: "ti_1",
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
  priority_weight: null,
  queue: null,
  queued_when: null,
  rendered_fields: undefined,
  rendered_map_index: null,
  run_after: "2025-01-01T00:00:00Z",
  scheduled_when: null,
  start_date: null,
  state: "skipped",
  task_display_name: "task_1",
  task_id: "task_1",
  trigger: null,
  triggerer_job: null,
  try_number: 1,
  unixname: null,
};

const group = { state: "skipped", task_id: "group_1" } as unknown as LightGridTaskInstanceSummary;

type Mutation = { requestBody: Record<string, unknown> };

const mutateMock = vi.fn<(mutation: Mutation) => void>();

vi.mock("src/queries/useClearTaskInstances", () => ({
  useClearTaskInstances: () => ({ isPending: false, mutate: mutateMock }),
}));

vi.mock("src/queries/useClearTaskInstancesDryRun", () => ({
  useClearTaskInstancesDryRun: () => ({
    data: { task_instances: [taskInstance], total_entries: 1 },
    isFetching: false,
    isPending: false,
  }),
  useClearTaskInstancesDryRuns: () => ({
    data: { task_instances: [taskInstance], total_entries: 1 },
    error: null,
    isFetching: false,
  }),
}));

beforeEach(() => {
  server.use(
    http.get(`/api/v2/dags/${DAG_ID}/details`, () => HttpResponse.json({})),
    http.get(`/api/v2/dags/${DAG_ID}/dagRuns/${DAG_RUN_ID}`, () => HttpResponse.json({ dag_versions: [] })),
  );
});
afterEach(() => {
  mutateMock.mockClear();
  localStorage.clear();
});

const renderTaskDialog = () =>
  render(<ClearTaskInstanceDialog onClose={vi.fn()} open taskInstance={taskInstance} />, {
    wrapper: Wrapper,
  });

const renderGroupDialog = () =>
  render(
    <BaseWrapper>
      <MemoryRouter initialEntries={[`/dags/${DAG_ID}/runs/${DAG_RUN_ID}`]}>
        <Routes>
          <Route
            element={<ClearGroupTaskInstanceDialog onClose={vi.fn()} open taskInstance={group} />}
            path="/dags/:dagId/runs/:runId"
          />
        </Routes>
      </MemoryRouter>
    </BaseWrapper>,
  );

describe.each([
  { name: "task instance dialog", renderDialog: renderTaskDialog },
  { name: "task group dialog", renderDialog: renderGroupDialog },
])("only skipped tasks in the $name", ({ renderDialog }) => {
  it.each([
    { expected: { only_failed: false, only_skipped: true }, first: "onlyFailed", second: "onlySkipped" },
    { expected: { only_failed: true, only_skipped: false }, first: "onlySkipped", second: "onlyFailed" },
    { expected: { only_failed: false, only_skipped: false }, first: "onlySkipped", second: "onlySkipped" },
  ])("sends $expected after clicking $first then $second", async ({ expected, first, second }) => {
    renderDialog();

    fireEvent.click(await screen.findByRole("button", { name: new RegExp(`options\\.${first}$`, "u") }));
    fireEvent.click(screen.getByRole("button", { name: new RegExp(`options\\.${second}$`, "u") }));
    expect(screen.queryAllByText(/onlySkippedInfo/iu)).toHaveLength(expected.only_skipped ? 1 : 0);

    const confirm = await screen.findByRole("button", { name: /modal\.confirm/iu });

    await waitFor(() => expect(confirm).toBeEnabled());
    fireEvent.click(confirm);

    await waitFor(() => expect(mutateMock).toHaveBeenCalledTimes(1));
    // The default "downstream" selection is not part of the exclusive pair, so it stays on.
    expect(mutateMock.mock.calls[0]?.[0].requestBody).toMatchObject({
      ...expected,
      include_downstream: true,
    });
  });
});
