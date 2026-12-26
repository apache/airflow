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

import type { LightGridTaskInstanceSummary } from "openapi/requests/types.gen";

import { server } from "src/mocks/server";
import { Wrapper } from "src/utils/Wrapper";

import { ClearGroupTaskInstanceDialog } from "./ClearGroupTaskInstanceDialog";

const DAG_ID = "test_dag";
const DAG_RUN_ID = "run_1";

vi.mock("react-router-dom", async () => {
  const actual = await vi.importActual("react-router-dom");

  return {
    ...actual,
    useParams: () => ({ dagId: DAG_ID, runId: DAG_RUN_ID }),
  };
});

const groupTaskInstance: LightGridTaskInstanceSummary = {
  child_states: { success: 1 },
  dag_version_number: 1,
  max_end_date: null,
  min_start_date: null,
  state: "success",
  task_display_name: "Group 1",
  task_id: "group_1",
};

describe("ClearGroupTaskInstanceDialog", () => {
  it.each([
    { expected: true, state: "success" },
    { expected: true, state: "failed" },
    { expected: false, state: "running" },
    { expected: false, state: "queued" },
  ])("shows finished run warning=$expected when dagRun.state=$state", async ({ expected, state }) => {
    server.use(
      http.get(`/api/v2/dags/${DAG_ID}`, () =>
        HttpResponse.json({
          bundle_version: null,
          dag_id: DAG_ID,
          latest_dag_version: null,
          rerun_with_latest_version: null,
        }),
      ),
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
        HttpResponse.json({ task_instances: [{ id: "ti_1", task_id: "group_1.t1" }], total_entries: 1 }),
      ),
    );

    render(<ClearGroupTaskInstanceDialog onClose={vi.fn()} open taskInstance={groupTaskInstance} />, {
      wrapper: Wrapper,
    });

    await waitFor(() => expect(screen.getByRole("button", { name: /confirm/iu })).toBeEnabled());

    await waitFor(() => {
      const warning = screen.queryByText(/finishedRunWarning/iu);

      if (expected) {
        expect(warning).toBeVisible();
      } else {
        expect(warning).toBeNull();
      }
    });
  });
});
