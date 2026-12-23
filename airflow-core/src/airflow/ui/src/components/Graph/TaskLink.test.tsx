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
import { render, screen } from "@testing-library/react";
import { MemoryRouter, Route, Routes } from "react-router-dom";
import { describe, expect, it } from "vitest";

import { BaseWrapper } from "src/utils/Wrapper";
import { taskNodeSeparator } from "src/utils/assetGraph";

import { TaskLink } from "./TaskLink";

describe("TaskLink", () => {
  it("removes execution-specific selectors when linking to another aggregate task", () => {
    render(
      <MemoryRouter
        initialEntries={[
          "/dags/test_dag/runs/test_run/tasks/three_tries?try_number=2&log_level=error&region_id=11111111-1111-4111-8111-111111111111&region_index=3",
        ]}
      >
        <Routes>
          <Route
            element={<TaskLink id="one_try" label="one_try" />}
            path="/dags/:dagId/runs/:runId/tasks/:taskId"
          />
        </Routes>
      </MemoryRouter>,
      { wrapper: BaseWrapper },
    );

    expect(screen.getByRole("link", { name: "one_try" })).toHaveAttribute(
      "href",
      "/dags/test_dag/runs/test_run/tasks/one_try?log_level=error",
    );
  });

  it("links to the task overview when the run has no task instance", () => {
    render(
      <MemoryRouter initialEntries={["/dags/test_dag/runs/test_run/tasks/other_task"]}>
        <Routes>
          <Route
            element={<TaskLink hasTaskInstance={false} id="missing_task" label="missing_task" />}
            path="/dags/:dagId/runs/:runId/tasks/:taskId"
          />
        </Routes>
      </MemoryRouter>,
      { wrapper: BaseWrapper },
    );

    expect(screen.getByRole("link", { name: "missing_task" })).toHaveAttribute(
      "href",
      "/dags/test_dag/tasks/missing_task",
    );
  });

  it.each([
    { expected: "/dags/test_dag/runs/test_run/tasks/load/graph", id: "load" },
    // Clicking the selected task deselects it.
    { expected: "/dags/test_dag/runs/test_run/graph", id: "selected" },
    { expected: "/dags/other_dag/runs/test_run/tasks/load", id: `task:other_dag${taskNodeSeparator}load` },
  ])("keeps the Graph tab open within the Dag: $expected", ({ expected, id }) => {
    render(
      <MemoryRouter initialEntries={["/dags/test_dag/runs/test_run/tasks/selected/graph"]}>
        <Routes>
          <Route
            element={<TaskLink id={id} label="load" />}
            path="/dags/:dagId/runs/:runId/tasks/:taskId/graph"
          />
        </Routes>
      </MemoryRouter>,
      { wrapper: BaseWrapper },
    );

    expect(screen.getByRole("link")).toHaveAttribute("href", expected);
  });
});
