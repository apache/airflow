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
import { fireEvent, render, screen } from "@testing-library/react";
import { MemoryRouter, Route, Routes } from "react-router-dom";
import { afterEach, describe, expect, it, vi } from "vitest";

import { BaseWrapper } from "src/utils/Wrapper";

import { TaskLink } from "./TaskLink";

describe("TaskLink", () => {
  afterEach(() => {
    vi.unstubAllGlobals();
  });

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

  it("opens an extra link on Alt+click", () => {
    vi.stubGlobal("open", vi.fn());
    render(
      <MemoryRouter initialEntries={["/dags/test_dag/runs/test_run/tasks/one_try"]}>
        <Routes>
          <Route
            element={
              <TaskLink
                extraLinks={[{ name: "Triggered DAG", url: "https://example.com/run" }]}
                id="one_try"
                isExtraLinksFetched
                label="one_try"
              />
            }
            path="/dags/:dagId/runs/:runId/tasks/:taskId"
          />
        </Routes>
      </MemoryRouter>,
      { wrapper: BaseWrapper },
    );

    fireEvent.click(screen.getByRole("link", { name: "one_try" }), { altKey: true, button: 0 });
    expect(globalThis.open).toHaveBeenCalledWith("https://example.com/run", "_blank", "noopener");
  });
});
