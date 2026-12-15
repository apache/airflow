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
import { beforeEach, describe, expect, it, vi } from "vitest";

import type { GridRunsResponse, TaskInstanceResponse } from "openapi/requests/types.gen";

import { useGroups } from "src/context/groups";
import { Wrapper } from "src/utils/Wrapper";

import { TaskInstancesColumn } from "./TaskInstancesColumn";
import { TaskNames } from "./TaskNames";
import { buildMappedRows, getMappedCellKey } from "./useMappedRows";
import type { GridTask } from "./utils";

vi.mock("src/context/groups", () => ({ useGroups: vi.fn() }));

// maintain (mapped group, two map indexes) > optimize, checks (group) > rows_check
const leafIds = ["maintain.optimize", "maintain.checks.rows_check"];
const rows = buildMappedRows({
  expandedTaskIds: [],
  flatNodes: [
    { depth: 0, id: "maintain", is_mapped: true, isGroup: true, isOpen: true, label: "maintain" },
    { depth: 1, id: "maintain.optimize", is_mapped: true, label: "optimize" },
    { depth: 1, id: "maintain.checks", is_mapped: true, isGroup: true, isOpen: true, label: "checks" },
    { depth: 2, id: "maintain.checks.rows_check", is_mapped: true, label: "rows_check" },
  ],
  getPage: () => 0,
  groupLeafIds: new Map([
    ["maintain.checks", ["maintain.checks.rows_check"]],
    ["maintain", leafIds],
  ]),
  renderedLabels: new Map([["maintain.optimize|1", "cdm.orders"]]),
  totals: new Map([
    ["maintain.checks.rows_check", 2],
    ["maintain.optimize", 2],
  ]),
});

const run = { run_id: "run_1", state: "failed" } as GridRunsResponse;

const instance = (taskId: string, mapIndex: number, state: string) =>
  ({ dag_run_id: "run_1", map_index: mapIndex, state, task_id: taskId }) as unknown as TaskInstanceResponse;

const mappedCells = new Map(
  [
    instance("maintain.optimize", 0, "success"),
    instance("maintain.checks.rows_check", 0, "success"),
    instance("maintain.optimize", 1, "failed"),
    instance("maintain.checks.rows_check", 1, "upstream_failed"),
  ].map((ti) => [getMappedCellKey("run_1", ti.task_id, ti.map_index), ti]),
);

const toggleGroupId = vi.fn();
const setMappedPage = vi.fn();

beforeEach(() => {
  toggleGroupId.mockClear();
  setMappedPage.mockClear();
  vi.mocked(useGroups).mockReturnValue({
    mappedPages: {},
    mappedTaskIds: leafIds,
    openGroupIds: ["maintain", "maintain.checks"],
    setMappedPage,
    toggleGroupId,
  } as unknown as ReturnType<typeof useGroups>);
});

describe("an open mapped task group in the grid", () => {
  it("names each map index, then the group's tasks under it", () => {
    render(
      <Wrapper>
        <TaskNames nodes={rows} />
      </Wrapper>,
    );

    expect(screen.getByText("[0]")).toBeInTheDocument();
    expect(screen.getByText("[1] cdm.orders")).toBeInTheDocument();
    expect(screen.getAllByText("optimize")).toHaveLength(2);
    // A map index has no page of its own to open.
    expect(screen.getByText("[1] cdm.orders").closest("a")).toBeNull();
    expect(screen.getAllByText("optimize")[1]?.closest("a")).toHaveAttribute(
      "href",
      expect.stringContaining("/tasks/maintain.optimize/mapped/1"),
    );
  });

  it("opens and closes a task group inside it under every map index at once", () => {
    render(
      <Wrapper>
        <TaskNames nodes={rows} />
      </Wrapper>,
    );

    const toggles = screen
      .getAllByLabelText("grid.buttons.toggleGroup")
      .filter((toggle) => toggle.dataset.groupId === "maintain.checks");

    expect(toggles).toHaveLength(2);
    fireEvent.click(toggles[1] as HTMLElement);
    expect(toggleGroupId).toHaveBeenCalledWith("maintain.checks");
  });

  it("pages the group's map indexes from the group's row", () => {
    render(
      <Wrapper>
        <TaskNames nodes={[{ ...(rows[0] as GridTask), mapPage: 0, mapPageCount: 3 }]} />
      </Wrapper>,
    );

    fireEvent.click(screen.getByLabelText("pagination.nextPage"));
    expect(setMappedPage).toHaveBeenCalledWith("maintain", 1);
  });

  it("sums up each map index in one cell and shows each task's own instance", () => {
    render(
      <Wrapper>
        <TaskInstancesColumn mappedCells={mappedCells} nodes={rows} run={run} />
      </Wrapper>,
    );

    expect(screen.getByTestId("grid-run_1-maintain::0")).toHaveAttribute("data-state", "success");
    expect(screen.getByTestId("grid-run_1-maintain::1")).toHaveAttribute("data-state", "failed");
    expect(screen.getByTestId("grid-run_1-maintain.checks::1")).toHaveAttribute(
      "data-state",
      "upstream_failed",
    );
    expect(screen.getByTestId("grid-run_1-maintain.optimize::1").closest("a")).toHaveAttribute(
      "href",
      expect.stringContaining("/runs/run_1/tasks/maintain.optimize/mapped/1"),
    );
  });
});
