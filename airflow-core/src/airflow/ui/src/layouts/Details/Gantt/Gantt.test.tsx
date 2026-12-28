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
import type { PropsWithChildren } from "react";

import "@testing-library/jest-dom/vitest";
import { cleanup, render } from "@testing-library/react";
import { MemoryRouter, Route, Routes } from "react-router-dom";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import type * as OpenapiQueries from "openapi/queries";

import { TimezoneProvider } from "src/context/timezone";
import { BaseWrapper } from "src/utils/Wrapper";

import { Gantt } from "./Gantt";

const {
  mockGroups,
  mockMappedTaskInstances,
  mockStructure,
  mockUseGanttServiceGetGanttData,
  mockUseGridRuns,
  mockUseGridTiSummariesStream,
} = vi.hoisted(() => ({
  mockGroups: {
    mappedPages: {},
    mappedTaskIds: [] as Array<string>,
    openGroupIds: [] as Array<string>,
  },
  mockMappedTaskInstances: vi.fn(() => [] as Array<unknown>),
  mockStructure: { nodes: [] as Array<unknown> },
  mockUseGanttServiceGetGanttData: vi.fn((_params?: unknown, _key?: unknown, _options?: unknown) => ({
    data: undefined,
    isLoading: false,
  })),
  mockUseGridRuns: vi.fn(() => ({
    data: [
      {
        end_date: "2024-03-14T10:10:00Z",
        run_after: "2024-03-14T10:00:00Z",
        run_id: "run_1",
        start_date: "2024-03-14T10:00:00Z",
        state: "success",
      },
    ],
    isLoading: false,
  })),
  mockUseGridTiSummariesStream: vi.fn(() => ({
    summariesByRunId: new Map([["run_1", { task_instances: [] }]]),
  })),
}));

vi.mock("openapi/queries", async (importOriginal) => ({
  ...(await importOriginal<typeof OpenapiQueries>()),
  useGetGanttData: mockUseGanttServiceGetGanttData,
}));

vi.mock("src/queries/useGridRuns", () => ({
  useGridRuns: mockUseGridRuns,
}));

vi.mock("src/queries/useGridStructure", () => ({
  useGridStructure: () => ({ data: mockStructure.nodes, isLoading: false }),
}));

vi.mock("src/queries/useMappedTaskInstances", () => ({
  useMappedTaskInstances: mockMappedTaskInstances,
}));

vi.mock("src/queries/useGridTISummaries", () => ({
  useGridTiSummariesStream: mockUseGridTiSummariesStream,
}));

vi.mock("src/context/groups", () => ({
  useGroups: () => ({ ...mockGroups, setMappedPage: vi.fn(), toggleGroupId: vi.fn() }),
}));

const createWrapper =
  (initialEntries: Array<string>) =>
  ({ children }: PropsWithChildren) => (
    <BaseWrapper>
      <MemoryRouter initialEntries={initialEntries}>
        <TimezoneProvider>
          <Routes>
            <Route element={children} path="/dags/:dagId/runs/:runId" />
          </Routes>
        </TimezoneProvider>
      </MemoryRouter>
    </BaseWrapper>
  );

beforeEach(() => {
  mockUseGanttServiceGetGanttData.mockClear();
  mockUseGridRuns.mockClear();
  mockUseGridTiSummariesStream.mockClear();
  mockMappedTaskInstances.mockClear();
  mockGroups.mappedPages = {};
  mockGroups.mappedTaskIds = [];
  mockGroups.openGroupIds = [];
  mockStructure.nodes = [];
});

afterEach(cleanup);

describe("Gantt time range filter params", () => {
  it("shares the Grid's run query in the combined view", () => {
    render(<Gantt limit={10} offset={0} />, {
      wrapper: createWrapper(["/dags/test_dag/runs/run_1"]),
    });

    expect(mockUseGridRuns).toHaveBeenCalledWith({
      dagRunState: undefined,
      limit: 11,
      offset: 0,
      runAfterGte: undefined,
      runAfterLte: undefined,
      runIdPattern: undefined,
      runType: undefined,
      triggeringUser: undefined,
    });
  });

  it("passes the URL date window to the backend query", () => {
    render(<Gantt limit={10} />, {
      wrapper: createWrapper([
        "/dags/test_dag/runs/run_1" +
          "?start_date_gte=2024-03-14T10:00:00Z&start_date_lte=2024-03-14T10:05:00Z" +
          "&end_date_gte=2024-03-14T10:01:00Z&end_date_lte=2024-03-14T10:10:00Z",
      ]),
    });

    expect(mockUseGanttServiceGetGanttData).toHaveBeenCalledWith(
      {
        path: { dag_id: "test_dag", run_id: "run_1" },
        query: {
          end_date_gte: "2024-03-14T10:01:00Z",
          end_date_lte: "2024-03-14T10:10:00Z",
          start_date_gte: "2024-03-14T10:00:00Z",
          start_date_lte: "2024-03-14T10:05:00Z",
        },
      },
      undefined,
      expect.anything(),
    );
    expect(mockUseGridTiSummariesStream).toHaveBeenCalledWith({
      dagId: "test_dag",
      endDateGte: "2024-03-14T10:01:00Z",
      endDateLte: "2024-03-14T10:10:00Z",
      runIds: ["run_1"],
      startDateGte: "2024-03-14T10:00:00Z",
      startDateLte: "2024-03-14T10:05:00Z",
      states: ["success"],
    });
  });

  it("requests the full run when no date window is set", () => {
    render(<Gantt limit={10} />, {
      wrapper: createWrapper(["/dags/test_dag/runs/run_1"]),
    });

    expect(mockUseGanttServiceGetGanttData).toHaveBeenCalledWith(
      {
        path: { dag_id: "test_dag", run_id: "run_1" },
        query: {
          end_date_gte: undefined,
          end_date_lte: undefined,
          start_date_gte: undefined,
          start_date_lte: undefined,
        },
      },
      undefined,
      expect.anything(),
    );
  });
});

const instance = (mapIndex: number) => ({ dag_run_id: "run_1", map_index: mapIndex, task_id: "load" });

describe("Gantt mapped tasks", () => {
  it("asks for every try of the map indexes the expanded task lists", () => {
    mockStructure.nodes = [{ id: "load", is_mapped: true, label: "load" }];
    mockGroups.mappedTaskIds = ["load"];
    mockGroups.openGroupIds = ["load"];
    mockGroups.mappedPages = { load: 1 };
    mockMappedTaskInstances.mockReturnValue([
      {
        data: { task_instances: [instance(10), instance(11), instance(12)], total_entries: 13 },
        page: 1,
        runId: "run_1",
        taskId: "load",
      },
    ]);

    render(<Gantt limit={10} />, { wrapper: createWrapper(["/dags/test_dag/runs/run_1"]) });

    expect(mockMappedTaskInstances).toHaveBeenCalledWith({
      dagId: "test_dag",
      requests: [{ page: 1, runId: "run_1", runState: "success", taskId: "load" }],
    });
    expect(mockUseGanttServiceGetGanttData.mock.lastCall?.[0]).toMatchObject({
      query: { map_index_gte: 10, map_index_lte: 12, mapped_task_ids: ["load"] },
    });
  });

  it("leaves mapped instances out of the query while the task is collapsed", () => {
    mockStructure.nodes = [{ id: "load", is_mapped: true, label: "load" }];
    mockGroups.mappedTaskIds = ["load"];

    render(<Gantt limit={10} />, { wrapper: createWrapper(["/dags/test_dag/runs/run_1"]) });

    expect(mockUseGanttServiceGetGanttData.mock.lastCall?.[0]).not.toMatchObject({
      query: { mapped_task_ids: ["load"] },
    });
  });
});
