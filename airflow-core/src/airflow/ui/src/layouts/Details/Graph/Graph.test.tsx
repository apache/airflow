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
import type { ReactNode } from "react";

import { act, fireEvent, render, screen } from "@testing-library/react";
import { ReactFlow } from "@xyflow/react";
import { describe, expect, it, vi } from "vitest";

import { useDagRunServiceGetDagRun, useStructureServiceStructureData } from "openapi/queries";

import type { CustomNodeProps } from "src/components/Graph/reactflowUtils";
import { useGraphLayout } from "src/components/Graph/useGraphLayout";

import { useGroups } from "src/context/groups";
import useSelectedVersion from "src/hooks/useSelectedVersion";
import { useGridTiSummariesStream } from "src/queries/useGridTISummaries.ts";
import { useMappedTaskInstances } from "src/queries/useMappedTaskInstances";
import { Wrapper } from "src/utils/Wrapper";

import { Graph } from "./Graph";
import { useHistoricalTaskDurations } from "./hooks/useHistoricalTaskDurations";

// testsSetup.ts globally mocks Graph to null so full-page tests don't need to
// stub ELK layout data. Unmock it here so we test the real component.
vi.unmock("src/layouts/Details/Graph/Graph");

let mockParams: Record<string, string> = { dagId: "test_dag" };

vi.mock("react-router-dom", async () => {
  const actual = await vi.importActual("react-router-dom");

  return {
    ...actual,
    useParams: () => mockParams,
    useSearchParams: () => [new URLSearchParams()],
  };
});

vi.mock("openapi/queries", () => ({
  useDagRunServiceGetDagRun: vi.fn(() => ({ data: undefined, isLoading: false })),
  useStructureServiceStructureData: vi.fn(() => ({ data: { edges: [], nodes: [] } })),
}));

vi.mock("src/queries/useDependencyGraph", () => ({
  useDependencyGraph: vi.fn(() => ({ data: { edges: [], nodes: [] } })),
}));

vi.mock("src/components/Graph/useGraphLayout", () => ({
  useGraphLayout: vi.fn(() => ({ data: { edges: [], nodes: [] } })),
}));

vi.mock("src/queries/useGridTISummaries.ts", () => ({
  useGridTiSummariesStream: vi.fn(() => ({ summariesByRunId: new Map() })),
}));

vi.mock("./hooks/useHistoricalTaskDurations", () => ({
  useHistoricalTaskDurations: vi.fn(() => ({
    durations: new Map<string, number>(),
    isError: false,
    isLoading: false,
  })),
}));

vi.mock("src/queries/useMappedTaskInstances", () => ({
  useMappedTaskInstances: vi.fn(() => []),
}));

vi.mock("src/hooks/useSelectedVersion", () => ({
  default: vi.fn(() => 1),
}));

const { collapsedGroups } = vi.hoisted(() => ({
  collapsedGroups: {
    allGroupIds: [],
    mappedPages: {},
    mappedTaskIds: [],
    openGroupIds: [],
    setAllGroupIds: vi.fn(),
  },
}));

vi.mock("src/context/groups", () => ({
  useGroups: vi.fn(() => collapsedGroups),
}));

vi.mock("@xyflow/react", async () => {
  const actual = await vi.importActual("@xyflow/react");

  return {
    ...actual,
    Background: () => null,
    MiniMap: () => null,
    Panel: ({ children }: { readonly children?: ReactNode }) => children ?? null,
    ReactFlow: vi.fn(({ children }: { readonly children?: ReactNode }) => children ?? null),
    useReactFlow: vi.fn(() => ({ fitView: vi.fn(), getZoom: vi.fn() })),
  };
});

vi.mock("./components/GraphControls", () => ({
  GraphControls: () => null,
}));

vi.mock("./components/FitViewOnLayout", () => ({
  FitViewOnLayout: () => null,
}));

const mockDagRun = {
  bundle_version: null,
  conf: null,
  dag_display_name: "test_dag",
  dag_id: "test_dag",
  dag_versions: [],
  end_date: null,
  has_missed_deadline: false,
  logical_date: null,
  note: null,
  partition_key: null,
  queued_at: null,
  run_after: "2025-01-01T00:00:00Z",
  run_id: "run_1",
  run_type: "manual" as const,
  start_date: "2025-01-01T00:00:01Z",
  state: "running" as const,
  triggered_by: "ui" as const,
  triggering_user_name: null,
};

const selectTask = (id: string) => {
  const node = vi.mocked(ReactFlow).mock.lastCall?.[0].nodes?.find((item) => item.id === id);
  const onSelect = (node?.data as CustomNodeProps | undefined)?.onLongestPathSelect;

  expect(onSelect).toBeDefined();
  act(() => {
    onSelect?.(id);
  });
};

describe("Graph", () => {
  it("highlights a collapsed task group and its connecting edges", () => {
    mockParams = { dagId: "test_dag" };

    vi.mocked(useStructureServiceStructureData).mockReturnValue({
      data: {
        edges: [
          { source_id: "A", target_id: "join" },
          { source_id: "join", target_id: "C" },
          { source_id: "C", target_id: "D" },
        ],
        nodes: [
          { id: "A", type: "task" },
          {
            children: [
              {
                children: [
                  { id: "join", type: "join" },
                  { id: "C", type: "task" },
                ],
                id: "nested",
                type: "task",
              },
            ],
            id: "group",
            type: "task",
          },
          { id: "D", type: "task" },
        ],
      },
    } as unknown as ReturnType<typeof useStructureServiceStructureData>);

    vi.mocked(useHistoricalTaskDurations).mockReturnValue({
      durations: new Map([
        ["A", 2],
        ["C", 6],
        ["D", 1],
      ]),
      isError: false,
      isLoading: false,
    });

    vi.mocked(useGraphLayout).mockReturnValue({
      data: {
        edges: [
          { data: { rest: {} }, id: "A-group", source: "A", target: "group" },
          { data: { rest: {} }, id: "group-D", source: "group", target: "D" },
        ],
        nodes: ["A", "group", "D"].map((id) => ({
          data: { isGroup: id === "group", label: id },
          id,
          position: { x: 0, y: 0 },
          type: "task",
        })),
      },
    } as unknown as ReturnType<typeof useGraphLayout>);

    try {
      render(<Graph />, { wrapper: Wrapper });
      fireEvent.click(screen.getByRole("button", { pressed: false }));

      selectTask("A");
      selectTask("D");

      const graph = vi.mocked(ReactFlow).mock.lastCall?.[0];

      expect(graph?.nodes?.find((node) => node.id === "group")?.data.isOnLongestPath).toBe(true);
      expect(graph?.edges?.find((edge) => edge.id === "A-group")).toMatchObject({
        data: { rest: { isOnLongestPath: true } },
      });

      expect(graph?.edges?.find((edge) => edge.id === "group-D")).toMatchObject({
        data: { rest: { isOnLongestPath: true } },
      });
    } finally {
      vi.mocked(useStructureServiceStructureData).mockReturnValue({
        data: { edges: [], nodes: [] },
      } as unknown as ReturnType<typeof useStructureServiceStructureData>);

      vi.mocked(useHistoricalTaskDurations).mockReturnValue({
        durations: new Map(),
        isError: false,
        isLoading: false,
      });

      vi.mocked(useGraphLayout).mockReturnValue({
        data: { edges: [], nodes: [] },
      } as unknown as ReturnType<typeof useGraphLayout>);
    }
  });

  it("preloads historical durations and resets path mode when the DAG version changes", () => {
    mockParams = { dagId: "test_dag" };
    vi.mocked(useSelectedVersion).mockReturnValue(1);

    try {
      const { rerender } = render(<Graph />, { wrapper: Wrapper });

      fireEvent.click(screen.getByRole("button", { pressed: false }));
      expect(vi.mocked(useHistoricalTaskDurations)).toHaveBeenLastCalledWith("test_dag", 1, true);

      vi.mocked(useSelectedVersion).mockReturnValue(2);
      rerender(<Graph />);

      expect(screen.getByRole("button", { pressed: false })).toBeInTheDocument();

      vi.mocked(useSelectedVersion).mockReturnValue(1);
      rerender(<Graph />);

      expect(screen.getByRole("button", { pressed: false })).toBeInTheDocument();
      expect(vi.mocked(useHistoricalTaskDurations)).toHaveBeenLastCalledWith("test_dag", 1, false);
    } finally {
      vi.mocked(useSelectedVersion).mockReturnValue(1);
    }
  });

  it("passes states to useGridTiSummariesStream when a runId is present", () => {
    mockParams = { dagId: "test_dag", runId: "run_1" };
    vi.mocked(useDagRunServiceGetDagRun).mockReturnValue({
      data: mockDagRun,
      isLoading: false,
    } as ReturnType<typeof useDagRunServiceGetDagRun>);

    render(<Graph />, { wrapper: Wrapper });

    expect(vi.mocked(useGridTiSummariesStream)).toHaveBeenCalledWith(
      expect.objectContaining({
        runIds: ["run_1"],
        states: ["running"],
      }),
    );
  });

  it("passes undefined states while dag run is still loading", () => {
    mockParams = { dagId: "test_dag", runId: "run_1" };
    vi.mocked(useDagRunServiceGetDagRun).mockReturnValue({
      data: undefined,
      isLoading: true,
    } as ReturnType<typeof useDagRunServiceGetDagRun>);

    render(<Graph />, { wrapper: Wrapper });

    expect(vi.mocked(useGridTiSummariesStream)).toHaveBeenCalledWith(
      expect.objectContaining({
        runIds: ["run_1"],
        states: undefined,
      }),
    );
  });

  it("passes undefined states to useGridTiSummariesStream when there is no runId", () => {
    mockParams = { dagId: "test_dag" };
    vi.mocked(useDagRunServiceGetDagRun).mockReturnValue({
      data: undefined,
      isLoading: false,
    } as ReturnType<typeof useDagRunServiceGetDagRun>);

    render(<Graph />, { wrapper: Wrapper });

    expect(vi.mocked(useGridTiSummariesStream)).toHaveBeenCalledWith(
      expect.objectContaining({
        runIds: [],
        states: undefined,
      }),
    );
  });

  it("sizes an expanded mapped task's node for the map indexes of its page and the pager", () => {
    mockParams = { dagId: "test_dag", runId: "run_1" };
    vi.mocked(useGroups).mockReturnValue({
      allGroupIds: [],
      mappedPages: { load: 1 },
      mappedTaskIds: ["load"],
      openGroupIds: ["load"],
      setAllGroupIds: vi.fn(),
    } as unknown as ReturnType<typeof useGroups>);
    vi.mocked(useMappedTaskInstances).mockReturnValue([
      {
        data: { task_instances: [{ map_index: 10 }, { map_index: 11 }], total_entries: 12 },
        page: 1,
        runId: "run_1",
        taskId: "load",
      },
    ] as unknown as ReturnType<typeof useMappedTaskInstances>);

    render(<Graph />, { wrapper: Wrapper });

    expect(vi.mocked(useMappedTaskInstances)).toHaveBeenCalledWith({
      dagId: "test_dag",
      requests: [{ page: 1, runId: "run_1", taskId: "load" }],
    });
    expect(vi.mocked(useGraphLayout)).toHaveBeenCalledWith(
      // Two map indexes on this page, plus a row for the pager since 12 entries span two pages.
      expect.objectContaining({ mappedRowCounts: { load: 3 } }),
    );
    vi.mocked(useGroups).mockReturnValue(collapsedGroups as unknown as ReturnType<typeof useGroups>);
    vi.mocked(useMappedTaskInstances).mockReturnValue([]);
  });
  it("lists no map indexes for a mapped task inside a collapsed group", () => {
    mockParams = { dagId: "test_dag", runId: "run_1" };
    vi.mocked(useStructureServiceStructureData).mockReturnValue({
      data: {
        edges: [],
        nodes: [
          {
            children: [{ id: "ingest.load", is_mapped: true, label: "load" }],
            id: "ingest",
            label: "ingest",
          },
        ],
      },
    } as unknown as ReturnType<typeof useStructureServiceStructureData>);
    vi.mocked(useGroups).mockReturnValue({
      ...collapsedGroups,
      mappedTaskIds: ["ingest.load"],
      openGroupIds: ["ingest.load"],
    } as unknown as ReturnType<typeof useGroups>);

    render(<Graph />, { wrapper: Wrapper });

    expect(vi.mocked(useMappedTaskInstances)).toHaveBeenCalledWith({ dagId: "test_dag", requests: [] });
    vi.mocked(useStructureServiceStructureData).mockReturnValue({
      data: { edges: [], nodes: [] },
    } as unknown as ReturnType<typeof useStructureServiceStructureData>);
    vi.mocked(useGroups).mockReturnValue(collapsedGroups as unknown as ReturnType<typeof useGroups>);
  });

  it("keeps the usual node size for a mapped task with no map indexes", () => {
    mockParams = { dagId: "test_dag", runId: "run_1" };
    vi.mocked(useGroups).mockReturnValue({
      ...collapsedGroups,
      mappedTaskIds: ["load"],
      openGroupIds: ["load"],
    } as unknown as ReturnType<typeof useGroups>);
    vi.mocked(useMappedTaskInstances).mockReturnValue([
      {
        data: { task_instances: [], total_entries: 0 },
        isPlaceholderData: false,
        page: 0,
        runId: "run_1",
        taskId: "load",
      },
    ]);

    render(<Graph />, { wrapper: Wrapper });

    expect(vi.mocked(useGraphLayout)).toHaveBeenLastCalledWith(
      expect.objectContaining({ mappedRowCounts: {} }),
    );
    vi.mocked(useGroups).mockReturnValue(collapsedGroups as unknown as ReturnType<typeof useGroups>);
    vi.mocked(useMappedTaskInstances).mockReturnValue([]);
  });
});
