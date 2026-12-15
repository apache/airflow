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
import { render } from "@testing-library/react";
import { ReactFlow } from "@xyflow/react";
import { afterEach, describe, expect, it, vi } from "vitest";

import { useDagRunServiceGetDagRun, useStructureServiceStructureData } from "openapi/queries";

import { useAssetConditionStatus } from "src/layouts/Details/Graph/hooks/useAssetConditionStatus";

import type { EdgeData } from "src/components/Graph/reactflowUtils";
import { useGraphLayout } from "src/components/Graph/useGraphLayout";

import { SHOW_ALL_DEPENDENCIES_KEY, showAllDependenciesKey } from "src/constants/localStorage";
import { useGroups } from "src/context/groups";
import { useDependencyGraph } from "src/queries/useDependencyGraph";
import { useGridTiSummariesStream } from "src/queries/useGridTISummaries.ts";
import { useMappedTaskInstances } from "src/queries/useMappedTaskInstances";
import { Wrapper } from "src/utils/Wrapper";

import { Graph } from "./Graph";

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

vi.mock("src/layouts/Details/Graph/hooks/useAssetConditionStatus", () => ({
  useAssetConditionStatus: vi.fn(() => undefined),
}));

vi.mock("src/queries/useGridTISummaries.ts", () => ({
  useGridTiSummariesStream: vi.fn(() => ({ summariesByRunId: new Map() })),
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
    ReactFlow: vi.fn(() => null),
    useReactFlow: vi.fn(() => ({ fitView: vi.fn(), getZoom: vi.fn() })),
  };
});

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

describe("Graph", () => {
  afterEach(() => {
    localStorage.clear();
  });

  it("uses the Dag's own dependencies choice over the default", () => {
    localStorage.setItem(SHOW_ALL_DEPENDENCIES_KEY, "true");
    localStorage.setItem(showAllDependenciesKey("test_dag"), "false");
    mockParams = { dagId: "test_dag" };
    render(<Graph />, { wrapper: Wrapper });

    expect(vi.mocked(useDependencyGraph)).toHaveBeenLastCalledWith("dag:test_dag", { enabled: false });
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

const GATE = "dag:test_dag-and-gate-0";
const flowNode = (id: string, type: string) => ({
  data: { id, label: id, type },
  id,
  position: { x: 0, y: 0 },
  type,
});
const flowEdge = (source: string, target: string) => ({
  data: { rest: { id: `${source}-${target}`, sources: [source], targets: [target] } },
  id: `${source}-${target}`,
  source,
  target,
  type: "custom",
});

const renderGraph = (
  status: ReturnType<typeof useAssetConditionStatus>,
  dagRun: typeof mockDagRun | undefined = undefined,
) => {
  mockParams = dagRun === undefined ? { dagId: "test_dag" } : { dagId: "test_dag", runId: dagRun.run_id };
  vi.mocked(useDagRunServiceGetDagRun).mockReturnValue({
    data: dagRun,
    isLoading: false,
  } as ReturnType<typeof useDagRunServiceGetDagRun>);
  vi.mocked(useGraphLayout).mockReturnValue({
    data: {
      edges: [flowEdge("asset:1", GATE), flowEdge("asset:2", GATE), flowEdge(GATE, "dag:test_dag")],
      nodes: [
        flowNode("dag:test_dag", "dag"),
        flowNode(GATE, "asset-condition"),
        flowNode("asset:1", "asset"),
        flowNode("asset:2", "asset"),
      ],
    },
    isPending: false,
  } as unknown as ReturnType<typeof useGraphLayout>);
  vi.mocked(useAssetConditionStatus).mockReturnValue(status);

  render(<Graph />, { wrapper: Wrapper });

  const props = vi.mocked(ReactFlow).mock.lastCall?.[0];
  const edgeRest = (id: string) =>
    (props?.edges?.find((edge) => edge.id === id)?.data as EdgeData | undefined)?.rest;

  return { edgeRest, props };
};

describe("Graph asset condition status", () => {
  it("highlights no input of the Dag's condition while its status is unknown", () => {
    const { edgeRest } = renderGraph(undefined);

    expect(edgeRest(`asset:2-${GATE}`)?.isSelected).toBeFalsy();
    expect(edgeRest(`${GATE}-dag:test_dag`)?.isSelected).toBeFalsy();
  });

  it("highlights no input of the Dag's condition for a run the condition didn't trigger", () => {
    const { edgeRest } = renderGraph(undefined, mockDagRun);

    expect(edgeRest(`asset:2-${GATE}`)?.isSelected).toBeFalsy();
  });

  it("bolds only the used inputs once the status is known", () => {
    const { edgeRest, props } = renderGraph({
      conditions: new Map([[GATE, { met: 1, satisfied: false, total: 2 }]]),
      fadedEdgeIds: new Set(),
      fadedNodeIds: new Set(),
      queuedEvents: new Map([["asset:1", "2026-12-01T00:00:00Z"]]),
      usedEdgeIds: new Set([`asset:1-${GATE}`]),
    });

    expect(edgeRest(`asset:1-${GATE}`)).toMatchObject({ isSelected: false, isUsed: true });
    expect(edgeRest(`asset:2-${GATE}`)?.isSelected).toBeFalsy();
    expect(edgeRest(`asset:2-${GATE}`)?.isUsed).toBeFalsy();
    expect(props?.nodes?.find((node) => node.id === GATE)?.data.conditionStatus).toEqual({
      met: 1,
      satisfied: false,
      total: 2,
    });
    expect(props?.nodes?.find((node) => node.id === "asset:1")?.data.queuedEventTimestamp).toBe(
      "2026-12-01T00:00:00Z",
    );
  });

  it("fades the inputs that met nothing", () => {
    const { edgeRest, props } = renderGraph({
      conditions: new Map([[GATE, { met: 1, satisfied: true, total: 2 }]]),
      fadedEdgeIds: new Set([`asset:2-${GATE}`]),
      fadedNodeIds: new Set(["asset:2"]),
      queuedEvents: new Map(),
      usedEdgeIds: new Set([`asset:1-${GATE}`, `${GATE}-dag:test_dag`]),
    });
    const nodeStyle = (id: string) => props?.nodes?.find((node) => node.id === id)?.style;

    expect(edgeRest(`asset:2-${GATE}`)).toMatchObject({ isFaded: true, isUsed: false });
    expect(edgeRest(`asset:1-${GATE}`)).toMatchObject({ isFaded: false, isUsed: true });
    expect(nodeStyle("asset:2")).toMatchObject({ opacity: 0.6 });
    expect(nodeStyle("asset:1")).toBeUndefined();
  });
});
