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

import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { renderHook, waitFor } from "@testing-library/react";
import { http, HttpResponse } from "msw";
import { afterEach, beforeEach, describe, expect, it } from "vitest";

import type { DAGRunResponse, EdgeResponse, NodeResponse } from "openapi/requests/types.gen";

import { server } from "src/mocks/server";

import { useAssetConditionStatus } from "./useAssetConditionStatus";

const DAG_ID = "consumer";
const OR_GATE = "dag:consumer-or-gate-0";
const AND_GATE = "dag:consumer-or-gate-0-and-gate-0";

// `schedule=(a & b) | c`, with `c` an unresolved Asset.ref(name="c").
const nodes: Array<NodeResponse> = [
  { id: "dag:consumer", label: DAG_ID, type: "dag" },
  { asset_condition_type: "or-gate", id: OR_GATE, label: OR_GATE, type: "asset-condition" },
  { asset_condition_type: "and-gate", id: AND_GATE, label: AND_GATE, type: "asset-condition" },
  { id: "asset:1", label: "a", type: "asset" },
  { id: "asset:2", label: "b", type: "asset" },
  { id: "asset-name-ref:c", label: "c", type: "asset-name-ref" },
];
const edges: Array<EdgeResponse> = [
  { source_id: OR_GATE, target_id: "dag:consumer" },
  { source_id: "asset-name-ref:c", target_id: OR_GATE },
  { source_id: AND_GATE, target_id: OR_GATE },
  { source_id: "asset:1", target_id: AND_GATE },
  { source_id: "asset:2", target_id: AND_GATE },
];

// The same schedule with `c` resolved: `(a & b) | c`.
const resolvedNodes = nodes.map((node): NodeResponse =>
  node.id === "asset-name-ref:c" ? { id: "asset:3", label: "c", type: "asset" } : node,
);
const resolvedEdges = edges.map((edge) =>
  edge.source_id === "asset-name-ref:c" ? { ...edge, source_id: "asset:3" } : edge,
);

// Another Dag on `a & Asset.ref(name="x")` in the same dependency graph.
const OTHER_GATE = "dag:other-and-gate-0";
const withOtherDagRef = {
  edges: [
    ...resolvedEdges,
    { source_id: OTHER_GATE, target_id: "dag:other" },
    { source_id: "asset:1", target_id: OTHER_GATE },
    { source_id: "asset-name-ref:x", target_id: OTHER_GATE },
  ],
  nodes: [
    ...resolvedNodes,
    { id: "dag:other", label: "other", type: "dag" },
    { asset_condition_type: "and-gate", id: OTHER_GATE, label: OTHER_GATE, type: "asset-condition" },
    { id: "asset-name-ref:x", label: "x", type: "asset-name-ref" },
  ] satisfies Array<NodeResponse>,
};

const assetEvent = (assetId: number, name: string) => ({
  asset_id: assetId,
  created_dagruns: [],
  id: assetId * 10,
  name,
  source_map_index: -1,
  timestamp: "2026-12-01T00:00:00Z",
  uri: `s3://bucket/${name}`,
});

const requestedUrls: Array<string> = [];
const recordRequest = ({ request }: { request: Request }) => {
  requestedUrls.push(new URL(request.url).pathname);
};

beforeEach(() => {
  requestedUrls.length = 0;
  server.events.on("request:start", recordRequest);
});

afterEach(() => {
  server.events.removeListener("request:start", recordRequest);
});

const mockDagEndpoints = (
  timetablePartitioned: boolean,
  {
    assetExpression = null,
    consumedAssetIds = [3],
  }: { assetExpression?: unknown; consumedAssetIds?: Array<number> } = {},
) => {
  server.use(
    http.get(`/api/v2/dags/${DAG_ID}/details`, () =>
      HttpResponse.json({
        asset_expression: assetExpression,
        dag_id: DAG_ID,
        timetable_partitioned: timetablePartitioned,
      }),
    ),
    http.get(`/ui/next_run_assets/${DAG_ID}`, () =>
      HttpResponse.json({
        events: [
          { id: 1, last_update: null, name: "a", uri: "s3://bucket/a" },
          { id: 2, last_update: null, name: "b", uri: "s3://bucket/b" },
          { id: 3, last_update: null, name: "c", uri: "s3://bucket/c" },
        ],
        scheduling_asset_count: 3,
      }),
    ),
    http.get(`/api/v2/dags/${DAG_ID}/assets/queuedEvents`, () =>
      HttpResponse.json({
        queued_events: [
          { asset_id: 1, created_at: "2026-12-01T00:00:00Z", dag_display_name: DAG_ID, dag_id: DAG_ID },
        ],
        total_entries: 1,
      }),
    ),
    http.get(`/api/v2/dags/${DAG_ID}/dagRuns/:runId/upstreamAssetEvents`, () =>
      HttpResponse.json({
        asset_events: consumedAssetIds.map((assetId) =>
          assetEvent(assetId, ["a", "b", "c"][assetId - 1] ?? ""),
        ),
        total_entries: consumedAssetIds.length,
      }),
    ),
  );
};

const renderStatus = (
  runId: string,
  dagRun?: Partial<DAGRunResponse>,
  graph: { edges: Array<EdgeResponse>; nodes: Array<NodeResponse> } = { edges, nodes },
) => {
  const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } });

  const rendered = renderHook(
    () =>
      useAssetConditionStatus({
        dagId: DAG_ID,
        dagRun: dagRun as DAGRunResponse | undefined,
        edges: graph.edges,
        nodes: graph.nodes,
        runId,
      }),
    {
      wrapper: ({ children }: { readonly children: ReactNode }) => (
        <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
      ),
    },
  );

  return { ...rendered, queryClient };
};

describe("useAssetConditionStatus", () => {
  it("counts the events queued toward the next run when no run is selected", async () => {
    mockDagEndpoints(false);
    const { result } = renderStatus("", undefined, { edges: resolvedEdges, nodes: resolvedNodes });

    // Three requests resolve in turn here: the Dag's details, then the next run and its queue.
    await waitFor(() => expect(result.current).toBeDefined(), { timeout: 5000 });

    expect(result.current?.conditions.get(AND_GATE)).toEqual({ met: 1, satisfied: false, total: 2 });
    expect(result.current?.conditions.get(OR_GATE)).toEqual({ met: 0, satisfied: false, total: 2 });
    expect(result.current?.queuedEvents.get("asset:1")).toBe("2026-12-01T00:00:00Z");
    expect(result.current?.queuedEvents.has("asset:2")).toBe(false);
  });

  it("counts the events an asset-triggered run consumed, matching an Asset.ref by name", async () => {
    mockDagEndpoints(false);
    const { result } = renderStatus("run_1", { dag_run_id: "run_1", run_type: "asset_triggered" });

    await waitFor(() => expect(result.current).toBeDefined());

    expect(result.current?.conditions.get(AND_GATE)).toEqual({ met: 0, satisfied: false, total: 2 });
    expect(result.current?.conditions.get(OR_GATE)).toEqual({ met: 1, satisfied: true, total: 2 });
    expect(result.current?.usedEdgeIds.has(`asset-name-ref:c-${OR_GATE}`)).toBe(true);
    expect(result.current?.queuedEvents.size).toBe(0);
  });

  it("shows no status for the next run when a condition takes an Asset.ref", async () => {
    mockDagEndpoints(false);
    const { queryClient, result } = renderStatus("");

    await waitFor(() => expect(requestedUrls).toContain(`/api/v2/dags/${DAG_ID}/assets/queuedEvents`));
    await waitFor(() => expect(queryClient.isFetching()).toBe(0));

    expect(result.current).toBeUndefined();
  });

  it("ignores an Asset.ref that only another Dag's condition takes", async () => {
    mockDagEndpoints(false);
    const { result } = renderStatus("", undefined, withOtherDagRef);

    await waitFor(() => expect(result.current).toBeDefined(), { timeout: 5000 });

    expect(result.current?.conditions.get(AND_GATE)).toEqual({ met: 1, satisfied: false, total: 2 });
    expect(result.current?.conditions.has(OTHER_GATE)).toBe(false);
  });

  it.each([
    { dagRun: undefined, runId: "", view: "the next run" },
    { dagRun: { dag_run_id: "run_1", run_type: "asset_triggered" as const }, runId: "run_1", view: "a run" },
  ])("shows no status for $view when the user can't read one of the inputs", async ({ dagRun, runId }) => {
    mockDagEndpoints(false, {
      assetExpression: {
        any: [
          {
            all: [
              { asset: { id: 1, name: "a", uri: "s3://bucket/a" } },
              { asset: { hidden: true, id: null } },
            ],
          },
          { asset: { id: 3, name: "c", uri: "s3://bucket/c" } },
        ],
      },
    });
    const { queryClient, result } = renderStatus(runId, dagRun, {
      edges: resolvedEdges,
      nodes: resolvedNodes,
    });

    await waitFor(() => expect(requestedUrls).toContain(`/api/v2/dags/${DAG_ID}/details`));
    await waitFor(() => expect(queryClient.isFetching()).toBe(0), { timeout: 5000 });

    expect(result.current).toBeUndefined();
  });

  it("shows no status for an asset-triggered run whose events don't meet the current condition", async () => {
    mockDagEndpoints(false, { consumedAssetIds: [1] });
    const { queryClient, result } = renderStatus("run_1", {
      dag_run_id: "run_1",
      run_type: "asset_triggered",
    });

    await waitFor(() => expect(requestedUrls.some((url) => url.endsWith("/upstreamAssetEvents"))).toBe(true));
    await waitFor(() => expect(queryClient.isFetching()).toBe(0));

    expect(result.current).toBeUndefined();
  });

  it("shows no status for a run the condition did not trigger", () => {
    mockDagEndpoints(false);
    const { result } = renderStatus("run_1", { dag_run_id: "run_1", run_type: "manual" });

    expect(result.current).toBeUndefined();
    expect(requestedUrls.some((url) => url.endsWith("/upstreamAssetEvents"))).toBe(false);
  });

  it("shows no status for a partitioned Dag without a selected run", async () => {
    mockDagEndpoints(true);
    const { queryClient, result } = renderStatus("");

    const hasLoadedDag = () =>
      queryClient
        .getQueryCache()
        .getAll()
        .some((query) => query.state.status === "success");

    await waitFor(() => expect(hasLoadedDag()).toBe(true));

    expect(result.current).toBeUndefined();
    expect(requestedUrls).toEqual([`/api/v2/dags/${DAG_ID}/details`]);
  });
});
