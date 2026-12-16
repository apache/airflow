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

const mockDagEndpoints = (timetablePartitioned: boolean) => {
  server.use(
    http.get(`/api/v2/dags/${DAG_ID}/details`, () =>
      HttpResponse.json({ dag_id: DAG_ID, timetable_partitioned: timetablePartitioned }),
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
      HttpResponse.json({ asset_events: [assetEvent(3, "c")], total_entries: 1 }),
    ),
  );
};

const renderStatus = (runId: string, dagRun?: Partial<DAGRunResponse>) => {
  const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } });

  const rendered = renderHook(
    () =>
      useAssetConditionStatus({
        dagId: DAG_ID,
        dagRun: dagRun as DAGRunResponse | undefined,
        edges,
        nodes,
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
    const { result } = renderStatus("");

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
