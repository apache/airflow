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
import { describe, expect, it } from "vitest";

import { getDagsUiOptions, UseGetDagDetailsKeyFn, UseGetDagKeyFn } from "openapi/queries";
import type { DagWithLatestDagRunsCollectionResponse } from "openapi/requests/types.gen";

import { server } from "src/mocks/server";
import { useTogglePause } from "src/queries/useTogglePause";

const DAG_ID = "dag_under_test";

const buildDagsList = (isPaused: boolean): DagWithLatestDagRunsCollectionResponse => ({
  dags: [
    {
      asset_expression: null,
      bundle_name: null,
      bundle_version: null,
      dag_display_name: DAG_ID,
      dag_id: DAG_ID,
      description: null,
      file_token: "",
      fileloc: "/dags/dag.py",
      has_import_errors: false,
      has_task_concurrency_limits: false,
      has_unfinished_runs: false,
      is_favorite: false,
      is_paused: isPaused,
      is_stale: false,
      last_expired: null,
      last_parsed_time: null,
      latest_dag_runs: [],
      max_active_runs: 16,
      max_active_tasks: 16,
      max_consecutive_failed_dag_runs: 0,
      next_dagrun_create_after: null,
      next_dagrun_data_interval_end: null,
      next_dagrun_data_interval_start: null,
      next_dagrun_logical_date: null,
      next_dagrun_run_after: null,
      owners: ["airflow"],
      pending_actions: 0,
      scheduling_state: isPaused ? "paused" : "active",
      tags: [],
      timetable_description: null,
      timetable_partitioned: false,
      timetable_summary: null,
    } as unknown as DagWithLatestDagRunsCollectionResponse["dags"][number],
  ],
  total_entries: 1,
});

const createWrapper =
  (queryClient: QueryClient) =>
  ({ children }: { readonly children: ReactNode }) => (
    <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
  );

const seedClient = (initialIsPaused: boolean) => {
  const queryClient = new QueryClient({
    defaultOptions: {
      mutations: { retry: false },
      queries: { gcTime: Infinity, retry: false, staleTime: Infinity },
    },
  });
  const params = { path: { dag_id: DAG_ID } };
  const dagKey = UseGetDagKeyFn(params);
  const dagDetailsKey = UseGetDagDetailsKeyFn(params);
  const dagsListKey = getDagsUiOptions({ query: { dag_runs_limit: 1 } }).queryKey;
  // A sibling list query with a different filter (paused=false), so tests can verify the
  // prefix-keyed optimistic write and invalidation reach every dags-list cache, not just one.
  const filteredListKey = getDagsUiOptions({ query: { dag_runs_limit: 1, paused: false } }).queryKey;

  const [dag] = buildDagsList(initialIsPaused).dags;

  queryClient.setQueryData(dagKey, dag);
  queryClient.setQueryData(dagDetailsKey, { ...dag, doc_md: "Details" });
  queryClient.setQueryData(dagsListKey, buildDagsList(initialIsPaused));
  queryClient.setQueryData(filteredListKey, buildDagsList(initialIsPaused));

  return { dagDetailsKey, dagKey, dagsListKey, filteredListKey, queryClient };
};

describe("useTogglePause", () => {
  it("optimistically pauses the Dag in both detail caches and all filtered lists before the response", async () => {
    let respond: (() => void) | undefined;
    const response = new Promise<void>((resolve) => {
      respond = resolve;
    });

    server.use(
      http.patch("*/api/v2/dags/:dagId", async () => {
        await response;

        return HttpResponse.json({ dag_id: DAG_ID, is_paused: true });
      }),
    );

    const { dagDetailsKey, dagKey, dagsListKey, filteredListKey, queryClient } = seedClient(false);
    const { result } = renderHook(() => useTogglePause({ dagId: DAG_ID }), {
      wrapper: createWrapper(queryClient),
    });

    result.current.mutate({ body: { is_paused: true }, path: { dag_id: DAG_ID } });

    try {
      const paused = { is_paused: true, scheduling_state: "paused" };

      await waitFor(() => expect(queryClient.getQueryData(dagKey)).toMatchObject(paused));
      expect(queryClient.getQueryData(dagDetailsKey)).toMatchObject({ ...paused, doc_md: "Details" });
      expect(queryClient.getQueryData(dagsListKey)?.dags[0]).toMatchObject(paused);
      expect(queryClient.getQueryData(filteredListKey)?.dags[0]).toMatchObject(paused);
    } finally {
      respond?.();
    }

    await waitFor(() => expect(result.current.isSuccess).toBe(true));
    // Post-settle the cache still reflects the new value.
    const settled = queryClient.getQueryData(dagsListKey);

    expect(settled?.dags[0]?.is_paused).toBe(true);
  });

  it("rolls back the optimistic update when the server rejects the change", async () => {
    server.use(http.patch("*/api/v2/dags/:dagId", () => new HttpResponse(null, { status: 500 })));

    const { dagDetailsKey, dagKey, dagsListKey, queryClient } = seedClient(false);
    const { result } = renderHook(() => useTogglePause({ dagId: DAG_ID }), {
      wrapper: createWrapper(queryClient),
    });

    result.current.mutate({ body: { is_paused: true }, path: { dag_id: DAG_ID } });

    await waitFor(() => expect(result.current.isError).toBe(true));

    const cached = queryClient.getQueryData(dagsListKey);

    expect(queryClient.getQueryData(dagKey)).toMatchObject({ is_paused: false, scheduling_state: "active" });
    expect(queryClient.getQueryData(dagDetailsKey)).toMatchObject({
      doc_md: "Details",
      is_paused: false,
      scheduling_state: "active",
    });
    expect(cached?.dags[0]?.is_paused).toBe(false);
    expect(cached?.dags[0]?.scheduling_state).toBe("active");
  });

  it("optimistically marks a Dag as draining without hard-pausing it", async () => {
    server.use(
      http.patch("*/api/v2/dags/:dagId", () =>
        HttpResponse.json({ dag_id: DAG_ID, is_paused: false, scheduling_state: "draining" }),
      ),
    );

    const { dagsListKey, queryClient } = seedClient(false);
    const { result } = renderHook(() => useTogglePause({ dagId: DAG_ID }), {
      wrapper: createWrapper(queryClient),
    });

    result.current.mutate({ body: { scheduling_state: "draining" }, path: { dag_id: DAG_ID } });

    await waitFor(() => {
      const dag = queryClient.getQueryData(dagsListKey)?.dags[0];

      expect(dag?.is_paused).toBe(false);
      expect(dag?.scheduling_state).toBe("draining");
    });
  });

  it("invalidates the dags list query on settle so filtered lists refetch", async () => {
    server.use(
      http.patch("*/api/v2/dags/:dagId", () => HttpResponse.json({ dag_id: DAG_ID, is_paused: true })),
    );

    const { dagDetailsKey, dagKey, dagsListKey, filteredListKey, queryClient } = seedClient(false);
    const { result } = renderHook(() => useTogglePause({ dagId: DAG_ID }), {
      wrapper: createWrapper(queryClient),
    });

    result.current.mutate({ body: { is_paused: true }, path: { dag_id: DAG_ID } });

    await waitFor(() => expect(result.current.isSuccess).toBe(true));

    expect(queryClient.getQueryState(dagKey)?.isInvalidated).toBe(true);
    expect(queryClient.getQueryState(dagDetailsKey)?.isInvalidated).toBe(true);

    // Both the seeded list and a sibling list with a different filter (paused=false) are marked
    // stale, because invalidation is keyed by the shared prefix — so a filtered consumer refetches
    // and may drop the dag from the visible page.
    expect(queryClient.getQueryState(dagsListKey)?.isInvalidated).toBe(true);
    expect(queryClient.getQueryState(filteredListKey)?.isInvalidated).toBe(true);
  });
});
