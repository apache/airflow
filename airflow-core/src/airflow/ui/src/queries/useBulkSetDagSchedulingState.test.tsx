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

import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { act, renderHook, waitFor } from "@testing-library/react";
import { http, HttpResponse } from "msw";
import { expect, it, vi } from "vitest";

import { useDagServiceGetDagsUiKey, UseDagServiceGetDagsUiKeyFn } from "openapi/queries";
import { DagService } from "openapi/requests";

import { successDag } from "src/mocks/handlers/dags";
import { server } from "src/mocks/server";

import { useBulkSetDagSchedulingState } from "./useBulkSetDagSchedulingState";
import { useDags } from "./useDags";

const useEarlierSearch = () => useDags({ dagDisplayNamePattern: "tutor", dagRunsLimit: 1 });

it("refreshes pending Dag list searches after a bulk pause without cancelling the breadcrumb search", async () => {
  const client = new QueryClient({ defaultOptions: { queries: { staleTime: Infinity } } });
  const wrapper = ({ children }: PropsWithChildren) => (
    <QueryClientProvider client={client}>{children}</QueryClientProvider>
  );
  const onSuccessConfirm = vi.fn();
  const invalidate = vi.spyOn(client, "invalidateQueries");
  let releaseSearch: VoidFunction | undefined;
  const getDagsUi = vi.spyOn(DagService, "getDagsUi");
  const searchStarted = vi.fn();
  const pending = new Promise<void>((resolve) => {
    releaseSearch = resolve;
  });
  let paused = false;

  server.use(
    http.get("/ui/dags", async () => {
      const dag = { ...successDag, is_paused: paused };

      if (!paused) {
        searchStarted();
        await pending;
      }

      return HttpResponse.json({ dags: [dag], total_entries: 1 });
    }),
    http.patch("/api/v2/dags/bulk", () => {
      paused = true;

      return HttpResponse.json({ update: { errors: [], success: [successDag.dag_id] } });
    }),
  );

  const earlier = renderHook(useEarlierSearch, { wrapper });

  await waitFor(() => expect(searchStarted).toHaveBeenCalledTimes(1));
  earlier.unmount();

  const { result } = renderHook(
    () => ({
      bulk: useBulkSetDagSchedulingState({ deselectKeys: vi.fn(), onSuccessConfirm }),
      search: useDags({ dagDisplayNamePattern: "tutorial", dagRunsLimit: 1 }),
    }),
    { wrapper },
  );

  await waitFor(() => expect(searchStarted).toHaveBeenCalledTimes(2));

  const pendingSearches = getDagsUi.mock.results
    .filter((call) => call.type === "return")
    .map((call) => call.value);

  // SearchDags uses the same key prefix for an imperative query that invalidation won't restart.
  const breadcrumb = client.query({
    queryFn: () => pending.then(() => [successDag.dag_id]),
    queryKey: UseDagServiceGetDagsUiKeyFn({ dagDisplayNamePrefixPattern: "tut", dagRunsLimit: 1 }),
  });
  const breadcrumbResult = Promise.allSettled([breadcrumb]);

  act(() =>
    result.current.bulk.bulkAction({
      actions: [{ action: "update", entities: [{ dag_id: successDag.dag_id, scheduling_state: "paused" }] }],
    }),
  );
  // The old response must arrive after invalidation for the in-flight request to be reused.
  await waitFor(() => expect(invalidate).toHaveBeenCalledWith({ queryKey: [useDagServiceGetDagsUiKey] }));
  await act(async () => {
    releaseSearch?.();
    await Promise.all(pendingSearches);
  });

  await waitFor(() => expect(onSuccessConfirm).toHaveBeenCalled());
  await waitFor(() => expect(result.current.search.data?.dags[0]?.is_paused).toBe(true));
  expect(await breadcrumbResult).toEqual([{ status: "fulfilled", value: [successDag.dag_id] }]);

  const revisited = renderHook(useEarlierSearch, { wrapper });

  await waitFor(() => expect(revisited.result.current.data?.dags[0]?.is_paused).toBe(true));
  client.clear();
});
