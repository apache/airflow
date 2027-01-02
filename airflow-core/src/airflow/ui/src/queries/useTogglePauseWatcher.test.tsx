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

import { UseDependenciesServiceGetDependenciesKeyFn } from "openapi/queries";

import { server } from "src/mocks/server";
import { useTogglePauseWatcher } from "src/queries/useTogglePauseWatcher";

describe("useTogglePauseWatcher", () => {
  it("marks cached dependency graphs stale so a watcher node shows its new status", async () => {
    server.use(
      http.patch("*/api/v2/assets/:assetId/watchers/:triggerId", () =>
        HttpResponse.json({
          created_date: "2025-01-01T00:00:00Z",
          is_paused: true,
          name: "my_watcher",
          status: "running",
          trigger_id: 5,
        }),
      ),
    );

    const queryClient = new QueryClient({
      defaultOptions: {
        mutations: { retry: false },
        queries: { gcTime: Infinity, retry: false, staleTime: Infinity },
      },
    });
    const graphKey = UseDependenciesServiceGetDependenciesKeyFn({ nodeId: "asset:1" });

    queryClient.setQueryData(graphKey, { edges: [], nodes: [] });

    const { result } = renderHook(() => useTogglePauseWatcher(), {
      wrapper: ({ children }: { readonly children: ReactNode }) => (
        <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
      ),
    });

    result.current.mutate({ assetId: 1, requestBody: { is_paused: true }, triggerId: 5 });

    await waitFor(() => expect(queryClient.getQueryState(graphKey)?.isInvalidated).toBe(true));
  });
});
