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
import { renderHook, waitFor } from "@testing-library/react";
import { http, HttpResponse } from "msw";
import { describe, expect, it } from "vitest";

import { server } from "src/mocks/server";
import { Wrapper } from "src/utils/Wrapper";
import { getRefetchIntervalUnlessClientError, useAutoRefresh } from "src/utils/query";

it("refreshes when pending runs exist without fetching any of them", async () => {
  const autoRefreshInterval = 5;
  const pendingRuns = [{ dag_run_id: "running_run" }, { dag_run_id: "queued_run" }];
  const requestedLimits: Array<string | null> = [];

  server.use(
    http.get("/ui/config", () => HttpResponse.json({ auto_refresh_interval: autoRefreshInterval })),
    http.get("/api/v2/dags/~/dagRuns", ({ request }) => {
      const limit = new URL(request.url).searchParams.get("limit");

      requestedLimits.push(limit);

      return HttpResponse.json({
        dag_runs: pendingRuns.slice(0, Number(limit)),
        total_entries: pendingRuns.length,
      });
    }),
  );

  const { result } = renderHook(() => useAutoRefresh({ checkPendingRuns: true }), { wrapper: Wrapper });

  await waitFor(() => expect(result.current).toBe(autoRefreshInterval * 1000));
  expect(new Set(requestedLimits)).toEqual(new Set(["0"]));
});

describe("getRefetchIntervalUnlessClientError", () => {
  it.each([
    { error: null, expected: 3000, name: "a successful fetch", refetchInterval: 3000, status: "success" },
    {
      error: new Error("Network Error"),
      expected: 3000,
      name: "a network error",
      refetchInterval: 3000,
      status: "error",
    },
    { error: { status: 500 }, expected: 3000, name: "a 500", refetchInterval: 3000, status: "error" },
    { error: { status: 429 }, expected: 3000, name: "a 429", refetchInterval: 3000, status: "error" },
    { error: { status: 404 }, expected: false, name: "a 404", refetchInterval: 3000, status: "error" },
    { error: { status: 403 }, expected: false, name: "a 403", refetchInterval: 3000, status: "error" },
    { error: { status: 400 }, expected: false, name: "a 400", refetchInterval: 3000, status: "error" },
    { error: { status: 401 }, expected: false, name: "a 401", refetchInterval: 3000, status: "error" },
    { error: { status: 422 }, expected: false, name: "a 422", refetchInterval: 3000, status: "error" },
    { error: { status: 503 }, expected: 3000, name: "a 503", refetchInterval: 3000, status: "error" },
    {
      error: { status: 500 },
      expected: false,
      name: "a 500 with auto-refresh off",
      refetchInterval: false,
      status: "error",
    },
  ] as const)("returns $expected after $name", ({ error, expected, refetchInterval, status }) => {
    expect(getRefetchIntervalUnlessClientError({ error, status }, refetchInterval)).toBe(expected);
  });
});
