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
import { useQueries } from "@tanstack/react-query";
import { renderHook, waitFor } from "@testing-library/react";
import { http, HttpResponse } from "msw";
import { describe, expect, it, vi } from "vitest";

import type {
  DagRunState,
  TaskInstanceCollectionResponse,
  TaskInstanceState,
} from "openapi/requests/types.gen";

import { MAPPED_PAGE_SIZE } from "src/layouts/Details/Grid/constants";

import { server } from "src/mocks/server";
import { Wrapper } from "src/utils/Wrapper";

import { useMappedTaskInstances } from "./useMappedTaskInstances";

type RefetchInterval = (query: {
  state: { data?: { task_instances: Array<{ state: TaskInstanceState | null }> } };
}) => number | false;

vi.mock("@tanstack/react-query", async (importOriginal) => {
  const actual = await importOriginal<{ useQueries: typeof useQueries }>();

  return { ...actual, useQueries: vi.fn(actual.useQueries) };
});
vi.mock("src/utils", async (importOriginal) => ({
  ...(await importOriginal<Record<string, unknown>>()),
  useAutoRefresh: () => 3000,
}));

const getRefetchInterval = (runState: DagRunState) => {
  const mockUseQueries = vi.mocked(useQueries<Array<TaskInstanceCollectionResponse>>);

  mockUseQueries.mockReturnValueOnce([]);

  renderHook(() =>
    useMappedTaskInstances({
      dagId: "dag",
      requests: [{ page: 0, runId: "run", runState, taskId: "mapped" }],
    }),
  );

  return mockUseQueries.mock.calls.at(-1)?.[0].queries[0]?.refetchInterval as RefetchInterval;
};

describe("useMappedTaskInstances", () => {
  it("keeps pages of the same mapped task separate and in the requested order", async () => {
    const pages: Array<Record<string, string>> = [];

    server.use(
      http.get("*/api/v2/dags/dag/dagRuns/run/taskInstances/mapped/listMapped", ({ request }) => {
        const params = new URL(request.url).searchParams;

        pages.push(Object.fromEntries(params));

        return HttpResponse.json({
          task_instances: [{ map_index: Number(params.get("offset")), state: "success" }],
          total_entries: 2 * MAPPED_PAGE_SIZE,
        });
      }),
    );

    const requests = [1, 0].map((page) => ({ page, runId: "run", taskId: "mapped" }));
    const { result } = renderHook(() => useMappedTaskInstances({ dagId: "dag", requests }), {
      wrapper: Wrapper,
    });

    await waitFor(() =>
      expect(result.current.map(({ data }) => data?.task_instances[0]?.map_index)).toEqual([
        MAPPED_PAGE_SIZE,
        0,
      ]),
    );
    const pageParams = { limit: String(MAPPED_PAGE_SIZE), order_by: "map_index" };

    expect(pages).toHaveLength(2);
    expect(pages).toContainEqual({ ...pageParams, offset: "0" });
    expect(pages).toContainEqual({ ...pageParams, offset: String(MAPPED_PAGE_SIZE) });
  });

  it("polls while the run is pending", () => {
    expect(
      getRefetchInterval("running")({ state: { data: { task_instances: [{ state: "success" }] } } }),
    ).toBe(3000);
  });

  it("stops polling a finished run whose map indexes have all finished", () => {
    expect(
      getRefetchInterval("success")({ state: { data: { task_instances: [{ state: "success" }] } } }),
    ).toBe(false);
  });

  it("polls a finished run while a listed map index is still pending", () => {
    expect(getRefetchInterval("failed")({ state: { data: { task_instances: [{ state: null }] } } })).toBe(
      3000,
    );
  });
});
