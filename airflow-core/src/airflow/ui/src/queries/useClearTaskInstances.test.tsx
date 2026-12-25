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
import { afterEach, expect, it, vi } from "vitest";

import { useGetExecutionKey, UseGetGanttDataKeyFn, UseGetMappedTaskInstancesKeyFn } from "openapi/queries";
import { postClearTaskInstances } from "openapi/requests/sdk.gen";

import { toaster } from "src/system-components";

import { BaseWrapper } from "src/utils/Wrapper";

import { useClearTaskInstances } from "./useClearTaskInstances";

vi.mock("openapi/requests/sdk.gen", { spy: true });

afterEach(() => vi.restoreAllMocks());

it.each([{ detail: null }, { detail: [{ msg: "Missing location" }] }])(
  "shows the original error when the clear response has malformed detail $detail",
  async ({ detail }) => {
    const error = { message: "Clear failed", response: { data: { detail }, status: 422 } };
    const notify = vi.spyOn(toaster, "create").mockReturnValue("error");
    const onSuccessConfirm = vi.fn();

    vi.mocked(postClearTaskInstances).mockRejectedValueOnce(error);
    const { result } = renderHook(() => useClearTaskInstances({ dagRunId: "run", onSuccessConfirm }), {
      wrapper: BaseWrapper,
    });

    await act(async () => {
      await expect(
        result.current.mutateAsync({ body: { dag_run_id: "run" }, path: { dag_id: "dag" } }),
      ).rejects.toBe(error);
    });

    expect(notify).toHaveBeenCalledWith(
      expect.objectContaining({ description: error.message, type: "error" }),
    );
    expect(onSuccessConfirm).not.toHaveBeenCalled();
  },
);

it("invalidates the run named in the request rather than the run the hook was opened on", async () => {
  vi.mocked(postClearTaskInstances).mockResolvedValue({
    data: {
      task_instances: [],
      total_entries: 0,
    },
  } as unknown as Awaited<ReturnType<typeof postClearTaskInstances>>);
  const queryClient = new QueryClient();
  const openedRun = [useGetExecutionKey, { path: { dag_id: "dag", dag_run_id: "opened" } }];
  const clearedRun = [useGetExecutionKey, { path: { dag_id: "dag", dag_run_id: "cleared" } }];

  queryClient.setQueryData(openedRun, {});
  queryClient.setQueryData(clearedRun, {});
  const wrapper = ({ children }: PropsWithChildren) => (
    <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
  );
  const onSuccessConfirm = vi.fn();
  const { result } = renderHook(() => useClearTaskInstances({ dagRunId: "opened", onSuccessConfirm }), {
    wrapper,
  });

  act(() => result.current.mutate({ body: { dag_run_id: "cleared" }, path: { dag_id: "dag" } }));
  await waitFor(() => expect(onSuccessConfirm).toHaveBeenCalled());

  expect(queryClient.getQueryState(clearedRun)?.isInvalidated).toBe(true);
  expect(queryClient.getQueryState(openedRun)?.isInvalidated).toBe(false);
});

it("invalidates the Dag named in each request when one clear spans several Dags", async () => {
  vi.mocked(postClearTaskInstances).mockResolvedValue({
    data: {
      task_instances: [],
      total_entries: 0,
    },
  } as unknown as Awaited<ReturnType<typeof postClearTaskInstances>>);
  const queryClient = new QueryClient();
  const firstDagRun = [useGetExecutionKey, { path: { dag_id: "first", dag_run_id: "run" } }];
  const secondDagRun = [useGetExecutionKey, { path: { dag_id: "second", dag_run_id: "run" } }];

  queryClient.setQueryData(firstDagRun, {});
  queryClient.setQueryData(secondDagRun, {});
  const wrapper = ({ children }: PropsWithChildren) => (
    <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
  );
  const onSuccessConfirm = vi.fn();
  const { result } = renderHook(() => useClearTaskInstances({ dagRunId: "run", onSuccessConfirm }), {
    wrapper,
  });

  act(() => result.current.mutate({ body: { dag_run_id: "run" }, path: { dag_id: "second" } }));
  await waitFor(() => expect(onSuccessConfirm).toHaveBeenCalled());

  expect(queryClient.getQueryState(secondDagRun)?.isInvalidated).toBe(true);
  expect(queryClient.getQueryState(firstDagRun)?.isInvalidated).toBe(false);
});

it("invalidates the run's Gantt and map index pages while a mapped task is expanded", async () => {
  vi.mocked(postClearTaskInstances).mockResolvedValue({
    data: {
      task_instances: [],
      total_entries: 0,
    },
  } as unknown as Awaited<ReturnType<typeof postClearTaskInstances>>);
  const queryClient = new QueryClient();
  const gantt = UseGetGanttDataKeyFn({
    path: { dag_id: "dag", run_id: "run" },
    query: { map_index_gte: 0, map_index_lte: 24, mapped_task_ids: ["mapped"] },
  });
  const mappedPage = UseGetMappedTaskInstancesKeyFn({
    path: { dag_id: "dag", dag_run_id: "run", task_id: "mapped" },
    query: { limit: 25, offset: 0, order_by: ["map_index"] },
  });

  queryClient.setQueryData(gantt, {});
  queryClient.setQueryData(mappedPage, {});
  const wrapper = ({ children }: PropsWithChildren) => (
    <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
  );
  const onSuccessConfirm = vi.fn();
  const { result } = renderHook(() => useClearTaskInstances({ dagRunId: "run", onSuccessConfirm }), {
    wrapper,
  });

  act(() => result.current.mutate({ body: { dag_run_id: "run" }, path: { dag_id: "dag" } }));
  await waitFor(() => expect(onSuccessConfirm).toHaveBeenCalled());

  expect(queryClient.getQueryState(gantt)?.isInvalidated).toBe(true);
  expect(queryClient.getQueryState(mappedPage)?.isInvalidated).toBe(true);
});
