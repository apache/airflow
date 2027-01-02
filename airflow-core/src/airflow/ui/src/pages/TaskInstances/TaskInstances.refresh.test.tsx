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
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { act, fireEvent, render, screen } from "@testing-library/react";
import type * as ReactRouterDom from "react-router-dom";
import { afterEach, beforeEach, expect, it, type MockInstance, vi } from "vitest";

import {
  UseConfigServiceGetConfigsKeyFn,
  UseDagRunServiceGetDagRunKeyFn,
  UseDagServiceGetDagDetailsKeyFn,
} from "openapi/queries";
import {
  CancelablePromise,
  type DAGRunResponse,
  DagRunService,
  TaskInstanceService,
  type TaskInstanceCollectionResponse,
  type TaskInstanceResponse,
} from "openapi/requests";

import { Wrapper } from "src/utils/Wrapper";

import { TaskInstances } from "./TaskInstances";

let params: { dagId?: string; runId?: string; taskId?: string };
let search: URLSearchParams;

vi.mock("react-router-dom", async (importOriginal) => ({
  ...(await importOriginal<typeof ReactRouterDom>()),
  useParams: () => params,
  useSearchParams: () => [search, vi.fn()],
}));
vi.mock("src/components/Clear", () => ({ ClearTaskInstanceButton: () => null }));
vi.mock("./TaskInstancesFilter", () => ({ TaskInstancesFilter: () => null }));
vi.mock("src/queries/useIsLoopGroup", () => ({ useLoopGroupIds: () => [] }));

const dagId = "example";
const runKey = (dagRunId: string) => UseDagRunServiceGetDagRunKeyFn({ dagId, dagRunId });
const empty: TaskInstanceCollectionResponse = { task_instances: [] };
const rows = (taskId: string, state: string | null = "failed") => ({
  task_instances: [
    {
      dag_id: dagId,
      dag_run_id: "one",
      id: taskId,
      map_index: -1,
      state,
      task_display_name: taskId,
      task_id: taskId,
      try_number: 1,
    } as TaskInstanceResponse,
  ],
});
const holdResponse = <T,>(data: T) => {
  let finish: () => void = vi.fn();
  const request = new CancelablePromise<T>((resolve) => {
    finish = () => resolve(data);
  });

  return { finish, request };
};

const advance = (milliseconds = 1) => act(() => vi.advanceTimersByTimeAsync(milliseconds));

let client: QueryClient;
let list: MockInstance<typeof TaskInstanceService.getTaskInstances>;
let run: MockInstance<typeof DagRunService.getDagRun>;
const page = () => (
  <QueryClientProvider client={client}>
    <TaskInstances />
  </QueryClientProvider>
);

const renderPage = async () => {
  const view = render(page(), { wrapper: Wrapper });

  await advance();

  return view;
};

const updateRun = async (data: Partial<DAGRunResponse>, runId = "one") => {
  client.setQueryData(runKey(runId), data);
  await advance();
  await advance();
};

beforeEach(() => {
  vi.useFakeTimers();
  params = { dagId, runId: "one" };
  search = new URLSearchParams("task_state=failed");
  client = new QueryClient({ defaultOptions: { queries: { retry: false, staleTime: 300_000 } } });
  client.setQueryData(UseConfigServiceGetConfigsKeyFn(), {
    auto_refresh_interval: 3,
    fallback_page_limit: 50,
  });
  client.setQueryData(UseDagServiceGetDagDetailsKeyFn({ dagId }), { is_paused: false });
  client.setQueryData(runKey("one"), { state: "queued" });
  list = vi.spyOn(TaskInstanceService, "getTaskInstances");
  run = vi
    .spyOn(DagRunService, "getDagRun")
    .mockImplementation(
      ({ dagRunId }) =>
        new CancelablePromise((resolve) => resolve(client.getQueryData(runKey(dagRunId)) as DAGRunResponse)),
    );
});

afterEach(() => {
  client.clear();
  vi.restoreAllMocks();
  vi.useRealTimers();
});

it("keeps an empty filter and a page of finished rows live until the run finishes", async () => {
  list
    .mockResolvedValueOnce(empty)
    .mockResolvedValueOnce(rows("first"))
    .mockResolvedValueOnce(rows("second"))
    .mockResolvedValue(rows("last"));
  const { rerender } = render(page(), { wrapper: Wrapper });

  await advance(3001);
  expect(screen.getByText("first")).toBeDefined();
  search.set("cursor", "next");
  rerender(page());
  await advance();
  expect(screen.getByText("second")).toBeDefined();
  await advance(3001);
  expect(list).toHaveBeenCalledTimes(4);
  expect(list).toHaveBeenLastCalledWith(expect.objectContaining({ cursor: "next", state: ["failed"] }));

  list.mockResolvedValue(rows("finished"));
  await updateRun({ end_date: "2026-01-01T00:00:01Z", state: "failed" });
  expect(screen.getByText("finished")).toBeDefined();
  await advance(30_000);
  expect(list).toHaveBeenCalledTimes(5);
  search.delete("cursor");
  rerender(page());
  await advance();
  expect(list).toHaveBeenCalledTimes(6);
  expect(screen.getByText("finished")).toBeDefined();
  expect(run).toHaveBeenCalledTimes(1);
});

it.each(["stay", "cursor", "remount"])(
  "ignores a late first read after completion (%s)",
  async (navigation) => {
    const switchPage = navigation === "cursor";

    search = new URLSearchParams("task_state=success");
    const first = holdResponse(empty);

    list.mockReturnValueOnce(first.request).mockResolvedValue(rows("done", "success"));
    const { rerender, unmount } = await renderPage();

    if (switchPage) {
      search.set("cursor", "next");
      rerender(page());
      await advance();
    }
    if (navigation === "remount") {
      unmount();
    }
    client.setQueryData(runKey("one"), { end_date: "2026-01-01T00:00:01Z", state: "success" });
    if (navigation === "remount") {
      render(page(), { wrapper: Wrapper });
    }
    await advance();
    await advance();
    expect(list).toHaveBeenCalledTimes(switchPage ? 3 : 2);
    if (switchPage) {
      search.delete("cursor");
      rerender(page());
      await advance();
    }
    first.finish();
    await advance(9000);
    expect(screen.getByText("done")).toBeDefined();
    expect(list).toHaveBeenCalledTimes(switchPage ? 4 : 2);
  },
);

it("drops the old poll when returning to a run that finished on another page", async () => {
  const stale = holdResponse(empty);

  client.setQueryData(runKey("two"), { state: "success" });
  list
    .mockResolvedValueOnce(empty)
    .mockReturnValueOnce(stale.request)
    .mockResolvedValueOnce(empty)
    .mockResolvedValue(rows("fail_task"));
  const { rerender } = await renderPage();

  await advance(3001);
  expect(list).toHaveBeenCalledTimes(2);
  params = { dagId, runId: "two" };
  rerender(page());
  await advance();
  client.setQueryData(runKey("one"), { state: "failed" });
  params = { dagId, runId: "one" };
  rerender(page());
  await advance();
  stale.finish();
  await advance(9000);
  expect(screen.getByText("fail_task")).toBeDefined();
  expect(list).toHaveBeenCalledTimes(4);
});

it("uses the selected run and distinguishes consecutive failures of the same run", async () => {
  list.mockResolvedValueOnce(empty).mockResolvedValueOnce(rows("previous")).mockResolvedValue(rows("again"));
  const { rerender } = await renderPage();

  client.setQueryData(runKey("two"), { end_date: "2026-01-01T00:00:01Z", state: "failed" });
  params = { dagId, runId: "two" };
  rerender(page());
  await advance();
  expect(screen.getByText("previous")).toBeDefined();
  client.setQueryData(runKey("one"), { state: "failed" });
  await advance(9000);
  expect(list).toHaveBeenCalledTimes(2);
  await updateRun({ end_date: "2026-01-01T00:00:02Z", state: "failed" }, "two");
  expect(screen.getByText("again")).toBeDefined();
  expect(list).toHaveBeenCalledTimes(3);
});

it.each([
  { interval: 0, paused: false },
  { interval: 3, paused: true },
])("respects the refresh settings %j", async ({ interval, paused }) => {
  search = new URLSearchParams();
  client.setQueryData(UseConfigServiceGetConfigsKeyFn(), {
    auto_refresh_interval: interval,
    fallback_page_limit: 50,
  });
  client.setQueryData(UseDagServiceGetDagDetailsKeyFn({ dagId }), { is_paused: paused });
  list.mockResolvedValue(empty);

  render(page(), { wrapper: Wrapper });
  await advance(12_000);
  expect(list).toHaveBeenCalledTimes(1);
  client.setQueryData(UseConfigServiceGetConfigsKeyFn(), {
    auto_refresh_interval: 3,
    fallback_page_limit: 50,
  });
  client.setQueryData(UseDagServiceGetDagDetailsKeyFn({ dagId }), { is_paused: false });
  await advance();
  await advance(6001);
  expect(list).toHaveBeenCalledTimes(3);
});

it.each(["queued", "failed"])("loads independently when the first run response is %s", async (state) => {
  client.removeQueries({ queryKey: runKey("one") });
  const first = holdResponse({ state } as DAGRunResponse);

  run.mockReturnValue(first.request);
  list.mockResolvedValueOnce(rows("early")).mockResolvedValue(rows("last"));

  await renderPage();
  expect(screen.getByText("early")).toBeDefined();
  first.finish();
  await advance();
  if (state === "queued") {
    expect(list).toHaveBeenCalledTimes(1);
    client.setQueryData(runKey("one"), { state: "failed" });
    await advance();
  }
  await advance();
  expect(screen.getByText("last")).toBeDefined();
  await advance(30_000);
  expect(list).toHaveBeenCalledTimes(2);
});

it("shares the active page until completion and separates terminal states with the same end date", async () => {
  list.mockResolvedValueOnce(empty).mockResolvedValueOnce(rows("failed")).mockResolvedValue(empty);

  await renderPage();
  await updateRun({ state: "running" });
  expect(list).toHaveBeenCalledTimes(1);

  const end = "2026-01-01T00:00:01Z";

  await updateRun({ end_date: end, state: "failed" });
  expect(screen.getByText("failed")).toBeDefined();
  await updateRun({ end_date: end, state: "success" });
  expect(screen.queryByText("failed")).toBeNull();
  expect(list).toHaveBeenCalledTimes(3);
});

it("rechecks a cached finish when returning to a run that was cleared elsewhere", async () => {
  client.setQueryData(runKey("one"), { state: "failed" });
  run.mockResolvedValue({ state: "running" } as DAGRunResponse);
  list.mockResolvedValue(empty);

  render(page(), { wrapper: Wrapper });
  await advance(3001);
  expect(run).toHaveBeenCalledTimes(1);
  expect(list).toHaveBeenCalledTimes(2);
});

it.each([false, true])(
  "never retargets an open action when the run finishes (row moved: %s)",
  async (moved) => {
    const first = rows("first");
    const last = moved
      ? { task_instances: [...rows("second").task_instances, ...first.task_instances] }
      : rows("first");

    list.mockResolvedValueOnce(first).mockResolvedValue(last);
    const remove = vi.spyOn(TaskInstanceService, "deleteTaskInstance").mockResolvedValue(undefined);

    await renderPage();
    fireEvent.click(screen.getByRole("button", { name: "runAndTaskActions.delete.button" }));
    await advance();
    expect(screen.getByTestId("delete-confirm-button")).toBeDefined();
    await updateRun({ state: "failed" });
    expect(list).toHaveBeenCalledTimes(2);
    expect(screen.getAllByTestId("table-cell-actions")).toHaveLength(moved ? 2 : 1);
    if (moved) {
      expect(screen.queryByTestId("delete-confirm-button")).toBeNull();

      return;
    }
    fireEvent.click(screen.getByTestId("delete-confirm-button"));
    await advance();
    expect(remove).toHaveBeenCalledWith(expect.objectContaining({ taskId: "first" }));
  },
);
