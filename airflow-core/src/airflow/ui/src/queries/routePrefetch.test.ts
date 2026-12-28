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
import { QueryClient } from "@tanstack/react-query";
import type { LoaderFunctionArgs } from "react-router-dom";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import {
  UseGetAssetEventsKeyFn,
  UseGetDagRunKeyFn,
  UseGetDagDetailsKeyFn,
  UseGetDagKeyFn,
  UseGetDagsUiKeyFn,
  UseGetLatestRunInfoKeyFn,
  UseDagStatsKeyFn,
  UseHistoricalMetricsKeyFn,
  UseGetGridRunsKeyFn,
  UseGetLogKeyFn,
  UseGetMappedTaskInstanceKeyFn,
} from "openapi/queries";
import {
  dagStats,
  getAssetEvents,
  getDag,
  getDagDetails,
  getDagRun,
  getDagsUi,
  getGridRuns,
  getHealth,
  getImportErrors,
  getLatestRunInfo,
  getLog,
  getMappedTaskInstance,
  getPlugins,
  getPools,
  historicalMetrics,
  importErrors,
} from "openapi/requests/sdk.gen";
import type { TaskInstanceResponse } from "openapi/requests/types.gen";

import {
  dagRunsLimitKey,
  DEFAULT_DAG_VIEW_KEY,
  DEFAULT_LANDING_PAGE_KEY,
  DEFAULT_TASK_INSTANCE_TAB_KEY,
} from "src/constants/localStorage";

import { getDashboardRange } from "./dashboardQueryParams";
import {
  createDagLoader,
  createDashboardLoader,
  createRunLoader,
  createTaskLogsLoader,
} from "./routePrefetch";

vi.mock("openapi/requests/sdk.gen", { spy: true });

const BASE = "http://localhost/dags/my_dag/runs/run_1/tasks/my_task";

const args = (params: Record<string, string>, url = BASE) =>
  ({ params, request: new Request(url) }) as unknown as LoaderFunctionArgs;

const taskInstance = (overrides: Partial<TaskInstanceResponse> = {}) =>
  ({
    dag_id: "my_dag",
    dag_run_id: "run_1",
    map_index: -1,
    state: "success",
    task_id: "my_task",
    try_number: 2,
    ...overrides,
  }) as TaskInstanceResponse;

const taskParams = { dagId: "my_dag", runId: "run_1", taskId: "my_task" };

// The Grid's first page as Grid and DetailsLayout request it with no filter in the URL.
const gridKey = (limit: number) =>
  UseGetGridRunsKeyFn({ path: { dag_id: "my_dag" }, query: { limit, offset: 0, order_by: ["-run_after"] } });

describe("route prefetch loaders", () => {
  let queryClient: QueryClient;

  beforeEach(() => {
    queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    vi.mocked(getDag).mockResolvedValue({ data: { dag_id: "my_dag" } as never } as unknown as Awaited<
      ReturnType<typeof getDag>
    >);
    vi.mocked(getDagDetails).mockResolvedValue({ data: { dag_id: "my_dag" } as never } as unknown as Awaited<
      ReturnType<typeof getDagDetails>
    >);
    vi.mocked(getLatestRunInfo).mockResolvedValue({ data: null } as unknown as Awaited<
      ReturnType<typeof getLatestRunInfo>
    >);
    vi.mocked(getDagRun).mockResolvedValue({ data: { dag_run_id: "run_1" } as never } as unknown as Awaited<
      ReturnType<typeof getDagRun>
    >);
    vi.mocked(getMappedTaskInstance).mockResolvedValue({ data: taskInstance() } as unknown as Awaited<
      ReturnType<typeof getMappedTaskInstance>
    >);
    vi.mocked(getLog).mockResolvedValue({ data: { content: [] } as never } as unknown as Awaited<
      ReturnType<typeof getLog>
    >);
    vi.mocked(getGridRuns).mockResolvedValue({ data: [] } as unknown as Awaited<
      ReturnType<typeof getGridRuns>
    >);
  });

  afterEach(() => {
    vi.restoreAllMocks();
    globalThis.localStorage.clear();
  });

  it("caches the shared Dag layout's queries under its hooks' keys, without waiting for them", async () => {
    expect(createDagLoader(queryClient)(args({ dagId: "my_dag" }))).toBeNull();

    await vi.waitFor(() => {
      expect(queryClient.getQueryData(UseGetDagKeyFn({ path: { dag_id: "my_dag" } }))).toBeDefined();
      expect(queryClient.getQueryData(UseGetDagDetailsKeyFn({ path: { dag_id: "my_dag" } }))).toBeDefined();
      expect(
        queryClient.getQueryState(UseGetLatestRunInfoKeyFn({ path: { dag_id: "my_dag" } }))?.status,
      ).toBe("success");
    });
  });

  it("caches only the run and leaves shared Dag queries to the parent loader", async () => {
    createRunLoader(queryClient)(args({ dagId: "my_dag", runId: "run_1" }));

    await vi.waitFor(() => {
      expect(
        queryClient.getQueryData(UseGetDagRunKeyFn({ path: { dag_id: "my_dag", dag_run_id: "run_1" } })),
      ).toBeDefined();
    });
    expect(getDag).not.toHaveBeenCalled();
    expect(getDagDetails).not.toHaveBeenCalled();
    expect(getLatestRunInfo).not.toHaveBeenCalled();
    expect(getGridRuns).not.toHaveBeenCalled();
  });

  it("fetches the task instance, then the log of its current try under the Logs tab's key", async () => {
    vi.mocked(getMappedTaskInstance).mockResolvedValue({
      data: taskInstance({ region_id: "loop", region_index: 3 }),
    } as unknown as Awaited<ReturnType<typeof getMappedTaskInstance>>);

    expect(createTaskLogsLoader(queryClient, { isDefaultTab: false })(args(taskParams))).toBeNull();

    const logKey = UseGetLogKeyFn({
      headers: { accept: "application/x-ndjson" },
      path: { dag_id: "my_dag", dag_run_id: "run_1", task_id: "my_task", try_number: 2 },
      query: { map_index: -1, region_id: "loop", region_index: 3 },
    });

    await vi.waitFor(() => expect(queryClient.getQueryData(logKey)).toBeDefined());
    expect(
      queryClient.getQueryData(
        UseGetMappedTaskInstanceKeyFn({
          path: { dag_id: "my_dag", dag_run_id: "run_1", map_index: -1, task_id: "my_task" },
        }),
      ),
    ).toBeDefined();
  });

  it("uses the map index from the route", async () => {
    vi.mocked(getMappedTaskInstance).mockResolvedValue({
      data: taskInstance({ map_index: 4 }),
    } as unknown as Awaited<ReturnType<typeof getMappedTaskInstance>>);

    createTaskLogsLoader(queryClient, { isDefaultTab: false })(args({ ...taskParams, mapIndex: "4" }));

    await vi.waitFor(() => expect(getLog).toHaveBeenCalled());
    expect(vi.mocked(getMappedTaskInstance).mock.lastCall?.[0]).toMatchObject({ path: { map_index: 4 } });
    expect(vi.mocked(getLog).mock.lastCall?.[0]).toMatchObject({ query: { map_index: 4 } });
  });

  it.each([
    ["a try_number", `${BASE}?try_number=1`],
    ["loop coordinates", `${BASE}?region_id=loop&region_index=0`],
  ])("leaves URLs with %s to the page", (_, url) => {
    createTaskLogsLoader(queryClient, { isDefaultTab: false })(args(taskParams, url));

    expect(getMappedTaskInstance).not.toHaveBeenCalled();
  });

  it("prefetches the log when the URL only carries the Logs tab's filters", async () => {
    createTaskLogsLoader(queryClient, { isDefaultTab: false })(
      args(taskParams, `${BASE}?log_level=error&log_source=task`),
    );

    await vi.waitFor(() => expect(getLog).toHaveBeenCalled());
  });

  it.each([
    ["has not run", { try_number: 0 }],
    ["has no state yet", { state: null }],
    ["waits for a retry", { state: "up_for_retry" as const }],
  ])("does not request a log for a try that %s", async (_, overrides) => {
    vi.mocked(getMappedTaskInstance).mockResolvedValue({
      data: taskInstance(overrides),
    } as unknown as Awaited<ReturnType<typeof getMappedTaskInstance>>);

    createTaskLogsLoader(queryClient, { isDefaultTab: false })(args(taskParams));

    await vi.waitFor(() => expect(getMappedTaskInstance).toHaveBeenCalled());
    await Promise.resolve();
    expect(getLog).not.toHaveBeenCalled();
  });

  it("skips the default tab when the user's default task instance tab is not Logs", () => {
    globalThis.localStorage.setItem(DEFAULT_TASK_INSTANCE_TAB_KEY, JSON.stringify("details"));

    createTaskLogsLoader(queryClient, { isDefaultTab: true })(args(taskParams));
    expect(getMappedTaskInstance).not.toHaveBeenCalled();

    // The Logs tab itself is always prefetched.
    createTaskLogsLoader(queryClient, { isDefaultTab: false })(args(taskParams));
    expect(getMappedTaskInstance).toHaveBeenCalledTimes(1);
  });

  it("prefetches the default tab when the default task instance tab is Logs or unset", () => {
    createTaskLogsLoader(queryClient, { isDefaultTab: true })(args(taskParams));
    expect(getMappedTaskInstance).toHaveBeenCalledTimes(1);

    queryClient.clear();
    globalThis.localStorage.setItem(DEFAULT_TASK_INSTANCE_TAB_KEY, JSON.stringify("logs"));
    createTaskLogsLoader(queryClient, { isDefaultTab: true })(args(taskParams));
    expect(getMappedTaskInstance).toHaveBeenCalledTimes(2);
  });

  it("swallows a failed task instance request and leaves the page to show the error", async () => {
    vi.mocked(getMappedTaskInstance).mockRejectedValue(new Error("not found"));

    expect(createTaskLogsLoader(queryClient, { isDefaultTab: false })(args(taskParams))).toBeNull();

    await vi.waitFor(() =>
      expect(
        queryClient.getQueryState(
          UseGetMappedTaskInstanceKeyFn({
            path: { dag_id: "my_dag", dag_run_id: "run_1", map_index: -1, task_id: "my_task" },
          }),
        )?.status,
      ).toBe("error"),
    );
    expect(getLog).not.toHaveBeenCalled();
  });

  it("prefetches the Grid's first page with the default limit plus one", async () => {
    createDagLoader(queryClient)(args({ dagId: "my_dag" }, "http://localhost/dags/my_dag"));

    await vi.waitFor(() => expect(queryClient.getQueryData(gridKey(11))).toBeDefined());
  });

  it("uses the URL's limit, else the Dag's stored limit, for the Grid's first page", async () => {
    globalThis.localStorage.setItem(dagRunsLimitKey("my_dag"), JSON.stringify(25));
    createDagLoader(queryClient)(
      args({ dagId: "my_dag", runId: "run_1" }, "http://localhost/dags/my_dag/runs/run_1"),
    );
    await vi.waitFor(() => expect(queryClient.getQueryData(gridKey(26))).toBeDefined());

    createDagLoader(queryClient)(
      args({ dagId: "my_dag", runId: "run_1" }, "http://localhost/dags/my_dag/runs/run_1?limit=5"),
    );
    await vi.waitFor(() => expect(queryClient.getQueryData(gridKey(6))).toBeDefined());
  });

  it("uses the default Grid limit when the URL limit is invalid", async () => {
    createDagLoader(queryClient)(
      args({ dagId: "my_dag" }, "http://localhost/dags/my_dag?limit=not-a-number"),
    );

    await vi.waitFor(() => expect(queryClient.getQueryData(gridKey(11))).toBeDefined());
  });

  it.each<{ dagView: string; name: string; params: Record<string, string>; url: string }>([
    {
      dagView: "grid",
      name: "the URL filters the runs",
      params: { dagId: "my_dag" },
      url: "http://localhost/dags/my_dag?state=failed",
    },
    {
      dagView: "gantt",
      name: "a run page shows the Gantt view",
      params: { dagId: "my_dag", runId: "run_1" },
      url: "http://localhost/dags/my_dag/runs/run_1",
    },
    {
      dagView: "graph",
      name: "the graph view shows no Grid on the Dag page",
      params: { dagId: "my_dag" },
      url: "http://localhost/dags/my_dag",
    },
  ])("leaves the Grid's runs to the page when $name", ({ dagView, params, url }) => {
    globalThis.localStorage.setItem(DEFAULT_DAG_VIEW_KEY, JSON.stringify(dagView));

    createDagLoader(queryClient)(args(params, url));

    expect(getGridRuns).not.toHaveBeenCalled();
  });

  it("prefetches the Grid's first page on Dag pages for a stored Gantt view, which shows the Grid there", async () => {
    globalThis.localStorage.setItem(DEFAULT_DAG_VIEW_KEY, JSON.stringify("gantt"));

    createDagLoader(queryClient)(args({ dagId: "my_dag" }, "http://localhost/dags/my_dag"));

    await vi.waitFor(() => expect(queryClient.getQueryData(gridKey(11))).toBeDefined());
  });

  it("prefetches the Grid's first page on run pages in the graph view, which DetailsLayout requests", async () => {
    globalThis.localStorage.setItem(DEFAULT_DAG_VIEW_KEY, JSON.stringify("graph"));

    createDagLoader(queryClient)(
      args({ dagId: "my_dag", runId: "run_1" }, "http://localhost/dags/my_dag/runs/run_1"),
    );

    await vi.waitFor(() => expect(queryClient.getQueryData(gridKey(11))).toBeDefined());
  });
});

describe("Dashboard route prefetch", () => {
  let queryClient: QueryClient;

  beforeEach(() => {
    queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    vi.mocked(historicalMetrics).mockResolvedValue({ data: {} as never } as unknown as Awaited<
      ReturnType<typeof historicalMetrics>
    >);
    vi.mocked(dagStats).mockResolvedValue({ data: {} as never } as unknown as Awaited<
      ReturnType<typeof dagStats>
    >);
    vi.mocked(getAssetEvents).mockResolvedValue({
      data: { asset_events: [], total_entries: 0 },
    } as unknown as Awaited<ReturnType<typeof getAssetEvents>>);
    vi.mocked(getHealth).mockResolvedValue({ data: {} as never } as unknown as Awaited<
      ReturnType<typeof getHealth>
    >);
    vi.mocked(getDagsUi).mockResolvedValue({ data: { dags: [], total_entries: 0 } } as unknown as Awaited<
      ReturnType<typeof getDagsUi>
    >);
    vi.mocked(getImportErrors).mockResolvedValue({
      data: {
        import_errors: [],
        total_entries: 0,
      },
    } as unknown as Awaited<ReturnType<typeof getImportErrors>>);
    vi.mocked(importErrors).mockResolvedValue({
      data: { import_errors: [], total_entries: 0 },
    } as unknown as Awaited<ReturnType<typeof importErrors>>);
    vi.mocked(getPlugins).mockResolvedValue({ data: { plugins: [], total_entries: 0 } } as unknown as Awaited<
      ReturnType<typeof getPlugins>
    >);
    vi.mocked(getPools).mockResolvedValue({ data: { pools: [], total_entries: 0 } } as unknown as Awaited<
      ReturnType<typeof getPools>
    >);
  });

  afterEach(() => {
    vi.useRealTimers();
    vi.restoreAllMocks();
    globalThis.localStorage.clear();
  });

  it("caches the Dashboard's queries, with its history range shared with the Dashboard", async () => {
    expect(createDashboardLoader(queryClient, { isLandingPage: false })()).toBeNull();

    // The Dashboard mounts right after and starts from the same range, so its keys match.
    const { endDate, startDate } = getDashboardRange();

    await vi.waitFor(() => {
      expect(
        queryClient.getQueryData(UseHistoricalMetricsKeyFn({ query: { start_date: startDate } })),
      ).toBeDefined();
      expect(
        queryClient.getQueryData(
          UseGetAssetEventsKeyFn({
            query: { limit: 6, order_by: ["-timestamp"], timestamp_gte: startDate, timestamp_lte: endDate },
          }),
        ),
      ).toBeDefined();
      expect(queryClient.getQueryData(UseDagStatsKeyFn())).toBeDefined();
      expect(
        queryClient.getQueryData(UseGetDagsUiKeyFn({ query: { is_favorite: true, limit: 10 } })),
      ).toBeDefined();
    });
    expect(getPools).toHaveBeenCalled();
    expect(getPlugins).toHaveBeenCalled();
  });

  it("ends the range at the next full minute, so the loader and the Dashboard agree within a minute", () => {
    vi.useFakeTimers();
    vi.setSystemTime(new Date("2099-01-01T10:00:05Z"));
    const range = getDashboardRange();

    expect(range).toEqual({
      endDate: "2099-01-01T10:01:00.000Z",
      startDate: "2098-12-31T10:01:00.000Z",
    });

    vi.setSystemTime(new Date("2099-01-01T10:00:59.999Z"));
    expect(getDashboardRange()).toEqual(range);

    vi.setSystemTime(new Date("2099-01-01T10:01:00Z"));
    expect(getDashboardRange().endDate).toBe("2099-01-01T10:02:00.000Z");
  });

  it("skips the app root when the user's landing page is the Dags list, but not /home", () => {
    globalThis.localStorage.setItem(DEFAULT_LANDING_PAGE_KEY, JSON.stringify("dags"));

    createDashboardLoader(queryClient, { isLandingPage: true })();
    expect(historicalMetrics).not.toHaveBeenCalled();

    createDashboardLoader(queryClient, { isLandingPage: false })();
    expect(historicalMetrics).toHaveBeenCalledTimes(1);
  });
});
