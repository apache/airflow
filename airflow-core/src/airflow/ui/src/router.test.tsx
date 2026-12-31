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
import { useEffect } from "react";

import { act, render, screen } from "@testing-library/react";
import {
  Outlet,
  RouterProvider,
  createMemoryRouter,
  generatePath,
  matchRoutes,
  resolvePath,
  type LazyRouteFunction,
  type RouteObject,
} from "react-router-dom";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { CancelablePromise } from "openapi/requests/core/CancelablePromise";
import { DagRunService, DagService, TaskInstanceService } from "openapi/requests/services.gen";
import type { TaskInstanceResponse } from "openapi/requests/types.gen";

import { TabEntity, TabName, TaskInstanceTab } from "src/constants/tab";
import { loadRouteModule, reloadAfterFailedRouteModuleLoad } from "src/utils/routeModule";
import { getGraphTabPath, getTabPath } from "src/utils/tab";

import { client } from "./queryClient";
import { routerConfig, taskInstanceRoutes } from "./router";

vi.mock("src/pages/DagsList", () => ({ DagsList: () => null }));

const getDescendantRoutes = (routes: ReadonlyArray<RouteObject>): Array<RouteObject> =>
  routes.flatMap((route) => [route, ...getDescendantRoutes(route.children ?? [])]);

const getLevelsWithGraphTab = (routes: ReadonlyArray<RouteObject>, parent = "/"): Array<string> =>
  routes.flatMap(({ children = [], path = "" }) => {
    const { pathname } = resolvePath(path, parent);
    const hasGraphTab = children.some((child) => child.path === TabName.Graph);

    return [...(hasGraphTab ? [pathname] : []), ...getLevelsWithGraphTab(children, pathname)];
  });

const getAdditionalPath = (pathname: string) => {
  const matches = matchRoutes(routerConfig, pathname) ?? [];

  return getTabPath(
    matches.map((match) => ({
      handle: "handle" in match.route ? match.route.handle : undefined,
    })),
    TabEntity.Dag,
  );
};

const buildPrefetchRoutes = (route: RouteObject): RouteObject => {
  const props = { loader: route.loader, path: route.path, shouldRevalidate: route.shouldRevalidate };

  return route.index === true
    ? { ...props, index: true }
    : { ...props, children: route.children?.map(buildPrefetchRoutes) };
};

describe("Dag route handles", () => {
  it.each(["runs", "tasks", "calendar", "backfills", "events", "code", "details"])(
    "preserves the %s Dag tab",
    (tab) => {
      expect(getAdditionalPath(`/dags/example/${tab}`)).toBe(`/${tab}`);
    },
  );

  it.each(getLevelsWithGraphTab(routerConfig as Array<RouteObject>))(
    "tells the Graph tab of %s from the level itself, by route and by path",
    (level) => {
      // Every id can be the name of the tab.
      for (const id of ["example", "graph"]) {
        const path = generatePath(level, { dagId: id, groupId: id, mapIndex: "0", runId: id, taskId: id });

        for (const getPath of [getAdditionalPath, getGraphTabPath]) {
          expect(getPath(`${path}/graph`)).toBe("/graph");
          expect(getPath(`${path}/graph/`)).toBe("/graph");
          expect(getPath(path)).toBe("");
        }
      }
    },
  );

  it("does not preserve a plugin route when destination compatibility is unknown", () => {
    expect(getAdditionalPath("/dags/example/plugin/test/nested/detail/42")).toBe("");
  });

  it.each([
    "/assets/1",
    "/dags/example/required_actions",
    "/dags/example/backfills/12",
    "/dags/example/runs/run_1",
    "/dags/example/tasks/task_1",
    "/dags/example/tasks/group/group_1",
    "/dags/example/runs/run_1/tasks/task_1/details",
    "/dags/example/unknown",
  ])("does not preserve a tab from %s", (pathname) => {
    expect(getAdditionalPath(pathname)).toBe("");
  });
});

describe("nested route prefetch", () => {
  let router: ReturnType<typeof createMemoryRouter> | undefined;

  const loadPage = async (pathname: string) => {
    const dagRoute = getDescendantRoutes(routerConfig as Array<RouteObject>).find(
      (route) => route.path === "dags/:dagId",
    );

    if (dagRoute === undefined) {
      throw new Error("Expected the Dag route");
    }

    const pageRouter = createMemoryRouter([buildPrefetchRoutes(dagRoute)], { initialEntries: [pathname] });

    router = pageRouter;
    await vi.waitFor(() => {
      expect(pageRouter.state.initialized).toBe(true);
      expect(client.isFetching()).toBe(0);
    });

    return pageRouter;
  };

  beforeEach(() => {
    router = undefined;
    vi.useFakeTimers({ toFake: ["Date"] });
    vi.setSystemTime(new Date("2026-01-01T00:00:00Z"));
    client.clear();
    vi.spyOn(DagService, "getDag").mockResolvedValue({ dag_id: "example" } as never);
    vi.spyOn(DagService, "getDagDetails").mockResolvedValue({ dag_id: "example" } as never);
    vi.spyOn(DagService, "getLatestRunInfo").mockResolvedValue(null);
    vi.spyOn(DagRunService, "getDagRun").mockResolvedValue({ dag_run_id: "run_1" } as never);
    vi.spyOn(TaskInstanceService, "getMappedTaskInstance").mockImplementation(
      ({ dagId, dagRunId, mapIndex, taskId }) =>
        new CancelablePromise((resolve) => {
          resolve({
            dag_id: dagId,
            dag_run_id: dagRunId,
            map_index: mapIndex,
            state: "success",
            task_id: taskId,
            try_number: 1,
          } as TaskInstanceResponse);
        }),
    );
    vi.spyOn(TaskInstanceService, "getLog").mockResolvedValue({ content: [] } as never);
  });

  afterEach(() => {
    router?.dispose();
    vi.useRealTimers();
    vi.restoreAllMocks();
    client.clear();
  });

  it.each([
    ["/dags/example", false],
    ["/dags/example/runs/run_1", true],
    ["/dags/example/runs/run_1/tasks/task_1/details", true],
    ["/dags/example/runs/run_1/tasks/task_1/mapped/0/details", true],
    ["/dags/example/tasks/task_1", false],
    ["/dags/example/tasks/group/group_1", false],
    ["/dags/example/runs/run_1/tasks/task_1/mapped", false],
    ["/dags/example/runs/run_1/tasks/group/group_1", false],
  ])("prefetches shared Dag data and the page queries for %s", async (pathname, hasRunLoader) => {
    const matches = matchRoutes(routerConfig as Array<RouteObject>, pathname) ?? [];
    const request = new Request(`http://localhost${pathname}`);

    expect(matches.length).toBeGreaterThan(1);
    await Promise.all(
      matches.slice(1).map(({ params, route }) =>
        typeof route.loader === "function"
          ? route.loader({
              context: {},
              params,
              pattern: route.path ?? "",
              request,
              url: new URL(request.url),
            })
          : undefined,
      ),
    );

    await vi.waitFor(() => {
      expect(DagService.getDag).toHaveBeenCalledWith(expect.objectContaining({ dagId: "example" }));
      expect(DagService.getDagDetails).toHaveBeenCalledWith(expect.objectContaining({ dagId: "example" }));
      expect(DagService.getLatestRunInfo).toHaveBeenCalledTimes(1);
      expect(DagRunService.getDagRun).toHaveBeenCalledTimes(hasRunLoader ? 1 : 0);
    });
  });

  it.each([
    ["/dags/example/runs", "?state=failed"],
    ["/dags/example/runs/run_1", "?state=failed"],
    ["/dags/example/runs/run_1/tasks/task_1", "?log_level=error&log_source=task"],
    ["/dags/example/runs/run_1/tasks/task_1/logs", "?log_level=error&log_source=task"],
    ["/dags/example/runs/run_1/tasks/task_1/mapped/0", "?log_level=error&log_source=task"],
    ["/dags/example/runs/run_1/tasks/task_1/mapped/0/logs", "?log_level=error&log_source=task"],
  ])("does not refetch stale page data when only filters change on %s", async (pathname, search) => {
    const pageRouter = await loadPage(pathname);
    const requests = [
      DagService.getDag,
      DagService.getDagDetails,
      DagService.getLatestRunInfo,
      DagRunService.getDagRun,
      TaskInstanceService.getMappedTaskInstance,
      TaskInstanceService.getLog,
    ];
    const initialCounts = requests.map((request) => vi.mocked(request).mock.calls.length);

    expect(DagService.getDag).toHaveBeenCalledTimes(1);
    expect(TaskInstanceService.getLog).toHaveBeenCalledTimes(pathname.includes("/tasks/") ? 1 : 0);
    vi.setSystemTime(new Date("2026-01-01T00:06:00Z"));

    await pageRouter.navigate(`${pathname}${search}`);

    expect(requests.map((request) => vi.mocked(request).mock.calls.length)).toEqual(initialCounts);
  });

  it.each([
    ["/dags/example/runs", "/dags/another/runs", { dagId: "another" }],
    ["/dags/example/runs/run_1", "/dags/example/runs/run_2", { dagId: "example", dagRunId: "run_2" }],
    [
      "/dags/example/runs/run_1/tasks/task_1",
      "/dags/example/runs/run_1/tasks/task_2",
      { dagId: "example", dagRunId: "run_1", mapIndex: -1, taskId: "task_2" },
    ],
    [
      "/dags/example/runs/run_1/tasks/task_1/mapped/0",
      "/dags/example/runs/run_1/tasks/task_1/mapped/1",
      { dagId: "example", dagRunId: "run_1", mapIndex: 1, taskId: "task_1" },
    ],
  ])("prefetches new page data when navigating from %s to %s", async (from, destination, expected) => {
    const pageRouter = await loadPage(from);

    vi.clearAllMocks();
    await pageRouter.navigate(destination);
    await vi.waitFor(() => expect(client.isFetching()).toBe(0));

    const request =
      "taskId" in expected
        ? TaskInstanceService.getLog
        : "dagRunId" in expected
          ? DagRunService.getDagRun
          : DagService.getDag;

    expect(request).toHaveBeenCalledWith(expect.objectContaining(expected));
  });
});

describe("lazy routes", () => {
  beforeEach(() => globalThis.sessionStorage.clear());

  afterEach(() => {
    vi.restoreAllMocks();
    globalThis.sessionStorage.clear();
  });

  it("lazy-loads every page route", () => {
    const [rootRoute] = routerConfig as Array<RouteObject>;

    if (rootRoute === undefined) {
      throw new TypeError("Expected a root route");
    }

    const pageRoutes = getDescendantRoutes(rootRoute.children ?? []).filter((route) => route.path !== "*");

    expect(pageRoutes).not.toHaveLength(0);
    expect(pageRoutes.every((route) => route.element === undefined && typeof route.lazy === "function")).toBe(
      true,
    );
  });

  it("loads a page component on demand", async () => {
    const route = matchRoutes(routerConfig as Array<RouteObject>, "/dags")?.at(-1)?.route;

    expect(route).not.toHaveProperty("element");

    if (typeof route?.lazy !== "function") {
      throw new TypeError("Expected the Dags list route to be lazy");
    }

    const loadRoute = route.lazy as LazyRouteFunction<RouteObject>;
    const [{ Component }, { DagsList }] = await Promise.all([loadRoute(), import("src/pages/DagsList")]);

    expect(Component).toBe(DagsList);
  });

  it("defers reloading until the route error page is rendered", async () => {
    const error = new Error("Route module unavailable");
    const reload = vi.spyOn(globalThis.location, "reload").mockImplementation(() => undefined);

    await expect(loadRouteModule(() => Promise.reject(error))).rejects.toBe(error);

    expect(reload).not.toHaveBeenCalled();
  });

  it("allows recovery again after a route module loads successfully", async () => {
    const error = new Error("Route module unavailable");
    const reload = vi.spyOn(globalThis.location, "reload").mockImplementation(() => undefined);

    await expect(loadRouteModule(() => Promise.reject(error))).rejects.toBe(error);
    reloadAfterFailedRouteModuleLoad();
    await expect(loadRouteModule(() => Promise.resolve("loaded"))).resolves.toBe("loaded");
    await expect(loadRouteModule(() => Promise.reject(error))).rejects.toBe(error);
    reloadAfterFailedRouteModuleLoad();

    expect(reload).toHaveBeenCalledTimes(2);
  });
});

type RouteLike = { readonly children?: ReadonlyArray<RouteLike>; readonly path?: string };

describe("taskInstanceRoutes stay in sync with the TaskInstanceTab enum", () => {
  it("uses exactly the enum values as its named tab paths", () => {
    const namedPaths = (taskInstanceRoutes as ReadonlyArray<RouteLike>)
      .flatMap((route) => route.children ?? [route])
      .map((route) => route.path)
      .filter((path): path is string => path !== undefined && !path.startsWith("plugin/"));

    expect(namedPaths.sort()).toStrictEqual(Object.values(TaskInstanceTab).sort());
  });
});

type StubbableRoute = {
  readonly children?: ReadonlyArray<StubbableRoute>;
  readonly index?: boolean;
  readonly path?: string;
};

const mounts = { count: 0 };

const LayoutProbe = () => {
  useEffect(() => {
    mounts.count += 1;
  }, []);

  return (
    <div data-testid="layout">
      <Outlet />
    </div>
  );
};

const TabContent = () => <div data-testid="tab-content" />;

/** The real route tree with every element replaced, so only the nesting is under test. */
const stubElements = (route: StubbableRoute): RouteObject => {
  if (route.children !== undefined) {
    return { children: route.children.map(stubElements), element: <Outlet />, path: route.path };
  }

  return route.index === true
    ? { element: <TabContent />, index: true }
    : { element: <TabContent />, path: route.path };
};

// One per level and tab the Dag detail screen offers, including the legacy required_actions deep
// links and the plugin routes nested under each level.
const DAG_DETAIL_PATHS = [
  "/dags/example",
  "/dags/example/runs",
  "/dags/example/tasks",
  "/dags/example/calendar",
  "/dags/example/required_actions",
  "/dags/example/backfills",
  "/dags/example/backfills/12",
  "/dags/example/events",
  "/dags/example/code",
  "/dags/example/versions",
  "/dags/example/details",
  "/dags/example/plugin/my_view/nested/42",
  "/dags/example/runs/run_1",
  "/dags/example/runs/run_1/required_actions",
  "/dags/example/runs/run_1/events",
  "/dags/example/runs/run_1/code",
  "/dags/example/runs/run_1/details",
  "/dags/example/runs/run_1/asset_events",
  "/dags/example/runs/run_1/callbacks",
  "/dags/example/runs/run_1/plugin/my_view/nested",
  "/dags/example/runs/run_1/tasks/task_1",
  "/dags/example/runs/run_1/tasks/task_1/logs",
  "/dags/example/runs/run_1/tasks/task_1/required_actions",
  "/dags/example/runs/run_1/tasks/task_1/xcom",
  "/dags/example/runs/run_1/tasks/task_1/task_instances",
  "/dags/example/runs/run_1/tasks/task_1/plugin/my_view",
  "/dags/example/runs/run_1/tasks/task_1/mapped",
  "/dags/example/runs/run_1/tasks/task_1/mapped/details",
  "/dags/example/runs/run_1/tasks/task_1/mapped/0",
  "/dags/example/runs/run_1/tasks/task_1/mapped/0/logs",
  "/dags/example/runs/run_1/tasks/group/group_1",
  "/dags/example/runs/run_1/tasks/group/group_1/iterations",
  "/dags/example/tasks/task_1",
  "/dags/example/tasks/task_1/task_instances",
  "/dags/example/tasks/task_1/required_actions",
  "/dags/example/tasks/task_1/events",
  "/dags/example/tasks/task_1/plugin/my_view",
  "/dags/example/tasks/group/group_1",
  "/dags/example/tasks/group/group_1/task_instances",
  "/dags/example/tasks/group/group_1/required_actions",
];

describe("the Dag detail levels share one mount", () => {
  it("reaches every level and tab without remounting dags/:dagId", async () => {
    const children = routerConfig[0]?.children as ReadonlyArray<StubbableRoute> | undefined;
    const dagRoute = children?.find((route) => route.path === "dags/:dagId");

    if (dagRoute === undefined) {
      throw new Error("no dags/:dagId route to mount the Dag detail screen on");
    }

    const router = createMemoryRouter([{ ...stubElements(dagRoute), element: <LayoutProbe /> }], {
      initialEntries: [DAG_DETAIL_PATHS[0] as string],
    });

    render(<RouterProvider router={router} />);
    expect(mounts.count).toBe(1);
    // The node itself, not just the component: a Grid's scroll offset lives on the element.
    const layout = screen.getByTestId("layout");

    for (const pathname of DAG_DETAIL_PATHS.slice(1)) {
      // eslint-disable-next-line no-await-in-loop
      await act(async () => router.navigate(pathname));

      expect(router.state.location.pathname).toBe(pathname);
      expect(screen.getAllByTestId("tab-content").length).toBeGreaterThan(0);
      expect(screen.getByTestId("layout")).toBe(layout);
    }

    expect(mounts.count).toBe(1);
  });
});
