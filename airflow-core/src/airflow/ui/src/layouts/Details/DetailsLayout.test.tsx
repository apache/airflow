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
import { useState, type PropsWithChildren } from "react";

import { act, fireEvent, render, screen } from "@testing-library/react";
import { Link, MemoryRouter, Route, Routes } from "react-router-dom";
import { beforeEach, expect, it, vi } from "vitest";

import type * as OpenApiQueries from "openapi/queries";

import { DEFAULT_DAG_VIEW_KEY, GRAPH_AS_TAB_KEY } from "src/constants/localStorage";
import type * as Utils from "src/utils";
import { BaseWrapper } from "src/utils/Wrapper";

import { DetailsLayout } from "./DetailsLayout";

const { mockPanelButtons, mockUseDagRunServiceGetDagRun, mockUseGridRuns } = vi.hoisted(() => ({
  mockPanelButtons: vi.fn(),
  mockUseDagRunServiceGetDagRun: vi.fn(() => ({ data: undefined })),
  mockUseGridRuns: vi.fn(() => ({
    data: [{ run_id: "run_2" }, { run_id: "run_1" }, { run_id: "lookahead_run" }],
  })),
}));

vi.mock("@xyflow/react", () => ({
  useReactFlow: () => ({ fitView: vi.fn(), getZoom: () => 1 }),
}));

vi.mock("react-i18next", () => ({
  useTranslation: () => ({
    i18n: { dir: () => "ltr" },
    t: (key: string) => key,
  }),
}));

vi.mock("react-resizable-panels", () => ({
  Group: ({ children }: PropsWithChildren) => children,
  Panel: ({ children }: PropsWithChildren) => children,
  Separator: ({ children }: PropsWithChildren) => children,
  useDefaultLayout: () => ({ defaultLayout: undefined, onLayoutChanged: vi.fn() }),
  useGroupRef: () => ({ current: null }),
}));

const mockLocalStorageStore = new Map<string, unknown>();
const mockSetLocalStorage = vi.fn((key: string, value: unknown) => {
  mockLocalStorageStore.set(key, value);
});

vi.mock("usehooks-ts", () => ({
  useLocalStorage: (storageKey: string, initialValue: unknown) => {
    const [storedValue, setStoredValue] = useState(() =>
      mockLocalStorageStore.has(storageKey) ? mockLocalStorageStore.get(storageKey) : initialValue,
    );
    const setValue = (nextValue: unknown) => {
      const resolved =
        typeof nextValue === "function" ? (nextValue as (prev: unknown) => unknown)(storedValue) : nextValue;

      mockSetLocalStorage(storageKey, resolved);
      mockLocalStorageStore.set(storageKey, resolved);
      setStoredValue(resolved);
    };

    return [storedValue, setValue];
  },
}));

vi.mock("openapi/queries", async (importOriginal) => ({
  ...(await importOriginal<typeof OpenApiQueries>()),
  useDagRunServiceGetDagRun: mockUseDagRunServiceGetDagRun,
  useDagRunServiceGetDagRuns: () => ({ data: undefined }),
  useDagServiceGetDag: () => ({ data: undefined }),
}));

vi.mock("src/components/DagStatusChip", () => ({ DagStatusChip: () => null }));
vi.mock("src/context/groups", () => ({ GroupsProvider: ({ children }: PropsWithChildren) => children }));
vi.mock("src/hooks/useDagRunsLimit", () => ({ useDagRunsLimit: () => ({ limit: 2, setLimit: vi.fn() }) }));
vi.mock("src/queries/useGridRuns.ts", () => ({ useGridRuns: mockUseGridRuns }));
vi.mock("src/utils", async (importOriginal) => ({
  ...(await importOriginal<typeof Utils>()),
  useAutoRefresh: () => false,
  useContainerWidth: () => 1000,
}));
vi.mock("./DagBreadcrumb", () => ({ DagBreadcrumb: () => null }));
vi.mock("./Gantt/Gantt", () => ({ Gantt: () => null }));
vi.mock("./Graph", () => ({ Graph: () => null }));
vi.mock("./GraphTab", () => ({ GraphTab: () => <div data-testid="graph-tab" /> }));
vi.mock("./Grid", () => ({ Grid: () => null }));
vi.mock("./Grid/useGridCrosshairHover", () => ({ useGridCrosshairHover: vi.fn() }));
vi.mock("./NavTabs", () => ({ NavTabs: () => null }));
vi.mock("./PanelButtons", () => ({
  PanelButtons: (props: unknown) => {
    mockPanelButtons(props);

    return null;
  },
}));
vi.mock("./runLimitConfig", () => ({ getEffectiveLimit: (limit: number) => limit }));

beforeEach(() => {
  vi.clearAllMocks();
  mockLocalStorageStore.clear();
});

it("positions a selected run that is only present as the page look-ahead row", () => {
  render(
    <BaseWrapper>
      <MemoryRouter initialEntries={["/dags/test_dag/runs/lookahead_run"]}>
        <Routes>
          <Route element={<DetailsLayout />} path="/dags/:dagId/runs/:runId" />
        </Routes>
      </MemoryRouter>
    </BaseWrapper>,
  );

  expect(mockUseGridRuns).toHaveBeenCalledWith(expect.objectContaining({ limit: 3, offset: 0 }), {
    autoRefresh: false,
    enabled: true,
  });
  expect(mockUseDagRunServiceGetDagRun).toHaveBeenCalledWith(
    { dagId: "test_dag", dagRunId: "lookahead_run" },
    undefined,
    { enabled: true },
  );
});

it("falls back to grid when stored dagView is gantt and no runId is present without mutating localStorage", () => {
  mockLocalStorageStore.set(DEFAULT_DAG_VIEW_KEY, "gantt");

  const { unmount } = render(
    <BaseWrapper>
      <MemoryRouter initialEntries={["/dags/test_dag"]}>
        <Routes>
          <Route element={<DetailsLayout />} path="/dags/:dagId" />
        </Routes>
      </MemoryRouter>
    </BaseWrapper>,
  );

  expect(mockPanelButtons).toHaveBeenCalledWith(expect.objectContaining({ dagView: "grid" }));
  expect(mockSetLocalStorage).not.toHaveBeenCalled();
  expect(mockLocalStorageStore.get(DEFAULT_DAG_VIEW_KEY)).toBe("gantt");

  unmount();

  render(
    <BaseWrapper>
      <MemoryRouter initialEntries={["/dags/test_dag/runs/run_1"]}>
        <Routes>
          <Route element={<DetailsLayout />} path="/dags/:dagId/runs/:runId" />
        </Routes>
      </MemoryRouter>
    </BaseWrapper>,
  );

  expect(mockPanelButtons).toHaveBeenLastCalledWith(expect.objectContaining({ dagView: "gantt" }));
});

it("shows the Grid for a stored Graph view once the Graph is a tab, which stays mounted between levels", () => {
  mockLocalStorageStore.set(DEFAULT_DAG_VIEW_KEY, "graph");
  mockLocalStorageStore.set(GRAPH_AS_TAB_KEY, true);

  render(
    <BaseWrapper>
      <MemoryRouter initialEntries={["/dags/test_dag/graph"]}>
        <Link to="/dags/test_dag/runs/run_1/graph">run</Link>
        <Link to="/dags/test_dag/runs/run_1">first tab</Link>
        <Routes>
          <Route element={<DetailsLayout />} path="/dags/:dagId/*" />
        </Routes>
      </MemoryRouter>
    </BaseWrapper>,
  );

  expect(mockPanelButtons).toHaveBeenLastCalledWith(expect.objectContaining({ dagView: "grid" }));
  expect(mockSetLocalStorage).not.toHaveBeenCalled();

  const graphTab = screen.getByTestId("graph-tab");

  fireEvent.click(screen.getByText("run"));
  expect(screen.getByTestId("graph-tab")).toBe(graphTab);
  fireEvent.click(screen.getByText("first tab"));
  expect(screen.queryByTestId("graph-tab")).toBeNull();
});

it("draws no graph for a link to the Graph tab when the Graph is not shown as a tab", () => {
  render(
    <BaseWrapper>
      <MemoryRouter initialEntries={["/dags/test_dag/graph"]}>
        <Routes>
          <Route element={<DetailsLayout />} path="/dags/:dagId/*" />
        </Routes>
      </MemoryRouter>
    </BaseWrapper>,
  );

  expect(screen.queryByTestId("graph-tab")).toBeNull();
});

it("retains gantt view selection when navigating back to a run after visiting a runless subroute", () => {
  const { unmount } = render(
    <BaseWrapper>
      <MemoryRouter initialEntries={["/dags/test_dag/runs/run_1"]}>
        <Routes>
          <Route element={<DetailsLayout />} path="/dags/:dagId/runs/:runId" />
        </Routes>
      </MemoryRouter>
    </BaseWrapper>,
  );

  const lastCallProps = mockPanelButtons.mock.calls.at(-1)?.[0] as {
    setDagView: (view: string) => void;
  };

  act(() => {
    lastCallProps.setDagView("gantt");
  });

  expect(mockPanelButtons).toHaveBeenLastCalledWith(expect.objectContaining({ dagView: "gantt" }));

  unmount();

  const { unmount: unmountRunless } = render(
    <BaseWrapper>
      <MemoryRouter initialEntries={["/dags/test_dag"]}>
        <Routes>
          <Route element={<DetailsLayout />} path="/dags/:dagId" />
        </Routes>
      </MemoryRouter>
    </BaseWrapper>,
  );

  expect(mockPanelButtons).toHaveBeenLastCalledWith(expect.objectContaining({ dagView: "grid" }));
  expect(mockLocalStorageStore.get(DEFAULT_DAG_VIEW_KEY)).toBe("gantt");

  unmountRunless();

  render(
    <BaseWrapper>
      <MemoryRouter initialEntries={["/dags/test_dag/runs/run_2"]}>
        <Routes>
          <Route element={<DetailsLayout />} path="/dags/:dagId/runs/:runId" />
        </Routes>
      </MemoryRouter>
    </BaseWrapper>,
  );

  expect(mockPanelButtons).toHaveBeenLastCalledWith(expect.objectContaining({ dagView: "gantt" }));
});
