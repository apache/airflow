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
import "@testing-library/jest-dom/vitest";
import { cleanup, fireEvent, render, screen } from "@testing-library/react";
import { MemoryRouter, Route, Routes } from "react-router-dom";
import { afterEach, describe, expect, it, vi } from "vitest";

import {
  GRAPH_AS_TAB_KEY,
  SHOW_ALL_DEPENDENCIES_KEY,
  showAllDependenciesKey,
} from "src/constants/localStorage";
import { VersionIndicatorOptions } from "src/constants/showVersionIndicatorOptions";
import { BaseWrapper } from "src/utils/Wrapper";

import { PanelButtons } from "./PanelButtons";

// The options under test live in PanelButtons itself; its children fetch data or need a flow canvas.
vi.mock("@xyflow/react", () => ({ useReactFlow: () => ({ fitView: vi.fn() }) }));
vi.mock("src/components/DagVersionSelect", () => ({ DagVersionSelect: () => null }));
vi.mock("src/components/Graph/DirectionDropdown", () => ({ DirectionDropdown: () => null }));
vi.mock("src/components/GraphTaskFilters", () => ({ GraphTaskFilters: () => null }));
vi.mock("./DagRunSelect", () => ({ DagRunSelect: () => null }));
vi.mock("./Grid/RunTypeLegend", () => ({ RunTypeLegend: () => null }));
vi.mock("./GridFilters", () => ({ GridFilters: () => null }));
vi.mock("./TaskStreamFilter", () => ({ TaskStreamFilter: () => null }));
vi.mock("./ToggleGroups", () => ({ ToggleGroups: () => null }));
vi.mock("./VersionIndicatorSelect", () => ({ VersionIndicatorSelect: () => null }));

afterEach(() => {
  cleanup();
  localStorage.clear();
});

describe("PanelButtons", () => {
  it("leaves the saved limit alone when it exceeds what the gantt width allows", () => {
    const setLimit = vi.fn();

    render(
      <PanelButtons
        containerWidth={300}
        dagView="gantt"
        limit={50}
        panelGroupRef={{ current: null }}
        setDagView={vi.fn()}
        setLimit={setLimit}
        setShowVersionIndicatorMode={vi.fn()}
        showVersionIndicatorMode={VersionIndicatorOptions.ALL}
      />,
      {
        wrapper: ({ children }) => (
          <BaseWrapper>
            <MemoryRouter>{children}</MemoryRouter>
          </BaseWrapper>
        ),
      },
    );

    expect(screen.getByRole("button", { name: /options/iu })).toBeInTheDocument();
    expect(setLimit).not.toHaveBeenCalled();
  });

  it("shows the Dag's own dependencies choice over the default", () => {
    localStorage.setItem(SHOW_ALL_DEPENDENCIES_KEY, "true");
    localStorage.setItem(showAllDependenciesKey("my_dag"), "false");

    render(
      <MemoryRouter initialEntries={["/dags/my_dag"]}>
        <Routes>
          <Route
            element={
              <PanelButtons
                containerWidth={1200}
                dagView="graph"
                limit={10}
                panelGroupRef={{ current: null }}
                setDagView={vi.fn()}
                setLimit={vi.fn()}
                setShowVersionIndicatorMode={vi.fn()}
                showVersionIndicatorMode={VersionIndicatorOptions.ALL}
              />
            }
            path="/dags/:dagId"
          />
        </Routes>
      </MemoryRouter>,
      { wrapper: BaseWrapper },
    );
    fireEvent.click(screen.getByRole("button", { name: /options/iu }));

    expect(screen.getByTestId("show-all-dependencies")).toHaveAttribute("data-state", "unchecked");
  });

  it.each([
    {
      afterG: [["graph"]],
      graphAsTab: false,
      path: "/dags/my_dag/runs/run_1",
      views: ["showGridShortcut", "showGantt", "showGraphShortcut"],
    },
    { afterG: [], graphAsTab: true, path: "/dags/my_dag/runs/run_1", views: ["showGrid", "showGantt"] },
    // Without a run there is no Gantt either, and one button is not a choice.
    { afterG: [], graphAsTab: true, path: "/dags/my_dag", views: [] },
  ])("offers the views and the Graph shortcut on $path with the Graph as a tab: $graphAsTab", (testCase) => {
    const setDagView = vi.fn();

    localStorage.setItem(GRAPH_AS_TAB_KEY, JSON.stringify(testCase.graphAsTab));
    render(
      <BaseWrapper>
        <MemoryRouter initialEntries={[testCase.path]}>
          <Routes>
            <Route
              element={
                <PanelButtons
                  containerWidth={300}
                  dagView="grid"
                  limit={10}
                  panelGroupRef={{ current: null }}
                  setDagView={setDagView}
                  setLimit={vi.fn()}
                  setShowVersionIndicatorMode={vi.fn()}
                  showVersionIndicatorMode={VersionIndicatorOptions.ALL}
                />
              }
              path="/dags/:dagId/runs?/:runId?"
            />
          </Routes>
        </MemoryRouter>
      </BaseWrapper>,
    );

    expect(
      screen
        .queryAllByRole("button", { name: /panel\.buttons\.show/u })
        .map((button) => button.getAttribute("aria-label")),
    ).toEqual(testCase.views.map((view) => `dag:panel.buttons.${view}`));

    fireEvent.keyDown(document.body, { code: "KeyG", key: "g" });

    expect(setDagView.mock.calls).toEqual(testCase.afterG);
  });
});
