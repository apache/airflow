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
import { cleanup, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import i18n from "i18next";
import { initReactI18next } from "react-i18next";
import { MemoryRouter, Route, Routes } from "react-router-dom";
import { afterEach, beforeAll, describe, expect, it, vi } from "vitest";

import { PanelButtons } from "src/layouts/Details/PanelButtons";

import { VersionIndicatorOptions } from "src/constants/showVersionIndicatorOptions";
import { BaseWrapper } from "src/utils/Wrapper";

import { Settings } from "./Settings";

// Only the dependencies switch matters here; the rest fetch data or need a canvas.
vi.mock("@xyflow/react", () => ({ useReactFlow: () => ({ fitView: vi.fn() }) }));
vi.mock("src/components/DagVersionSelect", () => ({ DagVersionSelect: () => null }));
vi.mock("src/components/Graph/DirectionDropdown", () => ({ DirectionDropdown: () => null }));
vi.mock("src/components/GraphTaskFilters", () => ({ GraphTaskFilters: () => null }));
vi.mock("src/layouts/Details/DagRunSelect", () => ({ DagRunSelect: () => null }));
vi.mock("src/layouts/Details/Grid/RunTypeLegend", () => ({ RunTypeLegend: () => null }));
vi.mock("src/layouts/Details/GridFilters", () => ({ GridFilters: () => null }));
vi.mock("src/layouts/Details/TaskStreamFilter", () => ({ TaskStreamFilter: () => null }));
vi.mock("src/layouts/Details/ToggleGroups", () => ({ ToggleGroups: () => null }));
vi.mock("src/layouts/Details/VersionIndicatorSelect", () => ({ VersionIndicatorSelect: () => null }));

beforeAll(async () => {
  await i18n.use(initReactI18next).init({
    fallbackLng: "en",
    interpolation: { escapeValue: false },
    lng: "en",
    ns: ["common", "components", "dag"],
    resources: {
      en: {
        dag: {
          panel: {
            buttons: { options: "Options" },
            dependencies: { allDagDependencies: "All Dag Dependencies" },
          },
        },
      },
    },
  });
});

afterEach(() => {
  cleanup();
  localStorage.clear();
});

describe("all Dag dependencies default", () => {
  it("is set on the Settings page and used by a Dag graph without a choice of its own", async () => {
    render(
      <MemoryRouter initialEntries={["/dags/my_dag"]}>
        <Routes>
          <Route
            element={
              <>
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
                <Settings />
              </>
            }
            path="/dags/:dagId"
          />
        </Routes>
      </MemoryRouter>,
      { wrapper: BaseWrapper },
    );
    fireEvent.click(screen.getByRole("button", { name: "Options" }));

    const graphSwitch = screen.getByTestId("show-all-dependencies");
    const settingsSwitch = screen.getByTestId("default-show-all-dependencies");

    expect(graphSwitch).toHaveAttribute("data-state", "unchecked");

    // The open popover hides the Settings page from the accessibility tree.
    fireEvent.click(within(settingsSwitch).getByRole("checkbox", { hidden: true }));

    await waitFor(() => expect(graphSwitch).toHaveAttribute("data-state", "checked"));
  });
});
