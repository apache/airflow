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
import { afterEach, beforeAll, describe, expect, it, vi } from "vitest";

import { PanelButtons } from "src/layouts/Details/PanelButtons";

import { VersionIndicatorOptions } from "src/constants/showVersionIndicatorOptions";
import { Wrapper } from "src/utils/Wrapper";

import { Settings } from "./Settings";

// Only the direction dropdown and the dependencies switch matter here; the rest fetch data or need a canvas.
vi.mock("@xyflow/react", () => ({ useReactFlow: () => ({ fitView: vi.fn() }) }));
vi.mock("src/components/DagVersionSelect", () => ({ DagVersionSelect: () => null }));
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
        components: {
          graph: {
            directionDown: "DOWN-LABEL",
            directionLeft: "LEFT-LABEL",
            directionRight: "RIGHT-LABEL",
            directionUp: "UP-LABEL",
          },
        },
        dag: {
          panel: {
            buttons: { options: "Options" },
            dependencies: { allDagDependencies: "All Dag Dependencies" },
            graphDirection: { label: "Graph Direction" },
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

const renderSettingsAndGraphPanel = () => {
  render(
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
    </>,
    { wrapper: Wrapper },
  );
};

const openGraphOptions = () => fireEvent.click(screen.getByRole("button", { name: "Options" }));

// Settings and the Options popover share the direction label, and the open popover hides what lies
// outside it from the accessibility tree, so look inside the popover's content.
const getPanelDirection = () => {
  const trigger = document.querySelector<HTMLElement>(
    "[data-scope=popover][data-part=content] [role=combobox]",
  );

  if (trigger === null) {
    throw new Error("No direction dropdown in the Graph panel");
  }

  return trigger;
};

const chooseOption = async (trigger: HTMLElement, label: string) => {
  fireEvent.click(trigger);
  const listbox = document.querySelector<HTMLElement>(
    `#${CSS.escape(trigger.getAttribute("aria-controls") ?? "")}`,
  );

  if (listbox === null) {
    throw new Error("The select has no listbox");
  }
  fireEvent.click(await within(listbox).findByRole("option", { name: label }));
};

describe("graph settings shared by the Settings page and the Graph panel", () => {
  it("shows a direction picked in the Graph panel on the Settings page", async () => {
    renderSettingsAndGraphPanel();
    openGraphOptions();

    await chooseOption(getPanelDirection(), "UP-LABEL");

    await waitFor(() => expect(screen.getByTestId("default-graph-direction")).toHaveTextContent("UP-LABEL"));
  });

  it("shows a direction picked on the Settings page in the Graph panel", async () => {
    renderSettingsAndGraphPanel();

    await chooseOption(screen.getByTestId("default-graph-direction"), "LEFT-LABEL");
    openGraphOptions();

    await waitFor(() => expect(getPanelDirection()).toHaveTextContent("LEFT-LABEL"));
  });

  it("keeps the all-dependencies switch in step between the two", async () => {
    renderSettingsAndGraphPanel();
    openGraphOptions();

    const panelSwitch = screen.getByTestId("show-all-dependencies");
    const settingsSwitch = screen.getByTestId("graph-show-all-dependencies");

    expect(settingsSwitch).toHaveAttribute("data-state", "unchecked");

    fireEvent.click(within(panelSwitch).getByRole("checkbox", { hidden: true }));
    await waitFor(() => expect(settingsSwitch).toHaveAttribute("data-state", "checked"));

    fireEvent.click(within(settingsSwitch).getByRole("checkbox", { hidden: true }));
    await waitFor(() => expect(panelSwitch).toHaveAttribute("data-state", "unchecked"));
  });
});
