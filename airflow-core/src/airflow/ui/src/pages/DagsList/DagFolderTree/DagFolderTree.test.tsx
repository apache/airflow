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
import { fireEvent, render, screen, waitFor } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";

import type { DagFolderResponse } from "openapi/requests/types.gen";

import { BaseWrapper } from "src/utils/Wrapper";

import { DagFolderTree } from "./DagFolderTree";

const SINGLE_BUNDLE: Array<DagFolderResponse> = [
  { bundle_name: "dags-folder", folder: "team_a/etl" },
  { bundle_name: "dags-folder", folder: "team_a/report" },
  { bundle_name: "dags-folder", folder: "team_b/ml" },
];

// Both bundles reuse the ``team_a/etl`` path to check they stay separate.
const MULTI_BUNDLE: Array<DagFolderResponse> = [
  { bundle_name: "analytics", folder: "team_a/etl" },
  { bundle_name: "ml", folder: "team_a/etl" },
  { bundle_name: "ml", folder: "features" },
];

// Tree nodes are identified by their own label, ignoring the labels of nested children.
// ``hidden`` is needed because collapsed branches are hidden from the accessibility tree.
const nodes = () => screen.getAllByRole("treeitem", { hidden: true });

const node = (label: string) =>
  nodes().find(
    (item) => item.querySelector('[data-part="branch-text"], [data-part="item-text"]')?.textContent === label,
  );

// happy-dom does not resolve Chakra's CSS variables, so inspect the winning rule for the selected
// state instead of the computed colour.
const selectedStateRule = (element: Element | null | undefined) => {
  if (element === null || element === undefined) {
    return undefined;
  }

  const classNames = [...element.classList];

  return [...document.styleSheets]
    .flatMap((sheet) => [...sheet.cssRules])
    .map((rule) => rule.cssText)
    .reverse()
    .find(
      (text) =>
        text.includes("data-selected") && classNames.some((className) => text.includes(`.${className}:is(`)),
    );
};

it.each([
  {
    bundleName: "dags-folder",
    folder: "team_a",
    folders: SINGLE_BUNDLE,
    parent: "team_a",
    selectedBundle: undefined,
  },
  {
    bundleName: "ml",
    folder: undefined,
    folders: MULTI_BUNDLE,
    parent: "ml",
    selectedBundle: "ml",
  },
])(
  "collapses $parent in one click when a child is selected",
  async ({ bundleName, folder, folders, parent, selectedBundle }) => {
    const onSelectFolder = vi.fn();
    const { rerender } = render(
      <DagFolderTree
        folders={folders}
        onSelectFolder={onSelectFolder}
        selectedBundle={selectedBundle}
        selectedFolder="team_a/etl"
      />,
      { wrapper: BaseWrapper },
    );

    expect(node(parent)).toHaveAttribute("aria-expanded", "true");
    fireEvent.click(screen.getByTitle(parent), { button: 0 });
    await waitFor(() => expect(onSelectFolder).toHaveBeenLastCalledWith({ bundleName, folder }));

    rerender(
      <DagFolderTree
        folders={folders}
        onSelectFolder={onSelectFolder}
        selectedBundle={bundleName}
        selectedFolder={folder}
      />,
    );

    await waitFor(() => expect(node(parent)).toHaveAttribute("aria-expanded", "false"));
    expect(node(parent)).toHaveAttribute("aria-selected", "true");
  },
);

describe("DagFolderTree (single bundle)", () => {
  it("renders the top-level folders and an 'All Dags' entry, without a bundle level", () => {
    render(
      <DagFolderTree
        folders={SINGLE_BUNDLE}
        onSelectFolder={vi.fn()}
        selectedBundle={undefined}
        selectedFolder={undefined}
      />,
      { wrapper: BaseWrapper },
    );

    expect(screen.getByRole("button", { name: "folders.all" })).toBeInTheDocument();
    expect(node("team_a")).toBeDefined();
    expect(node("team_b")).toBeDefined();
    expect(screen.queryByText("dags-folder")).not.toBeInTheDocument();
  });

  it("renders an accessible tree instead of click handlers on plain elements", () => {
    render(
      <DagFolderTree
        folders={SINGLE_BUNDLE}
        onSelectFolder={vi.fn()}
        selectedBundle={undefined}
        selectedFolder={undefined}
      />,
      { wrapper: BaseWrapper },
    );

    expect(screen.getByRole("tree")).toBeInTheDocument();
    expect(nodes().length).toBeGreaterThan(0);
    // Expandable nodes expose their state, and the tree is keyboard reachable.
    expect(node("team_a")).toHaveAttribute("aria-expanded", "false");
    expect(node("team_a")).toHaveAttribute("aria-level", "1");
    expect(screen.getAllByRole("button").length).toBeGreaterThan(0);
  });

  it("reserves the expand indicator width on leaves so siblings line up", () => {
    render(
      <DagFolderTree
        folders={[
          { bundle_name: "dags-folder", folder: "reports" },
          { bundle_name: "dags-folder", folder: "team_a/etl" },
        ]}
        onSelectFolder={vi.fn()}
        selectedBundle={undefined}
        selectedFolder={undefined}
      />,
      { wrapper: BaseWrapper },
    );

    // ``reports`` has no children, so it renders a hidden placeholder where ``team_a`` shows
    // its expand indicator; without it the two siblings would not be indented the same way.
    const leaf = node("reports");

    expect(leaf?.querySelector('[aria-hidden="true"]')).toBeInTheDocument();
    expect(node("team_a")?.querySelector('[data-part="branch-indicator"]')).toBeInTheDocument();
  });

  it("truncates long names so the selected row highlight is not cut off", () => {
    const longName = "a-very-long-folder-name-that-does-not-fit-in-the-panel";

    render(
      <DagFolderTree
        folders={[{ bundle_name: "dags-folder", folder: longName }]}
        onSelectFolder={vi.fn()}
        selectedBundle={undefined}
        selectedFolder={longName}
      />,
      { wrapper: BaseWrapper },
    );

    // The row spans the panel and the label truncates, so the highlight covers the whole row.
    // The full name stays reachable through the native tooltip.
    const label = screen.getByTitle(longName);

    expect(label).toHaveTextContent(longName);
    expect(node(longName)).toHaveAttribute("aria-selected", "true");
  });

  it("keeps sub-folders hidden until their parent is expanded", () => {
    render(
      <DagFolderTree
        folders={SINGLE_BUNDLE}
        onSelectFolder={vi.fn()}
        selectedBundle={undefined}
        selectedFolder={undefined}
      />,
      { wrapper: BaseWrapper },
    );

    expect(screen.getByText("etl")).not.toBeVisible();
  });

  it("expands down to the selected folder once folders finish loading", () => {
    // Folders are fetched asynchronously, so the first render has nothing to expand. Landing on a
    // URL that already points at a nested folder must still open the tree once they arrive.
    const props = {
      onSelectFolder: vi.fn(),
      selectedBundle: undefined,
      selectedFolder: "team_a/etl",
    };
    const { rerender } = render(<DagFolderTree folders={[]} {...props} />, { wrapper: BaseWrapper });

    expect(screen.queryByRole("tree")).not.toBeInTheDocument();

    rerender(<DagFolderTree folders={SINGLE_BUNDLE} {...props} />);

    expect(node("team_a")).toHaveAttribute("aria-expanded", "true");
    expect(screen.getByText("etl")).toBeVisible();
    expect(node("etl")).toHaveAttribute("aria-selected", "true");
  });

  it("expands the ancestors of the selected folder and marks it as selected", () => {
    render(
      <DagFolderTree
        folders={SINGLE_BUNDLE}
        onSelectFolder={vi.fn()}
        selectedBundle={undefined}
        selectedFolder="team_a/etl"
      />,
      { wrapper: BaseWrapper },
    );

    expect(node("team_a")).toHaveAttribute("aria-expanded", "true");
    expect(screen.getByText("etl")).toBeVisible();
    expect(node("etl")).toHaveAttribute("aria-selected", "true");
    expect(node("team_b")).toHaveAttribute("aria-selected", "false");
  });

  it("clears the selection when 'All Dags' is clicked", () => {
    const onSelectFolder = vi.fn();

    render(
      <DagFolderTree
        folders={SINGLE_BUNDLE}
        onSelectFolder={onSelectFolder}
        selectedBundle={undefined}
        selectedFolder="team_b/ml"
      />,
      { wrapper: BaseWrapper },
    );

    fireEvent.click(screen.getByRole("button", { name: "folders.all" }));

    expect(onSelectFolder).toHaveBeenCalledWith({ bundleName: undefined, folder: undefined });
  });

  it("shows an empty message and no tree when there are no folders", () => {
    render(
      <DagFolderTree
        folders={[]}
        onSelectFolder={vi.fn()}
        selectedBundle={undefined}
        selectedFolder={undefined}
      />,
      { wrapper: BaseWrapper },
    );

    expect(screen.getByText("folders.empty")).toBeInTheDocument();
    expect(screen.queryByRole("tree")).not.toBeInTheDocument();
  });

  it("renders skeletons while loading", () => {
    render(
      <DagFolderTree
        folders={[]}
        isLoading
        onSelectFolder={vi.fn()}
        selectedBundle={undefined}
        selectedFolder={undefined}
      />,
      { wrapper: BaseWrapper },
    );

    expect(screen.queryByRole("tree")).not.toBeInTheDocument();
    expect(screen.queryByText("folders.empty")).not.toBeInTheDocument();
  });
});

describe("DagFolderTree (multiple bundles)", () => {
  it("renders bundles as the top level with their folders nested underneath", () => {
    render(
      <DagFolderTree
        folders={MULTI_BUNDLE}
        onSelectFolder={vi.fn()}
        selectedBundle={undefined}
        selectedFolder={undefined}
      />,
      { wrapper: BaseWrapper },
    );

    expect(node("analytics")).toHaveAttribute("aria-level", "1");
    expect(node("ml")).toHaveAttribute("aria-level", "1");
    // Folders live below their bundle and stay hidden until it is expanded.
    expect(screen.getByText("features")).not.toBeVisible();
    expect(node("features")).toHaveAttribute("aria-level", "2");
  });

  it("keeps the same folder path separate under each bundle", () => {
    render(
      <DagFolderTree
        folders={MULTI_BUNDLE}
        onSelectFolder={vi.fn()}
        selectedBundle={undefined}
        selectedFolder={undefined}
      />,
      { wrapper: BaseWrapper },
    );

    // ``team_a`` exists in both bundles, so it must appear once per bundle.
    const teamANodes = nodes().filter(
      (item) => item.querySelector('[data-part="branch-text"]')?.textContent === "team_a",
    );

    expect(teamANodes).toHaveLength(2);
    expect(teamANodes.map((item) => item.dataset.value)).toEqual([
      "folder:analytics:team_a",
      "folder:ml:team_a",
    ]);
  });

  it("expands the selected bundle down to the selected folder", () => {
    render(
      <DagFolderTree
        folders={MULTI_BUNDLE}
        onSelectFolder={vi.fn()}
        selectedBundle="ml"
        selectedFolder="team_a/etl"
      />,
      { wrapper: BaseWrapper },
    );

    expect(node("ml")).toHaveAttribute("aria-expanded", "true");

    // ``etl`` exists in both bundles; only the one under ``ml`` is selected.
    const selected = nodes().filter((item) => item.getAttribute("aria-selected") === "true");

    expect(selected.map((item) => item.dataset.value)).toEqual(["folder:ml:team_a/etl"]);
  });

  it("expands down to the selected folder once folders finish loading", () => {
    const props = {
      onSelectFolder: vi.fn(),
      selectedBundle: "ml",
      selectedFolder: "team_a/etl",
    };
    const { rerender } = render(<DagFolderTree folders={[]} {...props} />, { wrapper: BaseWrapper });

    rerender(<DagFolderTree folders={MULTI_BUNDLE} {...props} />);

    expect(node("ml")).toHaveAttribute("aria-expanded", "true");
    // ``etl`` exists in both bundles; the one under ``ml`` is the one revealed and selected.
    const selected = nodes().filter((item) => item.getAttribute("aria-selected") === "true");

    expect(selected.map((item) => item.dataset.value)).toEqual(["folder:ml:team_a/etl"]);
  });

  it("keeps a selected bundle collapsed when the folder parameter is empty", () => {
    render(
      <DagFolderTree folders={MULTI_BUNDLE} onSelectFolder={vi.fn()} selectedBundle="ml" selectedFolder="" />,
      { wrapper: BaseWrapper },
    );

    expect(node("ml")).toHaveAttribute("aria-expanded", "false");
  });

  it("marks a bundle as selected when only the bundle is selected", () => {
    render(
      <DagFolderTree
        folders={MULTI_BUNDLE}
        onSelectFolder={vi.fn()}
        selectedBundle="analytics"
        selectedFolder={undefined}
      />,
      { wrapper: BaseWrapper },
    );

    expect(node("analytics")).toHaveAttribute("aria-selected", "true");
    expect(node("ml")).toHaveAttribute("aria-selected", "false");
  });

  it("highlights the selected bundle row so it stands out from the panel background", () => {
    render(
      <DagFolderTree
        folders={MULTI_BUNDLE}
        onSelectFolder={vi.fn()}
        selectedBundle="analytics"
        selectedFolder={undefined}
      />,
      { wrapper: BaseWrapper },
    );

    const rule = selectedStateRule(node("analytics")?.querySelector('[data-part="branch-control"]'));

    expect(rule).toContain("var(--chakra-colors-blue-subtle)");
    expect(rule).toContain("font-weight");
  });
});

it("highlights the selected folder row so it stands out from the panel background", () => {
  render(
    <DagFolderTree
      folders={SINGLE_BUNDLE}
      onSelectFolder={vi.fn()}
      selectedBundle={undefined}
      selectedFolder="team_a/etl"
    />,
    { wrapper: BaseWrapper },
  );

  const rule = selectedStateRule(node("etl"));

  expect(rule).toContain("var(--chakra-colors-blue-subtle)");
  expect(rule).toContain("font-weight");
});

it("selects the correct bundle when names and folder paths contain colons", async () => {
  const onSelectFolder = vi.fn();

  render(
    <DagFolderTree
      folders={[
        { bundle_name: "a", folder: "b:c" },
        { bundle_name: "a:b", folder: "c" },
      ]}
      onSelectFolder={onSelectFolder}
      selectedBundle="a:b"
      selectedFolder={undefined}
    />,
    { wrapper: BaseWrapper },
  );

  fireEvent.click(screen.getByTitle("c"), { button: 0 });
  await waitFor(() => expect(onSelectFolder).toHaveBeenCalledWith({ bundleName: "a:b", folder: "c" }));
});

it("reveals the selected folder when bundle and folder names contain pipes", async () => {
  const folders = [
    { bundle_name: "a|b", folder: "c" },
    { bundle_name: "a", folder: "b|c" },
  ];
  const onSelectFolder = vi.fn();
  const { rerender } = render(
    <DagFolderTree
      folders={folders}
      onSelectFolder={onSelectFolder}
      selectedBundle="a|b"
      selectedFolder="c"
    />,
    { wrapper: BaseWrapper },
  );

  rerender(
    <DagFolderTree
      folders={folders}
      onSelectFolder={onSelectFolder}
      selectedBundle="a"
      selectedFolder="b|c"
    />,
  );

  expect(node("b|c")).toHaveAttribute("aria-selected", "true");
  await waitFor(() => expect(screen.getByTitle("b|c")).toBeVisible());
});

it("shows and selects a root-only bundle alongside a bundle with folders", async () => {
  const onSelectFolder = vi.fn();

  render(
    <DagFolderTree
      folders={[
        { bundle_name: "bundle_a", folder: "team_a/etl" },
        { bundle_name: "bundle_b", folder: "" },
      ]}
      onSelectFolder={onSelectFolder}
      selectedBundle={undefined}
      selectedFolder={undefined}
    />,
    { wrapper: BaseWrapper },
  );

  expect(node("bundle_a")).toHaveAttribute("aria-expanded", "false");
  expect(node("bundle_b")).not.toHaveAttribute("aria-expanded");

  fireEvent.click(screen.getByTitle("bundle_b"), { button: 0 });
  await waitFor(() =>
    expect(onSelectFolder).toHaveBeenCalledWith({ bundleName: "bundle_b", folder: undefined }),
  );
});
