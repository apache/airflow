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
import { delay, http, HttpResponse } from "msw";
import { afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";

import { assetWithDependencies } from "src/mocks/handlers/assets";
import { server } from "src/mocks/server";
import { AppWrapper } from "src/utils/AppWrapper";
import { preloadAppRoutes } from "src/utils/preloadAppRoutes";

beforeAll(() => preloadAppRoutes(["/assets", "/asset_groups/:groupName"]));

// The assets mock handler (see src/mocks/handlers/assets.ts) returns a single asset
// with one consuming task, one alias and one watcher.
describe("AssetsList columns", () => {
  beforeEach(() => {
    localStorage.clear();
  });

  afterEach(() => {
    localStorage.clear();
  });

  it("shows the consuming tasks of an asset", async () => {
    render(<AppWrapper initialEntries={["/assets"]} />);

    await waitFor(() => expect(screen.getByText("asset_with_dependencies")).toBeInTheDocument());

    expect(screen.getByRole("button", { name: "1 task" })).toBeInTheDocument();
  });

  it("lists the aliases and watchers of an asset", async () => {
    render(<AppWrapper initialEntries={["/assets"]} />);

    await waitFor(() => expect(screen.getByRole("button", { name: "1 alias" })).toBeInTheDocument());

    expect(screen.getByRole("button", { name: "1 watcher" })).toBeInTheDocument();
  });

  it("keeps the Name column visible even when persisted as hidden while preserving other column preferences", async () => {
    localStorage.setItem(
      "dataTable:common:asset:columnVisibility",
      JSON.stringify({ name: false, uri: false }),
    );

    const { unmount } = render(<AppWrapper initialEntries={["/assets"]} />);

    expect(await screen.findByRole("link", { name: "asset_with_dependencies" })).toHaveAttribute(
      "href",
      "/assets/1",
    );
    expect(screen.queryByText("s3://bucket/asset")).not.toBeInTheDocument();

    // Simulate a page reload with the same persisted localStorage preferences.
    unmount();
    render(<AppWrapper initialEntries={["/assets"]} />);

    expect(await screen.findByRole("link", { name: "asset_with_dependencies" })).toHaveAttribute(
      "href",
      "/assets/1",
    );
    expect(screen.queryByText("s3://bucket/asset")).not.toBeInTheDocument();
  });

  it("links empty and dot-segment group names safely to encoded asset group routes", async () => {
    server.use(
      http.get("/ui/assets", () =>
        HttpResponse.json({
          assets: [
            { ...assetWithDependencies, group: "", id: 10, name: "empty_grp_asset" },
            { ...assetWithDependencies, group: ".", id: 11, name: "dot_grp_asset" },
            { ...assetWithDependencies, group: "..", id: 12, name: "dotdot_grp_asset" },
            { ...assetWithDependencies, group: "g-custom", id: 13, name: "prefixed_grp_asset" },
          ],
          total_entries: 4,
        }),
      ),
    );

    render(<AppWrapper initialEntries={["/assets"]} />);

    expect(await screen.findByRole("link", { name: "emptyGroup" })).toHaveAttribute(
      "href",
      "/asset_groups/g-",
    );
    expect(screen.getByRole("link", { name: "." })).toHaveAttribute("href", "/asset_groups/g-.");
    expect(screen.getByRole("link", { name: ".." })).toHaveAttribute("href", "/asset_groups/g-..");
    expect(screen.getByRole("link", { name: "g-custom" })).toHaveAttribute(
      "href",
      "/asset_groups/g-g-custom",
    );
  });
});

describe("AssetsList filtering", () => {
  it.each(["true", "false"])("preserves has_events=%s when removing Dag ID", async (hasEvents) => {
    const requests: Array<{ dagIds: Array<string>; hasEvents: string | null }> = [];

    server.use(
      http.get("/ui/assets", ({ request }) => {
        const params = new URL(request.url).searchParams;

        requests.push({ dagIds: params.getAll("dag_ids"), hasEvents: params.get("has_events") });

        return HttpResponse.json({ assets: [], total_entries: 0 });
      }),
    );

    render(<AppWrapper initialEntries={[`/assets?dag_id=consumer_dag&has_events=${hasEvents}`]} />);

    await waitFor(() => expect(requests.at(-1)).toEqual({ dagIds: ["consumer_dag"], hasEvents }));

    await screen.findByTestId("dag_id-pill");

    fireEvent.click(screen.getByTestId("dag_id-pill-remove"));

    await waitFor(() => expect(requests.at(-1)).toEqual({ dagIds: [], hasEvents }));
    expect(screen.getByTestId("has_events-pill")).toBeInTheDocument();

    fireEvent.click(screen.getByTestId("has_events-pill-remove"));

    await waitFor(() => expect(requests.at(-1)).toEqual({ dagIds: [], hasEvents: null }));
  });

  it.each([
    { expectedLabel: "yes", hasEvents: "true" },
    { expectedLabel: "no", hasEvents: "false" },
    { expectedLabel: undefined, hasEvents: null },
  ])("restores has_events=$hasEvents from the URL", async ({ expectedLabel, hasEvents }) => {
    let requestedHasEvents: string | null | undefined;

    server.use(
      http.get("/ui/assets", ({ request }) => {
        requestedHasEvents = new URL(request.url).searchParams.get("has_events");

        return HttpResponse.json({ assets: [], total_entries: 0 });
      }),
    );

    const initialUrl = hasEvents === null ? "/assets" : `/assets?has_events=${hasEvents}`;

    render(<AppWrapper initialEntries={[initialUrl]} />);

    await waitFor(() => expect(requestedHasEvents).toBe(hasEvents));

    if (expectedLabel === undefined) {
      expect(screen.queryByTestId("has_events-pill")).not.toBeInTheDocument();
    } else {
      expect(screen.getByTestId("has_events-pill")).toHaveTextContent(`filters.hasEvents: ${expectedLabel}`);
    }
  });

  it("keeps the listed assets on screen while a filter change is still loading", async () => {
    render(<AppWrapper initialEntries={["/assets"]} />);

    await waitFor(() => expect(screen.getByText("asset_with_dependencies")).toBeInTheDocument());

    let refetchStarted = false;

    server.use(
      http.get("/ui/assets", async () => {
        refetchStarted = true;
        await delay("infinite");

        return HttpResponse.json({ assets: [], total_entries: 0 });
      }),
    );

    fireEvent.change(screen.getByTestId("search-dags"), { target: { value: "plain" } });

    await waitFor(() => expect(refetchStarted).toBe(true));

    expect(screen.getByText("asset_with_dependencies")).toBeInTheDocument();
    expect(screen.queryAllByTestId("skeleton")).toHaveLength(0);
  });

  it("offers Dag ID as an exact-match filter", async () => {
    render(<AppWrapper initialEntries={["/assets"]} />);

    fireEvent.click(await screen.findByTestId("add-filter-button"));
    fireEvent.click(await screen.findByTestId("add-filter-dag_id"));

    expect(await screen.findByTestId("filter-pill-input")).toBeInTheDocument();
    // The page search keeps its own advanced-search toggle. An exact-match Dag ID
    // filter must not add a second toggle inside its editor.
    expect(screen.getAllByTestId("advanced-search-toggle")).toHaveLength(1);
  });

  it("passes the selected Dag ID to the Assets API and omits it after clearing", async () => {
    const requestedDagIds: Array<Array<string>> = [];

    server.use(
      http.get("/ui/assets", ({ request }) => {
        requestedDagIds.push(new URL(request.url).searchParams.getAll("dag_ids"));

        return HttpResponse.json({ assets: [], total_entries: 0 });
      }),
    );

    render(<AppWrapper initialEntries={["/assets?dag_id=consumer_dag"]} />);

    await waitFor(() => expect(requestedDagIds.at(-1)).toEqual(["consumer_dag"]));

    await screen.findByTestId("dag_id-pill");

    fireEvent.click(screen.getByTestId("dag_id-pill-remove"));

    await waitFor(() => expect(requestedDagIds.at(-1)).toEqual([]));
    expect(screen.queryByTestId("dag_id-pill")).not.toBeInTheDocument();
  });

  it("ignores an empty Dag ID query parameter", async () => {
    const requestedDagIds: Array<Array<string>> = [];

    server.use(
      http.get("/ui/assets", ({ request }) => {
        requestedDagIds.push(new URL(request.url).searchParams.getAll("dag_ids"));

        return HttpResponse.json({ assets: [], total_entries: 0 });
      }),
    );

    render(<AppWrapper initialEntries={["/assets?dag_id="]} />);

    await waitFor(() => expect(requestedDagIds.at(-1)).toEqual([]));
    expect(screen.queryByTestId("dag_id-pill")).not.toBeInTheDocument();
  });

  it("passes uri_prefix_pattern to the Assets API when filtering by URI", async () => {
    const requestedUriPatterns: Array<string | null> = [];

    server.use(
      http.get("/ui/assets", ({ request }) => {
        requestedUriPatterns.push(new URL(request.url).searchParams.get("uri_prefix_pattern"));

        return HttpResponse.json({ assets: [], total_entries: 0 });
      }),
    );

    render(<AppWrapper initialEntries={["/assets?uri_pattern=gs://"]} />);

    await waitFor(() => expect(requestedUriPatterns.at(-1)).toBe("gs://"));
    expect(screen.getByTestId("uri_pattern-pill")).toBeInTheDocument();
  });

  it("resets the page when narrowing a URI filter to prefix matches", async () => {
    const requests: Array<Record<string, string>> = [];

    server.use(
      http.get("/ui/assets", ({ request }) => {
        const params = Object.fromEntries(new URL(request.url).searchParams);
        const prefix = params.uri_prefix_pattern === "s3://";

        requests.push(params);

        return HttpResponse.json({
          assets: prefix
            ? [assetWithDependencies].slice(Number(params.offset))
            : [{ ...assetWithDependencies, name: "other_asset", uri: "archive/s3://bucket/asset" }],
          total_entries: prefix ? 1 : 11,
        });
      }),
    );

    render(
      <AppWrapper
        initialEntries={["/assets?uri_pattern=s3://&advanced_search=uri_pattern&offset=1&limit=10"]}
      />,
    );

    expect(await screen.findByRole("link", { name: "other_asset" })).toBeInTheDocument();
    fireEvent.click(screen.getByTestId("uri_pattern-pill"));
    fireEvent.click(screen.getByRole("button", { name: "search.advanced.toggleLabel", pressed: true }));

    expect(await screen.findByRole("link", { name: "asset_with_dependencies" })).toBeInTheDocument();
    expect(requests).toMatchObject([
      { limit: "10", offset: "10", uri_pattern: "s3://" },
      { limit: "10", offset: "0", uri_prefix_pattern: "s3://" },
    ]);
  });

  it("renders Asset Groups tab and links group names to the group detail page", async () => {
    render(<AppWrapper initialEntries={["/assets"]} />);

    await waitFor(() => expect(screen.getByText("asset_with_dependencies")).toBeInTheDocument());

    const assetGroupsTab = screen.getByRole("link", { name: "assetGroup_other" });

    expect(assetGroupsTab).toHaveAttribute("href", "/asset_groups");
    expect(screen.getByRole("link", { name: "asset_group" })).toHaveAttribute(
      "href",
      "/asset_groups/g-asset_group",
    );
    expect(screen.getByText("s3://bucket/asset")).toBeInTheDocument();
  });
});
