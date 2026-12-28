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
import { http, HttpResponse } from "msw";
import { beforeAll, describe, expect, it, vi } from "vitest";

vi.mock("src/components/Graph/useGraphLayout", () => ({
  useGraphLayout: vi.fn(() => ({ data: { edges: [], nodes: [] } })),
}));

vi.mock("src/components/JsonEditor", () => ({
  JsonEditor: ({ value = "{}" }: { readonly value?: string }) => (
    <textarea aria-label="Extra JSON" readOnly value={value} />
  ),
}));

import { server } from "src/mocks/server";
import { AppWrapper } from "src/utils/AppWrapper";
import { preloadAppRoutes } from "src/utils/preloadAppRoutes";

beforeAll(() => preloadAppRoutes(["/assets/groups", "/assets/groups/:groupName"]));

describe("AssetGroupsList", () => {
  it("lists asset groups with links to group detail pages and asset counts", async () => {
    server.use(
      http.get("/ui/asset_groups", () =>
        HttpResponse.json({
          asset_groups: [
            {
              asset_count: 3,
              group: "gitlab_commits",
              last_asset_event_timestamp: "2025-05-01T12:00:00Z",
            },
          ],
          total_entries: 1,
        }),
      ),
    );

    render(<AppWrapper initialEntries={["/assets/groups"]} />);

    const groupLink = await screen.findByRole("link", { name: "gitlab_commits" });

    expect(groupLink).toHaveAttribute("href", "/assets/groups/g-gitlab_commits");
    expect(screen.getByText("3")).toBeInTheDocument();
    expect(screen.getByTestId("nav-assets-link")).toHaveAttribute("aria-current", "page");
  });

  it("renders safe encoded links for empty, dot-segment, prefixed, and special group names", async () => {
    server.use(
      http.get("/ui/asset_groups", () =>
        HttpResponse.json({
          asset_groups: [
            { asset_count: 1, group: "", last_asset_event_timestamp: null },
            { asset_count: 2, group: ".", last_asset_event_timestamp: null },
            { asset_count: 3, group: "..", last_asset_event_timestamp: null },
            { asset_count: 4, group: "g-foo", last_asset_event_timestamp: null },
            { asset_count: 5, group: "team/data", last_asset_event_timestamp: null },
          ],
          total_entries: 5,
        }),
      ),
    );

    render(<AppWrapper initialEntries={["/assets/groups"]} />);

    expect(await screen.findByRole("link", { name: "emptyGroup" })).toHaveAttribute(
      "href",
      "/assets/groups/g-",
    );
    expect(screen.getByRole("link", { name: "." })).toHaveAttribute("href", "/assets/groups/g-.");
    expect(screen.getByRole("link", { name: ".." })).toHaveAttribute("href", "/assets/groups/g-..");
    expect(screen.getByRole("link", { name: "g-foo" })).toHaveAttribute("href", "/assets/groups/g-g-foo");
    expect(screen.getByRole("link", { name: "team/data" })).toHaveAttribute(
      "href",
      "/assets/groups/g-team%2Fdata",
    );
  });

  it("preserves the page size and sort when editing and clearing a group search", async () => {
    const requests: Array<Record<string, string>> = [];

    server.use(
      http.get("/ui/config", () => HttpResponse.json({ fallback_page_limit: 50 })),
      http.get("/ui/asset_groups", ({ request }) => {
        requests.push(Object.fromEntries(new URL(request.url).searchParams));

        return HttpResponse.json({ asset_groups: [], total_entries: 21 });
      }),
    );

    render(
      <AppWrapper initialEntries={["/assets/groups?group_pattern=gitlab&limit=10&offset=1&sort=group"]} />,
    );

    const firstPage = { limit: "10", offset: "0", order_by: "group" };

    await waitFor(() =>
      expect(requests.at(-1)).toMatchObject({ ...firstPage, group_prefix_pattern: "gitlab", offset: "10" }),
    );
    fireEvent.change(screen.getByTestId("search-dags"), { target: { value: "sales" } });
    await waitFor(() =>
      expect(requests.at(-1)).toMatchObject({ ...firstPage, group_prefix_pattern: "sales" }),
    );
    fireEvent.click(screen.getByTestId("clear-search"));
    await waitFor(() => expect(requests.at(-1)).not.toHaveProperty("group_prefix_pattern"));
    expect(requests.at(-1)).toMatchObject(firstPage);
  });

  it("switches the group search from substring to prefix matching", async () => {
    const requests: Array<Record<string, string>> = [];

    server.use(
      http.get("/ui/asset_groups", ({ request }) => {
        requests.push(Object.fromEntries(new URL(request.url).searchParams));

        return HttpResponse.json({ asset_groups: [], total_entries: 0 });
      }),
    );

    render(
      <AppWrapper initialEntries={["/assets/groups?group_pattern=sales&advanced_search=asset_groups"]} />,
    );

    await waitFor(() => expect(requests.at(-1)).toMatchObject({ group_pattern: "sales" }));
    expect(requests.at(-1)).not.toHaveProperty("group_prefix_pattern");
    fireEvent.click(screen.getByTestId("advanced-search-toggle"));
    await waitFor(() => expect(requests.at(-1)).toMatchObject({ group_prefix_pattern: "sales" }));
    expect(requests.at(-1)).not.toHaveProperty("group_pattern");
  });

  it("refreshes group timestamps and ordering after creating an asset event and returning via breadcrumb", async () => {
    let eventCreated = false;
    let groupListFetches = 0;

    server.use(
      http.get("/ui/asset_groups", () => {
        groupListFetches += 1;

        return HttpResponse.json({
          asset_groups: eventCreated
            ? [
                {
                  asset_count: 1,
                  group: "alpha",
                  last_asset_event_timestamp: "2025-05-03T15:00:00Z",
                },
                {
                  asset_count: 1,
                  group: "beta",
                  last_asset_event_timestamp: "2025-05-02T12:00:00Z",
                },
              ]
            : [
                {
                  asset_count: 1,
                  group: "beta",
                  last_asset_event_timestamp: "2025-05-02T12:00:00Z",
                },
                {
                  asset_count: 1,
                  group: "alpha",
                  last_asset_event_timestamp: "2025-05-01T12:00:00Z",
                },
              ],
          total_entries: 2,
        });
      }),
      http.get("/ui/assets", () =>
        HttpResponse.json({
          assets: [
            {
              aliases: [],
              consuming_tasks: [],
              created_at: "2025-05-01T00:00:00Z",
              extra: {},
              group: "alpha",
              id: 7,
              last_asset_event: { id: 1, timestamp: "2025-05-01T12:00:00Z" },
              name: "alpha_asset",
              producing_tasks: [],
              scheduled_dags: [],
              updated_at: "2025-05-01T00:00:00Z",
              uri: "s3://bucket/alpha",
              watchers: [],
            },
          ],
          total_entries: 1,
        }),
      ),
      http.get("/ui/asset_groups/dependencies", () =>
        HttpResponse.json({ asset_node_ids: [], edges: [], nodes: [] }),
      ),
      http.get("/ui/dependencies", () => HttpResponse.json({ edges: [], nodes: [] })),
      http.post("/api/v2/assets/events", () => {
        eventCreated = true;

        return HttpResponse.json({
          asset_id: 7,
          created_dagruns: [],
          extra: {},
          group: "alpha",
          id: 99,
          name: "alpha_asset",
          timestamp: "2025-05-03T15:00:00Z",
          uri: "s3://bucket/alpha",
        });
      }),
    );

    render(<AppWrapper initialEntries={["/assets/groups"]} />);

    await screen.findByRole("link", { name: "alpha" });
    const initialRowTexts = screen.getAllByRole("row").map((row) => row.textContent);

    expect(initialRowTexts[1]).toContain("beta");
    expect(initialRowTexts[2]).toContain("alpha");
    expect(groupListFetches).toBe(1);

    fireEvent.click(screen.getByRole("link", { name: "alpha" }));
    await screen.findByRole("link", { name: "alpha_asset" });

    fireEvent.click(screen.getByRole("button", { name: "createEvent.button" }));
    fireEvent.click(await screen.findByRole("button", { name: "createEvent.button" }));

    expect(await screen.findAllByText("createEvent.success.manualTitle")).toHaveLength(1);

    // Return via breadcrumb: because staleTime is Infinity in BaseWrapper, only cache invalidation triggers a refetch.
    fireEvent.click(screen.getByRole("link", { name: /assetGroup_other/iu }));

    await waitFor(() => expect(groupListFetches).toBe(2));
    await waitFor(() => {
      const updatedRowTexts = screen.getAllByRole("row").map((row) => row.textContent);

      expect(updatedRowTexts[1]).toContain("alpha");
      expect(updatedRowTexts[1]).toContain("2025-05-03");
      expect(updatedRowTexts[2]).toContain("beta");
    });
  });
});
