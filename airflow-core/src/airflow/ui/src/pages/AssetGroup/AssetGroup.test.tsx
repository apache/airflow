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
import "@testing-library/jest-dom/vitest";
import { act, fireEvent, render, screen, waitFor } from "@testing-library/react";
import type * as ReactFlowModule from "@xyflow/react";
import { http, HttpResponse } from "msw";
import { RouterProvider } from "react-router-dom";
import { afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";

const capturedGraphNodes = vi.hoisted(() => ({
  edges: [] as Array<{ data?: { rest?: { isSelected?: boolean } }; id: string }>,
  nodes: [] as Array<{ data?: { isSelected?: boolean }; id: string }>,
}));

vi.mock("@xyflow/react", async (importOriginal) => {
  const actual = await importOriginal<typeof ReactFlowModule>();

  return {
    ...actual,
    ReactFlow: ({
      edges = [],
      nodes = [],
    }: {
      readonly edges?: Array<{ data?: { rest?: { isSelected?: boolean } }; id: string }>;
      readonly nodes?: Array<{ data?: { isSelected?: boolean }; id: string }>;
    }) => {
      capturedGraphNodes.nodes = nodes;
      capturedGraphNodes.edges = edges;

      return <div data-testid="mock-react-flow" />;
    },
  };
});

vi.mock("src/components/Graph/useGraphLayout", () => ({
  useGraphLayout: vi.fn(
    ({
      edges,
      nodes,
    }: {
      edges: Array<{ source_id: string; target_id: string }>;
      nodes: Array<{ id: string; label: string; type: string }>;
    }) => ({
      data: {
        edges: edges.map((edge) => ({
          data: { rest: {} },
          id: `${edge.source_id}-${edge.target_id}`,
          source: edge.source_id,
          target: edge.target_id,
        })),
        nodes: nodes.map((node) => ({
          data: { label: node.label, type: node.type },
          id: node.id,
          position: { x: 0, y: 0 },
        })),
      },
    }),
  ),
}));

import { TimezoneProvider } from "src/context/timezone";
import { server } from "src/mocks/server";
import { AppWrapper } from "src/utils/AppWrapper";
import { BaseWrapper } from "src/utils/Wrapper";
import { getAssetGroupPath } from "src/utils/assetGroup";
import { createAppRouter } from "src/utils/createAppRouter";
import { preloadAppRoutes } from "src/utils/preloadAppRoutes";

beforeAll(() => preloadAppRoutes(["/assets", "/assets/groups", "/assets/groups/:groupName"]));

const makeAsset = (assetId: number, group: string) => ({
  aliases: [],
  consuming_tasks: [],
  created_at: "2025-05-01T00:00:00Z",
  extra: {},
  group,
  id: assetId,
  last_asset_event: { id: assetId, timestamp: "2025-05-01T12:00:00Z" },
  name: `asset_${assetId}`,
  producing_tasks: [],
  scheduled_dags: [],
  updated_at: "2025-05-01T00:00:00Z",
  uri: `gs://bucket/${group || "empty"}/${assetId}`,
  watchers: [],
});

describe("AssetGroup", () => {
  beforeEach(() => {
    localStorage.clear();
    capturedGraphNodes.nodes = [];
    capturedGraphNodes.edges = [];
  });

  afterEach(() => {
    localStorage.clear();
  });

  it("loads exact-match group assets and requests the full group dependency graph independently of pagination and sorting", async () => {
    const assetRequests: Array<{ limit: string | null; offset: string | null; orderBy: string | null }> = [];
    const graphGroups: Array<string | null> = [];
    const allAssets = Array.from({ length: 51 }, (_, index) => makeAsset(index + 1, "large_group"));

    server.use(
      http.get("/ui/config", () => HttpResponse.json({ fallback_page_limit: 50 })),
      http.get("/ui/assets", ({ request }) => {
        const params = new URL(request.url).searchParams;
        const limit = Number(params.get("limit") ?? "50");
        const offset = Number(params.get("offset") ?? "0");
        const orderBy = params.get("order_by");

        assetRequests.push({
          limit: params.get("limit"),
          offset: params.get("offset"),
          orderBy,
        });

        const sortedAssets =
          orderBy === "name"
            ? [...allAssets].sort((first, second) => first.name.localeCompare(second.name))
            : allAssets;

        return HttpResponse.json({
          assets: sortedAssets.slice(offset, offset + limit),
          total_entries: allAssets.length,
        });
      }),
      http.get("/ui/asset_groups/dependencies", ({ request }) => {
        graphGroups.push(new URL(request.url).searchParams.get("group"));

        return HttpResponse.json({
          asset_node_ids: ["asset:1", "asset:51"],
          edges: [
            { source_id: "dag:producer_page_one", target_id: "asset:1" },
            { source_id: "dag:producer_page_two", target_id: "asset:51" },
          ],
          nodes: [
            { id: "dag:producer_page_one", label: "producer_page_one", type: "dag" },
            { id: "asset:1", label: "asset_1", type: "asset" },
            { id: "dag:producer_page_two", label: "producer_page_two", type: "dag" },
            { id: "asset:51", label: "asset_51", type: "asset" },
          ],
        });
      }),
    );

    render(<AppWrapper initialEntries={[getAssetGroupPath("large_group")]} />);

    expect(await screen.findByRole("link", { name: "asset_1" })).toHaveAttribute("href", "/assets/1");
    expect(screen.queryByRole("link", { name: "asset_51" })).not.toBeInTheDocument();

    // Even on page 1 (items 1..50), the graph includes and highlights asset:51's disconnected component.
    await waitFor(() =>
      expect(capturedGraphNodes.nodes.map((node) => node.id)).toEqual([
        "dag:producer_page_one",
        "asset:1",
        "dag:producer_page_two",
        "asset:51",
      ]),
    );
    expect(capturedGraphNodes.nodes.filter((node) => node.data?.isSelected).map((node) => node.id)).toEqual([
      "asset:1",
      "asset:51",
    ]);
    expect(capturedGraphNodes.edges).toMatchObject([
      { data: { rest: { edgeType: "scheduling", isSelected: true } }, id: "dag:producer_page_one-asset:1" },
      { data: { rest: { edgeType: "scheduling", isSelected: true } }, id: "dag:producer_page_two-asset:51" },
    ]);
    expect(graphGroups).toEqual(["large_group"]);

    // Sorting and navigating to page 2 refetch /ui/assets without altering graph membership or highlighting.
    fireEvent.click(screen.getByText("name"));
    await waitFor(() =>
      expect(assetRequests.some((req) => req.orderBy === "name" || req.orderBy === "-name")).toBe(true),
    );

    fireEvent.click(screen.getByTestId("next"));
    await waitFor(() => expect(assetRequests.some((req) => req.offset === "50")).toBe(true));

    expect(capturedGraphNodes.nodes.map((node) => node.id)).toEqual([
      "dag:producer_page_one",
      "asset:1",
      "dag:producer_page_two",
      "asset:51",
    ]);
    expect(capturedGraphNodes.nodes.filter((node) => node.data?.isSelected).map((node) => node.id)).toEqual([
      "asset:1",
      "asset:51",
    ]);
    expect(graphGroups).toEqual(["large_group"]);
  });

  it("preserves full group graph membership when table page size changes", async () => {
    const requestedLimits: Array<string | null> = [];
    const graphGroups: Array<string | null> = [];
    const allAssets = Array.from({ length: 25 }, (_, index) => makeAsset(index + 1, "sized_group"));

    server.use(
      http.get("/ui/config", () => HttpResponse.json({ fallback_page_limit: 50 })),
      http.get("/ui/assets", ({ request }) => {
        const params = new URL(request.url).searchParams;
        const limit = Number(params.get("limit") ?? "50");

        requestedLimits.push(params.get("limit"));

        return HttpResponse.json({
          assets: allAssets.slice(0, limit),
          total_entries: allAssets.length,
        });
      }),
      http.get("/ui/asset_groups/dependencies", ({ request }) => {
        graphGroups.push(new URL(request.url).searchParams.get("group"));

        return HttpResponse.json({
          asset_node_ids: ["asset:1", "asset:25"],
          edges: [{ source_id: "dag:producer_tail", target_id: "asset:25" }],
          nodes: [
            { id: "dag:producer_tail", label: "producer_tail", type: "dag" },
            { id: "asset:25", label: "asset_25", type: "asset" },
          ],
        });
      }),
    );

    const router = createAppRouter([`${getAssetGroupPath("sized_group")}?offset=0&limit=10`]);

    render(<AppWrapper router={router} />);

    expect(await screen.findByRole("link", { name: "asset_1" })).toBeInTheDocument();
    expect(screen.queryByRole("link", { name: "asset_25" })).not.toBeInTheDocument();
    await waitFor(() =>
      expect(capturedGraphNodes.nodes).toMatchObject([
        { id: "dag:producer_tail" },
        { data: { isSelected: true }, id: "asset:25" },
      ]),
    );
    const initialNodes = capturedGraphNodes.nodes;

    await act(() => router.navigate("?offset=0&limit=25"));

    expect(await screen.findByRole("link", { name: "asset_25" })).toBeInTheDocument();
    expect(requestedLimits).toEqual(["10", "25"]);
    expect(capturedGraphNodes.nodes).toEqual(initialNodes);
    expect(graphGroups).toEqual(["sized_group"]);
  });

  it.each([
    { expectedLabel: "team/data", group: "team/data", path: getAssetGroupPath("team/data") },
    { expectedLabel: "my group", group: "my group", path: getAssetGroupPath("my group") },
    { expectedLabel: "100%real", group: "100%real", path: getAssetGroupPath("100%real") },
    { expectedLabel: "a%2Fb", group: "a%2Fb", path: getAssetGroupPath("a%2Fb") },
    { expectedLabel: "asset.v1+test", group: "asset.v1+test", path: getAssetGroupPath("asset.v1+test") },
    { expectedLabel: ".", group: ".", path: getAssetGroupPath(".") },
    { expectedLabel: "..", group: "..", path: getAssetGroupPath("..") },
    { expectedLabel: "emptyGroup", group: "", path: getAssetGroupPath("") },
    { expectedLabel: "g-foo", group: "g-foo", path: getAssetGroupPath("g-foo") },
    { expectedLabel: "partitions", group: "partitions", path: getAssetGroupPath("partitions") },
    {
      expectedLabel: "asset-state-store",
      group: "asset-state-store",
      path: getAssetGroupPath("asset-state-store"),
    },
    { expectedLabel: "gitlab", group: "gitlab", path: "/assets/groups/gitlab" },
  ])("decodes route '$path' to exact group '$group'", async ({ expectedLabel, group, path }) => {
    const requestedAssetGroups: Array<string | null> = [];
    const requestedGraphGroups: Array<string | null> = [];

    server.use(
      http.get("/ui/assets", ({ request }) => {
        requestedAssetGroups.push(new URL(request.url).searchParams.get("group"));

        return HttpResponse.json({ assets: [], total_entries: 0 });
      }),
      http.get("/ui/asset_groups/dependencies", ({ request }) => {
        requestedGraphGroups.push(new URL(request.url).searchParams.get("group"));

        return HttpResponse.json({ asset_node_ids: [], edges: [], nodes: [] });
      }),
    );

    render(<AppWrapper initialEntries={[path]} />);

    await waitFor(() => expect(requestedAssetGroups.at(-1)).toBe(group));
    await waitFor(() => expect(requestedGraphGroups.at(-1)).toBe(group));
    expect(await screen.findByRole("heading", { name: expectedLabel })).toBeInTheDocument();
    expect(screen.getByTestId("asset-group-breadcrumb")).toHaveTextContent(expectedLabel);
    expect(screen.getByTestId("nav-assets-link")).toHaveAttribute("aria-current", "page");
  });

  it("shows a graph permission error while keeping the asset table usable", async () => {
    server.use(
      http.get("/ui/assets", () => HttpResponse.json({ assets: [makeAsset(1, "sales")], total_entries: 1 })),
      http.get("/ui/asset_groups/dependencies", () =>
        HttpResponse.json({ detail: "Cannot read dependencies" }, { status: 403 }),
      ),
    );

    const router = createAppRouter([getAssetGroupPath("sales")]);
    const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });

    render(
      <QueryClientProvider client={client}>
        <TimezoneProvider>
          <RouterProvider router={router} />
        </TimezoneProvider>
      </QueryClientProvider>,
      { wrapper: BaseWrapper },
    );

    expect(await screen.findByTestId("error-alert")).toHaveTextContent("Cannot read dependencies");
    expect(screen.queryByTestId("mock-react-flow")).not.toBeInTheDocument();
    expect(await screen.findByRole("link", { name: "asset_1" })).toHaveAttribute("href", "/assets/1");
  });

  it("renders an empty graph for nonexistent groups", async () => {
    server.use(
      http.get("/ui/assets", () => HttpResponse.json({ assets: [], total_entries: 0 })),
      http.get("/ui/asset_groups/dependencies", () =>
        HttpResponse.json({ asset_node_ids: [], edges: [], nodes: [] }),
      ),
    );

    render(<AppWrapper initialEntries={[getAssetGroupPath("does_not_exist")]} />);

    expect(await screen.findByRole("heading", { name: "does_not_exist" })).toBeInTheDocument();
    expect(await screen.findByTestId("mock-react-flow")).toBeInTheDocument();
    expect(screen.queryByTestId("error-alert")).not.toBeInTheDocument();
    expect(capturedGraphNodes.nodes).toEqual([]);
    expect(capturedGraphNodes.edges).toEqual([]);
  });

  it("keeps Name navigation links and isolates column visibility when navigating from Assets to Asset Group", async () => {
    localStorage.setItem(
      "dataTable:common:asset:columnVisibility",
      JSON.stringify({ name: false, uri: false }),
    );
    localStorage.setItem("dataTable:assetGroup:assets:columnVisibility", JSON.stringify({ name: false }));

    server.use(
      http.get("/ui/assets", () =>
        HttpResponse.json({
          assets: [makeAsset(11, "gitlab")],
          total_entries: 1,
        }),
      ),
      http.get("/ui/asset_groups/dependencies", () =>
        HttpResponse.json({ asset_node_ids: [], edges: [], nodes: [] }),
      ),
    );

    render(<AppWrapper initialEntries={["/assets"]} />);

    // On AssetsList, Name stays visible despite stored name: false while URI respects the user's preference.
    expect(await screen.findByRole("link", { name: "asset_11" })).toHaveAttribute("href", "/assets/11");
    expect(screen.queryByText("gs://bucket/gitlab/11")).not.toBeInTheDocument();

    // Navigating to the Asset Group detail page keeps Name visible and does not inherit URI hidden state.
    fireEvent.click(screen.getByRole("link", { name: "gitlab" }));

    expect(await screen.findByRole("heading", { name: "gitlab" })).toBeInTheDocument();
    expect(await screen.findByRole("link", { name: "asset_11" })).toHaveAttribute("href", "/assets/11");
    expect(screen.getByText("gs://bucket/gitlab/11")).toBeInTheDocument();
  });
});
