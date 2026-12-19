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
import { render, screen, waitFor } from "@testing-library/react";
import { http, HttpResponse } from "msw";
import { beforeAll, describe, expect, it, vi } from "vitest";

vi.mock("src/components/Graph/useGraphLayout", () => ({
  useGraphLayout: vi.fn(() => ({ data: { edges: [], nodes: [] } })),
}));

import { server } from "src/mocks/server";
import { AppWrapper } from "src/utils/AppWrapper";
import { preloadAppRoutes } from "src/utils/preloadAppRoutes";

beforeAll(() => preloadAppRoutes(["/asset_groups/:groupName"]));

describe("AssetGroup", () => {
  it("loads exact-match group assets and requests their combined dependency graph", async () => {
    const requestedGroups: Array<string | null> = [];
    const requestedNodeIds: Array<Array<string>> = [];

    server.use(
      http.get("/ui/assets", ({ request }) => {
        requestedGroups.push(new URL(request.url).searchParams.get("group"));

        return HttpResponse.json({
          assets: [
            {
              aliases: [],
              consuming_tasks: [],
              created_at: "2025-05-01T00:00:00Z",
              extra: {},
              group: "gitlab",
              id: 11,
              last_asset_event: { id: 1, timestamp: "2025-05-01T12:00:00Z" },
              name: "gitlab_bronze",
              producing_tasks: [],
              scheduled_dags: [],
              updated_at: "2025-05-01T00:00:00Z",
              uri: "gs://bucket/gitlab/bronze",
              watchers: [],
            },
          ],
          total_entries: 1,
        });
      }),
      http.get("/ui/dependencies", ({ request }) => {
        requestedNodeIds.push(new URL(request.url).searchParams.getAll("node_ids"));

        return HttpResponse.json({ edges: [], nodes: [] });
      }),
    );

    render(<AppWrapper initialEntries={["/asset_groups/gitlab"]} />);

    await waitFor(() => expect(requestedGroups.at(-1)).toBe("gitlab"));
    expect(await screen.findByRole("link", { name: "gitlab_bronze" })).toHaveAttribute("href", "/assets/11");
    expect(screen.getByText("gs://bucket/gitlab/bronze")).toBeInTheDocument();
    await waitFor(() => expect(requestedNodeIds.at(-1)).toEqual(["asset:11"]));
  });

  it.each([
    { decoded: "team/data", encoded: "team%2Fdata" },
    { decoded: "my group", encoded: "my%20group" },
    { decoded: "100%real", encoded: "100%25real" },
    { decoded: "asset.v1+test", encoded: "asset.v1%2Btest" },
  ])("decodes special characters in groupName ($decoded)", async ({ decoded, encoded }) => {
    const requestedGroups: Array<string | null> = [];

    server.use(
      http.get("/ui/assets", ({ request }) => {
        requestedGroups.push(new URL(request.url).searchParams.get("group"));

        return HttpResponse.json({ assets: [], total_entries: 0 });
      }),
    );

    render(<AppWrapper initialEntries={[`/asset_groups/${encoded}`]} />);

    await waitFor(() => expect(requestedGroups.at(-1)).toBe(decoded));
  });

  it("handles nonexistent groups without crashing", async () => {
    server.use(http.get("/ui/assets", () => HttpResponse.json({ assets: [], total_entries: 0 })));

    render(<AppWrapper initialEntries={["/asset_groups/does_not_exist"]} />);

    expect(await screen.findByRole("heading", { name: "does_not_exist" })).toBeInTheDocument();
  });
});
