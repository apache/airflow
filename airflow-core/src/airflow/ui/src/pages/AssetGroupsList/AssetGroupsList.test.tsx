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
import { beforeAll, describe, expect, it } from "vitest";

import { server } from "src/mocks/server";
import { AppWrapper } from "src/utils/AppWrapper";
import { preloadAppRoutes } from "src/utils/preloadAppRoutes";

beforeAll(() => preloadAppRoutes(["/asset_groups"]));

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

    render(<AppWrapper initialEntries={["/asset_groups"]} />);

    const groupLink = await screen.findByRole("link", { name: "gitlab_commits" });

    expect(groupLink).toHaveAttribute("href", "/asset_groups/gitlab_commits");
    expect(screen.getByText("3")).toBeInTheDocument();
  });

  it("passes group_prefix_pattern when initialized with a search query", async () => {
    const requestedPrefixes: Array<string | null> = [];

    server.use(
      http.get("/ui/asset_groups", ({ request }) => {
        requestedPrefixes.push(new URL(request.url).searchParams.get("group_prefix_pattern"));

        return HttpResponse.json({ asset_groups: [], total_entries: 0 });
      }),
    );

    render(<AppWrapper initialEntries={["/asset_groups?group_pattern=gitlab"]} />);

    await waitFor(() => expect(requestedPrefixes.at(-1)).toBe("gitlab"));
  });
});
