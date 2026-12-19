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
import type { ComponentProps } from "react";

import "@testing-library/jest-dom/vitest";
import { fireEvent, render, screen, waitFor } from "@testing-library/react";
import { ReactFlowProvider } from "@xyflow/react";
import { describe, expect, it, vi } from "vitest";

import "src/i18n/config";
import { Wrapper } from "src/utils/Wrapper";

import { AssetWatcherNode } from "./AssetWatcherNode";

const mocks = vi.hoisted(() => ({ mutate: vi.fn() }));

vi.mock("src/queries/useTogglePauseWatcher", () => ({
  useTogglePauseWatcher: () => ({ isPending: false, mutate: mocks.mutate }),
}));

const renderNode = (data: Record<string, unknown>) =>
  render(
    <Wrapper>
      <ReactFlowProvider>
        <AssetWatcherNode
          // The xyflow NodeProps surface is large; the component only reads `data`.
          {...({
            data: {
              height: 80,
              id: "asset-watcher:1:7",
              label: "orders_queue",
              type: "asset-watcher",
              width: 140,
              ...data,
            },
          } as unknown as ComponentProps<typeof AssetWatcherNode>)}
        />
      </ReactFlowProvider>
    </Wrapper>,
  );

// Tests render i18n keys: the msw handlers serve empty translation bundles.
describe("AssetWatcherNode", () => {
  it("links the watcher to its trigger and shows its status", () => {
    renderNode({ triggerId: 7, triggerStatus: "failing" });

    expect(screen.getByRole("link", { name: "orders_queue" })).toHaveAttribute("href", "/triggers/7");
    expect(screen.getByTestId("trigger-status-badge")).toHaveTextContent("triggers.status.failing");
  });

  it("explains a paused watcher as paused on its own, not as a paused trigger", async () => {
    renderNode({ triggerId: 7, triggerStatus: "paused" });

    fireEvent.pointerEnter(screen.getByTestId("trigger-status-badge"), { pointerType: "mouse" });

    expect(await screen.findByText("triggers.statusHint.watcherPaused")).toBeInTheDocument();
  });

  it("shows no status it was not given", () => {
    renderNode({ triggerId: 7 });

    expect(screen.queryByTestId("trigger-status-badge")).not.toBeInTheDocument();
  });

  it.each([
    { checked: false, status: "paused" as const, toPause: false },
    { checked: true, status: "failing" as const, toPause: true },
  ])(
    "pauses or resumes the watcher of its asset from the graph ($status)",
    async ({ checked, status, toPause }) => {
      renderNode({ triggerId: 7, triggerStatus: status });
      const toggle = screen.getByTestId("toggle-pause-watcher");

      expect(screen.getByRole("checkbox")).toHaveProperty("checked", checked);

      fireEvent.click(toggle);

      await waitFor(() =>
        expect(mocks.mutate).toHaveBeenLastCalledWith({
          assetId: 1,
          requestBody: { is_paused: toPause },
          triggerId: 7,
        }),
      );
    },
  );
});
