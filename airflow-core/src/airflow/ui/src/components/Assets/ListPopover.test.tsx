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
import { fireEvent, render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";

import type { AssetWatcherResponse } from "openapi/requests/types.gen";

import "src/i18n/config";
import { Wrapper } from "src/utils/Wrapper";

import { WatchersPopover } from "./ListPopover";

const makeWatcher = (overrides: Partial<AssetWatcherResponse>): AssetWatcherResponse => ({
  created_date: "2025-01-01T00:00:00Z",
  is_paused: false,
  name: "watcher",
  status: "running",
  trigger_id: 1,
  ...overrides,
});

describe("WatchersPopover", () => {
  it.each(["failing", "orphaned"] as const)(
    "does not count a paused watcher on a %s shared trigger as a problem",
    (status) => {
      render(<WatchersPopover watchers={[makeWatcher({ is_paused: true, status })]} />, {
        wrapper: Wrapper,
      });

      expect(screen.getByRole("button")).toHaveTextContent(/^1 watcher$/u);
    },
  );

  it("explains a paused watcher as paused on its own, not as a paused trigger", async () => {
    render(<WatchersPopover watchers={[makeWatcher({ is_paused: true })]} />, { wrapper: Wrapper });

    fireEvent.click(screen.getByRole("button"));
    fireEvent.pointerEnter(await screen.findByTestId("trigger-status-badge"), { pointerType: "mouse" });

    expect(await screen.findByText("triggers.statusHint.watcherPaused")).toBeInTheDocument();
  });
});
