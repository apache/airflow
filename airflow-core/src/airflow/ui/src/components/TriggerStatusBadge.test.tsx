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

import "src/i18n/config";
import { Wrapper } from "src/utils/Wrapper";

import { TriggerStatusBadge } from "./TriggerStatusBadge";

// Tests render i18n keys: the msw handlers serve empty translation bundles.
describe("TriggerStatusBadge", () => {
  it("explains on hover that an orphaned trigger is picked up again", async () => {
    render(<TriggerStatusBadge status="orphaned" />, { wrapper: Wrapper });

    fireEvent.pointerEnter(screen.getByTestId("trigger-status-badge"), { pointerType: "mouse" });

    expect(await screen.findByText("triggers.statusHint.orphaned")).toBeInTheDocument();
  });

  it("explains on hover that a finished trigger is kept for a while", async () => {
    render(<TriggerStatusBadge status="finished" />, { wrapper: Wrapper });

    fireEvent.pointerEnter(screen.getByTestId("trigger-status-badge"), { pointerType: "mouse" });

    expect(await screen.findByText("triggers.statusHint.finished")).toBeInTheDocument();
  });

  it("shows no tooltip on a failing badge", async () => {
    render(<TriggerStatusBadge status="failing" />, { wrapper: Wrapper });

    fireEvent.pointerEnter(screen.getByTestId("trigger-status-badge"), { pointerType: "mouse" });

    await new Promise((resolve) => {
      setTimeout(resolve, 1000);
    });
    expect(screen.queryByText(/triggers\.statusHint/u)).not.toBeInTheDocument();
    expect(screen.queryByRole("tooltip")).not.toBeInTheDocument();
  });

  it("explains on hover that a paused trigger is paused", async () => {
    render(<TriggerStatusBadge status="paused" />, { wrapper: Wrapper });

    fireEvent.pointerEnter(screen.getByTestId("trigger-status-badge"), { pointerType: "mouse" });

    expect(await screen.findByText("triggers.statusHint.paused")).toBeInTheDocument();
  });

  it("explains on hover that a paused watcher's trigger can keep running for other watchers", async () => {
    render(<TriggerStatusBadge isWatcherStatus status="paused" />, { wrapper: Wrapper });

    fireEvent.pointerEnter(screen.getByTestId("trigger-status-badge"), { pointerType: "mouse" });

    expect(await screen.findByText("triggers.statusHint.watcherPaused")).toBeInTheDocument();
    expect(screen.queryByText("triggers.statusHint.paused")).not.toBeInTheDocument();
  });
});
