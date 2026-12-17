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
import { cleanup, fireEvent, render, screen, waitFor } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";

import { BaseWrapper } from "src/utils/Wrapper";

import { TogglePauseWatcher } from "./TogglePauseWatcher";

const mocks = vi.hoisted(() => ({ isPending: false, mutate: vi.fn(), requireConfirmation: false }));

vi.mock("src/queries/useConfig", () => ({ useConfig: () => mocks.requireConfirmation }));

vi.mock("src/queries/useTogglePauseWatcher", () => ({
  useTogglePauseWatcher: () => ({ isPending: mocks.isPending, mutate: mocks.mutate }),
}));

afterEach(() => {
  cleanup();
  mocks.isPending = false;
  mocks.mutate.mockReset();
  mocks.requireConfirmation = false;
});

describe("TogglePauseWatcher", () => {
  it("pauses an active watcher when toggled", async () => {
    render(<TogglePauseWatcher assetId={1} isPaused={false} triggerId={42} watcherName="my_watcher" />, {
      wrapper: BaseWrapper,
    });

    expect(screen.getByRole("checkbox")).toBeChecked();

    fireEvent.click(screen.getByTestId("toggle-pause-watcher"));

    await waitFor(() =>
      expect(mocks.mutate).toHaveBeenCalledWith({
        assetId: 1,
        requestBody: { is_paused: true },
        triggerId: 42,
      }),
    );
  });

  it("unpauses a paused watcher when toggled", async () => {
    render(<TogglePauseWatcher assetId={1} isPaused={true} triggerId={42} watcherName="my_watcher" />, {
      wrapper: BaseWrapper,
    });

    expect(screen.getByRole("checkbox")).not.toBeChecked();

    fireEvent.click(screen.getByTestId("toggle-pause-watcher"));

    await waitFor(() =>
      expect(mocks.mutate).toHaveBeenCalledWith({
        assetId: 1,
        requestBody: { is_paused: false },
        triggerId: 42,
      }),
    );
  });

  it("asks to confirm first when an admin requires confirming Dag changes", async () => {
    mocks.requireConfirmation = true;
    render(<TogglePauseWatcher assetId={1} isPaused={false} triggerId={42} watcherName="my_watcher" />, {
      wrapper: BaseWrapper,
    });

    fireEvent.click(screen.getByTestId("toggle-pause-watcher"));

    const confirm = await screen.findByTestId("confirmation-confirm-button");

    expect(mocks.mutate).not.toHaveBeenCalled();

    fireEvent.click(confirm);

    await waitFor(() =>
      expect(mocks.mutate).toHaveBeenCalledWith({
        assetId: 1,
        requestBody: { is_paused: true },
        triggerId: 42,
      }),
    );
  });

  it("confirms the watcher and the change it asked about, even if a refresh changes them meanwhile", async () => {
    mocks.requireConfirmation = true;
    const { rerender } = render(
      <TogglePauseWatcher assetId={1} isPaused={false} triggerId={42} watcherName="my_watcher" />,
      { wrapper: BaseWrapper },
    );

    fireEvent.click(screen.getByTestId("toggle-pause-watcher"));
    const confirm = await screen.findByTestId("confirmation-confirm-button");

    rerender(<TogglePauseWatcher assetId={2} isPaused={true} triggerId={43} watcherName="other_watcher" />);

    expect(screen.getByText("common:pause my_watcher?")).toBeInTheDocument();

    fireEvent.click(confirm);

    await waitFor(() =>
      expect(mocks.mutate).toHaveBeenCalledWith({
        assetId: 1,
        requestBody: { is_paused: true },
        triggerId: 42,
      }),
    );
  });
});
