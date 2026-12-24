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
import { render, screen } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";

import type * as OpenapiQueries from "openapi/queries";

import "src/i18n/config";
import { Wrapper } from "src/utils/Wrapper";

import { UsedBy } from "./UsedBy";

const { getAssets, getEvents, getTrigger } = vi.hoisted(() => ({
  getAssets: vi.fn(),
  getEvents: vi.fn(),
  getTrigger: vi.fn(),
}));

vi.mock("react-router-dom", async () => {
  const actual = await vi.importActual("react-router-dom");

  return { ...actual, useParams: () => ({ triggerId: "1" }) };
});

vi.mock("openapi/queries", async (importOriginal) => ({
  ...(await importOriginal<typeof OpenapiQueries>()),
  useAssetServiceGetAssetEvents: getEvents,
  useAssetServiceGetAssets: getAssets,
  useTriggerServiceGetTrigger: getTrigger,
}));

vi.mock("src/queries/useConfig", () => ({ useConfig: vi.fn(() => 10) }));
vi.mock("src/components/DataTable", () => ({ DataTable: () => null }));
vi.mock("src/components/Assets/AssetEvents", () => ({ AssetEvents: () => null }));

describe("UsedBy", () => {
  beforeEach(() => {
    getAssets.mockReturnValue({ data: { assets: [], total_entries: 0 } });
    getEvents.mockReturnValue({ data: { asset_events: [], total_entries: 0 } });
  });

  it("explains when a task trigger no longer has a task instance", async () => {
    getTrigger.mockReturnValue({
      data: {
        asset_watchers: [],
        callback: null,
        id: 1,
        kind: "task",
        status: "finished",
        task_instance: null,
      },
    });

    render(<UsedBy />, { wrapper: Wrapper });

    expect(await screen.findByText("triggers.detail.missingTaskInstance")).toBeInTheDocument();
    expect(getAssets).not.toHaveBeenCalled();
    expect(getEvents).not.toHaveBeenCalled();
  });

  it("still loads watched assets and events for an asset watcher", () => {
    getTrigger.mockReturnValue({
      data: {
        asset_watchers: [{ asset_id: 2 }],
        callback: null,
        id: 1,
        kind: "asset_watcher",
        task_instance: null,
      },
    });

    render(<UsedBy />, { wrapper: Wrapper });

    expect(getAssets).toHaveBeenCalledWith(
      expect.objectContaining({ triggerId: 1 }),
      undefined,
      expect.objectContaining({ enabled: true }),
    );
    expect(getEvents).toHaveBeenCalledWith(
      expect.objectContaining({ triggerId: 1 }),
      undefined,
      expect.objectContaining({ enabled: true }),
    );
  });
});
