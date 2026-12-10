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
import { render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";

import type { AssetEventResponse } from "openapi/requests/types.gen";

import { Wrapper } from "src/utils/Wrapper";

import { AssetEvent } from "./AssetEvent";

const baseEvent = {
  asset_id: 1,
  created_dagruns: [],
  id: 1,
  source_map_index: -1,
  timestamp: "2025-01-01T00:00:00Z",
} satisfies Partial<AssetEventResponse> as AssetEventResponse;

describe("AssetEvent", () => {
  it("shows the source watcher and links to its trigger", () => {
    render(
      <AssetEvent
        assetId={1}
        event={{
          ...baseEvent,
          extra: { from_trigger: true, payload: "changed" },
          source_trigger_id: 7,
          source_watcher_name: "orders_watcher",
        }}
      />,
      { wrapper: Wrapper },
    );

    expect(screen.getByRole("link", { name: "orders_watcher (trigger_one 7)" })).toHaveAttribute(
      "href",
      "/triggers/7",
    );
  });

  it("keeps the plain trigger source for events recorded before watcher attribution", () => {
    render(
      <AssetEvent
        assetId={1}
        event={{
          ...baseEvent,
          extra: { from_trigger: true },
          source_trigger_id: null,
          source_watcher_name: null,
        }}
      />,
      { wrapper: Wrapper },
    );

    expect(screen.getByText("Trigger")).toBeInTheDocument();
    expect(screen.queryByRole("link")).not.toBeInTheDocument();
  });

  it("keeps the API source and displays a trigger flag that did not determine the source", () => {
    render(
      <AssetEvent
        assetId={1}
        event={{
          ...baseEvent,
          extra: { from_rest_api: true, from_trigger: true },
          source_trigger_id: 7,
          source_watcher_name: "orders_watcher",
        }}
      />,
      { wrapper: Wrapper },
    );

    expect(screen.getByText("API")).toBeInTheDocument();
    expect(screen.queryByRole("link")).not.toBeInTheDocument();
    expect(screen.getByText("from_trigger:")).toBeInTheDocument();
  });

  it("does not render a partition key line when partition_key is null", () => {
    render(<AssetEvent assetId={1} event={{ ...baseEvent, partition_key: null }} />, { wrapper: Wrapper });

    expect(screen.queryByText(/dagRun\.partitionKey/u)).not.toBeInTheDocument();
  });

  it("renders the partition key line when partition_key is set", () => {
    render(<AssetEvent assetId={1} event={{ ...baseEvent, partition_key: "foo" }} />, { wrapper: Wrapper });

    expect(screen.getByText("dagRun.partitionKey: foo")).toBeInTheDocument();
  });

  const sourceEvent = {
    ...baseEvent,
    source_dag_id: "producer",
    source_run_id: "run_1",
    source_task_id: "body.produce",
  } satisfies Partial<AssetEventResponse> as AssetEventResponse;

  it("links the source to the task instance", () => {
    render(<AssetEvent assetId={1} event={sourceEvent} />, { wrapper: Wrapper });

    expect(screen.getByRole("link", { name: "producer" })).toHaveAttribute(
      "href",
      "/dags/producer/runs/run_1/tasks/body.produce",
    );
  });

  it.each(["from_trigger", "from_rest_api"])("keeps the task source when its extra contains %s", (flag) => {
    render(<AssetEvent assetId={1} event={{ ...sourceEvent, extra: { [flag]: true } }} />, {
      wrapper: Wrapper,
    });

    expect(screen.getByRole("link", { name: "producer" })).toHaveAttribute(
      "href",
      "/dags/producer/runs/run_1/tasks/body.produce",
    );
    expect(screen.queryByText("Trigger")).not.toBeInTheDocument();
    expect(screen.getByText(`${flag}:`)).toBeInTheDocument();
  });

  it("links the source to the iteration that emitted the event inside a task loop", () => {
    const regionId = "01a1c466-2f84-76be-aac3-2aca74761c14";

    render(
      <AssetEvent
        assetId={1}
        event={{ ...sourceEvent, source_region_id: regionId, source_region_index: 2 }}
      />,
      { wrapper: Wrapper },
    );

    expect(screen.getByRole("link", { name: "producer" })).toHaveAttribute(
      "href",
      `/dags/producer/runs/run_1/tasks/body.produce?region_id=${regionId}&region_index=2`,
    );
  });
});
