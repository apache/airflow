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
import { afterEach, expect, it, vi } from "vitest";

import { getXcomEntry, updateXcomEntry } from "openapi/requests/sdk.gen";

import { server } from "src/mocks/server";
import { Wrapper } from "src/utils/Wrapper";

import XComModal from "./XComModal";

vi.mock("openapi/requests/sdk.gen", { spy: true });

vi.mock("src/components/JsonEditor", () => ({
  JsonEditor: ({ value }: { readonly value: string }) => <div data-testid="editor">{value}</div>,
}));
afterEach(() => vi.restoreAllMocks());

it("edits the selected regional XCom without using the colliding public map coordinate", async () => {
  const regionId = "11111111-1111-1111-1111-111111111111";
  const value = {
    dag_display_name: "dag",
    dag_id: "dag",
    key: "return_value",
    logical_date: null,
    map_index: -1,
    region_id: regionId,
    region_index: 3,
    run_after: "2026-01-01T00:00:00Z",
    run_id: "run",
    task_display_name: "member",
    task_id: "member",
    timestamp: "2026-01-01T00:00:00Z",
    value: "third pass",
  };
  const fetch = vi
    .mocked(getXcomEntry)
    .mockResolvedValue({ data: value } as unknown as Awaited<ReturnType<typeof getXcomEntry>>);
  const update = vi
    .mocked(updateXcomEntry)
    .mockResolvedValue({ data: value } as unknown as Awaited<ReturnType<typeof updateXcomEntry>>);

  render(
    <XComModal
      dagId="dag"
      isOpen
      mapIndex={-1}
      mode="edit"
      onClose={vi.fn()}
      regionId={regionId}
      regionIndex={3}
      runId="run"
      taskId="member"
      xcomKey="return_value"
    />,
    { wrapper: Wrapper },
  );

  await waitFor(() => expect(screen.getByTestId("editor")).toHaveTextContent("third pass"));
  fireEvent.click(screen.getByRole("button", { name: "common:modal.save" }));
  await waitFor(() =>
    expect(update.mock.lastCall?.[0]).toMatchObject({
      body: { map_index: -1, region_id: regionId, region_index: 3, value: "third pass" },
      path: {
        dag_id: "dag",
        dag_run_id: "run",
        task_id: "member",
        xcom_key: "return_value",
      },
    }),
  );
  expect(fetch.mock.lastCall?.[0]).toMatchObject({ query: { region_id: regionId, region_index: 3 } });
});

it.each([
  { label: "numeric string", value: "123" },
  { label: "boolean string", value: "false" },
  { label: "null string", value: "null" },
  { label: "object string", value: '{"count":1}' },
  { label: "array string", value: "[1,2]" },
  { label: "quoted string", value: '"quoted"' },
  { label: "empty string", value: "" },
  { label: "multiline string", value: "first\nsecond" },
])("preserves a stored $label when saving without edits", async ({ value }) => {
  let deserialize: string | null = null;
  let stringify: string | null = null;
  const update = vi.fn();

  server.use(
    http.get("/api/v2/dags/dag/dagRuns/run/taskInstances/task/xcomEntries/return_value", ({ request }) => {
      const url = new URL(request.url);

      deserialize = url.searchParams.get("deserialize");
      stringify = url.searchParams.get("stringify");

      return HttpResponse.json({ key: "return_value", value });
    }),
    http.patch(
      "/api/v2/dags/dag/dagRuns/run/taskInstances/task/xcomEntries/return_value",
      async ({ request }) => {
        update(await request.json());

        return HttpResponse.json({ key: "return_value", value });
      },
    ),
  );

  render(
    <XComModal
      dagId="dag"
      isOpen
      mapIndex={-1}
      mode="edit"
      onClose={vi.fn()}
      runId="run"
      taskId="task"
      xcomKey="return_value"
    />,
    { wrapper: Wrapper },
  );

  const editorValue = JSON.stringify(value, undefined, 2);

  await waitFor(() => expect(screen.getByTestId("editor").textContent).toBe(editorValue));
  expect(deserialize).toBe("false");
  expect(stringify).toBe("false");

  fireEvent.click(screen.getByRole("button", { name: "common:modal.save" }));

  await waitFor(() => expect(update).toHaveBeenCalledWith({ map_index: -1, value }));
});
