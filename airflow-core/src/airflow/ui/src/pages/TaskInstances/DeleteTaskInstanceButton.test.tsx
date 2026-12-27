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
import { fireEvent, render, screen, waitFor } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";

import { UseGetMappedTaskInstanceKeyFn, UseGetTaskInstanceKeyFn } from "openapi/queries";
import { deleteTaskInstance } from "openapi/requests/sdk.gen";
import type { TaskInstanceResponse } from "openapi/requests/types.gen";

import { BaseWrapper } from "src/utils/Wrapper";

import DeleteTaskInstanceButton from "./DeleteTaskInstanceButton";

vi.mock("openapi/requests/sdk.gen", { spy: true });

afterEach(() => vi.restoreAllMocks());

const regionId = "22222222-2222-4222-8222-222222222222";
const taskInstance = { dag_id: "dag", dag_run_id: "run", map_index: -1, task_id: "work" };

describe("DeleteTaskInstanceButton", () => {
  it.each([
    ["a loop pass", { region_id: regionId, region_index: 2 }, { region_id: regionId, region_index: 2 }],
    ["a task outside any region", {}, {}],
  ])("deletes %s by its coordinates", async (_name, region, expected) => {
    const client = new QueryClient();
    const path = { dag_id: "dag", dag_run_id: "run", task_id: "work" };
    const taskKey = UseGetTaskInstanceKeyFn({ path, query: region });
    const mappedKey = UseGetMappedTaskInstanceKeyFn({
      path: { ...path, map_index: -1 },
      ...("region_id" in region ? { query: region } : {}),
    });

    client.setQueryData(taskKey, taskInstance);
    client.setQueryData(mappedKey, taskInstance);
    const deleteTaskInstanceMock = vi.mocked(deleteTaskInstance).mockResolvedValue({
      data: null,
    } as unknown as Awaited<ReturnType<typeof deleteTaskInstance>>);

    render(
      <BaseWrapper>
        <QueryClientProvider client={client}>
          <DeleteTaskInstanceButton taskInstance={{ ...taskInstance, ...region } as TaskInstanceResponse} />
        </QueryClientProvider>
      </BaseWrapper>,
    );
    fireEvent.click(screen.getByRole("button"));
    fireEvent.click(await screen.findByTestId("delete-confirm-button"));

    await waitFor(() => expect(client.getQueryState(taskKey)?.isInvalidated).toBe(true));
    expect(client.getQueryState(mappedKey)?.isInvalidated).toBe(true);
    expect(deleteTaskInstanceMock.mock.lastCall?.[0]).toStrictEqual({
      path,
      query: {
        map_index: -1,
        ...expected,
      },
      throwOnError: true,
    });
  });
});
