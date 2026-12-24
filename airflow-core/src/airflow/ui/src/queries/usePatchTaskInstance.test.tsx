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
import type { PropsWithChildren } from "react";

import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { act, renderHook, waitFor } from "@testing-library/react";
import { afterEach, expect, it, vi } from "vitest";

import { UseGetTaskInstanceKeyFn } from "openapi/queries";
import { patchTaskInstance } from "openapi/requests/sdk.gen";

import { usePatchTaskInstance } from "./usePatchTaskInstance";

vi.mock("openapi/requests/sdk.gen", { spy: true });

afterEach(() => vi.restoreAllMocks());

it("invalidates the cached task instance of a region-addressed execution", async () => {
  vi.mocked(patchTaskInstance).mockResolvedValue({
    data: {
      task_instances: [],
      total_entries: 0,
    },
  } as unknown as Awaited<ReturnType<typeof patchTaskInstance>>);
  const queryClient = new QueryClient();
  const cached = UseGetTaskInstanceKeyFn({
    path: { dag_id: "dag", dag_run_id: "run", task_id: "body.work" },
    query: { region_id: "11111111-1111-4111-8111-111111111111", region_index: 3 },
  });

  queryClient.setQueryData(cached, {});
  const wrapper = ({ children }: PropsWithChildren) => (
    <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
  );
  const onSuccess = vi.fn();
  const { result } = renderHook(
    () => usePatchTaskInstance({ dagId: "dag", dagRunId: "run", onSuccess, taskId: "body.work" }),
    { wrapper },
  );

  act(() =>
    result.current.mutate({ body: {}, path: { dag_id: "dag", dag_run_id: "run", task_id: "body.work" } }),
  );
  await waitFor(() => expect(onSuccess).toHaveBeenCalled());

  expect(queryClient.getQueryState(cached)?.isInvalidated).toBe(true);
});
