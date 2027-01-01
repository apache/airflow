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
import { act, renderHook, waitFor } from "@testing-library/react";
import { afterEach, expect, it, vi } from "vitest";

import { DagService } from "openapi/requests/services.gen";

import { Wrapper } from "src/utils/Wrapper";

import { useDagTagsInfinite } from "./useDagTagsInfinite";

afterEach(() => vi.restoreAllMocks());

it.each([
  { name: "the last tag", tags: ["gamma"] },
  { name: "an empty page with a stale total", tags: [] },
])("stops fetching after receiving $name", async ({ tags }) => {
  const request = vi
    .spyOn(DagService, "getDagTags")
    .mockResolvedValueOnce({ tags: ["alpha", "beta"], total_entries: 3 })
    .mockResolvedValue({ tags, total_entries: 3 });
  const { result } = renderHook(() => useDagTagsInfinite({ limit: 2 }), { wrapper: Wrapper });

  await waitFor(() => expect(result.current.hasNextPage).toBe(true));
  await act(async () => {
    await result.current.fetchNextPage();
    await result.current.fetchNextPage();
  });

  expect(request.mock.calls.map(([params]) => params?.offset)).toEqual([0, 2]);
  await waitFor(() => expect(result.current.hasNextPage).toBe(false));
});
