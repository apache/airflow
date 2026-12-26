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

import { TaskInstanceService } from "openapi/requests";
import type { TaskInstanceResponse } from "openapi/requests/types.gen";

import { Wrapper } from "src/utils/Wrapper";

import { useTaskInstanceNote } from "./useTaskInstanceNote";

afterEach(() => vi.restoreAllMocks());

it("saves a note against the selected region without addressing another loop pass", async () => {
  const taskInstance = {
    dag_id: "dag",
    dag_run_id: "run",
    id: "execution",
    map_index: -1,
    note: null,
    region_id: "11111111-1111-4111-8111-111111111111",
    region_index: 3,
    task_id: "body.work",
  } as TaskInstanceResponse;
  const patch = vi
    .spyOn(TaskInstanceService, "patchTaskInstance")
    .mockResolvedValue({ task_instances: [taskInstance], total_entries: 1 });
  const { result } = renderHook(() => useTaskInstanceNote(taskInstance), { wrapper: Wrapper });

  act(() => result.current.setNote("Retain this explanation"));
  act(() => result.current.onSave());
  await waitFor(() => expect(patch).toHaveBeenCalled());
  expect(patch.mock.lastCall?.[0]).toMatchObject({
    mapIndex: -1,
    requestBody: { note: "Retain this explanation", region_id: taskInstance.region_id, region_index: 3 },
  });
});

it("updates the note when the selected task instance changes", async () => {
  const firstTaskInstance = {
    dag_id: "dag",
    dag_run_id: "first-run",
    id: "first-execution",
    map_index: -1,
    note: "First note",
    task_id: "task",
  } as TaskInstanceResponse;
  const secondTaskInstance = {
    ...firstTaskInstance,
    dag_run_id: "second-run",
    id: "second-execution",
    note: "Second note",
  };
  const { rerender, result } = renderHook(({ taskInstance }) => useTaskInstanceNote(taskInstance), {
    initialProps: { taskInstance: firstTaskInstance },
    wrapper: Wrapper,
  });

  expect(result.current.note).toBe("First note");

  rerender({ taskInstance: secondTaskInstance });

  await waitFor(() => expect(result.current.note).toBe("Second note"));
});

it("resets the draft when task instances have the same saved note", async () => {
  const firstTaskInstance = {
    dag_id: "dag",
    dag_run_id: "first-run",
    id: "first-execution",
    map_index: -1,
    note: "Shared note",
    task_id: "task",
  } as TaskInstanceResponse;
  const secondTaskInstance = {
    ...firstTaskInstance,
    dag_run_id: "second-run",
    id: "second-execution",
  };
  const { rerender, result } = renderHook(({ taskInstance }) => useTaskInstanceNote(taskInstance), {
    initialProps: { taskInstance: firstTaskInstance },
    wrapper: Wrapper,
  });

  act(() => result.current.setNote("First task instance draft"));
  rerender({ taskInstance: secondTaskInstance });

  await waitFor(() => expect(result.current.note).toBe("Shared note"));
});

it("preserves an in-progress draft when the selected task instance is refetched", () => {
  const taskInstance = {
    dag_id: "dag",
    dag_run_id: "run",
    id: "execution",
    map_index: -1,
    note: "Saved note",
    task_id: "task",
  } as TaskInstanceResponse;
  const { rerender, result } = renderHook(
    ({ selectedTaskInstance }) => useTaskInstanceNote(selectedTaskInstance),
    {
      initialProps: { selectedTaskInstance: taskInstance },
      wrapper: Wrapper,
    },
  );

  act(() => result.current.setNote("Draft note"));

  rerender({ selectedTaskInstance: { ...taskInstance } });

  expect(result.current.note).toBe("Draft note");
});
