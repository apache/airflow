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
import type { PropsWithChildren, ReactNode } from "react";

import { ChakraProvider, defaultSystem } from "@chakra-ui/react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { fireEvent, render, screen, waitFor } from "@testing-library/react";
import { MemoryRouter } from "react-router-dom";
import { afterEach, describe, expect, it, vi } from "vitest";

import { UseGetMappedTaskInstanceTriesKeyFn } from "openapi/queries";
import { getMappedTaskInstanceTries } from "openapi/requests/sdk.gen";
import type {
  TaskInstanceHistoryCollectionResponse,
  TaskInstanceHistoryResponse,
  TaskInstanceResponse,
} from "openapi/requests/types.gen";

import { TaskTrySelect } from "./TaskTrySelect";

vi.mock("openapi/requests/sdk.gen", { spy: true });

vi.mock("src/components/StateBadge", () => ({
  StateBadge: ({ children, state }: { readonly children?: ReactNode; readonly state?: string | null }) => (
    <span data-state={state}>{children}</span>
  ),
}));

vi.mock("src/utils", async () => {
  const actual = await vi.importActual("src/utils");

  return {
    ...actual,
    useAutoRefresh: vi.fn(() => false),
  };
});

const DAG_ID = "test_dag";
const DAG_RUN_ID = "test_run";
const TASK_A = "task_a";
const TASK_B = "task_b";

const buildTaskInstance = (
  taskId: string,
  tryNumber: number,
  {
    mapIndex = -1,
    state = "success",
  }: {
    readonly mapIndex?: number;
    readonly state?: TaskInstanceResponse["state"];
  } = {},
): TaskInstanceResponse =>
  ({
    dag_id: DAG_ID,
    dag_run_id: DAG_RUN_ID,
    id: `${taskId}-${mapIndex}`,
    map_index: mapIndex,
    state,
    task_display_name: taskId,
    task_id: taskId,
    try_number: tryNumber,
  }) as TaskInstanceResponse;

const buildTaskTry = (
  taskId: string,
  tryNumber: number,
  {
    mapIndex = -1,
    state = "success",
  }: {
    readonly mapIndex?: number;
    readonly state?: TaskInstanceHistoryResponse["state"];
  } = {},
): TaskInstanceHistoryResponse => ({
  ...buildTaskInstance(taskId, tryNumber, { mapIndex, state }),
});

const buildTaskTries = (
  taskInstances: Array<TaskInstanceHistoryResponse>,
): TaskInstanceHistoryCollectionResponse => ({
  task_instances: taskInstances,
  total_entries: taskInstances.length,
});

const createQueryClient = () =>
  new QueryClient({
    defaultOptions: {
      queries: {
        retry: false,
        staleTime: 5 * 60 * 1000,
      },
    },
  });

const createWrapper =
  (queryClient: QueryClient, search = "") =>
  ({ children }: PropsWithChildren) => (
    <ChakraProvider value={defaultSystem}>
      <QueryClientProvider client={queryClient}>
        <MemoryRouter initialEntries={[`/${search}`]}>{children}</MemoryRouter>
      </QueryClientProvider>
    </ChakraProvider>
  );

const expectTries = async (tries: Array<number>) => {
  await waitFor(() => {
    expect(
      screen.getAllByTestId(/^log-attempt-select-button-/u).map((button) => button.dataset.testid),
    ).toEqual(tries.map((tryNumber) => `log-attempt-select-button-${tryNumber}`));
  });
  expect(screen.queryByTestId("log-attempt-select-button-0")).toBeNull();
};

const expectTryState = (tryNumber: number, state: string) => {
  expect(
    screen.getByTestId(`log-attempt-select-button-${tryNumber}`).querySelector<HTMLElement>("[data-state]")
      ?.dataset.state,
  ).toBe(state);
};

afterEach(() => vi.restoreAllMocks());

describe("TaskTrySelect", () => {
  it("reads tries from the exact loop coordinate rather than the public map index", async () => {
    const queryClient = createQueryClient();
    const regionId = "11111111-1111-4111-8111-111111111111";
    const taskInstance = { ...buildTaskInstance(TASK_A, 2), region_id: regionId, region_index: 3 };
    const fetch = vi.mocked(getMappedTaskInstanceTries).mockResolvedValue({
      data: buildTaskTries([taskInstance]),
    } as unknown as Awaited<ReturnType<typeof getMappedTaskInstanceTries>>);

    render(<TaskTrySelect taskInstance={taskInstance} />, { wrapper: createWrapper(queryClient) });
    await waitFor(() =>
      expect(fetch).toHaveBeenCalledWith(
        expect.objectContaining({
          path: expect.objectContaining({ map_index: -1 }) as unknown,
          query: expect.objectContaining({ region_id: regionId, region_index: 3 }) as unknown,
        }),
      ),
    );
  });

  it("refetches cached tries immediately when switching tasks", async () => {
    const queryClient = createQueryClient();
    const params = {
      path: {
        dag_id: DAG_ID,
        dag_run_id: DAG_RUN_ID,
        map_index: -1,
        task_id: TASK_A,
      },
    };

    queryClient.setQueryData(
      UseGetMappedTaskInstanceTriesKeyFn(params),
      buildTaskTries([1, 2].map((tryNumber) => buildTaskTry(TASK_A, tryNumber))),
    );
    vi.mocked(getMappedTaskInstanceTries).mockResolvedValue({
      data: buildTaskTries([1, 2, 3].map((tryNumber) => buildTaskTry(TASK_A, tryNumber))),
    } as unknown as Awaited<ReturnType<typeof getMappedTaskInstanceTries>>);

    const { rerender } = render(
      <TaskTrySelect selectedTryNumber={1} taskInstance={buildTaskInstance(TASK_B, 1)} />,
      { wrapper: createWrapper(queryClient) },
    );

    rerender(<TaskTrySelect selectedTryNumber={3} taskInstance={buildTaskInstance(TASK_A, 3)} />);

    await expectTries([1, 2, 3]);
    expect(getMappedTaskInstanceTries).toHaveBeenCalledWith(expect.objectContaining(params));
  });

  it("keeps positive tries unique while switching between task instances", async () => {
    const queryClient = createQueryClient();
    const histories = {
      start: buildTaskTries([1, 2, 2, 3, 4].map((tryNumber) => buildTaskTry("start", tryNumber))),
      task_1: buildTaskTries([
        buildTaskTry("task_1", 0, { state: "skipped" }),
        buildTaskTry("task_1", 1),
        buildTaskTry("task_1", 2),
      ]),
      task_2: buildTaskTries([buildTaskTry("task_2", 1), buildTaskTry("task_2", 2)]),
    };

    const getTries = vi.mocked(getMappedTaskInstanceTries).mockResolvedValue({
      data: histories.start,
    } as unknown as Awaited<ReturnType<typeof getMappedTaskInstanceTries>>);

    const { rerender } = render(<TaskTrySelect taskInstance={buildTaskInstance("start", 4)} />, {
      wrapper: createWrapper(queryClient),
    });

    await expectTries([1, 2, 3, 4]);

    getTries.mockResolvedValue({ data: histories.task_1 } as unknown as Awaited<
      ReturnType<typeof getMappedTaskInstanceTries>
    >);
    rerender(<TaskTrySelect taskInstance={buildTaskInstance("task_1", 2)} />);
    await expectTries([1, 2]);

    getTries.mockResolvedValue({ data: histories.task_2 } as unknown as Awaited<
      ReturnType<typeof getMappedTaskInstanceTries>
    >);
    rerender(<TaskTrySelect taskInstance={buildTaskInstance("task_2", 2)} />);
    await expectTries([1, 2]);

    getTries.mockResolvedValue({ data: histories.task_1 } as unknown as Awaited<
      ReturnType<typeof getMappedTaskInstanceTries>
    >);
    rerender(<TaskTrySelect taskInstance={buildTaskInstance("task_1", 2)} />);
    await expectTries([1, 2]);

    getTries.mockResolvedValue({ data: histories.start } as unknown as Awaited<
      ReturnType<typeof getMappedTaskInstanceTries>
    >);
    rerender(<TaskTrySelect taskInstance={buildTaskInstance("start", 4)} />);
    await expectTries([1, 2, 3, 4]);
  });

  it("uses the current try state including pending retries and cleared tries", async () => {
    const queryClient = createQueryClient();
    const params = {
      path: {
        dag_id: DAG_ID,
        dag_run_id: DAG_RUN_ID,
        map_index: 1,
        task_id: "mapped_task",
      },
    };
    const history = buildTaskTries([
      buildTaskTry("mapped_task", 1, { mapIndex: 1 }),
      buildTaskTry("mapped_task", 2, { mapIndex: 1, state: "failed" }),
    ]);
    const onSelectTryNumber = vi.fn();

    queryClient.setQueryData(UseGetMappedTaskInstanceTriesKeyFn(params), history);
    vi.mocked(getMappedTaskInstanceTries).mockResolvedValue({
      data: history,
    } as unknown as Awaited<ReturnType<typeof getMappedTaskInstanceTries>>);

    const { rerender } = render(
      <TaskTrySelect
        onSelectTryNumber={onSelectTryNumber}
        selectedTryNumber={2}
        taskInstance={buildTaskInstance("mapped_task", 2, { mapIndex: 1 })}
      />,
      { wrapper: createWrapper(queryClient) },
    );

    await expectTries([1, 2]);
    expectTryState(2, "success");

    rerender(
      <TaskTrySelect
        onSelectTryNumber={onSelectTryNumber}
        selectedTryNumber={2}
        taskInstance={buildTaskInstance("mapped_task", 2, { mapIndex: 1, state: "up_for_retry" })}
      />,
    );
    expectTryState(2, "up_for_retry");

    rerender(
      <TaskTrySelect
        onSelectTryNumber={onSelectTryNumber}
        selectedTryNumber={2}
        taskInstance={buildTaskInstance("mapped_task", 2, { mapIndex: 1, state: null })}
      />,
    );
    expect(screen.getByTestId("log-attempt-select-button-2").querySelector("[data-state]")).toBeNull();

    fireEvent.click(screen.getByTestId("log-attempt-select-button-1"));
    expect(onSelectTryNumber).toHaveBeenCalledOnce();
    expect(onSelectTryNumber).toHaveBeenCalledWith(1);
    expect(getMappedTaskInstanceTries).toHaveBeenCalledWith(expect.objectContaining(params));

    rerender(<TaskTrySelect taskInstance={buildTaskInstance("mapped_task", 0, { mapIndex: 1 })} />);
    expect(screen.queryByTestId(/^log-attempt-select-button-/u)).toBeNull();
  });
});
