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
import type { ReactNode } from "react";

import "@testing-library/jest-dom/vitest";
import { fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import type * as ReactI18Next from "react-i18next";
import type * as ReactRouterDom from "react-router-dom";
import { beforeEach, describe, expect, it, vi } from "vitest";

import type * as OpenapiQueries from "openapi/queries";
import type { TaskInstanceResponse } from "openapi/requests/types.gen";

import { Wrapper } from "src/utils/Wrapper";

import { TaskInstances } from "./TaskInstances";

let mockParams: Record<string, string | undefined> = {
  dagId: "example_dag",
  runId: "manual__2026-06-07T00:00:00+00:00",
  taskId: "mapped_task",
};
let mockSearchParams = new URLSearchParams();

const { bulkClearMock, bulkDeleteMock, bulkMarkMock } = vi.hoisted(() => ({
  bulkClearMock: vi.fn(() => null),
  bulkDeleteMock: vi.fn(() => null),
  bulkMarkMock: vi.fn(() => null),
}));

vi.mock("./BulkClearTaskInstancesButton", () => ({ default: bulkClearMock }));
vi.mock("./BulkDeleteTaskInstancesButton", () => ({ default: bulkDeleteMock }));
vi.mock("./BulkMarkTaskInstancesAsButton", () => ({ default: bulkMarkMock }));

vi.mock("react-i18next", async (importOriginal) => {
  const actual = await importOriginal<typeof ReactI18Next>();

  return {
    ...actual,
    useTranslation: () => ({
      i18n: { language: "en" },
      // eslint-disable-next-line id-length
      t: (key: string) => key,
    }),
  };
});

vi.mock("react-router-dom", async (importOriginal) => {
  const actual = await importOriginal<typeof ReactRouterDom>();

  return {
    ...actual,
    useParams: () => mockParams,
    useSearchParams: () => [mockSearchParams, vi.fn()] as const,
  };
});

vi.mock("openapi/queries", async (importOriginal) => {
  const actual = await importOriginal<typeof OpenapiQueries>();

  return {
    ...actual,
    useTaskInstanceServiceGetTaskInstances: vi.fn(),
  };
});

// The loop filter now only applies where the page is inside that loop, so the table has to
// know which loops the Dag declares.
vi.mock("src/queries/useIsLoopGroup", () => ({
  // Membership comes from the structure now, so the mock answers per node rather than
  // claiming every page is inside the loop.
  useLoopGroupIds: (nodeId?: string) =>
    nodeId === undefined || nodeId === "batch" || nodeId.startsWith("batch.") ? ["batch"] : [],
}));

vi.mock("./TaskInstancesFilter", () => ({
  TaskInstancesFilter: () => null,
}));

vi.mock("src/components/DataTable", () => ({
  DataTable: ({
    columns,
    data,
    errorMessage,
  }: {
    readonly columns: ReadonlyArray<{
      accessorKey?: string;
      cell?: (props: { row: { original: TaskInstanceResponse } }) => ReactNode;
      header?: (() => ReactNode) | ReactNode;
    }>;
    readonly data: ReadonlyArray<TaskInstanceResponse>;
    readonly errorMessage?: ReactNode;
  }) => {
    const renderedColumns = columns.filter(
      (column) =>
        column.accessorKey === "select" ||
        column.accessorKey === "rendered_map_index" ||
        column.accessorKey === "dag_run_id",
    );
    const selectionColumn = columns.find((column) => column.accessorKey === "select");
    const iterationColumn = columns.find((column) => column.accessorKey === "loop_iteration");

    return (
      <table>
        <caption>{errorMessage}</caption>
        <thead>
          <tr>
            <th>{typeof selectionColumn?.header === "function" ? selectionColumn.header() : undefined}</th>
            {iterationColumn === undefined ? undefined : <th>{iterationColumn.header as ReactNode}</th>}
          </tr>
        </thead>
        <tbody>
          {data.map((taskInstance) => (
            <tr aria-label={taskInstance.task_id} key={`${taskInstance.task_id}-${taskInstance.map_index}`}>
              {renderedColumns.map((column) => (
                <td key={column.accessorKey}>{column.cell?.({ row: { original: taskInstance } })}</td>
              ))}
              <td>{iterationColumn?.cell?.({ row: { original: taskInstance } })}</td>
            </tr>
          ))}
        </tbody>
      </table>
    );
  },
}));

const { useTaskInstanceServiceGetTaskInstances } = await import("openapi/queries");

const getTaskInstancesResponse = (taskInstances: Array<TaskInstanceResponse>) =>
  ({
    data: {
      task_instances: taskInstances,
    },
    error: null,
    isLoading: false,
  }) as ReturnType<typeof useTaskInstanceServiceGetTaskInstances>;

const mappedTaskInstance = {
  dag_display_name: "example_dag",
  dag_id: "example_dag",
  dag_run_id: "manual__2026-06-07T00:00:00+00:00",
  id: "mapped-task-instance-id",
  map_index: 1,
  region_id: "11111111-1111-4111-8111-111111111111",
  region_index: 1,
  rendered_map_index: "1",
  start_date: null,
  state: "queued",
  task_display_name: "mapped_task",
  task_id: "mapped_task",
  try_number: 2,
} as TaskInstanceResponse;

describe("TaskInstances", () => {
  beforeEach(() => {
    mockParams = {
      dagId: "example_dag",
      runId: "manual__2026-06-07T00:00:00+00:00",
      taskId: "mapped_task",
    };
    mockSearchParams = new URLSearchParams();
  });

  it.each([
    { action: "clear", actionMock: bulkClearMock },
    { action: "mark", actionMock: bulkMarkMock },
    { action: "delete", actionMock: bulkDeleteMock },
  ])("passes selections from both pages to the bulk $action action", async ({ actionMock }) => {
    const firstTask = { ...mappedTaskInstance, id: "first-id", task_id: "first_task" };
    const secondTask = { ...mappedTaskInstance, id: "second-id", task_id: "second_task" };

    vi.mocked(useTaskInstanceServiceGetTaskInstances).mockReturnValue(getTaskInstancesResponse([firstTask]));
    const { rerender } = render(<TaskInstances />, { wrapper: Wrapper });

    fireEvent.click(within(screen.getByRole("row", { name: "first_task" })).getByRole("checkbox"));
    await screen.findByText("1 selected");
    vi.mocked(useTaskInstanceServiceGetTaskInstances).mockReturnValue(getTaskInstancesResponse([secondTask]));
    mockSearchParams = new URLSearchParams("cursor=second-page");
    rerender(<TaskInstances />);
    fireEvent.click(within(screen.getByRole("row", { name: "second_task" })).getByRole("checkbox"));

    await screen.findByText("2 selected");
    await waitFor(() =>
      expect(actionMock).toHaveBeenLastCalledWith(
        expect.objectContaining({ selectedTaskInstances: [firstTask, secondTask] }),
        undefined,
      ),
    );
  });

  it.each([
    {
      description: "with a selected task but no run",
      params: {
        dagId: "example_dag",
        taskId: "mapped_task",
      },
    },
    {
      description: "without a selected task or run",
      params: {},
    },
  ])("links mapped task instances from the map index column $description", ({ params }) => {
    mockParams = params;
    vi.mocked(useTaskInstanceServiceGetTaskInstances).mockReturnValue(
      getTaskInstancesResponse([mappedTaskInstance]),
    );

    render(<TaskInstances />, { wrapper: Wrapper });

    expect(screen.getByRole("link", { name: "1" })).toHaveAttribute(
      "href",
      "/dags/example_dag/runs/manual__2026-06-07T00:00:00+00:00/tasks/mapped_task/mapped/1?region_id=11111111-1111-4111-8111-111111111111&region_index=1",
    );
  });

  it.each([
    {
      description: "keeps the log and grid filters inside a Dag",
      expected: "&state=failed&log_source=task",
      params: { dagId: "example_dag", runId: "manual__2026-06-07T00:00:00+00:00", taskId: "mapped_task" },
    },
    { description: "carries nothing from the list across Dags", expected: "", params: {} },
  ])("$description, but never the list's paging", ({ expected, params }) => {
    mockParams = params;
    mockSearchParams = new URLSearchParams("log_source=task&state=failed&offset=50");
    vi.mocked(useTaskInstanceServiceGetTaskInstances).mockReturnValue(
      getTaskInstancesResponse([mappedTaskInstance]),
    );

    render(<TaskInstances />, { wrapper: Wrapper });

    expect(screen.getByRole("link", { name: "1" })).toHaveAttribute(
      "href",
      `/dags/example_dag/runs/manual__2026-06-07T00:00:00+00:00/tasks/mapped_task/mapped/1?region_id=11111111-1111-4111-8111-111111111111&region_index=1${expected}`,
    );
    mockSearchParams = new URLSearchParams();
  });

  it("does not link non-mapped task instances from the map index column", () => {
    vi.mocked(useTaskInstanceServiceGetTaskInstances).mockReturnValue(
      getTaskInstancesResponse([{ ...mappedTaskInstance, map_index: -1, rendered_map_index: null }]),
    );

    render(<TaskInstances />, { wrapper: Wrapper });

    expect(screen.queryByRole("link")).not.toBeInTheDocument();
  });

  it("links task instances to their Dag run from the Dag run ID column", () => {
    mockParams = {};
    vi.mocked(useTaskInstanceServiceGetTaskInstances).mockReturnValue(
      getTaskInstancesResponse([mappedTaskInstance]),
    );

    render(<TaskInstances />, { wrapper: Wrapper });

    expect(screen.getByRole("link", { name: "manual__2026-06-07T00:00:00+00:00" })).toHaveAttribute(
      "href",
      "/dags/example_dag/runs/manual__2026-06-07T00:00:00+00:00",
    );
  });

  it("shows the loop iteration number separately from mapped slots", () => {
    vi.mocked(useTaskInstanceServiceGetTaskInstances).mockReturnValue(
      getTaskInstancesResponse([
        {
          ...mappedTaskInstance,
          loop_iteration: { iteration: 2, loop_id: "loop" },
        },
      ]),
    );
    render(<TaskInstances />, { wrapper: Wrapper });
    expect(screen.getByRole("link", { name: "1" })).toBeInTheDocument();
    expect(screen.getByText("2")).toBeInTheDocument();
    expect(screen.queryByText("loop: 2")).not.toBeInTheDocument();
  });

  it.each([
    { loopIteration: { iteration: 0, loop_id: "loop" }, shown: true },
    { loopIteration: null, shown: false },
    { loopIteration: undefined, shown: false },
  ])("shows the iteration column only when a task instance has one: $shown", ({ loopIteration, shown }) => {
    vi.mocked(useTaskInstanceServiceGetTaskInstances).mockReturnValue(
      getTaskInstancesResponse([
        { ...mappedTaskInstance, loop_iteration: undefined },
        { ...mappedTaskInstance, loop_iteration: loopIteration, map_index: 2 },
      ]),
    );
    render(<TaskInstances />, { wrapper: Wrapper });
    expect(screen.queryByText("taskInstance.iteration") !== null).toBe(shown);
  });

  it("shows the stored rendered map index label of an unmapped task instance", () => {
    vi.mocked(useTaskInstanceServiceGetTaskInstances).mockReturnValue(
      getTaskInstancesResponse([{ ...mappedTaskInstance, map_index: -1, rendered_map_index: "eu-west" }]),
    );
    render(<TaskInstances />, { wrapper: Wrapper });
    expect(screen.getByText("eu-west")).toBeInTheDocument();
  });

  it("drops a stale iteration that no loop in the URL counts", () => {
    mockSearchParams = new URLSearchParams("iteration=3");
    vi.mocked(useTaskInstanceServiceGetTaskInstances).mockReturnValue(getTaskInstancesResponse([]));
    render(<TaskInstances />, { wrapper: Wrapper });
    expect(useTaskInstanceServiceGetTaskInstances).toHaveBeenLastCalledWith(
      expect.objectContaining({ iteration: undefined, loopId: undefined }),
      undefined,
      expect.any(Object),
    );
  });

  it("sends the pair once a loop names the pass", () => {
    // Dotted ids mean a task inside the loop is named for it, which is what puts it in scope.
    mockParams.taskId = "batch.member";
    mockSearchParams = new URLSearchParams("loop_id=batch&iteration=3");
    vi.mocked(useTaskInstanceServiceGetTaskInstances).mockReturnValue(getTaskInstancesResponse([]));
    render(<TaskInstances />, { wrapper: Wrapper });
    expect(useTaskInstanceServiceGetTaskInstances).toHaveBeenLastCalledWith(
      expect.objectContaining({ iteration: 3, loopId: "batch" }),
      undefined,
      expect.any(Object),
    );
  });

  it("ignores a loop carried in from a page outside it", () => {
    // The filter now survives navigation, so an unrelated task must not inherit the scope.
    mockParams.taskId = "unrelated_task";
    mockSearchParams = new URLSearchParams("loop_id=batch&iteration=3");
    vi.mocked(useTaskInstanceServiceGetTaskInstances).mockReturnValue(getTaskInstancesResponse([]));
    render(<TaskInstances />, { wrapper: Wrapper });
    expect(useTaskInstanceServiceGetTaskInstances).toHaveBeenLastCalledWith(
      expect.objectContaining({ iteration: undefined, loopId: undefined }),
      undefined,
      expect.any(Object),
    );
  });
});

// The pattern reaches the api as a prefix match unless advanced search is on, so check both names.
const runIdFilter = () =>
  vi.mocked(useTaskInstanceServiceGetTaskInstances).mock.lastCall?.[0]?.runIdPattern ??
  vi.mocked(useTaskInstanceServiceGetTaskInstances).mock.lastCall?.[0]?.runIdPrefixPattern;

describe("TaskInstances run id filter", () => {
  beforeEach(() => {
    vi.mocked(useTaskInstanceServiceGetTaskInstances).mockReturnValue(getTaskInstancesResponse([]));
    mockSearchParams = new URLSearchParams("run_id_pattern=nomatch");
  });

  it("ignores a run id pattern once the route already pins the run", () => {
    mockParams = { dagId: "example_dag", runId: "manual__2026-06-07T00:00:00+00:00" };
    render(<TaskInstances />, { wrapper: Wrapper });
    expect(runIdFilter()).toBeUndefined();
  });

  it("still applies a run id pattern on the list across runs", () => {
    mockParams = { dagId: "example_dag" };
    render(<TaskInstances />, { wrapper: Wrapper });
    expect(runIdFilter()).toBe("nomatch");
  });
});

describe("TaskInstances date filters", () => {
  beforeEach(() => {
    mockParams = { dagId: "example_dag", runId: "manual__2026-06-07T00:00:00+00:00" };
    vi.mocked(useTaskInstanceServiceGetTaskInstances).mockReturnValue(getTaskInstancesResponse([]));
  });

  it("sends the run_after range from the URL", () => {
    mockSearchParams = new URLSearchParams(
      "run_after_gte=2026-06-01T00:00:00Z&run_after_lte=2026-06-30T00:00:00Z",
    );

    render(<TaskInstances />, { wrapper: Wrapper });

    expect(useTaskInstanceServiceGetTaskInstances).toHaveBeenCalledWith(
      expect.objectContaining({
        runAfterGte: "2026-06-01T00:00:00Z",
        runAfterLte: "2026-06-30T00:00:00Z",
      }),
      undefined,
      expect.anything(),
    );
  });

  it("still honours logical_date links even though the pill is gone", () => {
    mockSearchParams = new URLSearchParams("logical_date_gte=2026-06-01T00:00:00Z");

    render(<TaskInstances />, { wrapper: Wrapper });

    expect(useTaskInstanceServiceGetTaskInstances).toHaveBeenCalledWith(
      expect.objectContaining({ logicalDateGte: "2026-06-01T00:00:00Z" }),
      undefined,
      expect.anything(),
    );
  });
});

// A 404 on a list inside a level is left to that level's header, but only the Dag, run and task
// headers report one; the mapped and group levels have no header that does.
describe("TaskInstances not-found error", () => {
  const runId = "manual__2026-06-07T00:00:00+00:00";

  it.each([
    { description: "a run's tab", isShown: false, params: { dagId: "example_dag", runId } },
    { description: "a task's tab", isShown: false, params: { dagId: "example_dag", taskId: "work" } },
    { description: "the global list", isShown: true, params: {} },
    {
      description: "a mapped task's list",
      isShown: true,
      params: { dagId: "example_dag", runId, taskId: "mapped_task" },
    },
    {
      description: "a group's list",
      isShown: true,
      params: { dagId: "example_dag", groupId: "batch", runId },
    },
  ])("reports a 404 on $description: $isShown", ({ isShown, params }) => {
    mockParams = params;
    mockSearchParams = new URLSearchParams();
    vi.mocked(useTaskInstanceServiceGetTaskInstances).mockReturnValue({
      data: undefined,
      error: { status: 404 },
      isLoading: false,
    } as unknown as ReturnType<typeof useTaskInstanceServiceGetTaskInstances>);

    render(<TaskInstances />, { wrapper: Wrapper });

    if (isShown) {
      expect(screen.getByTestId("error-alert")).toBeInTheDocument();
    } else {
      expect(screen.queryByTestId("error-alert")).not.toBeInTheDocument();
    }
  });
});
