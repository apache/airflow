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
import type { ComponentProps, ReactNode } from "react";

import { render, screen } from "@testing-library/react";
import { ReactFlowProvider } from "@xyflow/react";
import { MemoryRouter, Route, Routes } from "react-router-dom";
import "@testing-library/jest-dom/vitest";
import { describe, expect, it, vi } from "vitest";

import type { LightGridTaskInstanceSummary } from "openapi/requests/types.gen";

import { useGroups } from "src/context/groups";
import { BaseWrapper, Wrapper } from "src/utils/Wrapper";

import { TaskNode } from "./TaskNode";
import { readableTextForFill } from "./nodeColors";
import type { CustomNodeProps } from "./reactflowUtils";

vi.mock("src/context/groups", () => ({
  useGroups: vi.fn(() => ({
    mappedPages: {},
    mappedTaskIds: [],
    openGroupIds: [],
    setMappedPage: vi.fn(),
    toggleGroupId: vi.fn(),
  })),
}));

const TestWrapper = ({ children }: { readonly children: ReactNode }) => (
  <Wrapper>
    <ReactFlowProvider>{children}</ReactFlowProvider>
  </Wrapper>
);

// Chakra/Panda hashes color props into atomic class names rather than inline styles, so the resolved
// colour cannot be read back in jsdom. Instead we render two otherwise-identical nodes that differ
// only in the prop under test: any markup difference is attributable to that prop (hashing is
// deterministic), and identical markup proves the prop had no effect.
const renderHtml = (data: Partial<CustomNodeProps>): string => {
  const { container } = render(
    // The xyflow NodeProps surface is large; the component only reads `data` and `id`.
    <TaskNode
      {...({
        data: { height: 80, id: "t1", label: "t1", type: "task", width: 200, ...data },
      } as unknown as ComponentProps<typeof TaskNode>)}
    />,
    { wrapper: TestWrapper },
  );

  return container.innerHTML;
};

describe("TaskNode operator colors", () => {
  it("tints a leaf task when ui_color is set", () => {
    expect(renderHtml({ operator: "BashOperator", uiColor: "blue.500" })).not.toBe(
      renderHtml({ operator: "BashOperator" }),
    );
  });

  it("colors the operator text when ui_fgcolor is set", () => {
    expect(renderHtml({ operator: "BashOperator", uiFgcolor: "red.700" })).not.toBe(
      renderHtml({ operator: "BashOperator" }),
    );
  });

  it("tints a leaf task when ui_color is a raw hex color", () => {
    expect(renderHtml({ operator: "BashOperator", uiColor: "#e8b7e4" })).not.toBe(
      renderHtml({ operator: "BashOperator" }),
    );
  });

  it("tints a group node when ui_color is a token (2.x parity: ui_color is the group fill)", () => {
    expect(renderHtml({ isGroup: true, uiColor: "blue.500" })).not.toBe(renderHtml({ isGroup: true }));
  });

  it("alternates the group fill shade by nesting depth so nested groups stay distinct", () => {
    expect(renderHtml({ depth: 0, isGroup: true, isOpen: true, uiColor: "blue.500" })).not.toBe(
      renderHtml({ depth: 1, isGroup: true, isOpen: true, uiColor: "blue.500" }),
    );
  });
});

describe("TaskNode iteration progress", () => {
  const progress = { failed: 1, skipped: 2, succeeded: 7, total: 30 };
  // Each render gets its own React ids (tooltip:_r_0_), which are not what is compared.
  const renderWith = (data: Partial<CustomNodeProps>, iterationProgress: typeof progress | null) =>
    renderHtml({
      ...data,
      taskInstance: {
        ...data.taskInstance,
        iteration_progress: iterationProgress,
      } as LightGridTaskInstanceSummary,
    }).replaceAll(/_r_\w+_/gu, "");

  it.each([
    { data: { taskInstance: { state: "running" } }, drawn: true, name: "a running task" },
    { data: { taskInstance: { state: "success" } }, drawn: false, name: "a finished task" },
    { data: { isMapped: true, taskInstance: { state: "running" } }, drawn: false, name: "a mapped task" },
  ] as const)("fills the bar with the indexed tasks done on $name: $drawn", ({ data, drawn }) => {
    const node = data as Partial<CustomNodeProps>;

    expect(renderWith(node, progress) !== renderWith(node, null)).toBe(drawn);
  });
});

describe("TaskNode links", () => {
  it("links to the task overview when the run has no task instance", () => {
    render(
      <ReactFlowProvider>
        <TaskNode
          {...({
            data: {
              height: 80,
              id: "missing_task",
              label: "missing_task",
              taskInstance: { dag_version_number: null } as LightGridTaskInstanceSummary,
              type: "task",
              width: 200,
            },
            id: "missing_task",
          } as unknown as ComponentProps<typeof TaskNode>)}
        />
      </ReactFlowProvider>,
      {
        wrapper: ({ children }: { readonly children: ReactNode }) => (
          <BaseWrapper>
            <MemoryRouter initialEntries={["/dags/test_dag/runs/test_run"]}>
              <Routes>
                <Route element={children} path="/dags/:dagId/runs/:runId" />
              </Routes>
            </MemoryRouter>
          </BaseWrapper>
        ),
      },
    );

    expect(screen.getByRole("link", { name: "missing_task" })).toHaveAttribute(
      "href",
      "/dags/test_dag/tasks/missing_task",
    );
  });
});

const renderMapped = (taskInstance?: Partial<LightGridTaskInstanceSummary>) =>
  render(
    <TaskNode
      {...({
        data: {
          height: 80,
          id: "mapped",
          isMapped: true,
          label: "mapped",
          taskInstance,
          type: "task",
          width: 200,
        },
        id: "mapped",
      } as unknown as ComponentProps<typeof TaskNode>)}
    />,
    { wrapper: TestWrapper },
  );

describe("TaskNode mapped toggle", () => {
  it("is hidden when there is no run to list map indexes from", () => {
    renderMapped();

    expect(screen.queryByRole("button", { name: /graph.mappedCount/u })).not.toBeInTheDocument();
  });

  it("is hidden while the run has not expanded the task", () => {
    // An unexpanded mapped task still has one task instance, at map_index -1.
    renderMapped({ child_states: { upstream_failed: 1 }, mapped_count: 0 });

    expect(screen.queryByRole("button", { name: /graph.mappedCount/u })).not.toBeInTheDocument();
  });

  it("shows once the run has expanded the task", () => {
    renderMapped({ child_states: { failed: 1, success: 2 }, mapped_count: 3 });

    expect(screen.getByRole("button", { name: /graph.mappedCount/u })).toHaveAttribute(
      "aria-expanded",
      "false",
    );
  });

  it("pages through the list's own total, not the run summary's count", () => {
    const groups = useGroups();

    vi.mocked(useGroups).mockReturnValue({ ...groups, mappedTaskIds: ["mapped"], openGroupIds: ["mapped"] });
    render(
      <TaskNode
        {...({
          data: {
            height: 80,
            id: "mapped",
            isMapped: true,
            label: "mapped",
            mappedInstances: [{ map_index: 0, rendered_map_index: null, state: "success" }],
            mappedTotal: 25,
            taskInstance: { child_states: { success: 3 }, mapped_count: 3 },
            type: "task",
            width: 200,
          },
          id: "mapped",
        } as unknown as ComponentProps<typeof TaskNode>)}
      />,
      {
        wrapper: ({ children }: { readonly children: ReactNode }) => (
          <BaseWrapper>
            <ReactFlowProvider>
              <MemoryRouter initialEntries={["/dags/test_dag/runs/test_run"]}>
                <Routes>
                  <Route element={children} path="/dags/:dagId/runs/:runId" />
                </Routes>
              </MemoryRouter>
            </ReactFlowProvider>
          </BaseWrapper>
        ),
      },
    );

    expect(screen.getByText("1/3")).toBeInTheDocument();
    expect(screen.getByRole("button", { name: /graph.mappedCount/u })).toHaveAttribute(
      "aria-expanded",
      "true",
    );
    vi.mocked(useGroups).mockReturnValue(groups);
  });

  it("leaves the count to the toggle and marks the name with an empty bracket", () => {
    renderMapped({ child_states: { failed: 1, success: 2 }, mapped_count: 3 });

    expect(screen.getByRole("link", { name: "mapped [ ]" })).toBeInTheDocument();
  });
});

describe("readableTextForFill", () => {
  it.each([
    { color: "#ffffff", expected: "black" },
    { color: "#fff", expected: "black" },
    { color: "#000000", expected: "gray.50" },
    { color: "#e8b7e4", expected: "black" },
    { color: "#1f77b4", expected: "gray.50" },
    { color: "blue.500", expected: undefined },
    { color: undefined, expected: undefined },
  ])("returns $expected for a fill of $color", ({ color, expected }) => {
    expect(readableTextForFill(color)).toBe(expected);
  });
});
