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
import "./TriggerDAGForm.test.setup";
import { fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import "@testing-library/jest-dom/vitest";
import { http, HttpResponse } from "msw";
import { beforeEach, describe, expect, it, vi } from "vitest";

import { MOCK_DAG } from "src/mocks/handlers/dag";
import { server } from "src/mocks/server";
import { Wrapper } from "src/utils/Wrapper";

import TriggerDAGForm from "./TriggerDAGForm";
import { dagParams, togglePauseMock, useDagParamsMock } from "./TriggerDAGForm.test.setup";
import type { DagRunTriggerParams } from "./types";

describe("TriggerDAGForm", () => {
  beforeEach(() => {
    useDagParamsMock.mockReturnValue(dagParams);
    togglePauseMock.mockClear();
  });

  it("keeps constants out of visible rows and sections but submits their values", async () => {
    const onSubmitTrigger = vi.fn();

    useDagParamsMock.mockReturnValue({
      paramsDict: {
        count: { description: null, schema: { const: 0, section: "Internal", type: "integer" }, value: 0 },
        enabled: {
          description: null,
          schema: { const: false, section: "Options", type: "boolean" },
          value: false,
        },
        label: { description: null, schema: { section: "Options", type: "string" }, value: "editable" },
      },
    });

    const { container } = render(
      <TriggerDAGForm
        dagId="constant_params"
        hasSchedule={false}
        isPartitioned={false}
        isPaused={false}
        onSubmitTrigger={onSubmitTrigger}
        open
      />,
      { wrapper: Wrapper },
    );

    expect(await screen.findByDisplayValue("editable")).toBeVisible();
    expect(container.querySelector('[name="element_count"]')).toHaveAttribute("type", "hidden");
    expect(container.querySelector('[name="element_enabled"]')).toHaveAttribute("type", "hidden");
    expect(screen.queryByRole("heading", { name: "Internal" })).not.toBeInTheDocument();
    expect(screen.getByRole("heading", { name: "Options" }).parentElement).not.toContainElement(
      container.querySelector('[name="element_enabled"]'),
    );

    fireEvent.click(screen.getByTestId("trigger-dag-submit"));
    await waitFor(() =>
      expect(onSubmitTrigger).toHaveBeenCalledWith(
        expect.objectContaining({
          conf: JSON.stringify({ count: 0, enabled: false, label: "editable" }, undefined, 2),
        }),
      ),
    );
  });

  it.each([
    { action: undefined, drainDag: false, unpauses: true },
    { action: "pausedDag.drain", drainDag: true, unpauses: false },
    { action: "pausedDag.keepPaused", drainDag: false, unpauses: false },
  ])(
    "submits a paused Dag with drainDag=$drainDag when choosing $action",
    async ({ action, drainDag, unpauses }) => {
      const onSubmitTrigger = vi.fn();

      render(
        <TriggerDAGForm
          dagId="paused_dag"
          error={undefined}
          hasSchedule={false}
          isPartitioned={false}
          isPaused
          isPending={false}
          onSubmitTrigger={onSubmitTrigger}
          open
        />,
        { wrapper: Wrapper },
      );

      if (action !== undefined) {
        fireEvent.click(screen.getByText(action));
        await waitFor(() => expect(screen.getByRole("radio", { name: action })).toBeChecked());
      }
      fireEvent.click(screen.getByTestId("trigger-dag-submit"));

      await waitFor(() =>
        expect(onSubmitTrigger).toHaveBeenCalledWith(expect.objectContaining({ drainDag })),
      );
      if (unpauses) {
        expect(togglePauseMock).toHaveBeenCalledWith({
          dagId: "paused_dag",
          requestBody: { is_paused: false },
        });
      } else {
        expect(togglePauseMock).not.toHaveBeenCalled();
      }
    },
  );

  it("does not offer the paused Dag choices for an active Dag", () => {
    render(
      <TriggerDAGForm
        dagId="active_dag"
        error={undefined}
        hasSchedule={false}
        isPartitioned={false}
        isPaused={false}
        isPending={false}
        onSubmitTrigger={vi.fn()}
        open
      />,
      { wrapper: Wrapper },
    );

    expect(screen.queryByText("pausedDag.drain")).not.toBeInTheDocument();
  });

  it.each([
    {
      dates: { end_date: null, start_date: "2000-01-01T00:00:00Z" },
      scenario: "within the Dag's dates",
      text: "components:triggerDag.dagStartEndDate.start",
    },
    {
      dates: { end_date: null, start_date: "2999-01-01T00:00:00Z" },
      scenario: "before the Dag's start date",
      text: "components:triggerDag.dagStartEndDate.noTaskWillRun components:triggerDag.dagStartEndDate.start",
    },
    {
      dates: { end_date: "2000-01-01T00:00:00Z", start_date: "1999-01-01T00:00:00Z" },
      scenario: "after the Dag's end date",
      text: "components:triggerDag.dagStartEndDate.noTaskWillRun components:triggerDag.dagStartEndDate.both",
    },
  ])(
    "shows the Dag start and end dates when the default logical date is $scenario",
    async ({ dates, text }) => {
      server.use(
        http.get("/api/v2/dags/dated_dag/details", () =>
          HttpResponse.json({ ...MOCK_DAG, ...dates, dag_id: "dated_dag" }),
        ),
      );

      render(
        <TriggerDAGForm
          dagId="dated_dag"
          error={undefined}
          hasSchedule={false}
          isPartitioned={false}
          isPaused={false}
          isPending={false}
          onSubmitTrigger={vi.fn()}
          open
        />,
        { wrapper: Wrapper },
      );

      expect(await screen.findByText(text)).toBeInTheDocument();
    },
  );

  it("propagates the selected run's conf to the JSON editor when the Dag has no declared params", async () => {
    useDagParamsMock.mockReturnValue({ paramsDict: {} });

    render(
      <TriggerDAGForm
        dagId="example_no_params"
        error={undefined}
        hasSchedule={false}
        isPartitioned={false}
        isPaused={false}
        isPending={false}
        onSubmitTrigger={vi.fn()}
        open
        prefillConfig={{
          conf: { message: "from selected run" },
          logicalDate: undefined,
          runId: "manual__test",
        }}
      />,
      { wrapper: Wrapper },
    );

    await waitFor(() => {
      const configJson = screen.getByLabelText("Configuration JSON");

      if (!(configJson instanceof HTMLTextAreaElement)) {
        throw new TypeError("Expected Configuration JSON to render as a textarea");
      }

      expect(configJson.value).toContain('"from selected run"');
    });
  });

  it("syncs the Configuration JSON after Run Parameters edits in prefilled re-trigger mode", async () => {
    const { container } = render(
      <TriggerDAGForm
        dagId="example_params_trigger_ui"
        error={undefined}
        hasSchedule={false}
        isPartitioned={false}
        isPaused={false}
        isPending={false}
        onSubmitTrigger={vi.fn()}
        open
        prefillConfig={{
          conf: {
            message: "Original message",
          },
          logicalDate: undefined,
          runId: "manual__test",
        }}
      />,
      { wrapper: Wrapper },
    );

    await waitFor(() =>
      expect(container.querySelector<HTMLInputElement>('input[name="element_message"]')).toBeInTheDocument(),
    );
    const messageField = container.querySelector<HTMLInputElement>('input[name="element_message"]');

    if (messageField === null) {
      throw new Error("Expected message input to be rendered");
    }

    fireEvent.change(messageField, { target: { value: "Updated message" } });

    await waitFor(() => {
      const configJson = screen.getByLabelText("Configuration JSON");

      if (!(configJson instanceof HTMLTextAreaElement)) {
        throw new TypeError("Expected Configuration JSON to render as a textarea");
      }

      expect(configJson.value).toContain('"Updated message"');
    });
  });

  it.each([true, false])("submits a required boolean set to %s when it has no default", async (enabled) => {
    useDagParamsMock.mockReturnValue({
      paramsDict: { enabled: { description: null, schema: { type: "boolean" }, value: null } },
    });
    const onSubmitTrigger = vi.fn<(params: DagRunTriggerParams) => void>();

    render(
      <TriggerDAGForm
        dagId="example_params_ui_tutorial"
        hasSchedule={false}
        isPartitioned={false}
        isPaused={false}
        onSubmitTrigger={onSubmitTrigger}
        open
      />,
      { wrapper: Wrapper },
    );

    const toggle = await screen.findByRole("checkbox");
    const submit = screen.getByTestId("trigger-dag-submit");

    expect(submit).toBeDisabled();
    fireEvent.click(toggle);
    await waitFor(() => expect(toggle).toBeChecked());
    if (!enabled) {
      fireEvent.click(toggle);
    }

    await waitFor(() => expect(submit).toBeEnabled());
    fireEvent.click(submit);
    await waitFor(() => expect(onSubmitTrigger).toHaveBeenCalledOnce());
    expect(JSON.parse(onSubmitTrigger.mock.calls[0]?.[0].conf ?? "{}")).toEqual({ enabled });
  });

  it("hides the partition key field for non-partitioned Dags", async () => {
    render(
      <TriggerDAGForm
        dagId="example_non_partitioned_dag"
        error={undefined}
        hasSchedule={false}
        isPartitioned={false}
        isPaused={false}
        isPending={false}
        onSubmitTrigger={vi.fn()}
        open
      />,
      { wrapper: Wrapper },
    );

    await waitFor(() => expect(screen.getByText("runId")).toBeInTheDocument());
    expect(screen.queryByText("dagRun.partitionKey")).not.toBeInTheDocument();
  });

  it("shows the partition key field for partitioned Dags", async () => {
    render(
      <TriggerDAGForm
        dagId="example_partitioned_dag"
        error={undefined}
        hasSchedule={false}
        isPartitioned
        isPaused={false}
        isPending={false}
        onSubmitTrigger={vi.fn()}
        open
      />,
      { wrapper: Wrapper },
    );

    await waitFor(() => expect(screen.getByText("dagRun.partitionKey")).toBeInTheDocument());
    expect(screen.getByText("components:triggerDag.partitionKeyHelp")).toBeInTheDocument();
  });

  it("prefills the form when a recent configuration is selected from the dropdown", async () => {
    const { container } = render(
      <TriggerDAGForm
        dagId="example_params_trigger_ui"
        error={undefined}
        hasSchedule={false}
        isPartitioned={false}
        isPaused={false}
        isPending={false}
        onSubmitTrigger={vi.fn()}
        open
        prefillConfig={undefined}
      />,
      { wrapper: Wrapper },
    );

    const recentConfigSelect = screen.getByTestId("recent-config-select");

    fireEvent.click(within(recentConfigSelect).getByRole("combobox"));
    await waitFor(() => expect(screen.getByRole("listbox")).toBeInTheDocument());
    fireEvent.click(screen.getByText("run_recent"));

    await waitFor(() =>
      expect(container.querySelector<HTMLInputElement>('input[name="element_message"]')?.value).toBe(
        "From recent",
      ),
    );

    await waitFor(() => {
      const configJson = screen.getByLabelText("Configuration JSON");

      if (!(configJson instanceof HTMLTextAreaElement)) {
        throw new TypeError("Expected Configuration JSON to render as a textarea");
      }

      expect(configJson.value).toContain('"From recent"');
    });
  });

  it.each([
    { expected: "four", source: "Recent configurations" },
    { expected: "five", source: "Configuration JSON" },
  ])("shows the multi-select value submitted after changing $source", async ({ expected, source }) => {
    useDagParamsMock.mockReturnValue({
      paramsDict: {
        multi_select: {
          description: null,
          schema: { examples: ["one", "two", "three", "four", "five"], type: "array" },
          value: ["two", "three"],
        },
      },
    });
    const onSubmitTrigger = vi.fn<(params: DagRunTriggerParams) => void>();

    render(
      <TriggerDAGForm
        dagId="example_params_ui_tutorial"
        hasSchedule={false}
        isPartitioned={false}
        isPaused={false}
        onSubmitTrigger={onSubmitTrigger}
        open
      />,
      { wrapper: Wrapper },
    );

    expect(await screen.findByText("two")).toBeVisible();
    expect(screen.getByText("three")).toBeVisible();
    if (source === "Recent configurations") {
      fireEvent.click(within(screen.getByTestId("recent-config-select")).getByRole("combobox"));
      fireEvent.click(await screen.findByText("only_four"));
    } else {
      fireEvent.keyDown(screen.getByRole("combobox", { name: "flexibleForm.placeholderMulti" }), {
        key: "ArrowDown",
      });
      fireEvent.click(screen.getByText("four"));
      fireEvent.click(screen.getByLabelText("Remove two"));
      fireEvent.click(screen.getByLabelText("Remove three"));
      expect(screen.getByText("four")).toBeVisible();

      const editor = screen.getByLabelText("Configuration JSON");

      fireEvent.change(editor, { target: { value: JSON.stringify({ multi_select: [expected] }) } });
      fireEvent.blur(editor);
      expect(screen.queryByText("four")).not.toBeInTheDocument();
    }

    expect(await screen.findByText(expected)).toBeVisible();
    expect(screen.queryByText("two")).not.toBeInTheDocument();
    expect(screen.queryByText("three")).not.toBeInTheDocument();
    fireEvent.click(screen.getByTestId("trigger-dag-submit"));
    await waitFor(() => expect(onSubmitTrigger).toHaveBeenCalledOnce());
    expect(JSON.parse(onSubmitTrigger.mock.calls[0]?.[0].conf ?? "{}")).toEqual({ multi_select: [expected] });
  });

  it("keeps user-entered run id and note when a recent configuration is selected", async () => {
    const { container } = render(
      <TriggerDAGForm
        dagId="example_params_trigger_ui"
        error={undefined}
        hasSchedule={false}
        isPartitioned={false}
        isPaused={false}
        isPending={false}
        onSubmitTrigger={vi.fn()}
        open
        prefillConfig={undefined}
      />,
      { wrapper: Wrapper },
    );

    const runIdInput = await screen.findByLabelText("runId");

    fireEvent.change(runIdInput, { target: { value: "my_custom_run" } });

    const recentConfigSelect = screen.getByTestId("recent-config-select");

    fireEvent.click(within(recentConfigSelect).getByRole("combobox"));
    await waitFor(() => expect(screen.getByRole("listbox")).toBeInTheDocument());
    fireEvent.click(screen.getByText("run_recent"));

    await waitFor(() =>
      expect(container.querySelector<HTMLInputElement>('input[name="element_message"]')?.value).toBe(
        "From recent",
      ),
    );
    expect(screen.getByLabelText("runId")).toHaveValue("my_custom_run");
  });

  it("hides the recent configuration dropdown when re-triggering with a prior run's config", async () => {
    const { container } = render(
      <TriggerDAGForm
        dagId="example_params_trigger_ui"
        error={undefined}
        hasSchedule={false}
        isPartitioned={false}
        isPaused={false}
        isPending={false}
        onSubmitTrigger={vi.fn()}
        open
        prefillConfig={{
          conf: { message: "Original message" },
          logicalDate: undefined,
          runId: "manual__test",
        }}
      />,
      { wrapper: Wrapper },
    );

    await waitFor(() =>
      expect(container.querySelector<HTMLInputElement>('input[name="element_message"]')?.value).toBe(
        "Original message",
      ),
    );
    expect(screen.queryByTestId("recent-config-select")).not.toBeInTheDocument();
  });
});
