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
import { beforeEach, describe, expect, it, vi } from "vitest";

import { FlexibleForm } from "src/components/FlexibleForm";

import { triggerObjectFormatKey } from "src/constants/localStorage";
import { paramPlaceholder } from "src/queries/useParamStore";
import { Wrapper } from "src/utils/Wrapper";

import TriggerDAGForm from "./TriggerDAGForm";
import { dagParams, useDagParamsMock } from "./TriggerDAGForm.test.setup";
import type { DagRunTriggerParams } from "./types";

const openForm = (dagId: string) =>
  render(
    <TriggerDAGForm
      dagId={dagId}
      hasSchedule={false}
      isPartitioned={false}
      isPartitionedAtRuntime={false}
      isPaused={false}
      open
    />,
    { wrapper: Wrapper },
  );

describe("Trigger Dag parameters", () => {
  beforeEach(() => {
    localStorage.clear();
  });

  it("enables Trigger when the last required field is filled and disables it when cleared", async () => {
    useDagParamsMock.mockReturnValue({
      paramsDict: {
        required_field: {
          description: null,
          schema: { maxLength: 30, minLength: 10, title: "Required text field", type: "string" },
          value: null,
        },
      },
    });

    const { container } = render(
      <TriggerDAGForm
        dagId="example_params_ui_tutorial"
        error={undefined}
        hasSchedule={false}
        isPartitioned={false}
        isPartitionedAtRuntime={false}
        isPaused={false}
        isPending={false}
        onSubmitTrigger={vi.fn()}
        open
      />,
      { wrapper: Wrapper },
    );

    await screen.findByText("Required text field");
    const input = container.querySelector<HTMLInputElement>('input[name="element_required_field"]');

    if (input === null) {
      throw new Error("Expected the required text input to be rendered");
    }
    const submit = screen.getByTestId("trigger-dag-submit");

    expect(submit).toBeDisabled();
    fireEvent.change(input, { target: { value: "Wind report" } });
    expect(submit).toBeEnabled();
    fireEvent.change(input, { target: { value: "" } });
    expect(submit).toBeDisabled();
  });

  it("submits a nested YAML object and blocks invalid input until the field is corrected", async () => {
    useDagParamsMock.mockReturnValue({
      paramsDict: {
        ...dagParams.paramsDict,
        settings: { description: null, schema: { type: "object" }, value: { enabled: false } },
      },
    });
    const onSubmitTrigger = vi.fn<(params: DagRunTriggerParams) => void>();

    render(
      <TriggerDAGForm
        dagId="manual_dag"
        error={undefined}
        hasSchedule={false}
        isPartitioned={false}
        isPartitionedAtRuntime={false}
        isPaused={false}
        isPending={false}
        onSubmitTrigger={onSubmitTrigger}
        open
      />,
      { wrapper: Wrapper },
    );
    const format = await screen.findByRole("group", { name: "flexibleForm.objectInputFormat" });

    expect(within(format).getByRole("button", { name: "JSON", pressed: true })).toBeInTheDocument();
    fireEvent.click(within(format).getByRole("button", { name: "YAML" }));

    const editor = screen.getByRole("textbox", { name: "settings" });
    const submit = screen.getByTestId("trigger-dag-submit");

    const message = screen.getByDisplayValue("Hello");

    fireEvent.change(message, { target: { value: "" } });
    expect(editor).toHaveValue("enabled: false\n");
    fireEvent.change(editor, { target: { value: "a: [" } });
    expect(editor).toHaveValue("a: [");
    expect(submit).toBeDisabled();
    fireEvent.change(message, { target: { value: "Updated" } });
    expect(submit).toBeDisabled();
    fireEvent.click(submit);
    expect(onSubmitTrigger).not.toHaveBeenCalled();

    fireEvent.change(editor, { target: { value: "- a\n- b" } });
    expect(screen.getByText(/validationErrorYamlObject/u)).toBeInTheDocument();
    expect(submit).toBeDisabled();
    fireEvent.change(editor, { target: { value: "limit: .inf" } });
    expect(screen.getByText(/validationErrorYamlNumber/u)).toBeInTheDocument();
    expect(submit).toBeDisabled();
    fireEvent.change(editor, { target: { value: "a:\n  b: c" } });
    expect(submit).toBeEnabled();
    fireEvent.click(within(format).getByRole("button", { name: "JSON" }));
    expect(
      screen.getByDisplayValue('{\n  "a": {\n    "b": "c"\n  }\n}', { normalizer: (text) => text }),
    ).toBeInTheDocument();
    fireEvent.click(submit);
    await waitFor(() => expect(onSubmitTrigger).toHaveBeenCalledOnce());
    const submitted: unknown = JSON.parse(onSubmitTrigger.mock.calls[0]?.[0].conf ?? "{}");

    expect(submitted).toHaveProperty("settings.a.b", "c");
    expect(submitted).toHaveProperty("message", "Updated");
  });

  it.each([
    ["block", "a:\n  b: c"],
    ["flow", "{a: {b: c}}"],
    ["mixed", "a: {b: c}"],
  ])("submits %s YAML as the same nested object", async (_style, text) => {
    useDagParamsMock.mockReturnValue({
      paramsDict: { settings: { description: null, schema: { type: "object" }, value: {} } },
    });
    const onSubmitTrigger = vi.fn<(params: DagRunTriggerParams) => void>();

    render(
      <TriggerDAGForm
        dagId="styles"
        hasSchedule={false}
        isPartitioned={false}
        isPartitionedAtRuntime={false}
        isPaused={false}
        onSubmitTrigger={onSubmitTrigger}
        open
      />,
      { wrapper: Wrapper },
    );
    fireEvent.click(await screen.findByRole("button", { name: "YAML" }));
    fireEvent.change(screen.getByRole("textbox", { name: "settings" }), { target: { value: text } });
    fireEvent.click(screen.getByTestId("trigger-dag-submit"));
    await waitFor(() => expect(onSubmitTrigger).toHaveBeenCalledOnce());
    expect(JSON.parse(onSubmitTrigger.mock.calls[0]?.[0].conf ?? "{}")).toEqual({
      settings: JSON.parse('{"a":{"b":"c"}}') as unknown,
    });
  });

  it("keeps the shared form's object editor JSON-only after a Trigger Dag format choice", async () => {
    const field = {
      ...paramPlaceholder,
      schema: { ...paramPlaceholder.schema, type: "object" },
      value: { enabled: true },
    };
    const params = { paramsDict: { settings: field } };

    useDagParamsMock.mockReturnValue(params);
    const trigger = openForm("shared_form");

    fireEvent.click(await screen.findByRole("button", { name: "YAML" }));
    trigger.unmount();
    render(
      <FlexibleForm
        flexibleFormDefaultSection="Params"
        initialParamsDict={params}
        namespace="other-form"
        setError={vi.fn()}
      />,
      { wrapper: Wrapper },
    );
    const editor = await screen.findByRole("textbox", { name: "Configuration JSON" });

    expect(screen.queryByRole("group", { name: "flexibleForm.objectInputFormat" })).not.toBeInTheDocument();
    fireEvent.change(editor, { target: { value: '{"enabled":false}' } });
    expect(editor).toHaveValue(JSON.stringify({ enabled: false }, undefined, 2));
  });

  it("remembers the format per Dag and parameter without persisting the draft", async () => {
    const field = { description: null, schema: { type: "object" }, value: { enabled: true } };

    useDagParamsMock.mockReturnValue({ paramsDict: { first: field, second: { ...field } } });
    const firstForm = openForm("first_dag");
    const [first, second] = await screen.findAllByRole("group", { name: "flexibleForm.objectInputFormat" });

    if (!first || !second) {
      throw new Error("Expected both object editors");
    }
    fireEvent.click(within(first).getByRole("button", { name: "YAML" }));
    fireEvent.change(screen.getByRole("textbox", { name: "first" }), { target: { value: "bad: [" } });
    expect(within(second).getByRole("button", { name: "JSON", pressed: true })).toBeInTheDocument();
    firstForm.unmount();

    const reopened = openForm("first_dag");

    expect(await screen.findAllByRole("button", { name: "YAML", pressed: true })).toHaveLength(1);
    expect(screen.getByRole("textbox", { name: "first" })).toHaveValue("enabled: true\n");
    expect(screen.getByTestId("trigger-dag-submit")).toBeEnabled();
    reopened.unmount();

    openForm("another_dag");
    expect(await screen.findAllByRole("button", { name: "JSON", pressed: true })).toHaveLength(2);
  });

  it("removes only the current field's preference when switching back to JSON", async () => {
    const field = { description: null, schema: { type: "object" }, value: {} };

    useDagParamsMock.mockReturnValue({ paramsDict: { first: field, second: { ...field } } });
    const form = openForm("preferences");
    const groups = await screen.findAllByRole("group", { name: "flexibleForm.objectInputFormat" });
    const firstKey = triggerObjectFormatKey("preferences", "first");
    const secondKey = triggerObjectFormatKey("preferences", "second");

    expect(localStorage.getItem(firstKey)).toBeNull();
    for (const group of groups) {
      fireEvent.click(within(group).getByRole("button", { name: "YAML" }));
    }
    expect(localStorage.getItem(firstKey)).toBe(JSON.stringify("yaml"));
    const [firstGroup] = groups;

    if (!firstGroup) {
      throw new Error("Missing first object parameter");
    }
    fireEvent.click(within(firstGroup).getByRole("button", { name: "JSON" }));
    expect(localStorage.getItem(firstKey)).toBeNull();
    expect(localStorage.getItem(secondKey)).toBe(JSON.stringify("yaml"));
    form.unmount();
    openForm("preferences");
    expect(await screen.findByRole("button", { name: "JSON", pressed: true })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "YAML", pressed: true })).toBeInTheDocument();
  });

  it("discards an invalid draft when the configuration JSON replaces its parameter", async () => {
    useDagParamsMock.mockReturnValue({
      paramsDict: { settings: { description: null, schema: { type: "object" }, value: {} } },
    });
    openForm("replace_from_json");
    fireEvent.click(await screen.findByRole("button", { name: "YAML" }));
    const editor = screen.getByRole("textbox", { name: "settings" });
    const submit = screen.getByTestId("trigger-dag-submit");

    fireEvent.change(editor, { target: { value: "bad: [" } });
    expect(submit).toBeDisabled();
    const config = screen.getByLabelText("Configuration JSON");

    fireEvent.change(config, { target: { value: '{"settings":{"replaced":true}}' } });
    fireEvent.blur(config);
    await waitFor(() => expect(submit).toBeEnabled());
    expect(editor).toHaveValue("replaced: true\n");
    expect(screen.queryByRole("alert")).not.toBeInTheDocument();
  });

  it("clears object errors after selecting a recent configuration and submits its values", async () => {
    const field = { description: null, schema: { type: "object" }, value: { enabled: true } };

    useDagParamsMock.mockReturnValue({ paramsDict: { first: field, second: { ...field } } });
    const onSubmitTrigger = vi.fn<(params: DagRunTriggerParams) => void>();

    render(
      <TriggerDAGForm
        dagId="recent_dag"
        hasSchedule={false}
        isPartitioned={false}
        isPartitionedAtRuntime={false}
        isPaused={false}
        onSubmitTrigger={onSubmitTrigger}
        open
      />,
      { wrapper: Wrapper },
    );
    const formats = await screen.findAllByRole("group", { name: "flexibleForm.objectInputFormat" });

    formats.forEach((group) => fireEvent.click(within(group).getByRole("button", { name: "YAML" })));
    const first = screen.getByRole("textbox", { name: "first" });
    const second = screen.getByRole("textbox", { name: "second" });
    const submit = screen.getByTestId("trigger-dag-submit");

    fireEvent.change(first, { target: { value: "a: [" } });
    fireEvent.change(second, { target: { value: "b: [" } });
    fireEvent.change(first, { target: { value: "enabled: true" } });
    expect(submit).toBeDisabled();
    expect(second).toHaveAttribute("aria-invalid", "true");
    fireEvent.click(within(screen.getByTestId("recent-config-select")).getByRole("combobox"));
    fireEvent.click(await screen.findByText("run_objects"));
    await waitFor(() => expect(submit).toBeEnabled());
    expect(second).toHaveValue("enabled: true\n");
    expect(screen.queryByRole("alert")).not.toBeInTheDocument();
    fireEvent.click(submit);
    await waitFor(() => expect(onSubmitTrigger).toHaveBeenCalledOnce());
    expect(JSON.parse(onSubmitTrigger.mock.calls[0]?.[0].conf ?? "{}")).toEqual({
      first: { enabled: true },
      second: { enabled: true },
    });
  });
});
