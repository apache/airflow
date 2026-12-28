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
import { afterEach, expect, it, vi } from "vitest";

import { VariableService } from "openapi/requests";
import type { VariableResponse } from "openapi/requests/types.gen";

import { Wrapper } from "src/utils/Wrapper";

import EditVariableButton from "./EditVariableButton";

vi.mock("src/queries/useConfig.tsx", () => ({
  useConfig: () => false,
}));

afterEach(() => vi.restoreAllMocks());

const variable: VariableResponse = {
  description: "Current batch",
  is_encrypted: false,
  key: "batch_id",
  team_name: null,
  value: "123",
};

const openEditor = async () => {
  const patch = vi.spyOn(VariableService, "patchVariable").mockResolvedValue(variable);
  const { rerender } = render(<EditVariableButton disabled={false} variable={variable} />, {
    wrapper: Wrapper,
  });

  fireEvent.click(screen.getByRole("button", { name: /edit/iu }));
  const save = await screen.findByRole("button", { name: /save/iu });

  return { patch, rerender, save };
};

it.each([
  { description: "Latest batch", expected: "Latest batch" },
  { description: "", expected: null },
])(
  "only patches the description to $expected after a background value refresh",
  async ({ description, expected }) => {
    const { patch, rerender, save } = await openEditor();

    fireEvent.change(screen.getByLabelText(/description/iu), { target: { value: description } });
    rerender(<EditVariableButton disabled={false} variable={{ ...variable, value: "456" }} />);
    await waitFor(() => expect(save).toBeEnabled());
    fireEvent.click(save);

    await waitFor(() => expect(patch).toHaveBeenCalledOnce());
    expect(patch.mock.calls[0]?.[0]).toMatchObject({
      requestBody: { description: expected },
      updateMask: ["description"],
      variableKey: variable.key,
    });
  },
);

it("disables saving after reverting the last edit to avoid an unmasked update", async () => {
  const { save } = await openEditor();
  const value = screen.getByLabelText(/value/iu);

  fireEvent.change(value, { target: { value: "789" } });
  await waitFor(() => expect(save).toBeEnabled());
  fireEvent.change(value, { target: { value: variable.value } });

  await waitFor(() => expect(save).toBeDisabled());
});
