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
import { act, fireEvent, render, renderHook, screen } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";

import { paramPlaceholder, useParamStore } from "src/queries/useParamStore";
import { Wrapper } from "src/utils/Wrapper";

import { FieldRow } from "./FieldRow";

describe("FieldRow", () => {
  it("shows the required error only while a required param is empty", () => {
    const { result } = renderHook(() => useParamStore("row"));
    const params = {
      name: { description: null, schema: { ...paramPlaceholder.schema, type: "string" }, value: null },
    };

    act(() => {
      result.current.setInitialParamDict(params);
      result.current.setParamsDict(params);
    });
    render(<FieldRow name="name" namespace="row" onUpdate={vi.fn()} />, { wrapper: Wrapper });
    expect(screen.getByText("flexibleForm.validationErrorRequired")).toBeDefined();

    fireEvent.change(screen.getByRole("textbox"), { target: { value: "x" } });
    expect(result.current.paramsDict.name?.value).toBe("x");
    expect(screen.queryByText("flexibleForm.validationErrorRequired")).toBeNull();

    fireEvent.change(screen.getByRole("textbox"), { target: { value: "" } });
    expect(screen.getByText("flexibleForm.validationErrorRequired")).toBeDefined();
  });
});
