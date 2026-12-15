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
import { render, screen } from "@testing-library/react";
import { describe, it, expect, beforeEach, vi } from "vitest";

import { Wrapper } from "src/utils/Wrapper";

import { FieldSelector } from "./FieldSelector";

// eslint-disable-next-line @typescript-eslint/no-explicit-any
const mockParamsDict: Record<string, any> = {};

vi.mock("src/queries/useParamStore", () => ({
  paramPlaceholder: {
    schema: {},
    value: null,
  },
  useParamStore: () => ({
    disabled: false,
    initialParamDict: mockParamsDict,
    paramsDict: mockParamsDict,
    setParamsDict: vi.fn(),
  }),
}));

// The backend answers "mask this name" — these are its verdicts. Which names it treats as secret,
// and why ``token_limit`` is not one of them, is covered by the secrets masker tests in Python.
const SENSITIVE_NAMES = new Set([
  "private_key",
  "extra__ssh__private_key_passphrase",
  "spark.hadoop.fs.s3a.access.token",
  "certificate",
]);

vi.mock("./SensitiveFieldsContext", () => ({
  useSensitiveFields: () => ({
    isSensitive: (name: string) => SENSITIVE_NAMES.has(name),
    register: vi.fn(),
  }),
}));

describe("FieldSelector array routing", () => {
  beforeEach(() => {
    Object.keys(mockParamsDict).forEach((key) => {
      // eslint-disable-next-line @typescript-eslint/no-dynamic-delete
      delete mockParamsDict[key];
    });
  });

  it.each([
    ["string", ["a"]],
    ["number", [1]],
    ["integer", [1]],
    ["boolean", [true]],
  ])("renders the chips editor for items.type=%s", (itemsType, value) => {
    mockParamsDict.test_param = {
      schema: { items: { type: itemsType }, type: "array" },
      value,
    };

    render(<FieldSelector name="test_param" onUpdate={vi.fn()} />, { wrapper: Wrapper });

    expect(screen.getByRole("combobox")).toBeDefined();
  });

  it("renders the chips editor for untyped arrays", () => {
    mockParamsDict.test_param = {
      schema: { type: "array" },
      value: [1, 2, 3],
    };

    render(<FieldSelector name="test_param" onUpdate={vi.fn()} />, { wrapper: Wrapper });

    expect(screen.getByRole("combobox")).toBeDefined();
  });

  it("renders the JSON editor for object arrays", () => {
    mockParamsDict.test_param = {
      schema: { items: { type: "object" }, type: "array" },
      value: [{ key: "value" }],
    };

    render(<FieldSelector name="test_param" onUpdate={vi.fn()} />, { wrapper: Wrapper });

    expect(screen.queryByRole("combobox")).toBeNull();
  });
});

describe("FieldSelector enum routing", () => {
  beforeEach(() => {
    Object.keys(mockParamsDict).forEach((key) => {
      // eslint-disable-next-line @typescript-eslint/no-dynamic-delete
      delete mockParamsDict[key];
    });
  });

  it("renders a dropdown for an object param with enum choices", () => {
    const envs = [
      { name: "dev", replicas: 1 },
      { name: "prod", replicas: 5 },
    ];

    mockParamsDict.test_param = {
      schema: { enum: envs, type: "object" },
      value: envs[0],
    };

    render(<FieldSelector name="test_param" onUpdate={vi.fn()} />, { wrapper: Wrapper });

    expect(screen.getByRole("combobox")).toBeDefined();
  });

  it("renders the JSON editor for an object param without enum", () => {
    mockParamsDict.test_param = {
      schema: { type: "object" },
      value: { name: "dev" },
    };

    render(<FieldSelector name="test_param" onUpdate={vi.fn()} />, { wrapper: Wrapper });

    expect(screen.queryByRole("combobox")).toBeNull();
  });
});

const renderField = (name: string, value: unknown) => {
  mockParamsDict[name] = { schema: {}, value };

  return render(<FieldSelector name={name} onUpdate={vi.fn()} />, { wrapper: Wrapper });
};

describe("FieldSelector sensitive field routing", () => {
  beforeEach(() => {
    Object.keys(mockParamsDict).forEach((key) => {
      // eslint-disable-next-line @typescript-eslint/no-dynamic-delete
      delete mockParamsDict[key];
    });
  });

  it.each([
    ["private_key", "existing-secret"],
    ["extra__ssh__private_key_passphrase", "existing-secret"],
    ["spark.hadoop.fs.s3a.access.token", "existing-secret"],
    ["certificate", "existing-secret"],
  ])("masks %s although the provider declares no password format", (name, value) => {
    const { container } = renderField(name, value);

    expect(container.querySelector("input")?.getAttribute("type")).toBe("password");
  });

  it("masks a sensitive free-form key that has no value yet", () => {
    const { container } = renderField("private_key", null);

    expect(container.querySelector("input")?.getAttribute("type")).toBe("password");
  });

  it("keeps rendering plain text for a non-sensitive key", () => {
    const { container } = renderField("host", "localhost");

    expect(container.querySelector("input")?.getAttribute("type")).not.toBe("password");
  });

  it("keeps plain text when the name is only a prefix of a whole-name entry", () => {
    const { container } = renderField("certificate_path", "/etc/certs");

    expect(container.querySelector("input")?.getAttribute("type")).not.toBe("password");
  });

  it("leaves a provider-declared password field masked", () => {
    mockParamsDict.some_field = { schema: { format: "password", type: "string" }, value: "existing-secret" };

    const { container } = render(<FieldSelector name="some_field" onUpdate={vi.fn()} />, {
      wrapper: Wrapper,
    });

    expect(container.querySelector("input")?.getAttribute("type")).toBe("password");
  });
});
