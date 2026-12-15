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
import { useEffect, useRef, useState } from "react";

import { Field } from "@chakra-ui/react";
import { fireEvent, render, screen, waitFor } from "@testing-library/react";
import { http, HttpResponse } from "msw";
import { describe, expect, it, vi } from "vitest";

import { SensitiveFieldsProvider } from "src/components/FlexibleForm/SensitiveFieldsContext";

import { server } from "src/mocks/server";
import { Wrapper } from "src/utils/Wrapper";

import { SensitiveExtraJson } from "./SensitiveExtraJson";

// The editor is Monaco. Pushing a new `value` prop into its model fires a content change, which
// JsonEditor reports through onChange — the swap is not a user edit, and that distinction is what
// the corruption test below pins.
vi.mock("src/components/JsonEditor", () => ({
  JsonEditor: ({
    editable,
    onChange,
    value,
  }: {
    readonly editable?: boolean;
    readonly onChange?: (value: string) => void;
    readonly value?: string;
  }) => {
    const [internal, setInternal] = useState(value);
    const lastPushed = useRef(value);

    useEffect(() => {
      if (value !== lastPushed.current) {
        lastPushed.current = value;
        setInternal(value);

        onChange?.(value ?? "");
      }
    }, [value, onChange]);

    return (
      <textarea
        data-testid="json"
        onChange={(event) => {
          setInternal(event.target.value);

          onChange?.(event.target.value);
        }}
        readOnly={!editable}
        value={internal}
      />
    );
  },
}));

const EXTRA = JSON.stringify({ api_token: "s3cret", host: "db.example.com" }, undefined, 2);

const renderEditor = (value: string, onChange: (value: string) => void = () => undefined) =>
  render(
    <SensitiveFieldsProvider>
      {/* The editor is used inside a Field.Root by ConnectionForm; its helper text needs one. */}
      <Field.Root>
        <SensitiveExtraJson onBlur={() => undefined} onChange={onChange} value={value} />
      </Field.Root>
    </SensitiveFieldsProvider>,
    { wrapper: Wrapper },
  );

const editor = () => screen.getByTestId<HTMLTextAreaElement>("json");

describe("SensitiveExtraJson", () => {
  it("does not expose the secret before the backend verdict arrives", () => {
    renderEditor(EXTRA);

    expect(editor().value).not.toContain("s3cret");
    expect(editor().readOnly).toBe(true);
  });

  it("keeps secrets hidden when the verdict request fails", async () => {
    const request = vi.fn(() => new HttpResponse(null, { status: 500 }));

    server.use(http.post("*/ui/config/sensitive-fields", request));
    renderEditor(EXTRA);

    await waitFor(() => expect(request).toHaveBeenCalled());
    expect(editor().value).not.toContain("s3cret");
    expect(editor().readOnly).toBe(true);
  });

  it("does not write the swapped document back into the form", async () => {
    const received: Array<string> = [];

    renderEditor(EXTRA, (value) => received.push(value));

    await waitFor(() => expect(editor().value).toContain("***"));

    // The empty placeholder while unresolved and the masked preview are this component's own
    // document swaps. Reported as edits, they would overwrite the real value with the mask.
    expect(received).toEqual([]);

    fireEvent.click(screen.getByRole("button", { name: /reveal/iu }));

    await waitFor(() => expect(editor()).toHaveValue(EXTRA));
  });

  it("hides the values of sensitive keys and keeps the others readable", async () => {
    renderEditor(EXTRA);

    await waitFor(() => expect(editor().value).toContain("***"));

    const shown = editor();

    expect(shown.value).not.toContain("s3cret");
    expect(shown.value).toContain("db.example.com");
    // A masked document is not editable, otherwise saving it would store the mask itself.
    expect(shown.readOnly).toBe(true);
    expect(screen.getByRole("button", { name: /reveal/iu })).toBeInTheDocument();
  });

  it("hands the real document back after an explicit reveal", async () => {
    renderEditor(EXTRA);

    const reveal = await screen.findByRole("button", { name: /reveal/iu });

    fireEvent.click(reveal);

    await waitFor(() => expect(editor()).toHaveValue(EXTRA));
    expect(editor().readOnly).toBe(false);
    expect(screen.getByRole("button", { name: /hide/iu })).toBeInTheDocument();
  });

  it("leaves an extra without sensitive keys editable", async () => {
    renderEditor(JSON.stringify({ host: "db.example.com" }, undefined, 2));

    await waitFor(() => expect(editor().readOnly).toBe(false));
    expect(screen.queryByRole("button", { name: /reveal/iu })).not.toBeInTheDocument();
  });

  it("does not expose secrets in an invalid initial JSON document", () => {
    renderEditor('{"api_token":"s3cret"');

    expect(editor().value).not.toContain("s3cret");
    expect(editor().readOnly).toBe(true);
  });

  it("allows explicit reveal of an invalid JSON document for editing", () => {
    renderEditor("{");

    fireEvent.click(screen.getByRole("button", { name: /reveal/iu }));
    expect(editor()).toHaveValue("{");
    expect(editor().readOnly).toBe(false);
  });
});
