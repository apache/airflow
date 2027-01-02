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

// The editor is Monaco. JsonEditor does not report the documents it pushes through the value prop
// back through onChange — that guarantee is pinned in its own tests — and it reports blur so the
// component can re-mask a document once editing stops.
vi.mock("src/components/JsonEditor", () => ({
  JsonEditor: ({
    editable,
    onBlur,
    onChange,
    value,
  }: {
    readonly editable?: boolean;
    readonly onBlur?: () => void;
    readonly onChange?: (value: string) => void;
    readonly value?: string;
  }) => {
    const [internal, setInternal] = useState(value);
    const lastPushed = useRef(value);

    useEffect(() => {
      if (value !== lastPushed.current) {
        lastPushed.current = value;
        setInternal(value);
      }
    }, [value]);

    return (
      <textarea
        data-testid="json"
        onBlur={onBlur}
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

// The form holds the document and feeds every change back into the value prop, like a real
// controlled form would; the harness mirrors that instead of freezing the initial document.
const renderEditor = (initial: string, onChange: (value: string) => void = () => undefined) => {
  const Harness = () => {
    const [value, setValue] = useState(initial);

    return (
      <SensitiveFieldsProvider>
        {/* The editor is used inside a Field.Root by ConnectionForm; its helper text needs one. */}
        <Field.Root>
          <SensitiveExtraJson
            onBlur={() => undefined}
            onChange={(next) => {
              setValue(next);

              onChange(next);
            }}
            value={value}
          />
        </Field.Root>
      </SensitiveFieldsProvider>
    );
  };

  return render(<Harness />, { wrapper: Wrapper });
};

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

  it("does not interrupt typing while verdicts for new keys are pending", async () => {
    const received: Array<string> = [];

    renderEditor('{"host": "db.example.com"}', (value) => received.push(value));

    await waitFor(() => expect(editor().readOnly).toBe(false));

    // Renaming a key makes every intermediate name an unknown key; the editor must neither blank
    // out nor go read-only while the backend verdicts are pending.
    fireEvent.change(editor(), { target: { value: '{"hosr": "db.example.com"}' } });

    expect(received).toEqual(['{"hosr": "db.example.com"}']);
    expect(editor()).toHaveValue('{"hosr": "db.example.com"}');
    expect(editor().readOnly).toBe(false);
  });

  it("masks a newly typed secret once editing stops", async () => {
    const received: Array<string> = [];

    renderEditor("{}", (value) => received.push(value));

    await waitFor(() => expect(editor().readOnly).toBe(false));

    // While the value is being typed the editor shows exactly what was typed...
    fireEvent.change(editor(), { target: { value: '{\n  "api_token": "s3cret"\n}' } });

    expect(editor()).toHaveValue('{\n  "api_token": "s3cret"\n}');
    expect(editor().readOnly).toBe(false);

    // ...and the mask takes over when the field is left, so the value does not linger on screen.
    fireEvent.blur(editor());

    await waitFor(() => expect(editor().value).not.toContain("s3cret"));
    expect(editor().readOnly).toBe(true);
    // The form still holds the real document, not the mask.
    expect(received.at(-1)).toBe('{\n  "api_token": "s3cret"\n}');
  });

  it("does not lock the editor for an empty sensitive value", async () => {
    renderEditor('{\n  "api_token": ""\n}');

    // An empty value has nothing to hide, so typing can continue without a reveal.
    await waitFor(() => expect(editor().readOnly).toBe(false));
    expect(editor()).toHaveValue('{\n  "api_token": ""\n}');
    expect(screen.queryByRole("button", { name: /reveal/iu })).not.toBeInTheDocument();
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

  it("masks a sensitive key whose value is an object", async () => {
    // A Google connection can hold its key file as a JSON object under keyfile_dict.
    const extra = JSON.stringify(
      {
        host: "db.example.com",
        keyfile_dict: {
          client_email: "svc@example.iam.gserviceaccount.com",
          private_key: "-----BEGIN PRIVATE KEY-----",
        },
      },
      undefined,
      2,
    );

    renderEditor(extra);

    await waitFor(() => expect(editor().value).toContain("***"));

    const shown = editor();

    expect(shown.value).not.toContain("client_email");
    expect(shown.value).not.toContain("BEGIN PRIVATE KEY");
    expect(shown.value).toContain("db.example.com");
    // The masked object is not editable, otherwise saving it would store the mask itself.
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

  it("leaves a document that is not valid JSON yet editable", () => {
    // While the JSON is mid-edit its keys cannot be read, so there is nothing to inspect for
    // secrets yet and the editor must not blank out what the user is typing.
    renderEditor('{"api_token":"s3cr');

    expect(editor()).toHaveValue('{"api_token":"s3cr');
    expect(editor().readOnly).toBe(false);
    expect(screen.queryByRole("button", { name: /reveal/iu })).not.toBeInTheDocument();
  });
});
