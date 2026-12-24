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
import { useEffect, useRef } from "react";

import { fireEvent, render, screen } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";

import { JsonEditor } from "./JsonEditor";

vi.mock("src/components/MonacoEditor", () => ({
  // The factory cannot reference outer bindings, so the mock has to live inside it.
  // eslint-disable-next-line unicorn/consistent-function-scoping
  default: function MockMonacoEditor({
    onChange,
    value,
  }: {
    readonly onChange?: (value: string | undefined) => void;
    readonly value?: string;
  }) {
    // Monaco reports model content changes through a listener it registered earlier; a
    // document pushed through the value prop fires through that older registration, not
    // through the handler from the render that pushed it.
    const dispatch = useRef(onChange);
    const pushed = useRef(value);

    useEffect(() => {
      if (value !== pushed.current) {
        pushed.current = value;

        dispatch.current?.(value ?? "");
      }
    }, [value]);

    useEffect(() => {
      dispatch.current = onChange;
    });

    return (
      <textarea
        aria-label="JSON editor"
        onChange={(event) => dispatch.current?.(event.target.value)}
        value={value}
      />
    );
  },
}));

vi.mock("src/context/colorMode", () => ({
  useMonacoTheme: () => ({ beforeMount: vi.fn(), theme: "airflow-light" }),
}));

describe("JsonEditor", () => {
  it("passes the raw value through when prettify is off", () => {
    const onChange = vi.fn();

    render(<JsonEditor onChange={onChange} value="{}" />);

    fireEvent.change(screen.getByLabelText("JSON editor"), { target: { value: '{"key":1}' } });

    expect(onChange).toHaveBeenCalledWith('{"key":1}');
  });

  it("prettifies valid JSON and clears the error when prettify is on", () => {
    const onChange = vi.fn();
    const onError = vi.fn();

    render(<JsonEditor onChange={onChange} onError={onError} prettify value="{}" />);

    fireEvent.change(screen.getByLabelText("JSON editor"), { target: { value: '{"key":1}' } });

    expect(onError).toHaveBeenCalledWith(undefined);
    expect(onChange).toHaveBeenCalledWith(JSON.stringify({ key: 1 }, undefined, 2));
  });

  it("does not call onChange when the prettified JSON is unchanged", () => {
    const onChange = vi.fn();
    const formatted = JSON.stringify({ key: 1 }, undefined, 2);

    render(<JsonEditor onChange={onChange} prettify value={formatted} />);

    fireEvent.change(screen.getByLabelText("JSON editor"), { target: { value: '{"key": 1}' } });

    expect(onChange).not.toHaveBeenCalled();
  });

  it("does not report its own document pushes back through onChange", () => {
    const first = vi.fn();
    const second = vi.fn();

    const { rerender } = render(<JsonEditor editable={false} onChange={first} value="{}" />);

    // The library syncs a read-only editor with a plain setValue, whose change listener fires
    // back; forwarding that echo of our own push would write e.g. a masked preview into the form
    // as if the person had typed it.
    rerender(<JsonEditor editable={false} onChange={second} value='{"key":1}' />);

    expect(first).not.toHaveBeenCalled();
    expect(second).not.toHaveBeenCalled();
  });

  it("dispatches user edits through the latest onChange", () => {
    const first = vi.fn();
    const second = vi.fn();

    const { rerender } = render(<JsonEditor onChange={first} value="{}" />);

    rerender(<JsonEditor onChange={second} value="{}" />);

    fireEvent.change(screen.getByLabelText("JSON editor"), { target: { value: '{"key":1}' } });

    expect(second).toHaveBeenCalledWith('{"key":1}');
    expect(first).not.toHaveBeenCalled();
  });

  it("reports a parse error and skips onChange for invalid JSON when prettify is on", () => {
    const onChange = vi.fn();
    const onError = vi.fn();

    render(<JsonEditor onChange={onChange} onError={onError} prettify value="{}" />);

    fireEvent.change(screen.getByLabelText("JSON editor"), { target: { value: "{invalid" } });

    expect(onError).toHaveBeenCalledWith(expect.any(String));
    expect(onChange).not.toHaveBeenCalled();
  });
});
