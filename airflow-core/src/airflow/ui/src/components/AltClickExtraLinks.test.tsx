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
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { BaseWrapper } from "src/utils/Wrapper";

import { AltClickExtraLinks } from "./AltClickExtraLinks";

const navigate = vi.fn();

vi.mock("react-router-dom", async () => {
  const actual = await vi.importActual("react-router-dom");

  return { ...actual, useNavigate: () => navigate };
});

const navigateTo = "/dags/example_dag/runs/example_run/tasks/example_task";

type RenderOptions = {
  readonly isFetched?: boolean;
  readonly onClick?: () => void;
  readonly onRequestLinks?: () => void;
};

const buildElement = (
  links: ReadonlyArray<{ readonly name: string; readonly url: string }>,
  { isFetched = true, onClick, onRequestLinks }: RenderOptions = {},
) => (
  <AltClickExtraLinks
    isFetched={isFetched}
    links={links}
    navigateTo={navigateTo}
    onRequestLinks={onRequestLinks}
    replace
  >
    <a data-testid="task" href={navigateTo} onClick={onClick}>
      task
    </a>
  </AltClickExtraLinks>
);

const renderLinks = (
  links: ReadonlyArray<{ readonly name: string; readonly url: string }>,
  options: RenderOptions = {},
) => render(buildElement(links, options), { wrapper: BaseWrapper });

describe("AltClickExtraLinks", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    vi.stubGlobal("open", vi.fn());
  });

  afterEach(() => {
    vi.unstubAllGlobals();
  });

  it("opens the only extra link in a new tab and keeps the click from navigating", () => {
    const onClick = vi.fn();

    renderLinks([{ name: "Triggered DAG", url: "https://example.com/run" }], { onClick });
    fireEvent.click(screen.getByTestId("task"), { altKey: true, button: 0 });

    expect(globalThis.open).toHaveBeenCalledWith("https://example.com/run", "_blank", "noopener");
    expect(onClick).not.toHaveBeenCalled();
    expect(navigate).not.toHaveBeenCalled();
  });

  it("shows a portalled, accessible menu when there are several extra links", async () => {
    const { container } = renderLinks([
      { name: "Triggered DAG", url: "https://example.com/run" },
      { name: "Logs", url: "https://example.com/logs" },
    ]);

    fireEvent.click(screen.getByTestId("task"), { altKey: true, button: 0, clientX: 12, clientY: 34 });

    const menu = await screen.findByRole("menu");

    expect(menu).toHaveAttribute("aria-label", "extraLinksMenu");
    expect(container.contains(menu)).toBe(false);
    expect(screen.getByRole("menuitem", { name: "Triggered DAG" })).toHaveAttribute(
      "href",
      "https://example.com/run",
    );
    expect(screen.getByRole("menuitem", { name: "Logs" })).toHaveAttribute(
      "href",
      "https://example.com/logs",
    );
    expect(globalThis.open).not.toHaveBeenCalled();
  });

  it("requests links and shows a loading menu before the query resolves", async () => {
    const onRequestLinks = vi.fn();

    renderLinks([], { isFetched: false, onRequestLinks });
    fireEvent.click(screen.getByTestId("task"), { altKey: true, button: 0, clientX: 12, clientY: 34 });

    expect(onRequestLinks).toHaveBeenCalledTimes(1);
    expect(await screen.findByRole("menu")).toBeInTheDocument();
    expect(screen.getByRole("menuitem")).toHaveAttribute("aria-disabled", "true");
    expect(screen.queryByText("noExtraLinks")).not.toBeInTheDocument();
    expect(navigate).not.toHaveBeenCalled();
    expect(globalThis.open).not.toHaveBeenCalled();
  });

  it("shows a message when the fetched links are empty", async () => {
    const onRequestLinks = vi.fn();
    const { rerender } = renderLinks([], { isFetched: false, onRequestLinks });

    fireEvent.click(screen.getByTestId("task"), { altKey: true, button: 0 });
    expect(await screen.findByRole("menu")).toBeInTheDocument();

    rerender(buildElement([], { isFetched: true, onRequestLinks }));

    expect(await screen.findByText("noExtraLinks")).toBeInTheDocument();
    expect(navigate).not.toHaveBeenCalled();
  });

  it("lets Chakra close the menu on Escape", async () => {
    renderLinks([
      { name: "Triggered DAG", url: "https://example.com/run" },
      { name: "Logs", url: "https://example.com/logs" },
    ]);
    const task = screen.getByTestId("task");

    fireEvent.click(task, { altKey: true, button: 0 });
    await screen.findByRole("menu");
    fireEvent.keyDown(document, { key: "Escape" });
    await waitFor(() => expect(screen.queryByRole("menu")).not.toBeInTheDocument());
  });

  it("navigates to the task instance when there are no extra links", () => {
    renderLinks([]);
    fireEvent.click(screen.getByTestId("task"), { altKey: true, button: 0 });

    expect(globalThis.open).not.toHaveBeenCalled();
    expect(navigate).toHaveBeenCalledWith(navigateTo, { replace: true });
  });

  it("leaves ordinary and non-left clicks alone", () => {
    const onClick = vi.fn();

    renderLinks([{ name: "Triggered DAG", url: "https://example.com/run" }], { onClick });
    fireEvent.click(screen.getByTestId("task"), { button: 0 });
    fireEvent.click(screen.getByTestId("task"), { altKey: true, button: 1 });

    expect(onClick).toHaveBeenCalledTimes(2);
    expect(globalThis.open).not.toHaveBeenCalled();
    expect(navigate).not.toHaveBeenCalled();
  });
});
