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
import { ChakraProvider, defaultSystem } from "@chakra-ui/react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import "@testing-library/jest-dom/vitest";
import { render, screen, waitFor } from "@testing-library/react";
import { http, HttpResponse } from "msw";
import { createMemoryRouter, RouterProvider } from "react-router-dom";
import { afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";

import { TimezoneProvider } from "src/context/timezone";
import { server } from "src/mocks/server";

import { Logs } from "./Logs";

const logLines = [
  { event: "Trigger 3 starting", level: "info", timestamp: "2026-10-01T00:01:00Z" },
  {
    event: "ConnectionError: broker.example.com:9092 is unreachable",
    level: "error",
    timestamp: "2026-10-01T00:01:01Z",
  },
];

// No retries, so a 403 renders at once instead of after the default backoff.
const renderAt = (path: string) =>
  render(
    <ChakraProvider value={defaultSystem}>
      <QueryClientProvider client={new QueryClient({ defaultOptions: { queries: { retry: false } } })}>
        <TimezoneProvider>
          <RouterProvider
            router={createMemoryRouter([{ element: <Logs />, path: "/triggers/:triggerId/logs" }], {
              initialEntries: [path],
            })}
          />
        </TimezoneProvider>
      </QueryClientProvider>
    </ChakraProvider>,
  );

beforeAll(() => {
  // The log viewer is virtualized and renders no lines in a zero-sized container.
  Object.defineProperty(HTMLElement.prototype, "offsetHeight", { value: 20 });
  Object.defineProperty(HTMLElement.prototype, "clientHeight", { value: 20 });
  Object.defineProperty(HTMLElement.prototype, "offsetWidth", { value: 800 });
});

beforeEach(() => {
  server.use(http.get("/api/v2/triggers/:triggerId/logs", () => HttpResponse.json({ content: logLines })));
});

afterEach(() => {
  vi.useRealTimers();
});

// Tests render i18n keys: the msw handlers serve empty translation bundles.
describe("Trigger Logs tab", () => {
  it("renders a watcher's own log lines, with no owner log to link", async () => {
    renderAt("/triggers/3/logs");

    expect(await screen.findByText(/Trigger 3 starting/u)).toBeInTheDocument();
    expect(screen.getByText(/broker\.example\.com:9092 is unreachable/u)).toBeInTheDocument();
    expect(screen.queryByRole("link", { name: "logs.trigger.openOwnerLog" })).not.toBeInTheDocument();
  });

  it.each([
    { kind: "task", link: "/dags/deferring_dag/runs/manual_run/tasks/wait/logs", triggerId: 1 },
    { kind: "callback", link: "/dags/deadline_dag/runs/scheduled_run/callbacks", triggerId: 2 },
  ])("links a $kind trigger's lines to its owner's full log", async ({ link, triggerId }) => {
    renderAt(`/triggers/${triggerId}/logs`);

    expect(await screen.findByRole("link", { name: "logs.trigger.openOwnerLog" })).toHaveAttribute(
      "href",
      link,
    );
  });

  it("appends the lines logged since, asking with the last token every refresh", async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    const tokens: Array<string | null> = [];

    server.use(
      http.get("/api/v2/triggers/:triggerId/logs", ({ request }) => {
        const token = new URL(request.url).searchParams.get("token");

        tokens.push(token);

        return HttpResponse.json(
          token === null
            ? { content: logLines.slice(0, 1), continuation_token: "t1" }
            : { content: token === "t1" ? logLines.slice(1) : [], continuation_token: `${token}+` },
        );
      }),
    );
    renderAt("/triggers/3/logs");
    expect(await screen.findByText(/Trigger 3 starting/u)).toBeInTheDocument();

    // Every 3 s, with no new lines or with some.
    await vi.advanceTimersByTimeAsync(3500);
    expect(await screen.findByText(/broker\.example\.com:9092 is unreachable/u)).toBeInTheDocument();
    expect(screen.getByText(/Trigger 3 starting/u)).toBeInTheDocument();
    await vi.advanceTimersByTimeAsync(3000);
    expect(tokens).toEqual([null, "t1", "t1+"]);
  });

  it("reads the newest lines the page keeps when a token read stopped at the most one request reads", async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    const requests: Array<string> = [];

    server.use(
      http.get("/api/v2/triggers/:triggerId/logs", ({ request }) => {
        const { searchParams } = new URL(request.url);
        const token = searchParams.get("token");

        requests.push(token ?? `full read of ${searchParams.get("tail_lines") ?? "the default"}`);
        if (token === null) {
          return HttpResponse.json(
            searchParams.has("tail_lines")
              ? { content: logLines.slice(1), continuation_token: "t2" }
              : { content: logLines.slice(0, 1), continuation_token: "t1" },
          );
        }

        return HttpResponse.json(
          token === "t1"
            ? { content: [], continuation_token: "t1+", has_more: true }
            : { content: [], continuation_token: `${token}+`, has_more: false },
        );
      }),
    );
    renderAt("/triggers/3/logs");
    expect(await screen.findByText(/Trigger 3 starting/u)).toBeInTheDocument();

    // The page is replaced by the newest lines, which the new token follows from the next refresh.
    await vi.advanceTimersByTimeAsync(3500);
    expect(await screen.findByText(/broker\.example\.com:9092 is unreachable/u)).toBeInTheDocument();
    expect(screen.queryByText(/Trigger 3 starting/u)).not.toBeInTheDocument();
    expect(requests).toEqual(["full read of the default", "t1", "full read of 10000"]);
    await vi.advanceTimersByTimeAsync(3000);
    expect(requests).toEqual(["full read of the default", "t1", "full read of 10000", "t2"]);
  });

  it("appends the lines logged since before the notices of what could not be read", async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    const notice = "Could not read remote logs: 403 Forbidden";

    server.use(
      http.get("/api/v2/triggers/:triggerId/logs", ({ request }) =>
        HttpResponse.json(
          new URL(request.url).searchParams.get("token") === null
            ? {
                content: [
                  {
                    event: "::group::Log message source details",
                    sources: ["http://trig-a:8794/log/x", notice],
                  },
                  { event: "::endgroup::" },
                  logLines[0],
                  { event: notice },
                ],
                continuation_token: "t1",
              }
            : { content: logLines.slice(1), continuation_token: "t1" },
        ),
      ),
    );
    renderAt("/triggers/3/logs");
    expect(await screen.findByText(/Could not read remote logs/u)).toBeInTheDocument();

    await vi.advanceTimersByTimeAsync(3500);
    const appended = await screen.findByText(/broker\.example\.com:9092 is unreachable/u);

    expect(appended.compareDocumentPosition(screen.getByText(/Could not read remote logs/u))).toBe(
      Node.DOCUMENT_POSITION_FOLLOWING,
    );
    expect(screen.getByText(/Trigger 3 starting/u).compareDocumentPosition(appended)).toBe(
      Node.DOCUMENT_POSITION_FOLLOWING,
    );
  });

  it("reads everything again once a token gets none back", async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    const tokens: Array<string | null> = [];

    server.use(
      http.get("/api/v2/triggers/:triggerId/logs", ({ request }) => {
        const token = new URL(request.url).searchParams.get("token");

        tokens.push(token);
        if (token !== null) {
          return HttpResponse.json({ content: [], continuation_token: null });
        }

        return HttpResponse.json({
          content: tokens.length === 1 ? logLines.slice(0, 1) : logLines.slice(1),
          continuation_token: "t1",
        });
      }),
    );
    renderAt("/triggers/3/logs");
    expect(await screen.findByText(/Trigger 3 starting/u)).toBeInTheDocument();

    await vi.advanceTimersByTimeAsync(3500);
    expect(tokens).toEqual([null, "t1", null]);
    expect(await screen.findByText(/broker\.example\.com:9092 is unreachable/u)).toBeInTheDocument();
    expect(screen.queryByText(/Trigger 3 starting/u)).not.toBeInTheDocument();
  });

  it("refreshes as often with a token, even while no new line comes", async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    let requests = 0;

    server.use(
      http.get("/api/v2/triggers/:triggerId/logs", ({ request }) => {
        requests += 1;
        const token = new URL(request.url).searchParams.get("token");

        return HttpResponse.json({ content: token === null ? logLines : [], continuation_token: "t1" });
      }),
    );
    renderAt("/triggers/3/logs");
    await waitFor(() => expect(requests).toBe(1));

    await vi.advanceTimersByTimeAsync(3500);
    expect(requests).toBe(2);
    await vi.advanceTimersByTimeAsync(3000);
    expect(requests).toBe(3);
  });

  it("reads everything less often while those reads stay the same, and as often again once they change", async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    let requests = 0;

    server.use(
      http.get("/api/v2/triggers/:triggerId/logs", () => {
        requests += 1;

        return HttpResponse.json({
          content: requests < 3 ? logLines : logLines.slice(1),
          continuation_token: null,
        });
      }),
    );
    renderAt("/triggers/3/logs");
    await waitFor(() => expect(requests).toBe(1));

    // The configured 3 s, then 30 s after an unchanged response.
    await vi.advanceTimersByTimeAsync(3500);
    expect(requests).toBe(2);
    await vi.advanceTimersByTimeAsync(25_000);
    expect(requests).toBe(2);
    await vi.advanceTimersByTimeAsync(6000);
    expect(requests).toBe(3);
    // The third response changed: 3 s again.
    await vi.advanceTimersByTimeAsync(3500);
    expect(requests).toBe(4);
  });

  it("drops a token the API server rejects and reads everything again", async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    const tokens: Array<string | null> = [];

    server.use(
      http.get("/api/v2/triggers/:triggerId/logs", ({ request }) => {
        const token = new URL(request.url).searchParams.get("token");

        tokens.push(token);
        if (token === "t1") {
          return HttpResponse.json({ detail: "Bad Signature" }, { status: 400 });
        }

        return HttpResponse.json({
          content: token === null && tokens.length === 1 ? logLines.slice(0, 1) : logLines.slice(1),
          continuation_token: token === null && tokens.length > 1 ? "t2" : "t1",
        });
      }),
    );
    renderAt("/triggers/3/logs");
    expect(await screen.findByText(/Trigger 3 starting/u)).toBeInTheDocument();

    await vi.advanceTimersByTimeAsync(3500);
    expect(tokens).toEqual([null, "t1", null]);
    expect(await screen.findByText(/broker\.example\.com:9092 is unreachable/u)).toBeInTheDocument();
    expect(screen.queryByText(/Trigger 3 starting/u)).not.toBeInTheDocument();
    await vi.advanceTimersByTimeAsync(3000);
    expect(tokens).toEqual([null, "t1", null, "t2"]);
  });

  it("keeps refreshing through an outage, such as the API server restarting", async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    let requests = 0;

    server.use(
      http.get("/api/v2/triggers/:triggerId/logs", () => {
        requests += 1;
        if (requests === 2) {
          return HttpResponse.error();
        }
        if (requests === 3) {
          return HttpResponse.json({ detail: "Service Unavailable" }, { status: 503 });
        }

        return HttpResponse.json({ content: requests === 1 ? logLines.slice(0, 1) : logLines });
      }),
    );
    renderAt("/triggers/3/logs");
    expect(await screen.findByText(/Trigger 3 starting/u)).toBeInTheDocument();

    await vi.advanceTimersByTimeAsync(3500);
    expect(requests).toBe(2);
    await vi.advanceTimersByTimeAsync(3000);
    expect(requests).toBe(3);
    await vi.advanceTimersByTimeAsync(3000);
    expect(requests).toBe(4);
    expect(await screen.findByText(/broker\.example\.com:9092 is unreachable/u)).toBeInTheDocument();
  });

  it("stops refreshing once the trigger is gone (404)", async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    let requests = 0;

    server.use(
      http.get("/api/v2/triggers/:triggerId/logs", () => {
        requests += 1;

        return HttpResponse.json({ detail: "The trigger with ID `3` was not found" }, { status: 404 });
      }),
    );
    renderAt("/triggers/3/logs");
    await waitFor(() => expect(requests).toBe(1));

    await vi.advanceTimersByTimeAsync(40_000);
    expect(requests).toBe(1);
  });

  it("explains a 403", async () => {
    server.use(
      http.get("/api/v2/triggers/:triggerId/logs", () =>
        HttpResponse.json({ detail: "Reading a trigger's logs needs task log access" }, { status: 403 }),
      ),
    );

    renderAt("/triggers/3/logs");

    expect(await screen.findByText("logs.trigger.forbidden")).toBeInTheDocument();
  });
});
