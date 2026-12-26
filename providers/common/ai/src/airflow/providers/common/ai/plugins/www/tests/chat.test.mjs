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

import assert from "node:assert/strict";
import { after, afterEach, mock, test } from "node:test";
import { Window } from "happy-dom";
import { createServer } from "vite";

const server = await createServer({ server: { middlewareMode: true, ws: false } });
after(() => server.close());

const setupWin = new Window({ url: "http://localhost/" });
globalThis.window = setupWin;
globalThis.document = setupWin.document;
globalThis.location = setupWin.location;
globalThis.Event = setupWin.Event;
globalThis.InputEvent = setupWin.InputEvent;
globalThis.KeyboardEvent = setupWin.KeyboardEvent;
globalThis.MouseEvent = setupWin.MouseEvent;
globalThis.HTMLElement = setupWin.HTMLElement;
globalThis.HTMLTextAreaElement = setupWin.HTMLTextAreaElement;
globalThis.requestAnimationFrame = setupWin.requestAnimationFrame.bind(setupWin);
globalThis.cancelAnimationFrame = setupWin.cancelAnimationFrame.bind(setupWin);
globalThis.IS_REACT_ACT_ENVIRONMENT = true;

const { act, createElement, useEffect, useState } = await import("react");
const { createRoot } = await import("react-dom/client");
const { default: Plugin } = await server.ssrLoadModule("src/main.tsx");
const { useSession } = await server.ssrLoadModule("src/hooks/useSession.ts");
const { toaster } = await server.ssrLoadModule("src/toaster.tsx");

await setupWin.happyDOM.close();

const taskProps = { dagId: "dag", runId: "run", taskId: "review", mapIndex: "-1" };

function baseSession(overrides = {}) {
  return {
    dag_id: "dag",
    run_id: "run",
    task_id: "review",
    map_index: -1,
    status: "pending_review",
    iteration: 1,
    max_iterations: 3,
    current_output: "Initial draft",
    task_completed: false,
    conversation: [{ role: "assistant", content: "Initial draft", iteration: 1 }],
    ...overrides,
  };
}

afterEach(() => mock.restoreAll());

async function mountChat(t, Component = Plugin) {
  const win = new Window({ url: "http://localhost/" });
  globalThis.window = win;
  globalThis.document = win.document;
  globalThis.location = win.location;
  globalThis.Event = win.Event;
  globalThis.InputEvent = win.InputEvent;
  globalThis.KeyboardEvent = win.KeyboardEvent;
  globalThis.MouseEvent = win.MouseEvent;
  globalThis.HTMLElement = win.HTMLElement;
  globalThis.HTMLTextAreaElement = win.HTMLTextAreaElement;
  globalThis.requestAnimationFrame = win.requestAnimationFrame.bind(win);
  globalThis.cancelAnimationFrame = win.cancelAnimationFrame.bind(win);
  globalThis.IS_REACT_ACT_ENVIRONMENT = true;

  const toasts = [];
  mock.method(toaster, "create", (opts) => {
    toasts.push({ title: opts.title, type: opts.type });
  });

  const container = document.body.appendChild(document.createElement("div"));
  const root = createRoot(container);
  const unmount = () => act(async () => root.unmount());
  t.after(async () => {
    await unmount();
    await win.happyDOM.close();
  });

  await act(async () => {
    root.render(createElement(Component, taskProps));
  });
  await act(async () => {
    await Promise.resolve();
  });

  return {
    unmount,
    toasts,
    text: () => container.textContent ?? "",
    textarea: () => container.querySelector("textarea"),
    typeFeedback: async (value) => {
      const ta = container.querySelector("textarea");
      await act(async () => {
        const setter = Object.getOwnPropertyDescriptor(win.HTMLTextAreaElement.prototype, "value").set;
        setter.call(ta, value);
        ta.dispatchEvent(new win.Event("input", { bubbles: true }));
      });
    },
    click: async (label) => {
      const btn = [...container.querySelectorAll("button")].find((b) => b.textContent?.trim() === label);
      assert.ok(btn, `Expected button "${label}" to exist`);
      await act(async () => {
        btn.click();
      });
      await act(async () => {
        await Promise.resolve();
      });
    },
  };
}

test("failed feedback request preserves draft text, rolls back status, and shows error toast", async (t) => {
  mock.method(globalThis, "fetch", async (input) => {
    if (String(input).includes("/sessions/feedback")) {
      return new Response(JSON.stringify({ detail: "Session already resolved" }), {
        status: 409,
        statusText: "Conflict",
      });
    }
    return new Response(JSON.stringify(baseSession()), { status: 200 });
  });

  const chat = await mountChat(t);
  await chat.typeFeedback("Keep my unsent feedback");
  await chat.click("Send");

  assert.equal(chat.textarea()?.value, "Keep my unsent feedback");
  assert.deepEqual(chat.toasts, [{ title: "Session already resolved", type: "error" }]);
  assert.match(chat.text(), /Session already resolved/);
  assert.match(chat.text(), /Pending Review/);
});

for (const [actionLabel, endpoint, successTitle, errorDetail] of [
  ["Approve", "/sessions/approve", "Approved", "Approval failed"],
  ["Reject", "/sessions/reject", "Rejected", "Rejection failed"],
]) {
  test(`failed ${actionLabel.toLowerCase()} request shows error toast instead of ${successTitle}`, async (t) => {
    mock.method(globalThis, "fetch", async (input) => {
      if (String(input).includes(endpoint)) {
        return new Response(JSON.stringify({ detail: errorDetail }), {
          status: 500,
          statusText: "Internal Server Error",
        });
      }
      return new Response(JSON.stringify(baseSession()), { status: 200 });
    });

    const chat = await mountChat(t);
    await chat.click(actionLabel);
    await chat.click("Yes");

    assert.deepEqual(chat.toasts, [{ title: errorDetail, type: "error" }]);
    assert.equal(
      chat.toasts.some((toast) => toast.title === successTitle),
      false,
    );
    assert.match(chat.text(), new RegExp(errorDetail));
  });
}

test("successful feedback and retry after failure clear prior errors", async (t) => {
  let feedbackCalls = 0;
  mock.method(globalThis, "fetch", async (input) => {
    if (String(input).includes("/sessions/feedback")) {
      feedbackCalls += 1;
      if (feedbackCalls === 1) {
        return new Response(JSON.stringify({ detail: "Temporary error" }), {
          status: 500,
          statusText: "Internal Server Error",
        });
      }
      return new Response(
        JSON.stringify(
          baseSession({
            status: "changes_requested",
            conversation: [
              { role: "assistant", content: "Initial draft", iteration: 1 },
              { role: "human", content: "Please shorten summary", iteration: 1 },
            ],
          }),
        ),
        { status: 200 },
      );
    }
    return new Response(JSON.stringify(baseSession()), { status: 200 });
  });

  const chat = await mountChat(t);
  await chat.typeFeedback("Please shorten summary");
  await chat.click("Send");

  assert.equal(chat.textarea()?.value, "Please shorten summary");
  assert.match(chat.text(), /Temporary error/);

  await chat.click("Send");

  assert.equal(chat.textarea()?.value, "");
  assert.deepEqual(chat.toasts, [
    { title: "Temporary error", type: "error" },
    { title: "Feedback sent", type: "success" },
  ]);
  assert.doesNotMatch(chat.text(), /Temporary error/);
  assert.match(chat.text(), /Please shorten summary/);
});

for (const [actionLabel, endpoint, status, outcomeText, toastTitle] of [
  ["Approve", "/sessions/approve", "approved", "Output Approved", "Approved"],
  ["Reject", "/sessions/reject", "rejected", "Output Rejected", "Rejected"],
]) {
  test(`successful ${actionLabel.toLowerCase()} retry clears prior error and displays terminal state`, async (t) => {
    let actionCalls = 0;
    mock.method(globalThis, "fetch", async (input) => {
      if (String(input).includes(endpoint)) {
        actionCalls += 1;
        if (actionCalls === 1) {
          return new Response(JSON.stringify({ detail: "Transient failure" }), {
            status: 500,
            statusText: "Internal Server Error",
          });
        }
        return new Response(JSON.stringify(baseSession({ status })), { status: 200 });
      }
      return new Response(JSON.stringify(baseSession()), { status: 200 });
    });

    const chat = await mountChat(t);
    await chat.click(actionLabel);
    await chat.click("Yes");

    assert.match(chat.text(), /Transient failure/);

    await chat.click(actionLabel);
    await chat.click("Yes");

    assert.deepEqual(chat.toasts, [
      { title: "Transient failure", type: "error" },
      { title: toastTitle, type: "success" },
    ]);
    assert.doesNotMatch(chat.text(), /Transient failure/);
    assert.match(chat.text(), new RegExp(outcomeText));
  });
}

test("successful feedback supersedes an in-flight poll and keeps polling", async (t) => {
  t.mock.timers.enable({ apis: ["setInterval"] });
  const stalePoll = Promise.withResolvers();
  let reads = 0;
  mock.method(globalThis, "fetch", async (input) => {
    if (String(input).includes("/sessions/feedback")) {
      return new Response(
        JSON.stringify(
          baseSession({
            status: "changes_requested",
            conversation: [
              { role: "assistant", content: "Initial draft", iteration: 1 },
              { role: "human", content: "Add unit tests", iteration: 1 },
            ],
          }),
        ),
        { status: 200 },
      );
    }
    reads += 1;
    if (reads === 2) return stalePoll.promise;
    return Response.json(baseSession({ iteration: reads === 1 ? 1 : 2 }));
  });

  const chat = await mountChat(t);
  await act(async () => t.mock.timers.tick(3000));
  assert.equal(reads, 2);
  await chat.typeFeedback("Add unit tests");
  await chat.click("Send");

  await act(async () => stalePoll.resolve(Response.json(baseSession())));
  assert.equal(chat.textarea()?.value, "");
  assert.deepEqual(chat.toasts, [{ title: "Feedback sent", type: "success" }]);
  assert.match(chat.text(), /Regenerating\.\.\./);
  assert.match(chat.text(), /Add unit tests/);

  await act(async () => t.mock.timers.tick(3000));
  assert.equal(reads, 3);
  assert.match(chat.text(), /Pending Review/);
  assert.match(chat.text(), /Iteration: 2\/3/);
});

test("network rejection preserves draft and shows fallback error notification", async (t) => {
  mock.method(globalThis, "fetch", async (input) => {
    if (String(input).includes("/sessions/feedback")) {
      throw "offline";
    }
    return new Response(JSON.stringify(baseSession()), { status: 200 });
  });

  const chat = await mountChat(t);
  await chat.typeFeedback("Retry when online");
  await chat.click("Send");

  assert.equal(chat.textarea()?.value, "Retry when online");
  assert.deepEqual(chat.toasts, [{ title: "Error", type: "error" }]);
  assert.match(chat.text(), /offline/);
});

test("failed feedback restores the session when React has a queued render", async (t) => {
  const initial = baseSession();
  mock.method(globalThis, "fetch", async (input) => {
    if (String(input).includes("/sessions/feedback")) throw new Error("offline");
    return Response.json(initial);
  });

  let send;
  function Review() {
    const [submitting, setSubmitting] = useState(false);
    const { session, sendFeedback } = useSession("dag", "run", "review", -1);
    useEffect(() => {
      send = () => {
        setSubmitting(true);
        return sendFeedback("Keep my unsent feedback");
      };
    }, [sendFeedback]);
    return createElement("div", { "data-submitting": submitting }, JSON.stringify(session));
  }

  const chat = await mountChat(t, Review);
  assert.deepEqual(JSON.parse(chat.text()), initial);
  // Let the request fail before React flushes the queued state updates.
  await act(async () => {
    await send().catch(() => {});
  });
  assert.deepEqual(JSON.parse(chat.text()), initial);
});

test("approval survives a stale poll response and stops polling", async (t) => {
  t.mock.timers.enable({ apis: ["setInterval"] });
  const stalePoll = Promise.withResolvers();
  let reads = 0;
  mock.method(globalThis, "fetch", async (input) => {
    if (String(input).includes("/sessions/approve")) {
      return Response.json(baseSession({ status: "approved" }));
    }
    reads += 1;
    return reads === 1 ? Response.json(baseSession()) : stalePoll.promise;
  });

  const chat = await mountChat(t);
  await act(async () => t.mock.timers.tick(3000));
  assert.equal(reads, 2);
  await chat.click("Approve");
  await chat.click("Yes");
  assert.match(chat.text(), /Output Approved/);

  await act(async () => stalePoll.resolve(Response.json(baseSession())));
  assert.match(chat.text(), /Output Approved/);
  await act(async () => t.mock.timers.tick(3000));
  assert.equal(reads, 2);
});

for (const [outcome, feedbackResponse] of [
  ["failed", { detail: "Already approved" }],
  ["successful", baseSession({ status: "changes_requested" })],
]) {
  test(`${outcome} feedback preserves a terminal state received while sending`, async (t) => {
    t.mock.timers.enable({ apis: ["setInterval"] });
    const feedback = Promise.withResolvers();
    let reads = 0;
    mock.method(globalThis, "fetch", async (input) => {
      if (String(input).includes("/sessions/feedback")) return feedback.promise;
      reads += 1;
      return Response.json(baseSession(reads === 1 ? {} : { status: "approved" }));
    });

    const chat = await mountChat(t);
    await chat.typeFeedback("Keep this draft");
    await chat.click("Send");
    assert.match(chat.text(), /Regenerating/);
    assert.match(chat.text(), /Keep this draft/);
    await act(async () => t.mock.timers.tick(3000));
    assert.match(chat.text(), /Output Approved/);

    const status = outcome === "failed" ? 409 : 200;
    await act(async () => feedback.resolve(Response.json(feedbackResponse, { status })));
    assert.match(chat.text(), /Output Approved/);
    assert.doesNotMatch(chat.text(), /Keep this draft/);
    await act(async () => t.mock.timers.tick(3000));
    assert.equal(reads, 2);
  });
}

test("polls never overlap, recover from a read error, and stop when the task ends", async (t) => {
  t.mock.timers.enable({ apis: ["setInterval"] });
  const pending = Promise.withResolvers();
  let reads = 0;
  mock.method(globalThis, "fetch", async () => {
    reads += 1;
    if (reads === 2) return pending.promise;
    if (reads === 4) {
      return Response.json({ detail: { message: "Task ended", task_active: false } }, { status: 404 });
    }
    return Response.json(baseSession());
  });

  const chat = await mountChat(t);
  await act(async () => t.mock.timers.tick(6000));
  assert.equal(reads, 2);
  await act(async () => pending.reject(new Error("Read failed")));
  assert.match(chat.text(), /Read failed/);

  await act(async () => t.mock.timers.tick(3000));
  assert.equal(reads, 3);
  assert.doesNotMatch(chat.text(), /Read failed/);

  await act(async () => t.mock.timers.tick(3000));
  assert.match(chat.text(), /Task ended/);
  await act(async () => t.mock.timers.tick(3000));
  assert.equal(reads, 4);
});

test("a delayed feedback response preserves a newer review round", async (t) => {
  t.mock.timers.enable({ apis: ["setInterval"] });
  const feedback = Promise.withResolvers();
  let reads = 0;
  mock.method(globalThis, "fetch", async (input) => {
    if (String(input).includes("/sessions/feedback")) return feedback.promise;
    return Response.json(baseSession({ iteration: ++reads }));
  });

  const chat = await mountChat(t);
  await chat.typeFeedback("Revise the draft");
  await chat.click("Send");
  await act(async () => t.mock.timers.tick(3000));
  assert.match(chat.text(), /Iteration: 2\/3/);

  await act(async () => feedback.resolve(Response.json(baseSession({ status: "changes_requested" }))));
  assert.match(chat.text(), /Iteration: 2\/3/);
  assert.match(chat.text(), /Pending Review/);
});

test("unmount cancels the in-flight read and stops polling", async (t) => {
  t.mock.timers.enable({ apis: ["setInterval"] });
  const pending = Promise.withResolvers();
  const fetch = mock.method(globalThis, "fetch", async () => pending.promise);

  const chat = await mountChat(t);
  const [, options] = fetch.mock.calls[0].arguments;
  assert.equal(options?.signal?.aborted, false);
  await chat.unmount();
  assert.equal(options.signal.aborted, true);
  await act(async () => pending.reject(new Error("Canceled")));
  await act(async () => t.mock.timers.tick(3000));
  assert.equal(fetch.mock.callCount(), 1);
});
