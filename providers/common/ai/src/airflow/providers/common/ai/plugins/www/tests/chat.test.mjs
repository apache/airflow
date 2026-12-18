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

const { act, createElement } = await import("react");
const { createRoot } = await import("react-dom/client");
const { default: Plugin } = await server.ssrLoadModule("src/main.tsx");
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

async function mountChat(t) {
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
  t.after(async () => {
    await act(async () => root.unmount());
    await win.happyDOM.close();
  });

  await act(async () => {
    root.render(createElement(Plugin, taskProps));
  });
  await act(async () => {
    await Promise.resolve();
  });

  return {
    toasts,
    text: () => container.textContent ?? "",
    textarea: () => container.querySelector("textarea"),
    button: (label) => [...container.querySelectorAll("button")].find((btn) => btn.textContent?.trim() === label),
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

test("normal first-try feedback clears input, shows success toast, and enters Regenerating state", async (t) => {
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
    return new Response(JSON.stringify(baseSession()), { status: 200 });
  });

  const chat = await mountChat(t);
  await chat.typeFeedback("Add unit tests");
  await chat.click("Send");

  assert.equal(chat.textarea()?.value, "");
  assert.deepEqual(chat.toasts, [{ title: "Feedback sent", type: "success" }]);
  assert.match(chat.text(), /Regenerating\.\.\./);
  assert.match(chat.text(), /Add unit tests/);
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
