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

import { afterEach, describe, expect, it, vi } from "vitest";
import { setTimeout as sleep } from "node:timers/promises";
import { createExecutionTimeout } from "../../src/coordinator/execution-timeout.js";
import { ABORT_GRACE_PERIOD_MS } from "../../src/coordinator/runtime.js";
import { TaskTimeoutError } from "../../src/sdk/task.js";

/** A task that waits on `signal` and settles the way `onAbort` says. */
function untilAborted<T>(signal: AbortSignal, onAbort: () => T): Promise<T> {
  return new Promise((resolve, reject) => {
    signal.addEventListener("abort", () => {
      try {
        resolve(onAbort());
      } catch (err) {
        reject(err as Error);
      }
    });
  });
}

function timeoutOf(
  seconds: number | null | undefined,
  stop: AbortSignal = new AbortController().signal,
  tellSupervisor: (seconds: number) => Promise<boolean> = async () => true,
) {
  return createExecutionTimeout({ execution_timeout: seconds }, stop, tellSupervisor);
}

describe("createExecutionTimeout", () => {
  afterEach(() => {
    vi.useRealTimers();
  });

  /** Keep the event loop busy for `ms`, as synchronous work does. */
  function blockFor(ms: number): void {
    const end = performance.now() + ms;
    while (performance.now() < end) {
      // Nothing yields, so no timer can fire meanwhile.
    }
  }

  it.each([
    ["returns", () => Promise.resolve("late value")],
    ["throws", () => Promise.reject(new Error("late error"))],
  ])(
    "times out work that blocks the event loop past the deadline and then %s",
    async (_label, end) => {
      const timeout = timeoutOf(0.05);

      await expect(
        timeout.run(() => {
          blockFor(100);
          return end();
        }),
      ).rejects.toBeInstanceOf(TaskTimeoutError);
      expect(timeout.signal.reason).toBeInstanceOf(TaskTimeoutError);
    },
  );

  it("aborts at the deadline, counting the time work blocked before its first await", async () => {
    const timeout = timeoutOf(0.1);
    let abortedBy60Ms: boolean | undefined;

    const outcome = timeout.run(async () => {
      blockFor(80);
      await sleep(60);
      abortedBy60Ms = timeout.signal.aborted;
    });

    await expect(outcome).rejects.toBeInstanceOf(TaskTimeoutError);
    expect(abortedBy60Ms).toBe(true);
  });

  it("reports a deadline that passed while the loop was blocked, before the timer fires", async () => {
    const timeout = timeoutOf(0.05);
    let seen: boolean | undefined;

    const outcome = timeout.run(async () => {
      await sleep(1);
      blockFor(100);
      seen = timeout.timedOut;
    });

    await expect(outcome).rejects.toBeInstanceOf(TaskTimeoutError);
    expect(seen).toBe(true);
  });

  it("refuses to stop timing once the deadline passed, even while the loop was blocked", async () => {
    const timeout = timeoutOf(0.05);

    await expect(
      timeout.run(async () => {
        const end = performance.now() + 100;
        while (performance.now() < end) {
          // Blocks the event loop past the deadline.
        }
        timeout.stopTiming();
        return "done";
      }),
    ).rejects.toBeInstanceOf(TaskTimeoutError);
  });

  it.each([undefined, null, 0])("runs the task under no timeout for %s", async (seconds) => {
    const airflowStop = new AbortController();
    const tellSupervisor = vi.fn(async () => true);
    const timeout = timeoutOf(seconds, airflowStop.signal, tellSupervisor);

    await expect(timeout.run(async () => 42)).resolves.toBe(42);
    expect(tellSupervisor).not.toHaveBeenCalled();
    expect(timeout.timedOut).toBe(false);
    airflowStop.abort();
    expect(timeout.signal.aborted).toBe(true);
    expect(timeout.timedOut).toBe(false);
  });

  it("tells the supervisor the timeout before starting the task", async () => {
    const calls: string[] = [];
    const timeout = timeoutOf(2.5, undefined, async (seconds) => {
      calls.push(`supervisor ${seconds}`);
      return true;
    });

    await timeout.run(async () => calls.push("task"));
    expect(calls).toEqual(["supervisor 2.5", "task"]);
  });

  it("fails a negative timeout without starting the task", async () => {
    const tellSupervisor = vi.fn(async () => true);
    const start = vi.fn(async () => {});
    const timeout = timeoutOf(-1, undefined, tellSupervisor);

    await expect(timeout.run(start)).rejects.toThrow(
      "Task not run: its execution timeout is negative (-1 seconds)",
    );
    expect(start).not.toHaveBeenCalled();
    expect(tellSupervisor).not.toHaveBeenCalled();
    expect(timeout.timedOut).toBe(false);
  });

  it("is not timed out when Airflow stops the task first", async () => {
    const airflowStop = new AbortController();
    const timeout = timeoutOf(5, airflowStop.signal);

    const outcome = timeout.run(() =>
      untilAborted(timeout.signal, () => {
        throw timeout.signal.reason as Error;
      }),
    );
    setTimeout(() => airflowStop.abort(new Error("Task aborted by SIGTERM")), 10);

    await expect(outcome).rejects.toThrow("Task aborted by SIGTERM");
    expect(timeout.timedOut).toBe(false);
  });

  it("returns what the task returns when it finishes in time", async () => {
    const timeout = timeoutOf(5);

    await expect(timeout.run(async () => 42)).resolves.toBe(42);
    expect(timeout.timedOut).toBe(false);
  });

  it("passes the task's own failure through", async () => {
    const timeout = timeoutOf(5);

    await expect(timeout.run(() => Promise.reject(new Error("boom")))).rejects.toThrow("boom");
    expect(timeout.timedOut).toBe(false);
  });

  it("aborts with TaskTimeoutError at the timeout and fails once the task has cleaned up", async () => {
    const timeout = timeoutOf(0.05);
    let cleanedUp = false;

    const outcome = timeout.run(() =>
      untilAborted(timeout.signal, () => {
        cleanedUp = true;
        throw timeout.signal.reason as Error;
      }),
    );

    await expect(outcome).rejects.toBeInstanceOf(TaskTimeoutError);
    await expect(outcome).rejects.toThrow("Task timed out after 0.05 seconds");
    expect(cleanedUp).toBe(true);
    expect(timeout.signal.reason).toBeInstanceOf(TaskTimeoutError);
    expect((timeout.signal.reason as TaskTimeoutError).timeoutSeconds).toBe(0.05);
  });

  it("fails with the timeout even when the task returns after being aborted", async () => {
    const timeout = timeoutOf(0.05);

    const outcome = timeout.run(() => untilAborted(timeout.signal, () => "done anyway"));

    await expect(outcome).rejects.toBeInstanceOf(TaskTimeoutError);
  });

  it("waits for a task that ignores the signal until Airflow's SIGTERM", async () => {
    const airflowStop = new AbortController();
    const timeout = timeoutOf(0.05, airflowStop.signal);
    let settled = false;

    const outcome = timeout.run(() => new Promise<never>(() => {}));
    void outcome.catch(() => (settled = true));
    await sleep(300);
    expect(timeout.signal.aborted).toBe(true);
    expect(settled).toBe(false);

    airflowStop.abort(new Error("Task aborted by SIGTERM"));
    await expect(outcome).rejects.toBeInstanceOf(TaskTimeoutError);
  });

  it("stops waiting for cleanup when Airflow stops the task", async () => {
    const airflowStop = new AbortController();
    const timeout = timeoutOf(0.05, airflowStop.signal);
    const started = Date.now();

    const outcome = timeout.run(() => sleep(10_000));
    setTimeout(() => airflowStop.abort(new Error("Task aborted by SIGTERM")), 100);

    await expect(outcome).rejects.toBeInstanceOf(TaskTimeoutError);
    expect(Date.now() - started).toBeLessThan(2000);
  });

  it("stops waiting for cleanup after 30 seconds when the supervisor did not take the timeout", async () => {
    vi.useFakeTimers();
    const timeout = timeoutOf(1, undefined, async () => false);

    const outcome = timeout.run(() => new Promise<never>(() => {}));
    const failed = expect(outcome).rejects.toBeInstanceOf(TaskTimeoutError);
    let settled = false;
    void outcome.catch(() => (settled = true));
    await vi.advanceTimersByTimeAsync(1000 + 30_000 - 1);
    expect(timeout.signal.aborted).toBe(true);
    expect(settled).toBe(false);
    await vi.advanceTimersByTimeAsync(1);
    await failed;
  });

  it("reports the timeout of a task stopped before it that never ends, before the runtime exits", async () => {
    vi.useFakeTimers();
    const airflowStop = new AbortController();
    const timeout = timeoutOf(10, airflowStop.signal);

    const outcome = timeout.run(() => new Promise<never>(() => {}));
    const failed = expect(outcome).rejects.toBeInstanceOf(TaskTimeoutError);
    let settled = false;
    void outcome.catch(() => (settled = true));
    await vi.advanceTimersByTimeAsync(5000);
    airflowStop.abort(new Error("Task aborted by SIGTERM"));
    await vi.advanceTimersByTimeAsync(5000);
    expect(timeout.timedOut).toBe(true);
    expect(settled).toBe(false);

    // The runtime exits ABORT_GRACE_PERIOD_MS after the stop, which came 5 s before the timeout.
    await vi.advanceTimersByTimeAsync(ABORT_GRACE_PERIOD_MS - 5000 - 1);
    expect(settled).toBe(true);
    await failed;
  });

  it("reports the timeout at once for a stop that arrives at the deadline before the timer fires", async () => {
    vi.useFakeTimers();
    const airflowStop = new AbortController();
    // Registered before the timeout's own timer, so at the deadline it runs first, as a SIGTERM
    // does that a blocked event loop lets in before the timer callback.
    setTimeout(() => airflowStop.abort(new Error("Task aborted by SIGTERM")), 1000);
    const timeout = timeoutOf(1, airflowStop.signal);

    const outcome = timeout.run(() => new Promise<never>(() => {}));
    const failed = expect(outcome).rejects.toBeInstanceOf(TaskTimeoutError);
    let settled = false;
    void outcome.catch(() => (settled = true));
    await vi.advanceTimersByTimeAsync(1000);
    expect(settled).toBe(true);
    await failed;
  });

  it("does not fire while the task is not timed, and fires at once when timed again past the timeout", async () => {
    vi.useFakeTimers();
    const timeout = timeoutOf(1);
    let resume = (): void => {};

    const outcome = timeout.run(async () => {
      timeout.stopTiming();
      await new Promise<void>((resolve) => (resume = resolve));
      timeout.resumeTiming();
      timeout.signal.throwIfAborted();
      return "polled";
    });
    const failed = expect(outcome).rejects.toBeInstanceOf(TaskTimeoutError);
    await vi.advanceTimersByTimeAsync(5000);
    expect(timeout.timedOut).toBe(false);

    resume();
    await failed;
  });

  it("counts the timeout of a task that is timed again from when the task started", async () => {
    vi.useFakeTimers();
    const timeout = timeoutOf(10);

    const outcome = timeout.run(async () => {
      timeout.stopTiming();
      await new Promise((resolve) => setTimeout(resolve, 4000));
      timeout.resumeTiming();
      await new Promise<never>(() => {});
    });
    void outcome.catch(() => {});
    await vi.advanceTimersByTimeAsync(9999);
    expect(timeout.timedOut).toBe(false);
    await vi.advanceTimersByTimeAsync(1);
    expect(timeout.timedOut).toBe(true);
  });

  it("enforces a timeout too long for one timer", async () => {
    vi.useFakeTimers();
    const timeoutMs = 30 * 24 * 3600 * 1000;
    const airflowStop = new AbortController();
    const timeout = timeoutOf(timeoutMs / 1000, airflowStop.signal);

    const outcome = timeout.run(() => new Promise<never>(() => {}));
    const failed = expect(outcome).rejects.toBeInstanceOf(TaskTimeoutError);
    await vi.advanceTimersByTimeAsync(timeoutMs - 1);
    expect(timeout.signal.aborted).toBe(false);
    await vi.advanceTimersByTimeAsync(1);
    expect(timeout.signal.aborted).toBe(true);
    airflowStop.abort(new Error("Task aborted by SIGTERM"));
    await failed;
  });
});
