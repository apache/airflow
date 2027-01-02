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

// A task's `execution_timeout`, enforced inside the runtime so the task can stop
// at the timeout and fail with it. The supervisor keeps its own deadline for a
// process that cannot stop itself, such as one stuck in a synchronous loop.

import { TaskTimeoutError, type TaskTiming } from "../sdk/task.js";

// setTimeout fires at once for a delay past this (about 24.8 days), so a longer
// timeout re-arms the timer in steps of at most this.
const MAX_TIMER_MS = 2 ** 31 - 1;

const TIMED_OUT = Symbol("timed out");

// How long a timed-out task gets to clean up when the supervisor has no deadline to send SIGTERM.
const UNARMED_CLEANUP_MS = 30_000;

// How long after Airflow's SIGTERM a task stopped before its timeout has to end by itself. Below the
// runtime's ABORT_GRACE_PERIOD_MS, at which the process exits without reporting an outcome.
const STOPPED_CLEANUP_MS = 25_000;

/** Runs one task's work under its `execution_timeout`, or under none. */
export interface ExecutionTimeout extends TaskTiming {
  /** What the task's signal is: aborted when Airflow stops the task or its timeout passes. */
  readonly signal: AbortSignal;
  /**
   * Start the task's work and wait for it; the timeout counts from here.
   *
   * At the timeout {@link signal} is aborted with a {@link TaskTimeoutError}, so a
   * task passing it to its work stops there. The task then has until the
   * supervisor's SIGTERM, which comes `killed_task_cleanup_time` after the timeout,
   * to finish; what it returns or throws by then is ignored, so a task that times
   * out never succeeds. The runtime still lets a `FailTaskError` thrown by then
   * fail the task. At the SIGTERM the timeout is reported, and the runtime
   * then ends the process. A stop before the timeout leaves the timeout running,
   * as in Python; the timeout then waits for the work's outcome, but reports itself
   * before the runtime's exit after that stop. A task that calls
   * {@link TaskTiming.stopTiming} is no longer timed: it ends with what its work
   * returns or throws. A timeout that passes while synchronous work blocks the
   * event loop still counts once the work yields, as Python's alarm interrupts it.
   */
  run<T>(start: () => Promise<T>): Promise<T>;
}

/**
 * The timeout of the task with this run context. Unset and `0` both mean none.
 *
 * `stop` is the runtime's signal, which the supervisor's SIGTERM aborts.
 * `tellSupervisor` starts the supervisor's deadline together with this one, so
 * its SIGTERM comes exactly `killed_task_cleanup_time` after the timeout, the
 * cleanup time a Python task gets. It resolves `false` when the supervisor did
 * not take the timeout.
 */
export function createExecutionTimeout(
  tiContext: { execution_timeout?: number | null },
  stop: AbortSignal,
  tellSupervisor: (seconds: number) => Promise<boolean>,
): ExecutionTimeout {
  const seconds = tiContext.execution_timeout;
  return seconds ? new EnforcedTimeout(seconds, stop, tellSupervisor) : new NoTimeout(stop);
}

class NoTimeout implements ExecutionTimeout {
  readonly timedOut = false;

  constructor(readonly signal: AbortSignal) {}

  stopTiming(): void {}

  resumeTiming(): void {}

  run<T>(start: () => Promise<T>): Promise<T> {
    return start();
  }
}

class EnforcedTimeout implements ExecutionTimeout {
  readonly signal: AbortSignal;
  private readonly controller = new AbortController();

  constructor(
    private readonly seconds: number,
    private readonly stop: AbortSignal,
    private readonly tellSupervisor: (seconds: number) => Promise<boolean>,
  ) {
    this.signal = AbortSignal.any([stop, this.controller.signal]);
    stop.addEventListener("abort", () => (this.stoppedAt = performance.now()), { once: true });
  }

  get timedOut(): boolean {
    this.expireIfDue();
    return this.controller.signal.aborted;
  }

  // Cleared when the task stops being timed, so the timeout never fires after that.
  private timer: ReturnType<typeof setTimeout> | undefined;
  // Work can stop being timed before the timer is armed, while `start` still runs.
  private untimed = false;
  // What the timer does at the timeout, while the work is raced against it.
  private timeUp: (() => void) | undefined;
  // When the timeout passes and when Airflow stopped the task, on the `performance` clock.
  private deadline = Infinity;
  private stoppedAt: number | undefined;

  stopTiming(): void {
    if (this.timedOut) throw this.controller.signal.reason;
    this.untimed = true;
    clearTimeout(this.timer);
  }

  resumeTiming(): void {
    this.untimed = false;
    // Before the race starts there is no timer yet: `raceTimer` arms it.
    if (this.timeUp !== undefined) this.arm(Math.ceil(this.deadline - performance.now()));
  }

  async run<T>(start: () => Promise<T>): Promise<T> {
    if (this.seconds < 0) throw new TaskTimeoutError(this.seconds);
    // Last thing before the work starts, so both deadlines count from the same moment.
    const supervisorArmed = await this.tellSupervisor(this.seconds);
    this.deadline = performance.now() + this.seconds * 1000;
    const running = start();

    // Work that ended in time stops the timing, so nothing after it, such as its pushes or its
    // retry policy, can still expire the timeout. Work that blocked the event loop past the deadline
    // ended after it, even when no timer could fire.
    let first: T | typeof TIMED_OUT;
    try {
      first = await this.raceTimer(running);
    } catch (err) {
      if (this.timedOut) throw this.controller.signal.reason as TaskTimeoutError;
      this.untimed = true;
      throw err;
    }
    if (first !== TIMED_OUT) {
      if (this.timedOut) throw this.controller.signal.reason as TaskTimeoutError;
      this.untimed = true;
      return first;
    }

    // After a stop that came before the timeout, the task's own outcome, such as a FailTaskError,
    // can still be seen. The wait for it ends before the runtime's exit after that SIGTERM, so the
    // timeout is still reported. A stop at or after the deadline, which a blocked event loop can
    // let in before the timer fires, is the SIGTERM that follows the timeout.
    const stoppedAt = this.stoppedAt;
    if (stoppedAt === undefined || stoppedAt >= this.deadline) {
      await this.finishedOrStopped(running, supervisorArmed ? null : UNARMED_CLEANUP_MS, false);
    } else {
      const leftMs = stoppedAt + STOPPED_CLEANUP_MS - performance.now();
      await this.finishedOrStopped(running, Math.max(leftMs, 0), true);
    }
    throw this.controller.signal.reason as TaskTimeoutError;
  }

  private async raceTimer<T>(running: Promise<T>): Promise<T | typeof TIMED_OUT> {
    const timedOut = new Promise<typeof TIMED_OUT>((resolve) => {
      this.timeUp = () => {
        // Settles the race before the abort lets the work return. Aborted here rather than
        // once the race settles, so the signal shows the timeout to work that checks it.
        resolve(TIMED_OUT);
        this.controller.abort(new TaskTimeoutError(this.seconds));
      };
    });
    // What is left of the deadline: work that blocked the event loop in `start` used some of it.
    if (!this.untimed) this.arm(Math.ceil(this.deadline - performance.now()));
    try {
      return await Promise.race([running, timedOut]);
    } finally {
      clearTimeout(this.timer);
      this.timeUp = undefined;
    }
  }

  // Synchronous work can block the event loop past the deadline, so that no timer fires at it; every
  // check of the timeout also reads the clock, as Python's alarm interrupts such work.
  private expireIfDue(): void {
    if (this.untimed || this.controller.signal.aborted) return;
    if (performance.now() < this.deadline) return;
    clearTimeout(this.timer);
    if (this.timeUp === undefined) this.controller.abort(new TaskTimeoutError(this.seconds));
    else this.timeUp();
  }

  private arm(leftMs: number): void {
    clearTimeout(this.timer);
    if (leftMs <= 0) {
      this.timeUp?.();
      return;
    }
    this.timer =
      leftMs > MAX_TIMER_MS
        ? setTimeout(() => this.arm(leftMs - MAX_TIMER_MS), MAX_TIMER_MS)
        : setTimeout(() => this.timeUp?.(), leftMs);
  }

  /**
   * Wait until the task finishes or the supervisor's SIGTERM arrives, or for at
   * most `capMs` when the supervisor has no deadline. With `waitPastStop`, a
   * SIGTERM does not end the wait.
   */
  private finishedOrStopped(
    running: Promise<unknown>,
    capMs: number | null,
    waitPastStop: boolean,
  ): Promise<void> {
    return new Promise((resolve) => {
      let cap: ReturnType<typeof setTimeout> | undefined;
      const done = () => {
        clearTimeout(cap);
        this.stop.removeEventListener("abort", done);
        resolve();
      };
      if (capMs !== null) cap = setTimeout(done, capMs);
      if (!waitPastStop) {
        this.stop.addEventListener("abort", done);
        if (this.stop.aborted) done();
      }
      running.then(done, done);
    });
  }
}
