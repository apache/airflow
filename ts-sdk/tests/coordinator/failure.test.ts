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

import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { fakeOf, untyped } from "../helpers/casts.js";
import {
  handleFailure,
  retrySettingsOf,
  type FailureHandler,
  type RetrySettings,
} from "../../src/coordinator/failure.js";
import type { CoordinatorClient } from "../../src/coordinator/client.js";
import type { LogChannel } from "../../src/coordinator/log-channel.js";
import type { StartupDetails } from "../../src/coordinator/protocol.js";
import { Dag } from "../../src/sdk/dag.js";
import {
  FailTaskError,
  RetryDecision,
  RetryPolicy,
  RetryRule,
  type RetryContext,
  type RetryPolicyFn,
} from "../../src/sdk/retry.js";
import type { TaskContext } from "../../src/sdk/task.js";

const NOW = new Date("2026-12-16T10:00:00.000Z");

class RateLimitError extends Error {}
class BusyError extends Error {}

interface HostOptions {
  readonly shouldRetry?: boolean;
  readonly maxTries?: number;
  readonly rescheduleCount?: number;
  readonly firstRescheduleStart?: string;
  readonly settings?: RetrySettings;
  readonly stopped?: boolean;
}

function makeHost(options: HostOptions = {}) {
  const logs = { info: vi.fn(), warning: vi.fn(), error: vi.fn() };
  const getTaskRescheduleStartDate = vi.fn(async (): Promise<Date | null> => null);
  const ctx = fakeOf<TaskContext>({
    taskId: "t",
    tryNumber: 2,
    signal: new AbortController().signal,
  });
  const details = fakeOf<StartupDetails>({
    ti: { id: "ti-1", task_id: "t", try_number: 2 },
    ti_context: {
      should_retry: options.shouldRetry ?? true,
      max_tries: options.maxTries ?? 3,
      task_reschedule_count: options.rescheduleCount ?? 0,
      ...(options.firstRescheduleStart !== undefined && {
        first_task_reschedule_start_date: options.firstRescheduleStart,
      }),
    },
  });
  const host: FailureHandler = {
    details,
    logs: untyped<LogChannel>(logs),
    ctx,
    client: fakeOf<CoordinatorClient>({ getTaskRescheduleStartDate }),
    ...(options.settings && { retrySettings: options.settings }),
    ...(options.stopped !== undefined && { stopped: () => options.stopped === true }),
  };
  return { host, logs, ctx, getTaskRescheduleStartDate };
}

beforeEach(() => {
  vi.useFakeTimers();
  vi.setSystemTime(NOW);
  // The retry defaults come from the environment: keep the host's out of the tests.
  vi.stubEnv("AIRFLOW__CORE__DEFAULT_TASK_RETRIES", undefined);
  vi.stubEnv("AIRFLOW__CORE__DEFAULT_TASK_RETRY_DELAY", undefined);
});

afterEach(() => {
  vi.useRealTimers();
  vi.unstubAllEnvs();
});

describe("handleFailure", () => {
  describe("a task with no policy", () => {
    it("retries when it has a retry left, with no reason", async () => {
      const { host } = makeHost();

      const outcome = await handleFailure(host, new Error("the error's own text"));

      expect(outcome).toEqual({ type: "RetryTask", end_date: NOW.toISOString() });
    });

    it("fails when it has no retry left", async () => {
      const { host } = makeHost({ shouldRetry: false });

      expect(await handleFailure(host, new Error("x"))).toEqual({
        type: "TaskState",
        state: "failed",
        end_date: NOW.toISOString(),
      });
    });
  });

  describe("a failure that skips the policy", () => {
    const policy = vi.fn(() => RetryDecision.retry({ delay: 9, reason: "asked" }));

    beforeEach(() => {
      policy.mockClear();
    });

    it("fails a FailTaskError at once, though a retry is left", async () => {
      const { host } = makeHost({ settings: { policy } });

      expect(await handleFailure(host, new FailTaskError("REGION is not set"))).toEqual({
        type: "TaskState",
        state: "failed",
        end_date: NOW.toISOString(),
      });
      expect(policy).not.toHaveBeenCalled();
    });

    it("fails a subclass of FailTaskError the same way", async () => {
      class QuotaExhausted extends FailTaskError {}
      const { host } = makeHost({ settings: { policy } });

      expect(await handleFailure(host, new QuotaExhausted())).toMatchObject({
        type: "TaskState",
        state: "failed",
      });
      expect(policy).not.toHaveBeenCalled();
    });

    it("fails without a retry or the policy when retry is false, and keeps a loop decision", async () => {
      const { host } = makeHost({ settings: { policy } });
      const loopDecision = { stop: false, reason: "never" };

      expect(await handleFailure(host, new Error("x"), { retry: false, loopDecision })).toEqual({
        type: "TaskState",
        state: "failed",
        end_date: NOW.toISOString(),
        loop_decision: loopDecision,
      });
      expect(policy).not.toHaveBeenCalled();
    });
  });

  describe("a task with a policy", () => {
    it("builds the message from the decision", async () => {
      const policy: RetryPolicyFn = () => RetryDecision.retry({ delay: 4, reason: "rate limited" });
      const { host, logs } = makeHost({ settings: { policy } });

      expect(await handleFailure(host, new RateLimitError("429"))).toEqual({
        type: "RetryTask",
        end_date: NOW.toISOString(),
        retry_delay_seconds: 4,
        retry_reason: "rate limited",
      });
      expect(logs.info).toHaveBeenCalledWith("Retry policy decision", {
        task_id: "t",
        action: "retry",
        reason: "rate limited",
      });
    });

    it("gives the policy the try, the retries and the task's context, and the thrown value", async () => {
      const seen: unknown[] = [];
      const policy: RetryPolicyFn = (error, ctx) => {
        seen.push(error, ctx);
        return RetryDecision.default();
      };
      const { host, ctx: taskContext } = makeHost({ settings: { policy }, maxTries: 5 });
      const thrown = { code: 429 };

      await handleFailure(host, thrown);

      const [error, ctx] = seen as [unknown, RetryContext];
      expect(error).toBe(thrown);
      expect(ctx).toMatchObject({ tryNumber: 2, maxTries: 5 });
      expect(ctx.ti).toBe(taskContext);
      expect(Object.isFrozen(ctx)).toBe(true);
    });

    it("sends no reason for a default decision, though it logs one", async () => {
      const policy = RetryPolicy.chain(
        RetryPolicy.rules(RetryRule.on(RateLimitError, RetryDecision.retry())),
      );
      const { host, logs } = makeHost({ settings: { policy } });

      const outcome = await handleFailure(host, new Error("x"));

      expect(outcome).toEqual({ type: "RetryTask", end_date: NOW.toISOString() });
      expect(logs.info).toHaveBeenCalledWith("Retry policy decision", {
        task_id: "t",
        action: "default",
        reason: "no policy decided (RetryRules: no decision)",
      });
    });

    it("fails a fail decision though a retry is left, with its reason", async () => {
      const policy = RetryPolicy.rules(RetryRule.on(RateLimitError, RetryDecision.fail("quota")));
      const { host } = makeHost({ settings: { policy } });

      expect(await handleFailure(host, new RateLimitError("x"))).toEqual({
        type: "TaskState",
        state: "failed",
        end_date: NOW.toISOString(),
        retry_reason: "quota",
      });
    });

    it("still asks it for a task that timed out, as Python asks it for AirflowTaskTimeout", async () => {
      const policy = vi.fn(() => RetryDecision.retry({ reason: "after the timeout" }));
      const { host } = makeHost({ settings: { policy }, stopped: false });

      expect(await handleFailure(host, new Error("timed out"))).toMatchObject({
        type: "RetryTask",
        retry_reason: "after the timeout",
      });
    });

    it("does not ask it for a task Airflow stopped, as Python does not", async () => {
      const policy = vi.fn(() => RetryDecision.fail("never asked"));
      const { host } = makeHost({ settings: { policy }, stopped: true });

      expect(await handleFailure(host, new Error("Task aborted by SIGTERM"))).toEqual({
        type: "RetryTask",
        end_date: NOW.toISOString(),
      });
      expect(policy).not.toHaveBeenCalled();
    });

    it("falls back to the standard logic for a policy that throws", async () => {
      const policy: RetryPolicyFn = () => {
        throw new Error("bug in the policy");
      };
      const { host, logs } = makeHost({ settings: { policy } });

      expect(await handleFailure(host, new Error("x"))).toEqual({
        type: "RetryTask",
        end_date: NOW.toISOString(),
      });
      expect(logs.error).toHaveBeenCalledWith("Retry policy raised", expect.anything());
    });

    it("falls back to the standard logic when the message cannot be built", async () => {
      // The task's own retry delay is so long that the reschedule date is past what a Date holds.
      const policy: RetryPolicyFn = () => RetryDecision.reschedule({ maxReschedules: 2 });
      const { host, logs } = makeHost({
        settings: { policy, retryDelay: 1e20 },
        shouldRetry: false,
      });

      expect(await handleFailure(host, new Error("x"))).toMatchObject({
        type: "TaskState",
        state: "failed",
      });
      expect(logs.error).toHaveBeenCalledWith(
        "Retry policy evaluation failed, so the standard retry logic applies",
        expect.objectContaining({ error: "Invalid time value" }),
      );
    });
  });

  describe("a reschedule decision", () => {
    const reschedule = (options: Parameters<typeof RetryDecision.reschedule>[0]): RetryPolicyFn => {
      return () => RetryDecision.reschedule(options);
    };

    it("runs the task again at now plus the delay, using no retry", async () => {
      const { host } = makeHost({
        settings: { policy: reschedule({ delay: 3, maxReschedules: 5 }) },
        shouldRetry: false,
      });

      expect(await handleFailure(host, new BusyError("no capacity"))).toEqual({
        type: "RescheduleTask",
        state: "up_for_reschedule",
        reschedule_date: new Date(NOW.getTime() + 3000).toISOString(),
        end_date: NOW.toISOString(),
      });
    });

    it("takes the delay from the task's retryDelay before [core] default_task_retry_delay", async () => {
      vi.stubEnv("AIRFLOW__CORE__DEFAULT_TASK_RETRY_DELAY", "7");
      const { host } = makeHost({
        settings: { policy: reschedule({ maxReschedules: 5 }), retryDelay: 11 },
      });

      expect(await handleFailure(host, new Error("x"))).toMatchObject({
        reschedule_date: new Date(NOW.getTime() + 11_000).toISOString(),
      });
    });

    it.each([
      ["7", 7_000],
      [" +7 ", 7_000],
      [undefined, 300_000],
      ["", 300_000],
    ])(
      "takes [core] default_task_retry_delay %j for a task that sets no retryDelay",
      async (value, delay) => {
        if (value !== undefined) vi.stubEnv("AIRFLOW__CORE__DEFAULT_TASK_RETRY_DELAY", value);
        const { host } = makeHost({ settings: { policy: reschedule({ maxReschedules: 5 }) } });

        expect(await handleFailure(host, new Error("x"))).toMatchObject({
          reschedule_date: new Date(NOW.getTime() + delay).toISOString(),
        });
      },
    );

    it("stops at max_reschedules, counting the reschedules the run context reports", async () => {
      const { host } = makeHost({
        settings: { policy: reschedule({ maxReschedules: 2, reason: "still busy" }) },
        rescheduleCount: 2,
      });

      expect(await handleFailure(host, new Error("x"))).toMatchObject({
        type: "RetryTask",
        retry_reason: "Reschedule limit reached (max_reschedules=2): still busy",
      });
    });

    it("reads the first reschedule date from the run context", async () => {
      const { host, getTaskRescheduleStartDate } = makeHost({
        settings: { policy: reschedule({ rescheduleTimeout: 600 }) },
        rescheduleCount: 1,
        firstRescheduleStart: new Date(NOW.getTime() - 601_000).toISOString(),
      });

      expect(await handleFailure(host, new Error("x"))).toMatchObject({
        retry_reason: "Reschedule limit reached (reschedule_timeout=0:10:00)",
      });
      expect(getTaskRescheduleStartDate).not.toHaveBeenCalled();
    });

    it("asks the supervisor for the first date of try max_tries - retries + 1 otherwise", async () => {
      const { host, getTaskRescheduleStartDate } = makeHost({
        settings: { policy: reschedule({ rescheduleTimeout: 600 }), retries: 2 },
        maxTries: 4,
        rescheduleCount: 1,
      });
      getTaskRescheduleStartDate.mockResolvedValue(new Date(NOW.getTime() - 700_000));

      expect(await handleFailure(host, new Error("x"))).toMatchObject({
        type: "RetryTask",
        retry_reason: "Reschedule limit reached (reschedule_timeout=0:10:00)",
      });
      expect(getTaskRescheduleStartDate).toHaveBeenCalledExactlyOnceWith(3);
    });

    it.each([
      ["2", 1],
      ["2147483647", 2 - 2147483647 + 1],
      [undefined, 3],
      ["", 3],
    ])(
      "counts a task that sets no retries as [core] default_task_retries %j",
      async (value, tryNumber) => {
        if (value !== undefined) vi.stubEnv("AIRFLOW__CORE__DEFAULT_TASK_RETRIES", value);
        const { host, getTaskRescheduleStartDate } = makeHost({
          settings: { policy: reschedule({ rescheduleTimeout: 600 }) },
          maxTries: 2,
          rescheduleCount: 1,
        });

        await handleFailure(host, new Error("x"));

        expect(getTaskRescheduleStartDate).toHaveBeenCalledExactlyOnceWith(tryNumber);
      },
    );

    it.each([
      ["AIRFLOW__CORE__DEFAULT_TASK_RETRIES", "two", "a whole number", { rescheduleTimeout: 600 }],
      [
        "AIRFLOW__CORE__DEFAULT_TASK_RETRIES",
        "-2147483649",
        "a whole number",
        { rescheduleTimeout: 600 },
      ],
      [
        "AIRFLOW__CORE__DEFAULT_TASK_RETRY_DELAY",
        "1.5",
        "a whole number of seconds",
        { maxReschedules: 5 },
      ],
      [
        "AIRFLOW__CORE__DEFAULT_TASK_RETRY_DELAY",
        "2147483648",
        "a whole number of seconds",
        { maxReschedules: 5 },
      ],
      [
        "AIRFLOW__CORE__DEFAULT_TASK_RETRY_DELAY",
        "99999999999999999999",
        "a whole number of seconds",
        { maxReschedules: 5 },
      ],
    ])("applies the standard logic when %s is %j", async (name, value, kind, options) => {
      vi.stubEnv(name, value);
      const { host, logs } = makeHost({
        settings: { policy: reschedule(options) },
        rescheduleCount: 1,
      });

      expect(await handleFailure(host, new Error("x"))).toEqual({
        type: "RetryTask",
        end_date: NOW.toISOString(),
      });
      expect(logs.warning).toHaveBeenCalledExactlyOnceWith(
        `Cannot read ${name}, so the standard retry logic applies`,
        { error: `${name} is ${JSON.stringify(value)}, which is not ${kind}` },
      );
    });

    it("keeps the reached bound as the reason without reading the retry delay", async () => {
      vi.stubEnv("AIRFLOW__CORE__DEFAULT_TASK_RETRY_DELAY", "soon");
      const { host } = makeHost({
        settings: { policy: reschedule({ maxReschedules: 2 }) },
        rescheduleCount: 2,
      });

      expect(await handleFailure(host, new Error("x"))).toMatchObject({
        type: "RetryTask",
        retry_reason: "Reschedule limit reached (max_reschedules=2)",
      });
    });
  });
});

describe("retrySettingsOf", () => {
  const noop = async () => undefined;
  const dagPolicy = RetryPolicy.rules(RetryRule.otherwise(RetryDecision.fail("dag")));
  const taskPolicy = RetryPolicy.rules(RetryRule.otherwise(RetryDecision.fail("task")));

  it("has none for a task of a Python Dag, which the bundle holds no Dag for", () => {
    expect(retrySettingsOf(undefined, "t")).toBeUndefined();
  });

  it("holds the policy of the task, its retries and its retry delay", () => {
    const dag = new Dag("d", { retryPolicy: dagPolicy });
    dag.task("own", noop, undefined, { retryPolicy: taskPolicy, retries: 3, retryDelay: 20 });
    dag.task("inherits", noop);
    dag.task("opted_out", noop, undefined, { retryPolicy: RetryPolicy.none(), retries: 1 });

    expect(retrySettingsOf(dag, "own")).toEqual({ policy: taskPolicy, retries: 3, retryDelay: 20 });
    expect(retrySettingsOf(dag, "inherits")).toEqual({ policy: dagPolicy });
    expect(retrySettingsOf(dag, "opted_out")).toEqual({ retries: 1 });
  });

  it("has no settings to give for a task the Dag does not have", () => {
    const dag = new Dag("d");
    dag.task("a", noop);

    expect(retrySettingsOf(dag, "missing")).toEqual({});
  });
});
