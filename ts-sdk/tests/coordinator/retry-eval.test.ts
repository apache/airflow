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

import vm from "node:vm";

import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { fakeOf, untyped } from "../helpers/casts.js";
import type { CoordinatorClient } from "../../src/coordinator/client.js";
import type { FailureHandler } from "../../src/coordinator/failure.js";
import type { LogChannel } from "../../src/coordinator/log-channel.js";
import type { StartupDetails } from "../../src/coordinator/protocol.js";
import {
  buildFailedState,
  buildOutcome,
  buildRescheduleTask,
  buildStandardFailure,
  describeError,
  evaluatePolicy,
  isFailTaskError,
  pyTimedelta,
  type PolicyDeps,
} from "../../src/coordinator/retry-eval.js";
import {
  FailTaskError,
  RetryDecision,
  RetryPolicy,
  RetryRule,
  type RetryContext,
  type RetryPolicyFn,
} from "../../src/sdk/retry.js";
import type { TaskContext } from "../../src/sdk/task.js";

class HttpError extends Error {}
class RateLimitError extends HttpError {}
class AuthError extends Error {}

describe("describeError", () => {
  it("lists the prototype chain by constructor name, up to Error", () => {
    expect(describeError(new RateLimitError("429"))).toEqual({
      errorTypes: ["RateLimitError", "HttpError", "Error"],
      message: "429",
      stack: expect.stringContaining("429"),
    });
    expect(describeError(new TypeError("x")).errorTypes).toEqual(["TypeError", "Error"]);
    expect(describeError(new Error("x")).errorTypes).toEqual(["Error"]);
  });

  it("skips a class with no name", () => {
    const Anonymous = (() => class extends HttpError {})();
    const anonymous = new (class extends Error {})("x");

    expect(Anonymous.name).toBe("");
    expect(describeError(new Anonymous("x")).errorTypes).toEqual(["HttpError", "Error"]);
    expect(describeError(anonymous).errorTypes).toEqual(["Error"]);
  });

  it("falls back to Error for an error whose chain has no names", () => {
    const error = Object.setPrototypeOf(new Error("x"), null) as unknown;

    expect(describeError(error).errorTypes).toEqual(["Error"]);
  });

  it("skips a prototype whose constructor cannot be read", () => {
    class Odd extends Error {}
    Object.defineProperty(Odd.prototype, "constructor", {
      get() {
        throw new Error("no");
      },
    });

    expect(describeError(new Odd("x")).errorTypes).toEqual(["Error"]);
  });

  it("names an error from another realm by its own chain", () => {
    const foreign = vm.runInNewContext(
      "class UpstreamError extends RangeError {}; new UpstreamError('x')",
    );

    expect(foreign).not.toBeInstanceOf(Error);
    expect(describeError(foreign).errorTypes).toEqual(["UpstreamError", "RangeError", "Error"]);
  });

  it("names a DOMException", () => {
    expect(describeError(new DOMException("gone", "AbortError")).errorTypes).toEqual([
      "DOMException",
      "Error",
    ]);
  });

  it.each([
    ["boom", "string"],
    [undefined, "undefined"],
    [null, "object"],
    [42, "number"],
    [{ message: "quota", code: 429 }, "object"],
    [() => 1, "function"],
  ])("describes a thrown %j by its typeof", (value, type) => {
    expect(describeError(value).errorTypes).toEqual([type]);
  });

  it("reads the message and stack of whatever was thrown", () => {
    expect(describeError("boom")).toEqual({ errorTypes: ["string"], message: "boom", stack: null });
    expect(describeError({ message: "quota", stack: "at x" })).toMatchObject({
      message: "quota",
      stack: "at x",
    });
  });
});

describe("isFailTaskError", () => {
  it("accepts FailTaskError, a subclass, and one from another copy of the package", () => {
    class BadInput extends FailTaskError {}
    const otherCopy = vm.runInNewContext(
      `class FailTaskError extends Error {}
       Object.defineProperty(FailTaskError.prototype, Symbol.for("airflow.ts-sdk.FailTaskError"), { value: true });
       class Quota extends FailTaskError {}
       new Quota('x')`,
    );

    expect(isFailTaskError(new FailTaskError("x"))).toBe(true);
    expect(isFailTaskError(new BadInput("x"))).toBe(true);
    expect(isFailTaskError(otherCopy)).toBe(true);
  });

  it("rejects an unrelated class that is only named FailTaskError", () => {
    class FailTaskError extends Error {}

    expect(isFailTaskError(new FailTaskError("x"))).toBe(false);
  });

  it.each([new Error("x"), new AuthError("x"), "FailTaskError", undefined, null])(
    "rejects %j",
    (value) => {
      expect(isFailTaskError(value)).toBe(false);
    },
  );
});

const TI = fakeOf<TaskContext>({ taskId: "t", tryNumber: 2 });
const CTX: RetryContext = { tryNumber: 2, maxTries: 3, ti: TI };

function makeDeps() {
  const log = { error: vi.fn() };
  return { deps: { log } satisfies PolicyDeps, log };
}

describe("evaluatePolicy", () => {
  describe("a function", () => {
    it("decides on the thrown value and the context, and may be async", async () => {
      const { deps } = makeDeps();
      const seen: unknown[] = [];
      const policy: RetryPolicyFn = async (error, ctx) => {
        seen.push(error, ctx);
        return RetryDecision.retry({ delay: 4, reason: "later" });
      };
      const error = new RateLimitError("429");

      expect(await evaluatePolicy(policy, error, CTX, deps)).toEqual({
        action: "retry",
        delay: 4,
        reason: "later",
      });
      expect(seen).toEqual([error, CTX]);
    });

    it("counts as default when it throws, and logs the error", async () => {
      const { deps, log } = makeDeps();
      const policy: RetryPolicyFn = () => {
        throw new TypeError("bad policy");
      };

      expect(await evaluatePolicy(policy, new Error("x"), CTX, deps)).toEqual({
        action: "default",
        reason: "raised TypeError",
      });
      expect(log.error).toHaveBeenCalledWith("Retry policy raised", {
        task_id: TI.taskId,
        policy: "RetryPolicyFunc",
        error: "bad policy",
        stack: expect.stringContaining("bad policy"),
      });
    });

    it("counts as default when it rejects with a value that is not an error", async () => {
      const { deps } = makeDeps();
      const policy: RetryPolicyFn = () => Promise.reject("nope");

      expect(await evaluatePolicy(policy, new Error("x"), CTX, deps)).toMatchObject({
        action: "default",
        reason: "raised string",
      });
    });

    it.each([
      ["a delay below 0", { action: "retry", delay: -1 }],
      ["a number", 42],
      ["nothing", undefined],
      ["an unknown action", { action: "explode" }],
      ["a reschedule with no bound", { action: "reschedule" }],
    ])("counts as default when it returns %s", async (_label, returned) => {
      const { deps, log } = makeDeps();
      const policy = untyped<RetryPolicyFn>(() => returned);

      expect(await evaluatePolicy(policy, new Error("x"), CTX, deps)).toEqual({
        action: "default",
        reason: "invalid decision",
      });
      expect(log.error).toHaveBeenCalledWith(
        "Retry policy returned something that is not a valid decision",
        expect.objectContaining({ task_id: TI.taskId, policy: "RetryPolicyFunc" }),
      );
    });

    it("accepts a decision written as a plain object", async () => {
      const { deps } = makeDeps();
      const policy = untyped<RetryPolicyFn>(() => ({ action: "fail", reason: "plain" }));

      expect(await evaluatePolicy(policy, new Error("x"), CTX, deps)).toEqual({
        action: "fail",
        reason: "plain",
      });
    });
  });

  describe("rules", () => {
    const rules = RetryPolicy.rules(
      RetryRule.on(AuthError, RetryDecision.fail("bad credentials")),
      RetryRule.on([TypeError, RangeError], RetryDecision.retry({ delay: 2 })),
      RetryRule.on(HttpError, RetryDecision.retry({ reason: "http" })),
    );

    it("takes the first rule that matches, with that rule's reason", async () => {
      const { deps } = makeDeps();

      expect(await evaluatePolicy(rules, new AuthError("x"), CTX, deps)).toEqual({
        action: "fail",
        reason: "bad credentials",
      });
      expect(await evaluatePolicy(rules, new RateLimitError("x"), CTX, deps)).toEqual({
        action: "retry",
        reason: "http",
      });
    });

    it("names the error's first type when a rule has no reason", async () => {
      const { deps } = makeDeps();

      expect(await evaluatePolicy(rules, new RangeError("x"), CTX, deps)).toEqual({
        action: "retry",
        delay: 2,
        reason: "Matched rule for RangeError",
      });
    });

    it("gives default when no rule matches, for any thrown value", async () => {
      const { deps } = makeDeps();

      for (const thrown of [new Error("x"), "AuthError", undefined, null, { name: "AuthError" }]) {
        expect(await evaluatePolicy(rules, thrown, CTX, deps)).toEqual({ action: "default" });
      }
    });

    it("matches a subclass unless matchSubclasses is false", async () => {
      const { deps } = makeDeps();
      const exact = RetryPolicy.rules(
        RetryRule.on(HttpError, RetryDecision.fail("exact"), { matchSubclasses: false }),
        RetryRule.on(Error, RetryDecision.retry({ reason: "any" })),
      );

      expect(await evaluatePolicy(exact, new HttpError("x"), CTX, deps)).toMatchObject({
        reason: "exact",
      });
      expect(await evaluatePolicy(exact, new RateLimitError("x"), CTX, deps)).toMatchObject({
        reason: "any",
      });
    });

    it("lets otherwise catch anything, including a value that is not an error", async () => {
      const { deps } = makeDeps();
      const catchAll = RetryPolicy.rules(
        RetryRule.on(AuthError, RetryDecision.fail("auth")),
        RetryRule.otherwise(RetryDecision.fail()),
      );

      expect(await evaluatePolicy(catchAll, "boom", CTX, deps)).toEqual({
        action: "fail",
        reason: "Matched rule for string",
      });
    });

    it("keeps a reason that is an empty string out of the decision", async () => {
      const { deps } = makeDeps();
      const blank = RetryPolicy.rules(RetryRule.otherwise(RetryDecision.fail("")));

      expect(await evaluatePolicy(blank, new AuthError("x"), CTX, deps)).toMatchObject({
        reason: "Matched rule for AuthError",
      });
    });
  });

  describe("a chain", () => {
    const rules = RetryPolicy.rules(
      RetryRule.on(AuthError, RetryDecision.fail("bad credentials")),
      RetryRule.on(RateLimitError, RetryDecision.retry({ delay: 4, reason: "rate limited" })),
    );

    it("names the policy that decided", async () => {
      const { deps } = makeDeps();
      const chain = RetryPolicy.chain(rules);

      expect(await evaluatePolicy(chain, new RateLimitError("x"), CTX, deps)).toEqual({
        action: "retry",
        delay: 4,
        reason: "RetryRules: rate limited",
      });
    });

    it("names the action when the winner gave no reason", async () => {
      const { deps } = makeDeps();
      const chain = RetryPolicy.chain(() => RetryDecision.fail());

      expect(await evaluatePolicy(chain, new Error("x"), CTX, deps)).toMatchObject({
        reason: "RetryPolicyFunc: fail",
      });
    });

    it("lists what the policies before the winner said", async () => {
      const { deps } = makeDeps();
      const chain = RetryPolicy.chain(
        rules,
        () => {
          throw new TypeError("x");
        },
        untyped<RetryPolicyFn>(() => 7),
        () => ({ action: "default", reason: "unsure" }) as ReturnType<RetryPolicyFn> & object,
        () => RetryDecision.retry({ reason: "last resort" }),
      );

      expect(await evaluatePolicy(chain, new Error("x"), CTX, deps)).toEqual({
        action: "retry",
        reason:
          "RetryPolicyFunc: last resort (after RetryRules: no decision; RetryPolicyFunc: raised TypeError; " +
          "RetryPolicyFunc: invalid decision; RetryPolicyFunc: unsure)",
      });
    });

    it("asks the next policy when a rule's error class throws while matching", async () => {
      const { deps, log } = makeDeps();
      class Throwing extends Error {
        static override [Symbol.hasInstance](): boolean {
          throw new RangeError("no instanceof here");
        }
      }
      const chain = RetryPolicy.chain(
        RetryPolicy.rules(RetryRule.on(Throwing, RetryDecision.fail("matched"))),
        () => RetryDecision.fail("next"),
      );

      expect(await evaluatePolicy(chain, new Error("x"), CTX, deps)).toEqual({
        action: "fail",
        reason: "RetryPolicyFunc: next (after RetryRules: raised RangeError)",
      });
      expect(log.error).toHaveBeenCalledWith(
        "Retry policy raised",
        expect.objectContaining({
          task_id: TI.taskId,
          policy: "RetryRules",
          error: "no instanceof here",
        }),
      );
    });

    it("asks the next policy when one returns an object without a prototype", async () => {
      const { deps } = makeDeps();
      const chain = RetryPolicy.chain(
        untyped<RetryPolicyFn>(() => Object.create(null)),
        () => RetryDecision.fail("next"),
      );

      expect(await evaluatePolicy(chain, new Error("x"), CTX, deps)).toEqual({
        action: "fail",
        reason: "RetryPolicyFunc: next (after RetryPolicyFunc: invalid decision)",
      });
    });

    it("asks the next policy when one throws an object without a prototype", async () => {
      const { deps } = makeDeps();
      const chain = RetryPolicy.chain(
        () => {
          throw Object.create(null);
        },
        () => RetryDecision.fail("next"),
      );

      expect(await evaluatePolicy(chain, new Error("x"), CTX, deps)).toEqual({
        action: "fail",
        reason: "RetryPolicyFunc: next (after RetryPolicyFunc: raised object)",
      });
    });

    it("gives default, with what every policy said, when none decides", async () => {
      const { deps } = makeDeps();
      const chain = RetryPolicy.chain(rules, () => RetryDecision.default());

      expect(await evaluatePolicy(chain, new Error("x"), CTX, deps)).toEqual({
        action: "default",
        reason: "no policy decided (RetryRules: no decision; RetryPolicyFunc: no decision)",
      });
    });

    it("treats a rule that decides default as a policy with a reason", async () => {
      const { deps } = makeDeps();
      const chain = RetryPolicy.chain(
        RetryPolicy.rules(RetryRule.on(AuthError, RetryDecision.default())),
        () => RetryDecision.fail("then fail"),
      );

      expect(await evaluatePolicy(chain, new AuthError("x"), CTX, deps)).toMatchObject({
        reason: "RetryPolicyFunc: then fail (after RetryRules: Matched rule for AuthError)",
      });
    });

    it("names a nested chain RetryChain", async () => {
      const { deps } = makeDeps();
      const chain = RetryPolicy.chain(RetryPolicy.chain(rules), () => RetryDecision.fail("x"));
      const inner = RetryPolicy.chain(RetryPolicy.chain(rules));

      expect(await evaluatePolicy(chain, new Error("x"), CTX, deps)).toMatchObject({
        reason:
          "RetryPolicyFunc: x (after RetryChain: no policy decided (RetryRules: no decision))",
      });
      expect(await evaluatePolicy(inner, new AuthError("x"), CTX, deps)).toMatchObject({
        reason: "RetryChain: RetryRules: bad credentials",
      });
    });

    it("keeps the bounds of a reschedule", async () => {
      const { deps } = makeDeps();
      const chain = RetryPolicy.chain(
        RetryPolicy.rules(
          RetryRule.otherwise(RetryDecision.reschedule({ maxReschedules: 3, delay: 5 })),
        ),
      );

      expect(await evaluatePolicy(chain, new Error("x"), CTX, deps)).toEqual({
        action: "reschedule",
        delay: 5,
        maxReschedules: 3,
        reason: "RetryRules: Matched rule for Error",
      });
    });
  });
});

describe("pyTimedelta", () => {
  it.each([
    [3600, "1:00:00"],
    [90, "0:01:30"],
    [86400, "1 day, 0:00:00"],
    [172800 + 1800, "2 days, 0:30:00"],
    [0.5, "0:00:00.500000"],
    [86400 + 1.25, "1 day, 0:00:01.250000"],
    [59, "0:00:59"],
    [100 * 3600 + 5, "4 days, 4:00:05"],
    // A fraction of a microsecond rounds half to even, as timedelta does.
    [0.0000005, "0:00:00"],
    [0.0000015, "0:00:00.000002"],
    [0.0000025, "0:00:00.000002"],
    [0.0000035, "0:00:00.000004"],
    [0.0000125, "0:00:00.000012"],
  ])("renders %d seconds as %s", (seconds, text) => {
    expect(pyTimedelta(seconds)).toBe(text);
  });
});

const NOW = new Date("2026-12-16T10:00:00.000Z");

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

interface EnvOverrides {
  readonly shouldRetry?: boolean;
  readonly maxTries?: number;
  readonly retries?: number;
  readonly retryDelay?: number;
  readonly rescheduleCount?: number;
  readonly firstRescheduleStart?: Date | null;
}

function makeEnv(overrides: EnvOverrides = {}) {
  const log = { info: vi.fn(), warning: vi.fn() };
  const lookup = vi.fn(async (): Promise<Date | null> => null);
  const env: FailureHandler = {
    details: fakeOf<StartupDetails>({
      ti_context: {
        should_retry: overrides.shouldRetry ?? true,
        max_tries: overrides.maxTries ?? 3,
        task_reschedule_count: overrides.rescheduleCount ?? 0,
        first_task_reschedule_start_date: overrides.firstRescheduleStart?.toISOString() ?? null,
      },
    }),
    logs: untyped<LogChannel>(log),
    ctx: TI,
    client: fakeOf<CoordinatorClient>({ getTaskRescheduleStartDate: lookup }),
    retrySettings: { retries: overrides.retries ?? 3, retryDelay: overrides.retryDelay ?? 300 },
  };
  return { env, log, lookup };
}

const END = NOW.toISOString();

describe("buildOutcome", () => {
  describe("default", () => {
    it("retries when the task has a retry left, and fails when it has none", async () => {
      expect(await buildOutcome(RetryDecision.default(), makeEnv().env)).toEqual({
        type: "RetryTask",
        end_date: END,
      });
      expect(
        await buildOutcome(RetryDecision.default(), makeEnv({ shouldRetry: false }).env),
      ).toEqual({ type: "TaskState", state: "failed", end_date: END });
    });

    it("sends no reason, though the decision has one", async () => {
      const decision = { action: "default", reason: "no policy decided (x)" } as const;

      expect(await buildOutcome(decision, makeEnv().env)).not.toHaveProperty("retry_reason");
      expect(await buildOutcome(decision, makeEnv({ shouldRetry: false }).env)).not.toHaveProperty(
        "retry_reason",
      );
    });
  });

  describe("retry", () => {
    it("sends the delay and the reason with a RetryTask", async () => {
      expect(
        await buildOutcome(
          RetryDecision.retry({ delay: 4, reason: "rate limited" }),
          makeEnv().env,
        ),
      ).toEqual({
        type: "RetryTask",
        end_date: END,
        retry_delay_seconds: 4,
        retry_reason: "rate limited",
      });
    });

    it("sends no delay when the decision has none", async () => {
      expect(await buildOutcome(RetryDecision.retry(), makeEnv().env)).toEqual({
        type: "RetryTask",
        end_date: END,
      });
      expect(await buildOutcome(RetryDecision.retry({ delay: 0 }), makeEnv().env)).toMatchObject({
        retry_delay_seconds: 0,
      });
    });

    it("fails with the reason when the task has no retry left", async () => {
      expect(
        await buildOutcome(
          RetryDecision.retry({ delay: 4, reason: "rate limited" }),
          makeEnv({ shouldRetry: false }).env,
        ),
      ).toEqual({
        type: "TaskState",
        state: "failed",
        end_date: END,
        retry_reason: "rate limited",
      });
    });
  });

  describe("fail", () => {
    it.each([true, false])(
      "fails with the reason, whether or not a retry is left (%s)",
      async (shouldRetry) => {
        expect(
          await buildOutcome(RetryDecision.fail("bad credentials"), makeEnv({ shouldRetry }).env),
        ).toEqual({
          type: "TaskState",
          state: "failed",
          end_date: END,
          retry_reason: "bad credentials",
        });
        expect(
          await buildOutcome(RetryDecision.fail(), makeEnv({ shouldRetry }).env),
        ).not.toHaveProperty("retry_reason");
      },
    );
  });

  it("replaces a lone surrogate in a reason, which the supervisor could not decode", async () => {
    const outcome = await buildOutcome(
      RetryDecision.fail("cut \uD83D here, kept 😀"),
      makeEnv().env,
    );

    expect(outcome).toMatchObject({ retry_reason: "cut � here, kept 😀" });
  });

  it("replaces a NUL in a reason, which the database could not store", async () => {
    const outcome = await buildOutcome(RetryDecision.fail("before\u0000after"), makeEnv().env);

    expect(outcome).toMatchObject({ retry_reason: "before\uFFFDafter" });
  });

  it("sends no reason when the decision's reason is empty, as the Go and Java SDKs do", async () => {
    expect(await buildOutcome(RetryDecision.fail(""), makeEnv().env)).not.toHaveProperty(
      "retry_reason",
    );
    expect(
      await buildOutcome(RetryDecision.retry({ reason: "" }), makeEnv({ shouldRetry: true }).env),
    ).not.toHaveProperty("retry_reason");
  });

  describe("reschedule", () => {
    it("reschedules at now plus the decision's delay, without a reason", async () => {
      const { env, log, lookup } = makeEnv();

      const outcome = await buildOutcome(
        RetryDecision.reschedule({ delay: 3, maxReschedules: 5, reason: "busy" }),
        env,
      );

      expect(outcome).toEqual({
        type: "RescheduleTask",
        state: "up_for_reschedule",
        reschedule_date: new Date(NOW.getTime() + 3000).toISOString(),
        end_date: END,
      });
      expect(lookup).not.toHaveBeenCalled();
      expect(log.info).toHaveBeenCalledWith(
        "Retry policy rescheduled the task",
        expect.objectContaining({ max_reschedules: 5, reschedule_count: 0 }),
      );
    });

    it("uses the task's retry delay when the decision has none", async () => {
      const outcome = await buildOutcome(
        RetryDecision.reschedule({ maxReschedules: 2 }),
        makeEnv({ retryDelay: 60 }).env,
      );

      expect(outcome).toMatchObject({
        reschedule_date: new Date(NOW.getTime() + 60_000).toISOString(),
      });
    });

    it.each([0, 1, 4])(
      "reschedules below max_reschedules, at count %d",
      async (rescheduleCount) => {
        const outcome = await buildOutcome(
          RetryDecision.reschedule({ maxReschedules: 5 }),
          makeEnv({ rescheduleCount }).env,
        );

        expect(outcome).toMatchObject({ type: "RescheduleTask" });
      },
    );

    it.each([
      [true, "RetryTask"],
      [false, "TaskState"],
    ])(
      "applies the standard logic, naming the bound, at max_reschedules (retry left: %s)",
      async (shouldRetry, type) => {
        const { env, log } = makeEnv({ shouldRetry, rescheduleCount: 2 });

        const outcome = await buildOutcome(
          RetryDecision.reschedule({ maxReschedules: 2, reason: "still busy" }),
          env,
        );

        expect(outcome).toMatchObject({
          type,
          retry_reason: "Reschedule limit reached (max_reschedules=2): still busy",
        });
        expect(log.info).toHaveBeenCalledWith(
          "Reschedule limit reached, applying the standard retry logic",
          { limit: "max_reschedules=2" },
        );
      },
    );

    it("names the bound alone when the decision has no reason", async () => {
      const outcome = await buildOutcome(
        RetryDecision.reschedule({ maxReschedules: 1 }),
        makeEnv({ rescheduleCount: 1 }).env,
      );

      expect(outcome).toMatchObject({
        retry_reason: "Reschedule limit reached (max_reschedules=1)",
      });
    });

    it("checks max_reschedules before the timeout", async () => {
      const first = new Date(NOW.getTime() - 7200_000);

      const outcome = await buildOutcome(
        RetryDecision.reschedule({ maxReschedules: 1, rescheduleTimeout: 3600 }),
        makeEnv({ rescheduleCount: 1, firstRescheduleStart: first }).env,
      );

      expect(outcome).toMatchObject({
        retry_reason: "Reschedule limit reached (max_reschedules=1)",
      });
    });

    it("counts the timeout from the first reschedule date of the run context", async () => {
      const { env, lookup } = makeEnv({
        rescheduleCount: 3,
        firstRescheduleStart: new Date(NOW.getTime() - 3600_000),
      });

      const outcome = await buildOutcome(
        RetryDecision.reschedule({ rescheduleTimeout: 3600 }),
        env,
      );

      expect(outcome).toMatchObject({
        retry_reason: "Reschedule limit reached (reschedule_timeout=1:00:00)",
      });
      expect(lookup).not.toHaveBeenCalled();
    });

    it("reschedules while the timeout has not passed", async () => {
      const outcome = await buildOutcome(
        RetryDecision.reschedule({ rescheduleTimeout: 3600 }),
        makeEnv({
          rescheduleCount: 3,
          firstRescheduleStart: new Date(NOW.getTime() - 3599_000),
        }).env,
      );

      expect(outcome).toMatchObject({ type: "RescheduleTask" });
    });

    it("spells a long timeout as Python's timedelta does", async () => {
      const outcome = await buildOutcome(
        RetryDecision.reschedule({ rescheduleTimeout: 172800 + 1800 }),
        makeEnv({
          rescheduleCount: 1,
          firstRescheduleStart: new Date(NOW.getTime() - 3 * 86400_000),
        }).env,
      );

      expect(outcome).toMatchObject({
        retry_reason: "Reschedule limit reached (reschedule_timeout=2 days, 0:30:00)",
      });
    });

    it("asks the supervisor for the first date of try max_tries - retries + 1 when the context has none", async () => {
      const { env, lookup } = makeEnv({ maxTries: 5, retries: 3, rescheduleCount: 2 });
      lookup.mockResolvedValue(new Date(NOW.getTime() - 7200_000));

      const outcome = await buildOutcome(
        RetryDecision.reschedule({ rescheduleTimeout: 3600 }),
        env,
      );

      expect(lookup).toHaveBeenCalledExactlyOnceWith(3);
      expect(outcome).toMatchObject({ type: "RetryTask" });
    });

    it("does not ask before the first reschedule, though the context has a date", async () => {
      const { env, lookup } = makeEnv({
        rescheduleCount: 0,
        firstRescheduleStart: new Date(NOW.getTime() - 99_999_000),
      });

      const outcome = await buildOutcome(RetryDecision.reschedule({ rescheduleTimeout: 60 }), env);

      expect(outcome).toMatchObject({ type: "RescheduleTask" });
      expect(lookup).not.toHaveBeenCalled();
    });

    it("reaches no timeout bound when there is no first date", async () => {
      const { env, lookup } = makeEnv({ rescheduleCount: 2 });

      const outcome = await buildOutcome(RetryDecision.reschedule({ rescheduleTimeout: 60 }), env);

      expect(lookup).toHaveBeenCalledOnce();
      expect(outcome).toMatchObject({ type: "RescheduleTask" });
    });

    it("applies the standard logic, without a reason, when the lookup fails", async () => {
      const { env, lookup, log } = makeEnv({ rescheduleCount: 2 });
      lookup.mockRejectedValue(new Error("API_SERVER_ERROR"));

      const outcome = await buildOutcome(
        RetryDecision.reschedule({ rescheduleTimeout: 60, reason: "busy" }),
        env,
      );

      expect(outcome).toEqual({ type: "RetryTask", end_date: END });
      expect(log.warning).toHaveBeenCalledWith(
        "Cannot read when the task was first rescheduled, so the standard retry logic applies",
        { error: "API_SERVER_ERROR" },
      );
    });
  });
});

describe("the builders of what ends a task", () => {
  it("builds a failed state, with the loop decision of a gate", () => {
    const loopDecision = { stop: false, reason: "again" };

    expect(buildFailedState({ loopDecision }, NOW)).toEqual({
      type: "TaskState",
      state: "failed",
      end_date: END,
      loop_decision: loopDecision,
    });
    expect(buildFailedState({}, NOW)).toEqual({
      type: "TaskState",
      state: "failed",
      end_date: END,
    });
  });

  it("builds the standard failure", () => {
    expect(buildStandardFailure(true, { delay: 2, reason: "r" }, NOW)).toEqual({
      type: "RetryTask",
      end_date: END,
      retry_delay_seconds: 2,
      retry_reason: "r",
    });
    expect(buildStandardFailure(false, { delay: 2 }, NOW)).toEqual({
      type: "TaskState",
      state: "failed",
      end_date: END,
    });
  });

  it("builds a reschedule", () => {
    const date = new Date(NOW.getTime() + 1000);

    expect(buildRescheduleTask(date, NOW)).toEqual({
      type: "RescheduleTask",
      state: "up_for_reschedule",
      reschedule_date: date.toISOString(),
      end_date: END,
    });
  });
});
