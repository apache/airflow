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

import { describe, expect, expectTypeOf, it } from "vitest";

import { untyped } from "../helpers/casts.js";
import { brand } from "../../src/sdk/brand.js";
import {
  ChainPolicy,
  FailTaskError,
  NoRetryPolicy,
  RetryDecision,
  RetryPolicy,
  RetryRule,
  retryChainOf,
  retryPolicyKind,
  retryRuleForm,
  retryRulesOf,
  RulesPolicy,
  validateDecision,
  type ErrorClass,
  type RetryContext,
  type RetryPolicyFn,
} from "../../src/sdk/retry.js";
import type { TaskContext } from "../../src/sdk/task.js";

class HttpError extends Error {}
class NotFoundError extends HttpError {}

describe("FailTaskError", () => {
  it("is an Error that names itself", () => {
    const error = new FailTaskError("REGION is not set", { cause: "env" });

    expect(error).toBeInstanceOf(Error);
    expect(error).toMatchObject({
      name: "FailTaskError",
      message: "REGION is not set",
      cause: "env",
    });
    expect(new FailTaskError().message).toBe("Task failed");
  });

  it("is matched through a subclass", () => {
    class BadInput extends FailTaskError {}

    expect(new BadInput("no")).toBeInstanceOf(FailTaskError);
  });
});

describe("RetryDecision", () => {
  it("builds the four actions as frozen plain objects", () => {
    const decisions = [
      RetryDecision.retry(),
      RetryDecision.retry({ delay: 30, reason: "rate limited" }),
      RetryDecision.fail(),
      RetryDecision.fail("bad credentials"),
      RetryDecision.reschedule({ maxReschedules: 3 }),
      RetryDecision.reschedule({
        delay: 300,
        reason: "busy",
        maxReschedules: 12,
        rescheduleTimeout: 3600,
      }),
      RetryDecision.default(),
    ];

    expect(decisions).toEqual([
      { action: "retry" },
      { action: "retry", delay: 30, reason: "rate limited" },
      { action: "fail" },
      { action: "fail", reason: "bad credentials" },
      { action: "reschedule", maxReschedules: 3 },
      {
        action: "reschedule",
        delay: 300,
        reason: "busy",
        maxReschedules: 12,
        rescheduleTimeout: 3600,
      },
      { action: "default" },
    ]);
    for (const decision of decisions) expect(Object.isFrozen(decision)).toBe(true);
  });

  it("takes the longest delay and timeout Airflow can store", () => {
    const longest = 9_223_372_036.854776;

    expect(RetryDecision.retry({ delay: longest })).toEqual({ action: "retry", delay: longest });
    expect(RetryDecision.reschedule({ rescheduleTimeout: longest })).toEqual({
      action: "reschedule",
      rescheduleTimeout: longest,
    });
  });

  it("takes a delay of 0, a bound of 1 and a fractional timeout", () => {
    expect(RetryDecision.retry({ delay: 0 })).toEqual({ action: "retry", delay: 0 });
    expect(RetryDecision.reschedule({ maxReschedules: 1, rescheduleTimeout: 0.5 })).toEqual({
      action: "reschedule",
      maxReschedules: 1,
      rescheduleTimeout: 0.5,
    });
  });

  it.each([
    ["a negative delay", () => RetryDecision.retry({ delay: -1 }), "delay must be a finite number"],
    ["a NaN delay", () => RetryDecision.retry({ delay: Number.NaN }), "not NaN"],
    ["an infinite delay", () => RetryDecision.retry({ delay: Infinity }), "not Infinity"],
    ["a string delay", () => RetryDecision.retry({ delay: untyped<number>("5") }), "not a string"],
    [
      "a reschedule delay that is negative",
      () => RetryDecision.reschedule({ delay: -5, maxReschedules: 1 }),
      "RetryDecision.reschedule(): delay must be",
    ],
    [
      "a delay Airflow cannot store",
      () => RetryDecision.retry({ delay: 1.7e12 }),
      "delay must be at most 9223372036.854776 seconds, not 1700000000000",
    ],
    [
      "a rescheduleTimeout Airflow cannot store",
      () => RetryDecision.reschedule({ rescheduleTimeout: 1.7e12 }),
      "rescheduleTimeout must be at most 9223372036.854776 seconds, not 1700000000000",
    ],
    [
      "a reason that is not a string",
      () => RetryDecision.fail(untyped<string>(42)),
      "reason must be a string, not 42",
    ],
    [
      "a reschedule with no bound",
      () => RetryDecision.reschedule({ delay: 10 }),
      "needs maxReschedules, rescheduleTimeout or both",
    ],
    [
      "maxReschedules of 0",
      () => RetryDecision.reschedule({ maxReschedules: 0 }),
      "maxReschedules must be an integer of 1 or more, not 0",
    ],
    [
      "a fractional maxReschedules",
      () => RetryDecision.reschedule({ maxReschedules: 0.5 }),
      "not 0.5",
    ],
    [
      "a rescheduleTimeout of 0",
      () => RetryDecision.reschedule({ rescheduleTimeout: 0 }),
      "rescheduleTimeout must be a finite number of seconds above 0, not 0",
    ],
    [
      "an infinite rescheduleTimeout",
      () => RetryDecision.reschedule({ rescheduleTimeout: Infinity }),
      "not Infinity",
    ],
    [
      "an unknown option",
      () => RetryDecision.retry({ dealy: 5 } as { delay?: number }),
      'Unknown option "dealy" for RetryDecision.retry()',
    ],
    [
      "a reschedule without options",
      () => (RetryDecision.reschedule as (options?: unknown) => unknown)(),
      "RetryDecision.reschedule() takes an object, not an undefined",
    ],
  ])("rejects %s", (_name, build, message) => {
    expect(build).toThrow(message);
  });

  it("offers a reason on retry, fail and reschedule and none on default", () => {
    expectTypeOf(RetryDecision.retry)
      .parameter(0)
      .toEqualTypeOf<{ delay?: number; reason?: string } | undefined>();
    expectTypeOf(RetryDecision.fail).parameters.toEqualTypeOf<[reason?: string]>();
    expectTypeOf(RetryDecision.default).parameters.toEqualTypeOf<[]>();
    expectTypeOf(RetryDecision.reschedule).returns.toEqualTypeOf<RetryDecision>();
    // @ts-expect-error default() takes no reason.
    expect(RetryDecision.default("why")).toEqual({ action: "default" });
  });
});

describe("validateDecision", () => {
  it("returns a frozen copy of a valid decision, without keys it does not know", () => {
    const given = { action: "retry", delay: 5, reason: "slow", extra: true };

    const checked = validateDecision(given);

    expect(checked).toEqual({ action: "retry", delay: 5, reason: "slow" });
    expect(checked).not.toBe(given);
    expect(Object.isFrozen(checked)).toBe(true);
  });

  it("accepts a reason on a default, as a supervisor reply carries one", () => {
    expect(validateDecision({ action: "default", reason: "retry policy timed out" })).toEqual({
      action: "default",
      reason: "retry policy timed out",
    });
  });

  it.each([
    ["undefined", undefined],
    ["null", null],
    ["a string", "retry"],
    ["an array", []],
    ["an unknown action", { action: "skip" }],
    ["no action", {}],
    ["a delay on a fail", { action: "fail", delay: 1 }],
    ["a delay on a default", { action: "default", delay: 1 }],
    ["a bound on a retry", { action: "retry", maxReschedules: 1 }],
    ["a timeout on a fail", { action: "fail", rescheduleTimeout: 1 }],
    ["a negative delay", { action: "retry", delay: -0.1 }],
    ["a non-finite delay", { action: "reschedule", delay: Infinity, maxReschedules: 1 }],
    ["a delay Airflow cannot store", { action: "retry", delay: 1.7e12 }],
    ["a timeout Airflow cannot store", { action: "reschedule", rescheduleTimeout: 1.7e12 }],
    ["a reason that is not a string", { action: "retry", reason: 5 }],
    ["a reschedule with no bound", { action: "reschedule", delay: 5 }],
    ["a fractional bound", { action: "reschedule", maxReschedules: 1.5 }],
    ["a zero bound", { action: "reschedule", maxReschedules: 0 }],
    ["a zero timeout", { action: "reschedule", rescheduleTimeout: 0 }],
  ])("returns undefined for %s", (_name, value) => {
    expect(validateDecision(value)).toBeUndefined();
  });

  it("does not throw when reading the value does", () => {
    const hostile = {
      get action(): string {
        throw new Error("boom");
      },
    };

    expect(validateDecision(hostile)).toBeUndefined();
  });
});

describe("RetryRule", () => {
  it("matches a class and its subclasses by default", () => {
    const rule = RetryRule.on(HttpError, RetryDecision.retry({ delay: 60 }));

    expect(retryRuleForm(rule)).toEqual({
      errors: [HttpError],
      matchSubclasses: true,
      decision: { action: "retry", delay: 60 },
    });
  });

  it("takes an array of classes, and only the class itself when told so", () => {
    const rule = RetryRule.on([HttpError, NotFoundError], RetryDecision.fail(), {
      matchSubclasses: false,
    });

    expect(retryRuleForm(rule)).toMatchObject({
      errors: [HttpError, NotFoundError],
      matchSubclasses: false,
    });
  });

  it("matches any thrown value with otherwise", () => {
    expect(retryRuleForm(RetryRule.otherwise(RetryDecision.default()))).toEqual({
      errors: undefined,
      matchSubclasses: true,
      decision: { action: "default" },
    });
  });

  it("accepts the abstract and the plain function classes", () => {
    abstract class Base extends Error {}
    function Legacy(this: object) {}

    expect(() => RetryRule.on(Base, RetryDecision.fail())).not.toThrow();
    expect(() => RetryRule.on(untyped<ErrorClass>(Legacy), RetryDecision.fail())).not.toThrow();
    expect(() => RetryRule.on(Error, RetryDecision.fail())).not.toThrow();
  });

  it("stores a copy of the classes and of the decision", () => {
    const classes = [HttpError];
    const decision = { action: "retry", delay: 1 } as RetryDecision;

    const form = retryRuleForm(RetryRule.on(classes, decision));
    classes.push(NotFoundError);

    expect(form.errors).toEqual([HttpError]);
    expect(form.decision).not.toBe(decision);
    expect(Object.isFrozen(form.decision)).toBe(true);
  });

  it.each([
    [
      "an empty array",
      () => RetryRule.on([], RetryDecision.fail()),
      "needs at least one error class",
    ],
    [
      "an arrow function",
      () =>
        RetryRule.on(
          untyped<ErrorClass>(() => undefined),
          RetryDecision.fail(),
        ),
      "takes error classes, not a function",
    ],
    [
      "a string",
      () => RetryRule.on(untyped<ErrorClass>("HttpError"), RetryDecision.fail()),
      "takes error classes, not a string",
    ],
    [
      "an array holding a non-class",
      () => RetryRule.on([HttpError, untyped<ErrorClass>(5)], RetryDecision.fail()),
      "takes error classes, not a number",
    ],
    [
      "a decision that is not one",
      () => RetryRule.on(HttpError, untyped<RetryDecision>("retry")),
      "takes a decision such as RetryDecision.retry(), not a string",
    ],
    [
      "an invalid decision",
      () => RetryRule.on(HttpError, { action: "retry", delay: -1 } as RetryDecision),
      "RetryRule.on(): delay must be a finite number",
    ],
    [
      "an unknown option",
      () =>
        RetryRule.on(HttpError, RetryDecision.fail(), { matchSubclass: false } as {
          matchSubclasses?: boolean;
        }),
      'Unknown option "matchSubclass" for RetryRule.on()',
    ],
    [
      "a matchSubclasses that is not a boolean",
      () =>
        RetryRule.on(HttpError, RetryDecision.fail(), {
          matchSubclasses: untyped<boolean>("no"),
        }),
      "matchSubclasses must be a boolean, not a string",
    ],
    [
      "an otherwise with no decision",
      () => RetryRule.otherwise(untyped<RetryDecision>(undefined)),
      "RetryRule.otherwise() takes a decision",
    ],
  ])("rejects %s", (_name, build, message) => {
    expect(build).toThrow(message);
  });
});

describe("RetryPolicy.rules", () => {
  it("keeps the rules in order", () => {
    const first = RetryRule.on(HttpError, RetryDecision.retry());
    const last = RetryRule.otherwise(RetryDecision.fail());

    const policy = RetryPolicy.rules(first, last);

    expect(policy).toBeInstanceOf(RulesPolicy);
    expect(retryRulesOf(policy)).toEqual([first, last]);
    expect(Object.isFrozen(retryRulesOf(policy))).toBe(true);
    expect(retryPolicyKind(policy)).toBe("rules");
  });

  it("takes no rules, which decide nothing, as in Python, Go and Java", () => {
    const policy = RetryPolicy.rules();

    expect(retryRulesOf(policy)).toEqual([]);
    expect(retryPolicyKind(policy)).toBe("rules");
  });

  it("takes rules only", () => {
    expect(() => RetryPolicy.rules(untyped<RetryRule>(RetryDecision.fail()))).toThrow(
      "RetryPolicy.rules() takes RetryRule values, not an object",
    );
  });

  it("names a second copy of the package", () => {
    const stray = Object.create(null) as object;
    brand(stray, "RetryRule");

    expect(() => RetryPolicy.rules(stray as RetryRule)).toThrow(
      "comes from a different copy of @apache-airflow/ts-sdk",
    );
  });
});

describe("RetryPolicy.chain", () => {
  const fn: RetryPolicyFn = () => RetryDecision.default();
  const rules = RetryPolicy.rules(RetryRule.otherwise(RetryDecision.default()));

  it("holds functions, rule policies and chains in order", () => {
    const inner = RetryPolicy.chain(fn);

    const chain = RetryPolicy.chain(fn, rules, inner);

    expect(chain).toBeInstanceOf(ChainPolicy);
    expect(retryChainOf(chain)).toEqual([fn, rules, inner]);
    expect(Object.isFrozen(retryChainOf(chain))).toBe(true);
    expect(retryPolicyKind(chain)).toBe("chain");
  });

  it("needs a policy", () => {
    expect(() => RetryPolicy.chain()).toThrow("RetryPolicy.chain() needs at least one policy");
  });

  it("rejects none, which only a task takes", () => {
    expect(() =>
      // @ts-expect-error a NoRetryPolicy is not a RetryPolicy.
      RetryPolicy.chain(fn, RetryPolicy.none()),
    ).toThrow("cannot hold RetryPolicy.none()");
  });

  it.each([
    ["a rule", RetryRule.otherwise(RetryDecision.default()), "not a RetryRule"],
    ["a decision", RetryDecision.retry(), "not an object"],
    ["a string", "my_policies.orders_classifier", "not a string"],
    ["null", null, "not null"],
  ])("rejects %s", (_name, value, message) => {
    expect(() => RetryPolicy.chain(untyped<RetryPolicy>(value))).toThrow(
      `RetryPolicy.chain() policy must be a function, RetryPolicy.rules(...) or RetryPolicy.chain(...), ${message}`,
    );
  });

  it("names a second copy of the package", () => {
    const stray = Object.create(null) as object;
    brand(stray, "ChainPolicy");

    expect(() => RetryPolicy.chain(stray as ChainPolicy)).toThrow(
      "comes from a different copy of @apache-airflow/ts-sdk",
    );
  });
});

describe("RetryPolicy.none", () => {
  it("is a NoRetryPolicy and not a policy", () => {
    const none = RetryPolicy.none();

    expect(none).toBeInstanceOf(NoRetryPolicy);
    expect(retryPolicyKind(none)).toBe("none");
    expectTypeOf(none).not.toMatchTypeOf<RetryPolicy>();
    expectTypeOf<RetryPolicy>().not.toMatchTypeOf<NoRetryPolicy>();
    expectTypeOf<string>().not.toMatchTypeOf<NoRetryPolicy>();
  });
});

describe("retryPolicyKind", () => {
  it("tells the kinds apart, and rejects anything else", () => {
    const rules = RetryPolicy.rules(RetryRule.otherwise(RetryDecision.default()));

    expect(retryPolicyKind(() => RetryDecision.default())).toBe("function");
    expect(retryPolicyKind(async () => RetryDecision.default())).toBe("function");
    expect(retryPolicyKind(rules)).toBe("rules");
    expect(retryPolicyKind(RetryPolicy.chain(rules))).toBe("chain");
    expect(retryPolicyKind(RetryPolicy.none())).toBe("none");
    for (const value of [undefined, null, "fn", 1, {}, [], RetryDecision.fail()]) {
      expect(retryPolicyKind(value)).toBeUndefined();
    }
  });
});

describe("RetryContext", () => {
  it("carries the try, the retries and the task's context", () => {
    expectTypeOf<RetryContext>().toEqualTypeOf<{
      readonly tryNumber: number;
      readonly maxTries: number;
      readonly ti: TaskContext;
    }>();
    expectTypeOf<RetryPolicyFn>().parameters.toEqualTypeOf<[error: unknown, ctx: RetryContext]>();
    expectTypeOf<RetryPolicyFn>().returns.toEqualTypeOf<RetryDecision | Promise<RetryDecision>>();
  });
});
