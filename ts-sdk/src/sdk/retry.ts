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

// Retry policies, the authoring API. A policy looks at the error a task failed with and decides to
// retry, fail, reschedule, or leave it to the task's `retries`. It is a function, a rule policy or a
// chain. A task's policy replaces its Dag's, and the two never merge.

import { brand, DUPLICATE_COPY_HINT, hasBrand } from "./brand.js";
import { isPlainRecord } from "./plain-record.js";
import { describeType } from "./plain-json.js";
import type { TaskContext } from "./task.js";

// The options object of a builder: an object with no key but `known`.
function checkOptions(
  owner: string,
  options: unknown,
  known: readonly string[],
): Readonly<Record<string, unknown>> {
  if (!isPlainRecord(options)) {
    throw new Error(`${owner} takes an object, not ${describeType(options)}`);
  }
  for (const key of Reflect.ownKeys(options)) {
    if (typeof key !== "string" || !known.includes(key)) {
      throw new Error(`Unknown option "${String(key)}" for ${owner}`);
    }
  }
  return options;
}

/**
 * Throw this to fail the task at once. The task's retry policy is not consulted and its remaining
 * retries are not used, as Python's `AirflowFailException` does. A subclass does the same.
 */
export class FailTaskError extends Error {
  constructor(message = "Task failed", options?: ErrorOptions) {
    super(message, options);
    this.name = "FailTaskError";
  }
}

// On the prototype, so a subclass and an error from another copy of the package carry it too, and
// an unrelated class that happens to be called `FailTaskError` does not.
brand(FailTaskError.prototype, "FailTaskError");

/**
 * What a retry policy decides. Build one with {@link RetryDecision}. Delays and the reschedule
 * timeout are in seconds.
 *
 * - `retry` runs the task again after `delay`, if the task has a retry left.
 * - `fail` fails the task.
 * - `reschedule` runs the task again after `delay` without using a retry, until
 *   `maxReschedules` or `rescheduleTimeout` is reached. Then the task's own retries apply.
 * - `default` applies the task's own retries. The runtime also uses it when a policy fails.
 *
 * The reason of a `retry` or a `fail` becomes the task instance's retry reason, and so does a
 * reschedule past its bound, with a reason that names the bound, such as
 * `Reschedule limit reached (max_reschedules=12)`. The reason of `default`, and of a reschedule
 * within its bounds, only goes to the task log. The error itself only goes to the task log too, so a
 * task that fails without a decision has no retry reason.
 */
export type RetryDecision =
  | { readonly action: "default"; readonly reason?: string }
  | { readonly action: "retry"; readonly delay?: number; readonly reason?: string }
  | { readonly action: "fail"; readonly reason?: string }
  | {
      readonly action: "reschedule";
      readonly delay?: number;
      readonly reason?: string;
      readonly maxReschedules?: number;
      readonly rescheduleTimeout?: number;
    };

interface DecisionFields {
  readonly action?: unknown;
  readonly delay?: unknown;
  readonly reason?: unknown;
  readonly maxReschedules?: unknown;
  readonly rescheduleTimeout?: unknown;
}

const DECISION_KEYS = ["delay", "reason", "maxReschedules", "rescheduleTimeout"] as const;

// The longest delay or reschedule timeout, `Long.MAX_VALUE` nanoseconds as in the Java SDK: about 292
// years. A longer one overflows the date the API server adds it to, or leaves the supervisor a
// reschedule date it cannot parse, and the decision is lost.
const MAX_SECONDS = 9_223_372_036.854776;

const show = (value: unknown): string =>
  typeof value === "number" ? String(value) : describeType(value);

// The one place that says what a valid decision is. The builders throw its answer, and the runtime
// checks a policy's return value with it, since a plain object can skip the builders.
function decisionProblem(fields: DecisionFields): string | undefined {
  const { action, delay, reason, maxReschedules, rescheduleTimeout } = fields;
  if (action !== "retry" && action !== "fail" && action !== "reschedule" && action !== "default") {
    return `action must be retry, fail, reschedule or default, not ${show(action)}`;
  }
  if (reason !== undefined && typeof reason !== "string") {
    return `reason must be a string, not ${show(reason)}`;
  }
  if (delay !== undefined) {
    if (action !== "retry" && action !== "reschedule") {
      return `delay applies only to retry and reschedule, not ${action}`;
    }
    if (typeof delay !== "number" || !Number.isFinite(delay) || delay < 0) {
      return `delay must be a finite number of seconds, 0 or more, not ${show(delay)}`;
    }
    if (delay > MAX_SECONDS) return `delay must be at most ${MAX_SECONDS} seconds, not ${delay}`;
  }
  if (action !== "reschedule") {
    if (maxReschedules !== undefined || rescheduleTimeout !== undefined) {
      return `maxReschedules and rescheduleTimeout apply only to reschedule, not ${action}`;
    }
    return undefined;
  }
  if (
    maxReschedules !== undefined &&
    (typeof maxReschedules !== "number" || !Number.isInteger(maxReschedules) || maxReschedules < 1)
  ) {
    return `maxReschedules must be an integer of 1 or more, not ${show(maxReschedules)}`;
  }
  if (
    rescheduleTimeout !== undefined &&
    (typeof rescheduleTimeout !== "number" ||
      !Number.isFinite(rescheduleTimeout) ||
      rescheduleTimeout <= 0)
  ) {
    return `rescheduleTimeout must be a finite number of seconds above 0, not ${show(rescheduleTimeout)}`;
  }
  if (rescheduleTimeout !== undefined && rescheduleTimeout > MAX_SECONDS) {
    return `rescheduleTimeout must be at most ${MAX_SECONDS} seconds, not ${rescheduleTimeout}`;
  }
  if (maxReschedules === undefined && rescheduleTimeout === undefined) {
    return "a reschedule needs maxReschedules, rescheduleTimeout or both, so that it cannot go on forever";
  }
  return undefined;
}

function freezeDecision(fields: DecisionFields): RetryDecision {
  const decision: Record<string, unknown> = { action: fields.action };
  for (const key of DECISION_KEYS) {
    if (fields[key] !== undefined) decision[key] = fields[key];
  }
  return Object.freeze(decision) as RetryDecision;
}

function buildDecision(label: string, fields: DecisionFields): RetryDecision {
  const problem = decisionProblem(fields);
  if (problem !== undefined) throw new Error(`${label}: ${problem}`);
  return freezeDecision(fields);
}

/**
 * Internal: `value` as a frozen decision, or `undefined` when it is not a valid one. Never throws,
 * so the runtime can use it on whatever a policy returned.
 */
export function validateDecision(value: unknown): RetryDecision | undefined {
  if (typeof value !== "object" || value === null) return undefined;
  try {
    const fields = value as DecisionFields;
    return decisionProblem(fields) === undefined ? freezeDecision(fields) : undefined;
  } catch {
    return undefined;
  }
}

/**
 * Builders of {@link RetryDecision}. Each throws on what Python's decisions reject, such as a
 * reschedule without a bound. It also throws on a negative or non-finite delay, which Python
 * accepts but core ADR-0021 has every SDK reject, and on a delay or `rescheduleTimeout` above
 * 9223372036.854776 seconds (`Long.MAX_VALUE` nanoseconds, about 292 years, as in the Java SDK),
 * since Airflow cannot store a date that far away.
 *
 * ```ts
 * RetryDecision.retry({ delay: 30, reason: "rate limited" });
 * RetryDecision.reschedule({ delay: 300, maxReschedules: 12 });
 * ```
 */
export const RetryDecision = Object.freeze({
  /** Run the task again after `delay` seconds, if it has a retry left. */
  retry(options: { delay?: number; reason?: string } = {}): RetryDecision {
    const label = "RetryDecision.retry()";
    return buildDecision(label, {
      action: "retry",
      ...checkOptions(label, options, ["delay", "reason"]),
    });
  },
  /** Fail the task without using its retries. */
  fail(reason?: string): RetryDecision {
    return buildDecision("RetryDecision.fail()", { action: "fail", reason });
  },
  /**
   * Run the task again after `delay` seconds without using a retry. Set `maxReschedules`,
   * `rescheduleTimeout` or both. Past a bound, the task's own retries apply. The timeout counts
   * from the first reschedule of the try.
   */
  reschedule(options: {
    delay?: number;
    reason?: string;
    maxReschedules?: number;
    rescheduleTimeout?: number;
  }): RetryDecision {
    const label = "RetryDecision.reschedule()";
    return buildDecision(label, {
      action: "reschedule",
      ...checkOptions(label, options, ["delay", "reason", "maxReschedules", "rescheduleTimeout"]),
    });
  },
  /** Leave it to the task's own retries. */
  default(): RetryDecision {
    return freezeDecision({ action: "default" });
  },
});

/** A class a rule matches an error against. */
export type ErrorClass = abstract new (...args: never[]) => Error;

interface RuleForm {
  /** The classes the rule matches, or `undefined` for a rule that matches any thrown value. */
  readonly errors: readonly ErrorClass[] | undefined;
  readonly matchSubclasses: boolean;
  readonly decision: RetryDecision;
}

let ruleFormOf: (rule: RetryRule) => RuleForm;

function isErrorClass(value: unknown): value is ErrorClass {
  if (typeof value !== "function") return false;
  const { prototype } = value as { prototype?: unknown };
  return typeof prototype === "object" && prototype !== null;
}

function decisionOf(label: string, value: unknown): RetryDecision {
  if (typeof value !== "object" || value === null) {
    throw new Error(
      `${label} takes a decision such as RetryDecision.retry(), not ${describeType(value)}`,
    );
  }
  return buildDecision(label, value as DecisionFields);
}

/**
 * One rule of a rule policy: an error class and the decision for it. Build it with
 * `RetryRule.on` or `RetryRule.otherwise`.
 */
export class RetryRule {
  readonly #form: RuleForm;

  static {
    ruleFormOf = (rule) => rule.#form;
  }

  private constructor(form: RuleForm) {
    brand(this, "RetryRule");
    this.#form = form;
  }

  /**
   * Decide `decision` for an error of the class, or of any class in the array. A rule matches
   * subclasses, as `instanceof` does. With `matchSubclasses: false` it matches only an error whose
   * constructor is the class itself. A decision with no reason gets `Matched rule for <ErrorType>`.
   *
   * `instanceof` does not match an error from another realm, or one made by a second copy of the
   * same package, so a rule cannot match such an error. Use a function that checks `error.name` for
   * one.
   *
   * ```ts
   * RetryRule.on([TimeoutError, ConnectionResetError], RetryDecision.retry({ delay: 30 }));
   * ```
   */
  static on(
    error: ErrorClass | readonly ErrorClass[],
    decision: RetryDecision,
    options?: { matchSubclasses?: boolean },
  ): RetryRule {
    const label = "RetryRule.on()";
    const classes: readonly unknown[] = Array.isArray(error) ? (error as unknown[]) : [error];
    if (classes.length === 0) throw new Error(`${label} needs at least one error class`);
    for (const item of classes) {
      if (!isErrorClass(item)) {
        throw new Error(`${label} takes error classes, not ${describeType(item)}`);
      }
    }
    const { matchSubclasses = true } =
      options === undefined ? {} : checkOptions(label, options, ["matchSubclasses"]);
    if (typeof matchSubclasses !== "boolean") {
      throw new Error(
        `${label} matchSubclasses must be a boolean, not ${describeType(matchSubclasses)}`,
      );
    }
    return new RetryRule({
      errors: [...(classes as readonly ErrorClass[])],
      matchSubclasses,
      decision: decisionOf(label, decision),
    });
  }

  /** Decide `decision` for any thrown value. Put it last, since the first matching rule wins. */
  static otherwise(decision: RetryDecision): RetryRule {
    return new RetryRule({
      errors: undefined,
      matchSubclasses: true,
      decision: decisionOf("RetryRule.otherwise()", decision),
    });
  }
}

/** Internal: what a rule matches and decides. */
export function retryRuleForm(rule: RetryRule): RuleForm {
  return ruleFormOf(rule);
}

/**
 * The context a policy function reads besides the error. `tryNumber` is the try that failed,
 * 1 for the first, and `maxTries` the retries the task allows, so the last try is `maxTries + 1`.
 */
export interface RetryContext {
  readonly tryNumber: number;
  readonly maxTries: number;
  /**
   * The context of the task that failed, as `getContext()` returns it. Its `signal` has fired when
   * the task timed out, so a policy that makes a request of its own does not pass it on.
   */
  readonly ti: TaskContext;
}

/**
 * A policy written as a function. It gets the thrown value, which JavaScript lets be anything, so
 * check it before reading it. It may be async. A function that throws counts as `default`.
 */
export type RetryPolicyFn = (
  error: unknown,
  ctx: RetryContext,
) => RetryDecision | Promise<RetryDecision>;

let rulesOf: (policy: RulesPolicy) => readonly RetryRule[];
let chainOf: (policy: ChainPolicy) => readonly RetryPolicy[];

/** A policy built by `RetryPolicy.rules`. It is opaque. */
export class RulesPolicy {
  readonly #rules: readonly RetryRule[];

  static {
    rulesOf = (policy) => policy.#rules;
  }

  /** @internal Built by `RetryPolicy.rules`, never by an author. */
  constructor(rules: readonly RetryRule[]) {
    brand(this, "RulesPolicy");
    this.#rules = Object.freeze([...rules]);
  }
}

/** A policy built by `RetryPolicy.chain`. It is opaque. */
export class ChainPolicy {
  readonly #policies: readonly RetryPolicy[];

  static {
    chainOf = (policy) => policy.#policies;
  }

  /** @internal Built by `RetryPolicy.chain`, never by an author. */
  constructor(policies: readonly RetryPolicy[]) {
    brand(this, "ChainPolicy");
    this.#policies = Object.freeze([...policies]);
  }
}

declare const NONE_POLICY: unique symbol;

/** What `RetryPolicy.none()` returns. It is not a {@link RetryPolicy}, so only a task takes it. */
export class NoRetryPolicy {
  /** @internal Never set. It makes the type distinct from every other object. */
  declare readonly [NONE_POLICY]: true;

  /** @internal Built by `RetryPolicy.none`, never by an author. */
  constructor() {
    brand(this, "NoRetryPolicy");
  }
}

/** Internal: the rules of a rule policy, in the order they were given. */
export function retryRulesOf(policy: RulesPolicy): readonly RetryRule[] {
  return rulesOf(policy);
}

/** Internal: the policies of a chain, in the order they were given. */
export function retryChainOf(policy: ChainPolicy): readonly RetryPolicy[] {
  return chainOf(policy);
}

/**
 * Decides what happens when a task fails. It is a function, a rule policy or a chain. Set it as
 * `retryPolicy` on a Dag or a task. A task's own policy replaces the Dag's, and the two never merge.
 * `RetryPolicy.none()`, which only a task takes, opts a task out of the Dag's policy, as
 * `retry_policy=None` does in Python. A task of `dag.if`, `dag.switch`, `dag.setup` and
 * `dag.teardown`, and the gate of a loop, take `retryPolicy` as any task does. A stub `TaskHandler`
 * of a Python Dag takes none: `@task.stub` has no `retry_policy`, and the `TaskHandler` constructor
 * throws when it gets a fourth argument.
 *
 * A policy is asked about an error of the task's handler, of reading its arguments, of a
 * `triggerDagRun` or human-in-the-loop task, and of the `until` handler of a loop's gate, and about
 * a task that ran past its `executionTimeout`. It is also asked, as in Python, about the error a
 * task throws after Airflow stops it. It is not asked when the gate of a loop fails on its own, which
 * is never retried. A policy that throws, or returns something that is not a decision, counts as
 * `default`, and a chain asks its next policy.
 *
 * A policy runs once the task's handler has returned or thrown. After an `executionTimeout`, it runs
 * when the handler finishes or Airflow's SIGTERM arrives, and the runtime exits 30 seconds after the
 * SIGTERM, sooner when `[core] killed_task_cleanup_time` is shorter, so keep it quick. A handler that
 * has not finished then is left running beside its policy. The same 30 seconds apply after any
 * SIGTERM, not only one after a timeout, so a policy still running then gives no decision.
 */
export type RetryPolicy = RetryPolicyFn | RulesPolicy | ChainPolicy;

/** Internal: how the runtime evaluates a policy. */
export type RetryPolicyKind = "function" | "rules" | "chain" | "none";

/** Internal: the kind of `value`, or `undefined` when it is neither a policy nor none. */
export function retryPolicyKind(value: unknown): RetryPolicyKind | undefined {
  if (typeof value === "function") return "function";
  if (value instanceof RulesPolicy) return "rules";
  if (value instanceof ChainPolicy) return "chain";
  if (value instanceof NoRetryPolicy) return "none";
  return undefined;
}

const POLICY_BRANDS = ["RulesPolicy", "ChainPolicy", "NoRetryPolicy"];

/** Internal: the error for a value that is not a policy. `label` names the value. */
export function notARetryPolicy(label: string, value: unknown): Error {
  if (POLICY_BRANDS.some((name) => hasBrand(value, name))) {
    return new Error(`${label} ${DUPLICATE_COPY_HINT}`);
  }
  const given =
    value instanceof RetryRule
      ? "a RetryRule; RetryPolicy.rules() builds a policy from rules"
      : describeType(value);
  return new Error(
    `${label} must be a function, RetryPolicy.rules(...) or RetryPolicy.chain(...), not ${given}`,
  );
}

/**
 * Internal: check the `retryPolicy` of a spec. `owner` names the Dag or the task in an error, and
 * `allowNone` is set for a task, the only owner `RetryPolicy.none()` makes sense on.
 */
export function checkRetryPolicy(owner: string, value: unknown, allowNone: boolean): void {
  if (value === undefined) return;
  const label = `retryPolicy in the spec for ${owner}`;
  const kind = retryPolicyKind(value);
  if (kind === undefined) throw notARetryPolicy(label, value);
  if (kind === "none" && !allowNone) {
    throw new Error(
      `${label} cannot be RetryPolicy.none(), which is accepted only on a task, to opt out of the Dag's policy`,
    );
  }
}

/**
 * Builders of {@link RetryPolicy}.
 *
 * ```ts
 * RetryPolicy.chain(
 *   RetryPolicy.rules(
 *     RetryRule.on(AuthError, RetryDecision.fail("bad credentials")),
 *     RetryRule.on(TimeoutError, RetryDecision.retry({ delay: 30 })),
 *   ),
 *   (error) => (isRateLimited(error) ? RetryDecision.retry({ delay: 60 }) : RetryDecision.default()),
 * );
 * ```
 */
export const RetryPolicy = Object.freeze({
  /**
   * Try the rules in order. The first rule that matches decides, and an error that matches none
   * gives `default`, as does a policy with no rules.
   */
  rules(...rules: RetryRule[]): RulesPolicy {
    const label = "RetryPolicy.rules()";
    for (const rule of rules) {
      if (rule instanceof RetryRule) continue;
      throw hasBrand(rule, "RetryRule")
        ? new Error(`${label} ${DUPLICATE_COPY_HINT}`)
        : new Error(`${label} takes RetryRule values, not ${describeType(rule)}`);
    }
    return new RulesPolicy(rules);
  },
  /**
   * Ask the policies in order. The first decision other than `default` wins, and a policy that
   * throws counts as `default`. It takes functions, rule policies and chains. The reason names the
   * policy that decided, such as `RetryRules: bad credentials (after RetryPolicyFunc: no decision)`,
   * as Python's `ChainRetryPolicy` does.
   */
  chain(...policies: RetryPolicy[]): ChainPolicy {
    const label = "RetryPolicy.chain()";
    if (policies.length === 0) throw new Error(`${label} needs at least one policy`);
    for (const policy of policies) {
      const kind = retryPolicyKind(policy);
      if (kind === "none") {
        throw new Error(
          `${label} cannot hold RetryPolicy.none(), which only a task takes to opt out of the Dag's policy`,
        );
      }
      if (kind === undefined) throw notARetryPolicy(`${label} policy`, policy);
    }
    return new ChainPolicy(policies);
  },
  /** Opt a task out of the Dag's policy, so that only the task's `retries` apply. Only a task takes it. */
  none(): NoRetryPolicy {
    return new NoRetryPolicy();
  },
});
