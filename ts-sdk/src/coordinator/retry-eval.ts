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

// How a failed task's retry policy is evaluated, and how its decision becomes the message that ends
// the task. Both are ports of Python's `ExceptionRetryPolicy`, `ChainRetryPolicy` and
// `_handle_current_task_failed`, so a policy decides the same way in either language. See
// airflow-core/adr/lang-sdk/0021-retry-policies-across-lang-sdks.md.
//
// Nothing here talks to the supervisor or reads the environment: `failure.ts` supplies both.

import { types } from "node:util";

import type { LoopDecisionPayload } from "../generated/supervisor.js";
import { errorMessage, errorStack } from "../sdk/error-message.js";
import {
  retryChainOf,
  retryRuleForm,
  retryRulesOf,
  RulesPolicy,
  validateDecision,
  type RetryContext,
  type RetryDecision,
  type RetryPolicy,
} from "../sdk/retry.js";
import type { LogChannel } from "./log-channel.js";
import type { RuntimeRescheduleTask, RuntimeRetryTask, RuntimeTaskState } from "./protocol.js";

/** What a policy's decision and the task log say about a thrown value. */
export interface ErrorDescription {
  /** The error's type first, then its prototype chain up to `Error`. */
  readonly errorTypes: readonly string[];
  readonly message: string;
  readonly stack: string | null;
}

/** The messages that can end a failed task. */
export type FailureOutcome = RuntimeRetryTask | RuntimeTaskState | RuntimeRescheduleTask;

const MAX_PROTOTYPE_DEPTH = 100;

function isError(value: unknown): boolean {
  return value instanceof Error || types.isNativeError(value);
}

function constructorName(proto: object): string {
  try {
    const ctor: unknown = Object.getOwnPropertyDescriptor(proto, "constructor")?.value;
    const name = typeof ctor === "function" ? (ctor as { name?: unknown }).name : undefined;
    return typeof name === "string" ? name : "";
  } catch {
    return "";
  }
}

// The names stop at `Error`, which every error class reaches, so a realm's own `Object` is left out.
function errorTypesOf(value: unknown): string[] {
  if (!isError(value)) return [typeof value];
  const names: string[] = [];
  let proto: unknown = Object.getPrototypeOf(value);
  for (let depth = 0; typeof proto === "object" && proto !== null; depth += 1) {
    if (depth >= MAX_PROTOTYPE_DEPTH) break;
    const name = constructorName(proto);
    if (name !== "") names.push(name);
    if (name === "Error") break;
    proto = Object.getPrototypeOf(proto);
  }
  return names.length > 0 ? names : ["Error"];
}

/**
 * Internal: what a thrown value is, for a policy. JavaScript lets code throw anything, so a value
 * that is not an `Error` is described by its `typeof`.
 */
export function describeError(err: unknown): ErrorDescription {
  return { errorTypes: errorTypesOf(err), message: errorMessage(err), stack: errorStack(err) };
}

/** Internal: whether `err` is a `FailTaskError`, or a subclass of one, from any copy of the package. */
export function isFailTaskError(err: unknown): boolean {
  return errorTypesOf(err).includes("FailTaskError");
}

/** What evaluating a policy needs besides the error. */
export interface PolicyDeps {
  readonly log: Pick<LogChannel, "error">;
}

const DEFAULT_DECISION: RetryDecision = Object.freeze({ action: "default" });

function defaultWith(reason: string): RetryDecision {
  return Object.freeze({ action: "default", reason });
}

function withReason(decision: RetryDecision, reason: string): RetryDecision {
  return Object.freeze({ ...decision, reason }) as RetryDecision;
}

// Python's `reason or fallback`: an empty reason counts as none.
function reasonOr(decision: RetryDecision, fallback: string): string {
  return decision.reason !== undefined && decision.reason !== "" ? decision.reason : fallback;
}

function policyName(policy: RetryPolicy): string {
  if (typeof policy === "function") return "RetryPolicyFunc";
  return policy instanceof RulesPolicy ? "RetryRules" : "RetryChain";
}

/**
 * Internal: the decision of `policy` for a task that failed with `err`. A policy that throws, or
 * returns a value that is not a valid decision, counts as `default`, so this never rejects for what
 * a policy did. The decision's reason is the one to report: a chain names the policy that decided.
 */
export async function evaluatePolicy(
  policy: RetryPolicy,
  err: unknown,
  ctx: RetryContext,
  deps: PolicyDeps,
): Promise<RetryDecision> {
  const error = describeError(err);
  const name = policyName(policy);

  if (typeof policy === "function") {
    let returned: unknown;
    try {
      returned = await policy(err, ctx);
    } catch (thrown) {
      const raised = describeError(thrown);
      deps.log.error("Retry policy raised", {
        policy: name,
        error: raised.message,
        stack: raised.stack,
      });
      return defaultWith(`raised ${raised.errorTypes[0]}`);
    }
    return checked(returned, name, deps);
  }

  if (policy instanceof RulesPolicy) {
    for (const rule of retryRulesOf(policy)) {
      const { errors, matchSubclasses, decision } = retryRuleForm(rule);
      const matched =
        errors === undefined ||
        errors.some((cls) =>
          matchSubclasses
            ? err instanceof cls
            : typeof err === "object" &&
              err !== null &&
              Object.getPrototypeOf(err)?.constructor === cls,
        );
      if (matched)
        return withReason(decision, reasonOr(decision, `Matched rule for ${error.errorTypes[0]}`));
    }
    return DEFAULT_DECISION;
  }

  // A chain: the first decision other than `default` wins.
  const trail: string[] = [];
  for (const member of retryChainOf(policy)) {
    const memberName = policyName(member);
    const decision = await evaluatePolicy(member, err, ctx, deps);
    if (decision.action === "default") {
      trail.push(`${memberName}: ${reasonOr(decision, "no decision")}`);
      continue;
    }
    const reason = `${memberName}: ${reasonOr(decision, decision.action)}`;
    return withReason(
      decision,
      trail.length > 0 ? `${reason} (after ${trail.join("; ")})` : reason,
    );
  }
  return defaultWith(`no policy decided (${trail.join("; ")})`);
}

function checked(returned: unknown, name: string, deps: PolicyDeps): RetryDecision {
  const decision = validateDecision(returned);
  if (decision !== undefined) return decision;
  deps.log.error("Retry policy returned something that is not a valid decision", {
    policy: name,
    returned: describeReturned(returned),
  });
  return defaultWith("invalid decision");
}

// String() throws for an object without a prototype, and the chain must still ask its next policy.
function describeReturned(returned: unknown): string {
  try {
    return String(returned);
  } catch {
    return Object.prototype.toString.call(returned);
  }
}

/** Internal: Python's `str(timedelta(seconds=seconds))`, which names a reschedule timeout. */
export function pyTimedelta(seconds: number): string {
  const MICROSECONDS_PER_SECOND = 1_000_000;
  // timedelta rounds a fraction of a microsecond half to even.
  const scaled = seconds * MICROSECONDS_PER_SECOND;
  const floor = Math.floor(scaled);
  const fraction = scaled - floor;
  const total = fraction > 0.5 || (fraction === 0.5 && floor % 2 === 1) ? floor + 1 : floor;
  const days = Math.floor(total / (86_400 * MICROSECONDS_PER_SECOND));
  const inDay = total - days * 86_400 * MICROSECONDS_PER_SECOND;
  const wholeSeconds = Math.floor(inDay / MICROSECONDS_PER_SECOND);
  const micros = inDay - wholeSeconds * MICROSECONDS_PER_SECOND;
  const pad = (value: number) => String(value).padStart(2, "0");
  let text =
    `${Math.floor(wholeSeconds / 3600)}:${pad(Math.floor((wholeSeconds % 3600) / 60))}` +
    `:${pad(wholeSeconds % 60)}`;
  if (micros > 0) text += `.${String(micros).padStart(6, "0")}`;
  if (days > 0) text = `${days} day${days === 1 ? "" : "s"}, ${text}`;
  return text;
}

/** What turning a decision into a message needs to know about the task and the run. */
export interface OutcomeEnv {
  /** `ti_context.should_retry`: the task has a retry left. */
  readonly shouldRetry: boolean;
  readonly maxTries: number;
  /** The task's `retries`, or 0, as core reads a task that sets none. */
  readonly retries: number;
  /** The task's `retryDelay` in seconds, or 300, as core reads a task that sets none. */
  readonly retryDelay: number;
  /** How many times this try was rescheduled so far. */
  readonly rescheduleCount: number;
  /** `ti_context.first_task_reschedule_start_date`, for a server that sends it. */
  readonly firstRescheduleStart: Date | null;
  /** Ask the supervisor for the start date of the reschedules of try `tryNumber`. */
  lookupFirstReschedule(tryNumber: number): Promise<Date | null>;
  now(): Date;
  readonly log: Pick<LogChannel, "info" | "warning">;
}

/** The message that fails the task, with the policy's reason when it gave one. */
export function buildFailedState(
  options: { reason?: string; loopDecision?: LoopDecisionPayload } = {},
  endDate: Date = new Date(),
): RuntimeTaskState {
  const { reason, loopDecision } = options;
  return {
    type: "TaskState",
    state: "failed",
    end_date: endDate.toISOString(),
    ...(reason !== undefined && reason !== "" && { retry_reason: reason }),
    ...(loopDecision !== undefined && { loop_decision: loopDecision }),
  };
}

/** The message that ends the run and has Airflow run the task again at `date`. */
export function buildRescheduleTask(date: Date, endDate: Date = new Date()): RuntimeRescheduleTask {
  return {
    type: "RescheduleTask",
    state: "up_for_reschedule",
    reschedule_date: date.toISOString(),
    end_date: endDate.toISOString(),
  };
}

/** Internal: the standard logic of a failure: a retry when the task has one left, else failed. */
export function buildStandardFailure(
  shouldRetry: boolean,
  options: { delay?: number; reason?: string } = {},
  endDate: Date = new Date(),
): RuntimeRetryTask | RuntimeTaskState {
  const { delay, reason } = options;
  if (!shouldRetry)
    return buildFailedState({ ...(reason !== undefined && reason !== "" && { reason }) }, endDate);
  return {
    type: "RetryTask",
    end_date: endDate.toISOString(),
    ...(delay !== undefined && { retry_delay_seconds: delay }),
    ...(reason !== undefined && reason !== "" && { retry_reason: reason }),
  };
}

// A lone surrogate has no UTF-8 encoding, so a reason holding one would leave the supervisor unable
// to decode the message that ends the task, and a NUL would fail the database write of the reason.
function wellFormed(reason: string): string {
  return reason.replace(/\p{Surrogate}/gu, "\uFFFD").replaceAll("\0", "\uFFFD");
}

/**
 * Internal: the message a decision ends the task with, as Python's `_handle_current_task_failed`
 * builds it. Only a decision's reason, or the bound a reschedule ran into, becomes `retry_reason`.
 */
export async function buildOutcome(
  decision: RetryDecision,
  env: OutcomeEnv,
): Promise<FailureOutcome> {
  const reason = decision.reason === undefined ? undefined : wellFormed(decision.reason);
  switch (decision.action) {
    case "fail":
      return buildFailedState(
        { ...(reason !== undefined && reason !== "" && { reason }) },
        env.now(),
      );
    case "retry":
      return buildStandardFailure(
        env.shouldRetry,
        {
          ...(decision.delay !== undefined && { delay: decision.delay }),
          ...(reason !== undefined && reason !== "" && { reason }),
        },
        env.now(),
      );
    case "reschedule":
      return rescheduleOutcome(decision, reason, env);
    case "default":
      return buildStandardFailure(env.shouldRetry, {}, env.now());
  }
}

async function rescheduleOutcome(
  decision: Extract<RetryDecision, { action: "reschedule" }>,
  reason: string | undefined,
  env: OutcomeEnv,
): Promise<FailureOutcome> {
  let limit: string | undefined;
  try {
    limit = await rescheduleLimit(decision, env);
  } catch (err) {
    // Python would raise here. A failed lookup must not decide the task's fate, so it keeps the
    // standard logic.
    env.log.warning(
      "Cannot read when the task was first rescheduled, so the standard retry logic applies",
      {
        error: errorMessage(err),
      },
    );
    return buildStandardFailure(env.shouldRetry, {}, env.now());
  }
  const now = env.now();
  if (limit === undefined) {
    const delay = decision.delay ?? env.retryDelay;
    const date = new Date(now.getTime() + delay * 1000);
    env.log.info("Retry policy rescheduled the task", {
      reschedule_date: date.toISOString(),
      reschedule_count: env.rescheduleCount,
      ...(decision.maxReschedules !== undefined && { max_reschedules: decision.maxReschedules }),
      ...(decision.rescheduleTimeout !== undefined && {
        reschedule_timeout: decision.rescheduleTimeout,
      }),
    });
    return buildRescheduleTask(date, now);
  }
  env.log.info("Reschedule limit reached, applying the standard retry logic", { limit });
  const text = `Reschedule limit reached (${limit})`;
  return buildStandardFailure(
    env.shouldRetry,
    { reason: reason !== undefined && reason !== "" ? `${text}: ${reason}` : text },
    now,
  );
}

// Which bound stops a reschedule, or undefined when it may go ahead. Both bounds count every
// reschedule of this try, whatever caused it, and `max_reschedules` is checked first.
async function rescheduleLimit(
  decision: Extract<RetryDecision, { action: "reschedule" }>,
  env: OutcomeEnv,
): Promise<string | undefined> {
  const { maxReschedules, rescheduleTimeout } = decision;
  if (maxReschedules !== undefined && env.rescheduleCount >= maxReschedules) {
    return `max_reschedules=${maxReschedules}`;
  }
  if (rescheduleTimeout === undefined || env.rescheduleCount === 0) return undefined;
  const first =
    env.firstRescheduleStart ?? (await env.lookupFirstReschedule(env.maxTries - env.retries + 1));
  if (first !== null && env.now().getTime() - first.getTime() >= rescheduleTimeout * 1000) {
    return `reschedule_timeout=${pyTimedelta(rescheduleTimeout)}`;
  }
  return undefined;
}
