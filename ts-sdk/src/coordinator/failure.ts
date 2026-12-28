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

// The one place a failed task ends. Every failure the runtime reports as a retry, a failure or a
// reschedule goes through `handleFailure`: it skips the policy for a `FailTaskError`, asks the task's
// retry policy for the rest, and builds the message from the decision. The error's text goes to the
// task log only. See airflow-core/adr/lang-sdk/0021-retry-policies-across-lang-sdks.md.

import type { LoopDecisionPayload } from "../generated/supervisor.js";
import { getDagTaskRecords, getEffectiveRetryPolicy, type Dag } from "../sdk/dag.js";
import { errorMessage, errorStack } from "../sdk/error-message.js";
import type { RetryContext, RetryPolicy } from "../sdk/retry.js";
import type { TaskContext } from "../sdk/task.js";
import type { CoordinatorClient } from "./client.js";
import type { LogChannel } from "./log-channel.js";
import type { StartupDetails } from "./protocol.js";
import {
  buildFailedState,
  buildOutcome,
  buildStandardFailure,
  evaluatePolicy,
  isFailTaskError,
  type FailureOutcome,
} from "./retry-eval.js";

/** What a Dag says about how a task is retried. */
export interface RetrySettings {
  /** The task's policy, or else its Dag's. None when the task has no policy. */
  readonly policy?: RetryPolicy;
  /** The task's `retries`, when it sets them. */
  readonly retries?: number;
  /** The task's `retryDelay` in seconds, when it sets one. */
  readonly retryDelay?: number;
}

/** What `handleFailure` needs from the task run. */
export interface FailureHandler {
  readonly details: StartupDetails;
  readonly logs: LogChannel;
  readonly ctx: TaskContext;
  /** Asked for the first reschedule date of a task that a policy reschedules with a timeout. */
  readonly client: CoordinatorClient;
  /** None when the task cannot be found in the bundle, so the standard retry logic applies. */
  readonly retrySettings?: RetrySettings;
  /**
   * Whether Airflow stopped the task, by SIGTERM, before it failed. A timeout is not such a stop:
   * Python's policy sees an `AirflowTaskTimeout`, so the policy here sees the `TaskTimeoutError`.
   */
  stopped?(): boolean;
}

/** Internal: the retry settings of task `taskId` of `dag`, or none for a task of a Python Dag. */
export function retrySettingsOf(dag: Dag | undefined, taskId: string): RetrySettings | undefined {
  if (dag === undefined) return undefined;
  const spec = getDagTaskRecords(dag).get(taskId)?.spec;
  const policy = getEffectiveRetryPolicy(dag, taskId);
  return {
    ...(policy !== undefined && { policy }),
    ...(spec?.retries !== undefined && { retries: spec.retries }),
    ...(spec?.retryDelay !== undefined && { retryDelay: spec.retryDelay }),
  };
}

export interface FailureOptions {
  /** Set to `false` to skip the policy and the retry, as for a failure that a retry cannot fix. */
  readonly retry?: false;
  /** What a loop's gate tells core with its failure. */
  readonly loopDecision?: LoopDecisionPayload;
}

/**
 * The message that ends a task that failed with `err`, which may be any thrown value.
 *
 * A `FailTaskError` fails the task at once, and so does `retry: false`. A task that Airflow stopped,
 * and a task with no policy, take the standard logic: a retry when it has one left. Otherwise the
 * task's policy decides. A policy that throws, or a message that cannot be built, falls back to the
 * standard logic too, so a policy never fails the task for its own faults. The policy runs after the
 * task's code returned or was stopped, so an abort that already fired does not cut it short. Call it
 * once per failed task, outside the task's execution timeout.
 */
export async function handleFailure(
  handler: FailureHandler,
  err: unknown,
  options: FailureOptions = {},
): Promise<FailureOutcome> {
  const { details, logs, ctx, retrySettings } = handler;
  const shouldRetry = details.ti_context.should_retry === true;
  if (options.retry === false || isFailTaskError(err)) {
    return buildFailedState({
      ...(options.loopDecision !== undefined && { loopDecision: options.loopDecision }),
    });
  }
  const policy = retrySettings?.policy;
  // Python fails a task that Airflow stopped without asking its policy.
  if (policy === undefined || handler.stopped?.() === true) {
    return buildStandardFailure(shouldRetry);
  }
  try {
    const retryContext: RetryContext = Object.freeze({
      tryNumber: ctx.tryNumber,
      maxTries: details.ti_context.max_tries,
      ti: ctx,
    });
    const decision = await evaluatePolicy(policy, err, retryContext, { log: logs });
    logs.info("Retry policy decision", {
      task_id: ctx.taskId,
      action: decision.action,
      ...(decision.reason !== undefined && { reason: decision.reason }),
    });
    return await buildOutcome(decision, handler);
  } catch (evalError) {
    logs.error("Retry policy evaluation failed, so the standard retry logic applies", {
      task_id: ctx.taskId,
      error: errorMessage(evalError),
      stack: errorStack(evalError),
    });
    return buildStandardFailure(shouldRetry);
  }
}
