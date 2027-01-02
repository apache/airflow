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

// Retry policies on a Dag declared in TypeScript.
//
// The Dag's policy fails an `AuthError`, and each task meets it in another way: one inherits it, one
// replaces it, one opts out of it, and one throws `FailTaskError` to fail without asking it. The tasks
// are independent, so the tries of each show what its policy decided. A task fails on purpose, so the
// Dag has no schedule and runs only when triggered.

import {
  Dag,
  FailTaskError,
  getContext,
  RetryDecision,
  RetryPolicy,
  RetryRule,
} from "@apache-airflow/ts-sdk";

/** An error a retry can never fix. */
class AuthError extends Error {}

export const dag = new Dag("typescript_retry_policy_example", {
  tags: ["typescript", "retry-policy"],
  description: "Retry policies declared in TypeScript. Some tasks fail on purpose.",
  queue: "typescript",
  retryPolicy: RetryPolicy.rules(RetryRule.on(AuthError, RetryDecision.fail("bad credentials"))),
});

const login = async () => {
  throw new AuthError("credentials of reports were rejected");
};

// The Dag's policy fails it on its first try, whatever its retries.
dag.task("login", login, undefined, { retries: 3 });

// Its own policy retries it at once, instead of after its hour of retryDelay, and it succeeds on its
// second try.
dag.task(
  "fetch_quotes",
  async () => {
    if (getContext().tryNumber === 1) throw new Error("429 Too Many Requests");
    return 42;
  },
  undefined,
  {
    retries: 2,
    retryDelay: 3600,
    retryPolicy: () => RetryDecision.retry({ delay: 0, reason: "rate limited" }),
  },
);

// Rescheduled twice without using a retry, then failed with the bound as its reason.
dag.task(
  "wait_for_cluster",
  async () => {
    throw new Error("cluster is busy");
  },
  undefined,
  {
    retries: 0,
    retryPolicy: RetryPolicy.rules(
      RetryRule.otherwise(
        RetryDecision.reschedule({ delay: 5, maxReschedules: 2, reason: "still busy" }),
      ),
    ),
  },
);

// Opted out of the Dag's policy, so its retries apply to the same error.
dag.task("login_without_policy", login, undefined, {
  retries: 1,
  retryDelay: 0,
  retryPolicy: RetryPolicy.none(),
});

// FailTaskError fails it without asking the Dag's policy and without using its retries.
dag.task(
  "check_region",
  async () => {
    throw new FailTaskError("REGION is not set");
  },
  undefined,
  { retries: 3 },
);
