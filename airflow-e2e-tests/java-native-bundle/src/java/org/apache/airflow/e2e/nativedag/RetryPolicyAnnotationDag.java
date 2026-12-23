/*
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

// "native" is a Java keyword, so the native Dags live in "nativedag".
package org.apache.airflow.e2e.nativedag;

import static org.apache.airflow.e2e.NativeBundleBuilder.QUEUE;

import java.time.Duration;
import org.apache.airflow.sdk.*;

/** A native Java Dag with a Dag policy and a task's own policy, declared with annotations. */
@Airflow.Dag(
    id = "java_native_annotation_retry_policy_e2e",
    description = "Native Java Dag of the Airflow E2E tests, with retry policies, declared with annotations",
    catchup = false,
    queue = QUEUE,
    tags = {"java-sdk", "native", "e2e"})
public class RetryPolicyAnnotationDag {
  @Airflow.Task(id = "login", retries = 3)
  public void login() {
    throw new RetryPolicyDag.AuthException();
  }

  // The hour-long retryDelay shows that the policy's zero delay wins over it.
  @Airflow.Task(id = "fetch_quotes", retries = 2, retryDelay = "PT1H")
  public long fetchQuotes(Context context) {
    if (context.ti.tryNumber == 1) {
      throw new IllegalStateException("rate limited");
    }
    return 42L;
  }

  @Airflow.RetryPolicy
  public RetryPolicy dagPolicy() {
    return RetryPolicies.rules(
        RetryRule.on(RetryPolicyDag.AuthException.class).then(RetryDecision.fail("bad credentials")));
  }

  @Airflow.RetryPolicy(task = "fetch_quotes")
  public RetryDecision fetchQuotesPolicy(Throwable error, RetryContext context) {
    return RetryDecision.retry().delay(Duration.ZERO).reason("rate limited");
  }

  @Airflow.Deps
  static class Wiring implements RetryPolicyAnnotationDagDeps {
    void depends() {
      login();
      fetchQuotes();
    }
  }
}
