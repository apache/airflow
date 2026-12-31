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
import java.util.List;
import org.apache.airflow.sdk.*;

/**
 * A native Java Dag whose rule policy fails an {@link AuthException}, declared with the interface API.
 *
 * <p>Each task meets the policy in a different way: it inherits it, replaces it, opts out of it, or throws
 * {@link AirflowFailException}.
 */
public class RetryPolicyDag {
  public static final String DAG_ID = "java_native_retry_policy_e2e";

  public static class AuthException extends RuntimeException {
    public AuthException() {
      super("the token was refused");
    }
  }

  /**
   * Fails with an {@link AuthException}, which the Dag's policy fails at once. As {@code login_without_policy},
   * which opts out of the policy, it fails each of its tries instead.
   */
  public static class Login implements Task {
    @Override
    public void execute(Context context, Client client) {
      throw new AuthException();
    }
  }

  /** Fails on its first try only, so the retry its policy decides succeeds. */
  public static class FetchQuotes implements Task {
    @Override
    public void execute(Context context, Client client) {
      if (context.ti.tryNumber == 1) {
        throw new IllegalStateException("rate limited");
      }
      client.setXCom(42);
    }
  }

  /** Always fails, so its policy reschedules it until the bound. */
  public static class WaitForCluster implements Task {
    @Override
    public void execute(Context context, Client client) {
      throw new IllegalStateException("cluster busy");
    }
  }

  /**
   * Throws {@link AirflowFailException}, so it fails on its first try without asking the policy or using its
   * retries.
   */
  public static class CheckRegion implements Task {
    @Override
    public void execute(Context context, Client client) {
      throw new AirflowFailException("REGION is not set");
    }
  }

  public static DagDef build() {
    var dag =
        new DagDef(DAG_ID)
            .config("description", "Native Java Dag of the Airflow E2E tests, with retry policies")
            .config("catchup", false)
            .config("queue", QUEUE)
            .config("tags", List.of("java-sdk", "native", "e2e"))
            .retryPolicy(
                RetryPolicies.rules(
                    RetryRule.on(AuthException.class).then(RetryDecision.fail("bad credentials"))));
    dag.task("login", Login.class).config("retries", 3);
    // The hour-long retry_delay shows that the policy's zero delay wins over it.
    dag.task("fetch_quotes", FetchQuotes.class)
        .config("retries", 2)
        .config("retry_delay", Duration.ofHours(1))
        .retryPolicy(
            (error, context) ->
                RetryDecision.retry().delay(Duration.ZERO).reason("rate limited"));
    dag.task("wait_for_cluster", WaitForCluster.class)
        .config("retries", 0)
        .retryPolicy(
            (error, context) ->
                RetryDecision.reschedule(2, null).delay(Duration.ZERO).reason("still busy"));
    dag.task("login_without_policy", Login.class)
        .config("retries", 1)
        .config("retry_delay", Duration.ZERO)
        .retryPolicy(RetryPolicies.none());
    dag.task("check_region", CheckRegion.class).config("retries", 3);
    return dag;
  }
}
