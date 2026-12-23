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

package org.apache.airflow.sdk

import org.apache.airflow.sdk.execution.serializeDag
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import java.io.IOException
import java.time.Duration

internal class RetryPolicyTest {
  @Suppress("UNCHECKED_CAST")
  private fun serialized(dag: DagDef): Map<String, Map<String, Any?>> =
    // A loop is serialized once a Bundle has registered its Dag.
    (serializeDag(dag.also { Bundle(listOf(it)) }, "", ".")["tasks"] as List<Map<String, Any?>>)
      .map { it["__var"] as Map<String, Any?> }
      .associateBy { it["task_id"] as String }

  private fun message(build: () -> Any?): String? = assertThrows(IllegalArgumentException::class.java) { build() }.message

  @Test
  @DisplayName("Should write has_retry_policy on each task that ends up with a policy, and on no other")
  fun shouldSerializeTheEffectivePolicy() {
    val dag = DagDef("orders_sync").retryPolicy(RetryPolicies.rules())
    dag.task<Void>("inherits", NoopTask::class.java)
    dag.task<Void>("opts_out", NoopTask::class.java).retryPolicy(RetryPolicies.none())
    dag.addTask(TaskDef("added", NoopTask::class.java).retryPolicy(RetryPolicies.none()))
    val load = dag.task<Void>("load", NoopTask::class.java)
    dag.If("has_rows", HasRows::class.java).Then(load)
    dag.Switch("pick_path", PickPath::class.java).retryPolicy(RetryPolicies.rules()).Case(load)
    dag.task("trigger", TriggerDagRun("downstream"))
    dag.loop("refine", 3).task<Void>("improve", NoopTask::class.java)

    val tasks = serialized(dag)

    listOf("inherits", "has_rows", "pick_path", "trigger", "refine.__loop_gate").forEach {
      assertEquals(true, tasks.getValue(it)["has_retry_policy"], it)
    }
    listOf("opts_out", "added").forEach { assertFalse("has_retry_policy" in tasks.getValue(it), it) }
  }

  @Test
  @DisplayName("Should give a condition and a switch their own policy, without a Dag policy")
  fun shouldSetTheDecidersPolicy() {
    val dag = DagDef("deciders")
    val load = dag.task<Void>("load", NoopTask::class.java)
    dag.If("has_rows", HasRows::class.java).retryPolicy(RetryPolicies.rules()).Then(load)
    dag.Switch("pick_path", PickPath::class.java).retryPolicy(RetryPolicies.rules()).Case(load)

    val tasks = serialized(dag)

    assertEquals(true, tasks.getValue("has_rows")["has_retry_policy"])
    assertEquals(true, tasks.getValue("pick_path")["has_retry_policy"])
    assertFalse("has_retry_policy" in tasks.getValue("load"))
  }

  @Test
  @DisplayName("Should leave has_retry_policy out of a Dag without a policy")
  fun shouldLeaveOutAMissingPolicy() {
    val dag = DagDef("plain")
    dag.task<Void>("plain", NoopTask::class.java)
    dag.task<Void>("opts_out", NoopTask::class.java).retryPolicy(RetryPolicies.none())
    val own = dag.task<Void>("own", NoopTask::class.java)
    own.retryPolicy { _, _ -> RetryDecision.useDefault() }

    val tasks = serialized(dag)

    assertFalse("has_retry_policy" in tasks.getValue("plain"))
    assertFalse("has_retry_policy" in tasks.getValue("opts_out"))
    assertEquals(true, tasks.getValue("own")["has_retry_policy"])
  }

  @Test
  @DisplayName("Should reject none as a Dag's policy or in a chain, and a chain of nothing")
  fun shouldRejectNoneWhereItCannotGo() {
    assertEquals(
      "DagDef.retryPolicy() got RetryPolicies.none(), which only opts a task out of its Dag's policy; " +
        "leave the Dag's policy unset for a Dag without one",
      message { DagDef("d").retryPolicy(RetryPolicies.none()) },
    )
    assertEquals(
      "policies[1] is RetryPolicies.none(), which only opts a task out of its Dag's policy; leave it out of the chain",
      message { RetryPolicies.chain(RetryPolicies.rules(), RetryPolicies.none()) },
    )
    assertEquals("RetryPolicies.chain() needs at least one policy", message { RetryPolicies.chain() })
  }

  @Test
  @DisplayName("Should build the decisions Python builds and reject what it rejects")
  fun shouldBuildDecisions() {
    assertEquals(RetryAction.RETRY, RetryDecision.retry().action())
    assertEquals(RetryAction.FAIL, RetryDecision.fail("bad").action())
    assertEquals(RetryAction.RESCHEDULE, RetryDecision.reschedule(3, null).action())
    assertEquals(RetryAction.DEFAULT, RetryDecision.useDefault().action())

    assertEquals(
      "A reschedule needs maxReschedules, a timeout or both, so that it cannot go on forever",
      message { RetryDecision.reschedule(0, null) },
    )
    assertEquals("maxReschedules is -1; use 1 or more, or 0 for no bound", message { RetryDecision.reschedule(-1, Duration.ofHours(1)) })
    assertEquals(
      "The reschedule timeout is PT0S; use a positive duration, or null for no bound",
      message { RetryDecision.reschedule(1, Duration.ZERO) },
    )
    assertEquals(
      "The delay of a retry decision is PT-1S; use zero or more",
      message { RetryDecision.retry().delay(Duration.ofSeconds(-1)) },
    )
    assertEquals(
      "A fail() decision takes no delay; only retry() and reschedule() do",
      message { RetryDecision.fail().delay(Duration.ZERO) },
    )
    assertEquals(
      "A useDefault() decision takes no delay; only retry() and reschedule() do",
      message { RetryDecision.useDefault().delay(Duration.ZERO) },
    )
    assertEquals("A useDefault() decision takes no reason", message { RetryDecision.useDefault().reason("why") })
    val longest = Duration.ofNanos(Long.MAX_VALUE)
    val tooLong = longest.plusNanos(1)
    assertEquals(RetryAction.RETRY, RetryDecision.retry().delay(longest).action(), "the longest delay fits")
    assertEquals(RetryAction.RESCHEDULE, RetryDecision.reschedule(0, longest).action(), "the longest timeout fits")
    assertEquals(
      "The delay of a retry decision is PT2562047H47M16.854775808S; use at most PT2562047H47M16.854775807S",
      message { RetryDecision.retry().delay(tooLong) },
    )
    assertEquals(
      "The reschedule timeout is PT2562047H47M16.854775808S; use at most PT2562047H47M16.854775807S",
      message { RetryDecision.reschedule(0, tooLong) },
    )
  }

  @Test
  @DisplayName("Should reject a rule without a decision or without a class")
  fun shouldRejectAnIncompleteRule() {
    assertEquals(
      "rules[1] has no decision; complete it with then(RetryDecision)",
      message { RetryPolicies.rules(RetryRule.otherwise().then(RetryDecision.retry()), RetryRule.on(IOException::class.java)) },
    )
    assertEquals("RetryRule.on() needs at least one Throwable class", message { RetryRule.on() })
    assertEquals(
      "RetryRule.otherwise() matches every Throwable, so it has no exact type",
      assertThrows(IllegalStateException::class.java) { RetryRule.otherwise().exactType() }.message,
    )
  }
}
