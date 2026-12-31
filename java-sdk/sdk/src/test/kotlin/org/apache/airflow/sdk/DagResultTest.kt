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
import org.apache.airflow.sdk.internal.Refs
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test

internal class DagResultTest {
  @Suppress("UNCHECKED_CAST")
  private fun serialized(dag: DagDef): Map<String, Map<String, Any?>> =
    (serializeDag(dag, "", ".")["tasks"] as List<Map<String, Any?>>)
      .map { it["__var"] as Map<String, Any?> }
      .associateBy { it["task_id"] as String }

  @Test
  @DisplayName("Should write returns_dag_result for a task each handle marks as a result, and for no other task")
  fun shouldSerializeResultFromEveryHandle() {
    val dag = DagDef("d")
    val extract = dag.task<Long>("extract", NoopTask::class.java)
    dag.task<Long>("total", NoopTask::class.java).result().after(extract)
    dag.addTask(TaskDef("added", NoopTask::class.java).result())

    val tasks = serialized(dag)

    listOf("total", "added").forEach {
      assertEquals(true, tasks.getValue(it)["returns_dag_result"], it)
    }
    assertFalse("returns_dag_result" in tasks.getValue("extract"))
  }

  @Test
  @DisplayName("Should refuse result() on the task of a condition or a switch")
  fun shouldRefuseResultOnDecider() {
    val dag = DagDef("d")
    val condition = dag.If("has_rows", HasRows::class.java).nodes().single()
    val switch = dag.Switch("pick_path", PickPath::class.java).nodes().single()

    val onCondition = assertThrows(IllegalStateException::class.java) { condition.result() }
    val onSwitch = assertThrows(IllegalStateException::class.java) { switch.result() }

    assertEquals(
      "Cannot call result() on condition 'has_rows'; only a task, a setup or a teardown can be a Dag result",
      onCondition.message,
    )
    assertEquals(
      "Cannot call result() on switch 'pick_path'; only a task, a setup or a teardown can be a Dag result",
      onSwitch.message,
    )
  }

  @Test
  @DisplayName("Should refuse result() on a loop's gate, which cannot be a Dag result")
  fun shouldRefuseResultOnLoopGate() {
    val loop = DagDef("d").loop("refine", 2)
    loop.task<Void>("improve", NoopTask::class.java)
    val gate = loop.until("accurate_enough", LoopUntil::class.java)

    val error = assertThrows(IllegalStateException::class.java) { gate.result() }

    assertEquals(
      "Cannot call result() on gate 'refine.accurate_enough' of loop 'refine'; " +
        "only a task, a setup or a teardown can be a Dag result",
      error.message,
    )
  }

  @Test
  @DisplayName("Should refuse result() on a task that triggers another Dag, which returns no value")
  fun shouldRefuseResultOnTrigger() {
    val dag = DagDef("d")
    val trigger = dag.task("trigger_downstream", TriggerDagRun("downstream_etl"))
    val setup = dag.setup("trigger_setup", TriggerDagRun("setup_etl"))
    val teardown = dag.teardown("trigger_teardown", TriggerDagRun("teardown_etl"))

    val onTask = assertThrows(IllegalStateException::class.java) { trigger.result() }
    val onSetup = assertThrows(IllegalStateException::class.java) { setup.result() }

    assertEquals(
      "Cannot call result() on task 'trigger_downstream', which triggers Dag 'downstream_etl'; that task returns " +
        "no value, so it has no result",
      onTask.message,
    )
    assertTrue("'setup_etl'" in onSetup.message!!, onSetup.message)
    assertThrows(IllegalStateException::class.java) { teardown.result() }
  }

  @Test
  @DisplayName("Should refuse to register a Dag whose result task is in a loop's body, or in a group inside one")
  fun shouldRefuseResultInLoop() {
    listOf("refine.improve", "refine.step.improve").forEach { taskId ->
      val dag = DagDef("d")
      val loop = dag.loop("refine", 2)
      val direct = loop.task<Long>("improve", NoopTask::class.java)
      val nested = loop.taskGroup("step").task<Long>("improve", NoopTask::class.java)
      loop.until("accurate_enough", LoopUntil::class.java)
      (if (taskId == "refine.improve") direct else nested).result()

      val error = assertThrows(IllegalArgumentException::class.java) { Bundle().register(dag) }

      assertEquals(
        "Task '$taskId' of Dag 'd' is inside loop 'refine' and cannot be a Dag result; " +
          "publish the result through a task outside the loop",
        error.message,
      )
    }
  }

  @Test
  @DisplayName("Should register a Dag with a loop whose result task is outside the loop")
  fun shouldRegisterResultOutsideLoop() {
    val dag = DagDef("d")
    val loop = dag.loop("refine", 2)
    loop.task<Long>("improve", NoopTask::class.java)
    loop.until("accurate_enough", LoopUntil::class.java)
    dag.taskGroup("report").task<Long>("summary", NoopTask::class.java).result()
    dag.task<Long>("total", NoopTask::class.java).result()

    Bundle().register(dag)

    assertEquals(true, serialized(dag).getValue("report.summary")["returns_dag_result"])
  }

  @Test
  @DisplayName("Should refuse result() while an @Airflow.Deps wiring class runs, naming @Airflow.Result")
  fun shouldRefuseResultInWiring() {
    val dag = DagDef("d")
    val error =
      assertThrows(IllegalStateException::class.java) {
        Refs.record(dag, listOf("total"), emptyList()) {
          Refs.call<Unit>("", TaskDef("total", NoopTask::class.java), emptyList()).result()
        }
      }

    assertTrue("@Airflow.Result" in error.message!!, error.message)
    assertTrue("'total'" in error.message!!, error.message)
  }

  @Test
  @DisplayName("Should mark the task that generated wiring marks for @Airflow.Result")
  fun shouldMarkResultFromGeneratedWiring() {
    val dag = DagDef("d")
    Refs.record(dag, listOf("total"), emptyList()) {
      Refs.call<Unit>("", Refs.returnsDagResult(TaskDef("total", NoopTask::class.java)), emptyList())
    }

    assertEquals(true, serialized(dag).getValue("total")["returns_dag_result"])
  }

  @Test
  @DisplayName("Should refuse a result task that sets do_xcom_push to false, in either order and from wiring")
  fun shouldRefuseResultThatPushesNothing() {
    val message =
      "Task 't' is a Dag result and sets do_xcom_push to false, so it would push no value for the result; " +
        "drop one of the two"
    val resultFirst = TaskDef("t", NoopTask::class.java).result()
    val configFirst = TaskDef("t", NoopTask::class.java).config("do_xcom_push", false)
    val wired = TaskDef("t", NoopTask::class.java).config("do_xcom_push", false)

    assertEquals(
      message,
      assertThrows(IllegalArgumentException::class.java) { resultFirst.config("do_xcom_push", false) }.message,
    )
    assertEquals(message, assertThrows(IllegalStateException::class.java) { configFirst.result() }.message)
    assertEquals(message, assertThrows(IllegalStateException::class.java) { Refs.returnsDagResult(wired) }.message)
    // Pushing stays allowed, and a task that is no result may turn it off.
    TaskDef("u", NoopTask::class.java).result().config("do_xcom_push", true)
    TaskDef("v", NoopTask::class.java).config("do_xcom_push", false)
  }
}
