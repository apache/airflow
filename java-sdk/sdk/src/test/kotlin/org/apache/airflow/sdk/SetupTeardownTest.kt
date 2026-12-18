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
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test

internal class SetupTeardownTest {
  @Suppress("UNCHECKED_CAST")
  private fun serialized(dag: DagDef): Map<String, Map<String, Any?>> =
    (serializeDag(dag, "", ".")["tasks"] as List<Map<String, Any?>>)
      .map { it["__var"] as Map<String, Any?> }
      .associateBy { it["task_id"] as String }

  private fun expansion(dag: DagDef) = dag.expandGroupEdges()

  @Test
  @DisplayName("Should declare the role with the verb that creates the task")
  fun shouldDeclareRoleWithVerb() {
    val dag = DagDef("d")
    val setup = dag.setup<Unit>("create", NoopTask::class.java)
    val plain = dag.task<Unit>("work", NoopTask::class.java)
    val teardown = dag.teardown<Unit>("delete", NoopTask::class.java)

    assertTrue(setup.def.isSetup)
    assertFalse(setup.def.isTeardown)
    assertFalse(plain.def.isSetup || plain.def.isTeardown)
    assertTrue(teardown.def.isTeardown)
    assertFalse(teardown.def.isSetup)
  }

  @Test
  @DisplayName("Should write is_setup for a setup and leave a setup's trigger rule alone")
  fun shouldSerializeSetup() {
    val dag = DagDef("d")
    dag.setup<Unit>("create", NoopTask::class.java).config("trigger_rule", "all_done")
    dag.setup<Unit>("create_again", NoopTask::class.java)

    val tasks = serialized(dag)

    assertEquals(true, tasks.getValue("create")["is_setup"])
    assertEquals("all_done", tasks.getValue("create")["trigger_rule"])
    assertFalse("is_teardown" in tasks.getValue("create"))
    assertFalse("trigger_rule" in tasks.getValue("create_again"))
  }

  @Test
  @DisplayName("Should write is_teardown and the all_done_setup_success trigger rule for a teardown")
  fun shouldSerializeTeardown() {
    val dag = DagDef("d")
    dag.teardown<Unit>("delete", NoopTask::class.java)
    dag.task<Unit>("work", NoopTask::class.java)

    val tasks = serialized(dag)

    assertEquals(true, tasks.getValue("delete")["is_teardown"])
    assertEquals("all_done_setup_success", tasks.getValue("delete")["trigger_rule"])
    assertFalse("is_setup" in tasks.getValue("delete"))
    assertFalse("on_failure_fail_dagrun" in tasks.getValue("delete"))
    listOf("is_setup", "is_teardown", "on_failure_fail_dagrun", "trigger_rule").forEach {
      assertFalse(it in tasks.getValue("work"), it)
    }
  }

  @Test
  @DisplayName("Should write on_failure_fail_dagrun for a teardown that sets it to true")
  fun shouldSerializeOnFailureFailDagrun() {
    val dag = DagDef("d")
    dag.teardown<Unit>("fails", NoopTask::class.java).config("on_failure_fail_dagrun", true)
    dag.teardown<Unit>("quiet", NoopTask::class.java).config("on_failure_fail_dagrun", false)

    val tasks = serialized(dag)

    assertEquals(true, tasks.getValue("fails")["on_failure_fail_dagrun"])
    assertFalse("on_failure_fail_dagrun" in tasks.getValue("quiet"))
  }

  @Test
  @DisplayName("Should reject on_failure_fail_dagrun on a task that is not a teardown")
  fun shouldRejectOnFailureFailDagrunOutsideTeardown() {
    val dag = DagDef("d")
    listOf(dag.task<Unit>("work", NoopTask::class.java), dag.setup("create", NoopTask::class.java)).forEach {
      val error = assertThrows(IllegalArgumentException::class.java) { it.config("on_failure_fail_dagrun", true) }

      assertEquals(
        "Cannot set on_failure_fail_dagrun on task '${it.def.id}' because it is not a teardown task",
        error.message,
      )
    }
  }

  @Test
  @DisplayName("Should reject a value that is not a Boolean for on_failure_fail_dagrun")
  fun shouldRejectNonBooleanOnFailureFailDagrun() {
    val teardown = DagDef("d").teardown<Unit>("delete", NoopTask::class.java)

    val error = assertThrows(IllegalArgumentException::class.java) { teardown.config("on_failure_fail_dagrun", "yes") }

    assertEquals(
      "Value for task config key 'on_failure_fail_dagrun' must be a Boolean, got: java.lang.String",
      error.message,
    )
  }

  @Test
  @DisplayName("Should reject a trigger rule on a teardown")
  fun shouldRejectTriggerRuleOnTeardown() {
    val teardown = DagDef("d").teardown<Unit>("delete", NoopTask::class.java)

    val error = assertThrows(IllegalArgumentException::class.java) { teardown.config("trigger_rule", "all_done") }

    assertEquals(
      "Cannot set trigger_rule on teardown task 'delete'; a teardown always gets all_done_setup_success",
      error.message,
    )
  }

  @Test
  @DisplayName("Should keep is_setup and is_teardown out of config")
  fun shouldKeepRoleOutOfConfig() {
    val task = DagDef("d").task<Unit>("work", NoopTask::class.java)

    listOf("is_setup", "is_teardown").forEach {
      assertThrows(IllegalArgumentException::class.java) { task.config(it, true) }
    }
  }

  @Test
  @DisplayName("Should declare setups and teardowns inside a task group")
  fun shouldDeclareInGroup() {
    val dag = DagDef("d")
    val job = dag.taskGroup("job")
    val create = job.setup<Unit>("create", NoopTask::class.java)
    val delete = job.teardown<Unit>("delete", NoopTask::class.java).config("on_failure_fail_dagrun", true)

    assertEquals("job.create", create.def.id)
    assertTrue(create.def.isSetup)
    assertTrue(delete.def.isTeardown)
    assertEquals(listOf("job.create", "job.delete"), job.taskIds)
    assertEquals(true, serialized(dag).getValue("job.delete")["on_failure_fail_dagrun"])
  }

  @Test
  @DisplayName("Should reject a setup or teardown whose ID is taken")
  fun shouldRejectDuplicateId() {
    val dag = DagDef("d")
    dag.task<Unit>("work", NoopTask::class.java)

    assertThrows(IllegalArgumentException::class.java) { dag.setup<Unit>("work", NoopTask::class.java) }
    assertThrows(IllegalArgumentException::class.java) { dag.teardown<Unit>("work", NoopTask::class.java) }
  }

  @Test
  @DisplayName("Should send an edge out of a group from the last tasks that are not teardowns")
  fun shouldLeaveGroupFromLastNonTeardowns() {
    val dag = DagDef("d")
    val job = dag.taskGroup("job")
    val create = job.setup<Unit>("create", NoopTask::class.java)
    val query = job.task<Unit>("query", NoopTask::class.java).after(create)
    job.teardown<Unit>("delete", NoopTask::class.java).after(create, query)
    val report = dag.task<Unit>("report", NoopTask::class.java)
    job.before(report)

    assertEquals(setOf("job.query"), expansion(dag).upstreamsOf(report.def))
  }

  @Test
  @DisplayName("Should send an edge into a group to its roots, setups included")
  fun shouldEnterGroupAtRootsIncludingSetups() {
    val dag = DagDef("d")
    val job = dag.taskGroup("job")
    val create = job.setup<Unit>("create", NoopTask::class.java)
    job.task<Unit>("query", NoopTask::class.java).after(create)
    val extract = dag.task<Unit>("extract", NoopTask::class.java)
    extract.before(job)

    assertEquals(setOf("extract"), expansion(dag).upstreamsOf(dag.tasks.getValue("job.create")))
  }

  @Test
  @DisplayName("Should leave a group from a setup when nothing else in the group is left")
  fun shouldLeaveGroupFromSetupWhenAlone() {
    val dag = DagDef("d")
    val job = dag.taskGroup("job")
    val create = job.setup<Unit>("create", NoopTask::class.java)
    job.teardown<Unit>("delete", NoopTask::class.java).after(create)
    val report = dag.task<Unit>("report", NoopTask::class.java)
    job.before(report)

    // Python does not go through the path from a setup to its teardown, so no task of the group is a leaf.
    assertEquals(emptySet<String>(), expansion(dag).upstreamsOf(report.def))
  }

  @Test
  @DisplayName("Should look through a chain of teardowns for the task before them")
  fun shouldLookThroughTeardownChain() {
    val dag = DagDef("d")
    val job = dag.taskGroup("job")
    val query = job.task<Unit>("query", NoopTask::class.java)
    val first = job.teardown<Unit>("first", NoopTask::class.java).after(query)
    job.teardown<Unit>("second", NoopTask::class.java).after(first)
    val report = dag.task<Unit>("report", NoopTask::class.java)
    job.before(report)

    assertEquals(setOf("job.query"), expansion(dag).upstreamsOf(report.def))
  }

  @Test
  @DisplayName("Should not make a task a leaf while a task that is not a teardown runs after it")
  fun shouldSkipTaskWithNonTeardownDownstream() {
    val dag = DagDef("d")
    val job = dag.taskGroup("job")
    val first = job.task<Unit>("first", NoopTask::class.java)
    val last = job.task<Unit>("last", NoopTask::class.java).after(first)
    job.teardown<Unit>("delete", NoopTask::class.java).after(first, last)
    val report = dag.task<Unit>("report", NoopTask::class.java)
    job.before(report)

    assertEquals(setOf("job.last"), expansion(dag).upstreamsOf(report.def))
  }
}
