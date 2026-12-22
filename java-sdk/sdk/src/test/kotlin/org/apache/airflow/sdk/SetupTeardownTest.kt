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

import org.apache.airflow.sdk.execution.comm.DagFileParseRequest
import org.apache.airflow.sdk.execution.parseDags
import org.apache.airflow.sdk.execution.serializeDag
import org.junit.jupiter.api.Assertions.assertAll
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.function.Executable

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
        "Cannot set task on_failure_fail_dagrun for '${it.def.id}' because it is not a teardown task.",
        error.message,
      )
    }
  }

  @Test
  @DisplayName("Should accept on_failure_fail_dagrun false on a task that is not a teardown and ignore it")
  fun shouldIgnoreOnFailureFailDagrunFalseOutsideTeardown() {
    val dag = DagDef("d")
    dag.task<Unit>("work", NoopTask::class.java).config("on_failure_fail_dagrun", false)
    dag.setup<Unit>("create", NoopTask::class.java).config("on_failure_fail_dagrun", false)

    val tasks = serialized(dag)

    assertFalse("on_failure_fail_dagrun" in tasks.getValue("work"))
    assertFalse("on_failure_fail_dagrun" in tasks.getValue("create"))
  }

  @Test
  @DisplayName("Should still check the type of on_failure_fail_dagrun on a task that is not a teardown")
  fun shouldCheckTypeOfOnFailureFailDagrunOutsideTeardown() {
    val work = DagDef("d").task<Unit>("work", NoopTask::class.java)

    assertThrows(IllegalArgumentException::class.java) { work.config("on_failure_fail_dagrun", "false") }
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
  @DisplayName("Should make a task that triggers a Dag run a setup or a teardown, as Python's as_setup does")
  fun shouldDeclareTriggerDagRunWithRole() {
    val dag = DagDef("d")
    val start = dag.setup("start", TriggerDagRun("start_dag"))
    val stop = dag.teardown("stop", TriggerDagRun("stop_dag")).config("on_failure_fail_dagrun", true)
    val job = dag.taskGroup("job")
    job.setup("start", TriggerDagRun("start_dag"))
    job.teardown("stop", TriggerDagRun("stop_dag"))
    stop.after(start)

    val tasks = serialized(dag)

    assertEquals(true, tasks.getValue("start")["is_setup"])
    assertEquals("start_dag", tasks.getValue("start")["trigger_dag_id"])
    assertEquals(true, tasks.getValue("stop")["is_teardown"])
    assertEquals(true, tasks.getValue("stop")["on_failure_fail_dagrun"])
    assertEquals("all_done_setup_success", tasks.getValue("stop")["trigger_rule"])
    assertEquals(true, tasks.getValue("job.start")["is_setup"])
    assertEquals(true, tasks.getValue("job.stop")["is_teardown"])
    assertThrows(IllegalArgumentException::class.java) { stop.config("trigger_rule", "all_done") }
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
  @DisplayName("Should reject an edge out of a group of only a setup and its teardown with nothing upstream")
  fun shouldRejectEdgeOutOfGroupOfOnlySetupAndTeardown() {
    val dag = DagDef("d")
    val job = dag.taskGroup("job")
    val create = job.setup<Unit>("create", NoopTask::class.java)
    job.teardown<Unit>("delete", NoopTask::class.java).after(create)
    job.before(dag.task<Unit>("report", NoopTask::class.java))

    // Python does not go through the path from a setup to its teardown, so no task of the group is a leaf.
    // With nothing upstream of the group, Python then makes report depend on itself and raises a cycle error.
    val error = assertThrows(IllegalArgumentException::class.java) { Bundle().register(dag) }

    assertEquals(
      "The edge from task group 'job' to task 'report' leaves from no task: each last task of the group is a " +
        "teardown that follows only setups, and no task is found upstream of the group or in a group that " +
        "holds it. Add a task after the setups that is not a teardown, or an upstream to the group, in Dag 'd'",
      error.message,
    )
  }

  @Test
  @DisplayName("Should reject an edge out of a group whose task leads only to a setup, with nothing upstream")
  fun shouldRejectEdgeOutOfGroupWhoseTaskLeadsOnlyToSetup() {
    val dag = DagDef("d")
    val job = dag.taskGroup("job")
    val inspect = job.task<Unit>("inspect", NoopTask::class.java)
    val create = job.setup<Unit>("create", NoopTask::class.java).after(inspect)
    job.teardown<Unit>("delete", NoopTask::class.java).after(create)
    job.before(dag.task<Unit>("report", NoopTask::class.java))

    // inspect is followed by the setup, so the group still has no last task, and Python raises a cycle
    // error here too.
    val error = assertThrows(IllegalArgumentException::class.java) { Bundle().register(dag) }
    assertTrue(error.message!!.startsWith("The edge from task group 'job' to task 'report' leaves from no task"))
  }

  @Test
  @DisplayName("Should reject an edge out of a group of only a setup and its teardown whatever it leads to")
  fun shouldRejectEdgeOutOfGroupOfOnlySetupAndTeardownWhateverItLeadsTo() {
    // Python accepts these Dags, but leaves from the last tasks of the whole Dag, so nothing after the
    // group waits for it.
    val targets: Map<String, (DagDef) -> Deps.Flow> =
      mapOf(
        "a teardown" to { dag -> dag.teardown<Unit>("cleanup", NoopTask::class.java) },
        "a group of a teardown" to { dag ->
          dag.taskGroup("after").also { it.teardown<Unit>("cleanup", NoopTask::class.java) }
        },
        "a setup with its own teardown" to { dag ->
          val create = dag.setup<Unit>("create", NoopTask::class.java)
          dag.teardown<Unit>("cleanup", NoopTask::class.java).after(create)
          create
        },
        "an empty group" to { dag -> dag.taskGroup("after") },
      )
    assertAll(
      targets.map { (name, target) ->
        Executable {
          val dag = DagDef("d")
          val job = dag.taskGroup("job")
          job.teardown<Unit>("delete", NoopTask::class.java).after(job.setup<Unit>("create", NoopTask::class.java))
          job.before(target(dag))
          val error = assertThrows(IllegalArgumentException::class.java, { Bundle().register(dag) }, name)
          assertTrue(error.message!!.contains("The edge from task group 'job' to "), "$name: ${error.message}")
          assertTrue(error.message!!.contains("leaves from no task"), "$name: ${error.message}")
        }
      },
    )
  }

  @Test
  @DisplayName("Should reject an edge out of a nested group that finds no task after stepping up to its parent")
  fun shouldRejectEdgeOutOfNestedGroupThatFindsNoTaskAfterClimbing() {
    val dag = DagDef("d")
    val inner = dag.taskGroup("outer").taskGroup("inner")
    inner.teardown<Unit>("delete", NoopTask::class.java).after(inner.setup<Unit>("create", NoopTask::class.java))
    inner.before(dag.task<Unit>("report", NoopTask::class.java))

    // Neither group has a last task, and nothing runs before either of them.
    val error = assertThrows(IllegalArgumentException::class.java) { Bundle().register(dag) }
    assertTrue(
      error.message!!.contains("The edge from task group 'outer.inner' to task 'report' leaves from no task"),
      error.message,
    )
  }

  @Test
  @DisplayName("Should report a cycle in a group of plain tasks as a cycle")
  fun shouldReportCycleInGroupOfPlainTasksAsCycle() {
    val dag = DagDef("d")
    val group = dag.taskGroup("g")
    val a = group.task<Unit>("a", NoopTask::class.java)
    a.after(group.task<Unit>("b", NoopTask::class.java).after(a))
    group.before(dag.task<Unit>("report", NoopTask::class.java))

    val error = assertThrows(IllegalArgumentException::class.java) { Bundle().register(dag) }
    assertTrue(error.message!!.contains("contain a cycle"), error.message)
  }

  @Test
  @DisplayName("Should leave a group of only a setup and its teardown from the task before it")
  fun shouldLeaveGroupOfOnlySetupAndTeardownFromTaskBeforeIt() {
    val dag = DagDef("d")
    val extract = dag.task<Unit>("extract", NoopTask::class.java)
    val job = dag.taskGroup("job")
    val create = job.setup<Unit>("create", NoopTask::class.java)
    job.teardown<Unit>("delete", NoopTask::class.java).after(create)
    val report = dag.task<Unit>("report", NoopTask::class.java)
    extract.before(job)
    job.before(report)

    assertEquals(setOf("extract"), expansion(dag).upstreamsOf(report.def))
  }

  @Test
  @DisplayName("Should reject a setup or a teardown in a loop body")
  fun shouldRejectSetupOrTeardownInLoopBody() {
    for ((kind, add) in listOf<Pair<String, (LoopRef) -> Unit>>(
      "setup" to { loop -> loop.setup<Unit>("create", NoopTask::class.java) },
      "teardown" to { loop -> loop.teardown<Unit>("delete", NoopTask::class.java) },
      "setup" to { loop -> loop.taskGroup("inner").setup<Unit>("create", NoopTask::class.java) },
    )) {
      val dag = DagDef("d")
      val loop = dag.loop("refine", 3)
      add(loop)
      loop.task<Unit>("step", NoopTask::class.java)

      val error = assertThrows(IllegalArgumentException::class.java) { Bundle().register(dag) }

      assertTrue(
        error.message!!.startsWith("The body of loop 'refine' of Dag 'd' holds $kind task 'refine."),
        error.message,
      )
      assertTrue(error.message!!.endsWith("; a loop body cannot hold a setup or teardown task"), error.message)
    }
  }

  @Test
  @DisplayName("Should report a cycle among teardowns as a cycle")
  fun shouldReportTeardownCycleAsCycle() {
    val dag = DagDef("d")
    val job = dag.taskGroup("job")
    val work = job.task<Unit>("work", NoopTask::class.java)
    val first = job.teardown<Unit>("first", NoopTask::class.java).after(work)
    val second = job.teardown<Unit>("second", NoopTask::class.java).after(first)
    first.after(second)
    // third is a last task of the group, so finding the group's end walks back into the cycle.
    job.teardown<Unit>("third", NoopTask::class.java).after(first)
    job.before(dag.task<Unit>("report", NoopTask::class.java))

    val error = assertThrows(IllegalArgumentException::class.java) { Bundle().register(dag) }

    assertTrue(error.message!!.contains("contain a cycle"), error.message)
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

  @Test
  @DisplayName("Should look through a nested group's teardown for the task before it")
  fun shouldLeaveNestedGroupFromTaskBeforeTeardown() {
    val dag = DagDef("d")
    val job = dag.taskGroup("job")
    job.task<Unit>("query", NoopTask::class.java)
    val inner = job.taskGroup("inner")
    val work = inner.task<Unit>("work", NoopTask::class.java)
    inner.teardown<Unit>("clean", NoopTask::class.java).after(work)
    val report = dag.task<Unit>("report", NoopTask::class.java)
    val innerReport = dag.task<Unit>("inner_report", NoopTask::class.java)
    job.before(report)
    inner.before(innerReport)

    assertEquals(setOf("job.query", "job.inner.work"), expansion(dag).upstreamsOf(report.def))
    assertEquals(setOf("job.inner.work"), expansion(dag).upstreamsOf(innerReport.def))
  }

  @Test
  @DisplayName("Should ignore a teardown upstream in another group when a group looks for its leaves")
  fun shouldIgnoreTeardownUpstreamInOtherGroup() {
    val dag = DagDef("d")
    val first = dag.taskGroup("first")
    val firstWork = first.task<Unit>("work", NoopTask::class.java)
    val firstClean = first.teardown<Unit>("clean", NoopTask::class.java).after(firstWork)
    val second = dag.taskGroup("second")
    val secondWork = second.task<Unit>("work", NoopTask::class.java)
    second.teardown<Unit>("clean", NoopTask::class.java).after(secondWork, firstClean)
    val afterFirst = dag.task<Unit>("after_first", NoopTask::class.java)
    val afterSecond = dag.task<Unit>("after_second", NoopTask::class.java)
    first.before(afterFirst)
    second.before(afterSecond)

    // Each group's leaves are read inside the group, where the teardown it holds is not a leaf.
    assertEquals(setOf("first.work"), expansion(dag).upstreamsOf(afterFirst.def))
    assertEquals(setOf("second.work"), expansion(dag).upstreamsOf(afterSecond.def))
  }

  @Test
  @DisplayName("Should reject a task after a setup whose trigger rule is not all_success")
  fun shouldRejectSetupFollowedByOtherTriggerRule() {
    val dag = DagDef("d")
    val create = dag.setup<Unit>("create", NoopTask::class.java)
    dag.task<Unit>("work", NoopTask::class.java).config("trigger_rule", "all_done").after(create)

    val error = assertThrows(IllegalArgumentException::class.java) { Bundle().register(dag) }

    assertEquals(
      "Setup tasks must be followed with trigger rule 'all_success', but task 'work' after setup 'create' " +
        "has trigger rule 'all_done', in Dag 'd'",
      error.message,
    )
  }

  @Test
  @DisplayName("Should accept a teardown, or a task with the default trigger rule, after a setup")
  fun shouldAcceptTeardownAndDefaultRuleAfterSetup() {
    val dag = DagDef("d")
    val create = dag.setup<Unit>("create", NoopTask::class.java)
    dag.task<Unit>("work", NoopTask::class.java).config("trigger_rule", "all_success").after(create)
    dag.task<Unit>("plain", NoopTask::class.java).after(create)
    dag.teardown<Unit>("delete", NoopTask::class.java).after(create)
    // Not after a setup, so its rule is free.
    dag.task<Unit>("free", NoopTask::class.java).config("trigger_rule", "all_done")

    Bundle().register(dag)
  }

  @Test
  @DisplayName("Should reject a task after a setup through a group edge")
  fun shouldRejectSetupFollowedByOtherTriggerRuleThroughGroup() {
    val dag = DagDef("d")
    val job = dag.taskGroup("job")
    job.setup<Unit>("create", NoopTask::class.java)
    dag.task<Unit>("work", NoopTask::class.java).config("trigger_rule", "one_failed").after(job)

    val error = assertThrows(IllegalArgumentException::class.java) { Bundle().register(dag) }

    assertTrue(error.message!!.contains("task 'work' after setup 'job.create'"), error.message)
  }

  @Test
  @DisplayName("Should report a trigger rule changed after registration as an import error")
  fun shouldReportRuleChangedAfterRegistration() {
    val dag = DagDef("d")
    val create = dag.setup<Unit>("create", NoopTask::class.java)
    val work = dag.task<Unit>("work", NoopTask::class.java).after(create)
    val bundle = Bundle().register(dag)
    work.config("trigger_rule", "all_done")

    val error = assertThrows(IllegalArgumentException::class.java) { serializeDag(dag, "", ".") }
    val parsed = parseDags(bundle, DagFileParseRequest())

    assertTrue(error.message!!.startsWith("Setup tasks must be followed with trigger rule 'all_success'"))
    assertTrue(parsed.containsKey("import_errors"))
  }
}
