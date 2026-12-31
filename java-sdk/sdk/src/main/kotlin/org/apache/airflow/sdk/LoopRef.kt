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

/**
 * A task loop: a task group whose tasks run again and again, up to
 * [maxIterations] times, until its gate says stop. Python's
 * `@task_group(...).loop(...)`.
 *
 * The tasks of the group are the loop's body. The body ends in exactly one task,
 * its terminal task, whose result is what an iteration answers, and the gate runs
 * after it:
 *
 * ```java
 * LoopRef refine = dag.loop("refine", 10);
 * TaskRef<Void> improve = refine.task("improve", Improve.class);
 * TaskRef<Void> evaluate = refine.task("evaluate", Evaluate.class);
 * improve.before(evaluate);
 * refine.until("accurate_enough", AccurateEnough.class);
 *
 * refine.before(dag.task("report", Report.class)); // after the whole loop
 * ```
 *
 * Without [until], the loop runs [maxIterations] times, with a gate called
 * `__loop_gate`. A task in the body or the gate reads its iteration with
 * [Context.loop]. A task outside the loop reads every iteration of a body task
 * with [Client.getXComSequence].
 *
 * Bundle registration checks the loop: its body ends in exactly one task, holds
 * no setup or teardown task, is not inside another loop, and no edge that only
 * orders leads from a task of its body to a task outside the loop. Order the whole loop with [before] instead.
 *
 * @property maxIterations The most iterations the loop runs.
 */
class LoopRef internal constructor(
  dag: DagDef,
  id: String,
  parent: TaskGroupRef?,
  val maxIterations: Int,
) : TaskGroupRef(dag, id, parent) {
  /** The gate. [until] declares it; registration adds a counting one when it was not called. */
  internal var gate: TaskDef? = null

  internal var hasUntil: Boolean = false

  /** The body's single last task. Registration finds it. */
  internal var terminal: TaskDef? = null

  /**
   * Declares the loop's gate, which runs after each iteration and decides
   * whether another follows. The gate's task ID is `<loop ID>.<taskId>`.
   *
   * The gate is a task like any other, except that it cannot set
   * `trigger_rule`, `depends_on_past`, `start_date` or `end_date`, which would
   * change when it runs, nor turn on `wait_for_downstream`, which sets
   * `depends_on_past`: registration refuses them.
   *
   * @param taskId Task ID of the gate within the loop.
   * @param gate Class that implements [UntilTask]. Must have a public no-arg
   *    constructor.
   * @return The handle of the gate.
   * @throws IllegalStateException if the loop already has a gate, or its Dag is
   *    already registered.
   * @throws IllegalArgumentException if a task with the same ID is already
   *    registered.
   */
  fun until(
    taskId: String,
    gate: Class<out UntilTask>,
  ): TaskRef<Void> {
    check(!dag.registered) { "Loop '$id' of Dag '${dag.id}' is already registered; declare its gate before then" }
    check(this.gate == null) { "Loop '$id' of Dag '${dag.id}' already has gate '${this.gate?.id}'; call until once" }
    val def = TaskDef(qualify(taskId), gate)
    addGate(def)
    hasUntil = true
    return TaskRef(def)
  }

  internal fun addGate(def: TaskDef) {
    adopt(def)
    markGate(def)
  }

  /** Makes [def], a task of this loop already, its gate. */
  internal fun markGate(def: TaskDef) {
    check(gate == null) { "Loop '$id' of Dag '${dag.id}' already has gate '${gate?.id}'; declare one" }
    def.loopGate = this
    gate = def
  }

  /** Takes back the counting gate that registration added, [def]. */
  internal fun removeGate(def: TaskDef) {
    dag.tasks.remove(def.id)
    taskIds -= def.id
    def.owner = null
    def.loopGate = null
    gate = null
  }

  override fun before(vararg next: Deps.Flow): LoopRef {
    super.before(*next)
    return this
  }

  override fun after(vararg previous: Deps.Flow): LoopRef {
    super.after(*previous)
    return this
  }
}

/** The task_id of the gate of a loop with no [LoopRef.until], as Python names it. */
internal const val FIXED_COUNT_GATE_ID = "__loop_gate"

/** The task settings that would change when a loop's gate runs. Airflow's own gate takes none of them. */
private val GATE_TIMING_KEYS = listOf("trigger_rule", "depends_on_past", "start_date", "end_date")

/**
 * [fullId], or a numbered form of it when a task already has it, as Python's
 * `get_unique_task_id` numbers it: `__loop_gate`, then `__loop_gate__1`,
 * `__loop_gate__2`. Only the gate the SDK adds itself is named this way.
 */
internal fun DagDef.findUniqueTaskId(fullId: String): String {
  if (fullId !in tasks) return fullId
  val prefix = fullId.replace(NUMBERED_SUFFIX, "")
  val highest =
    tasks.keys
      .mapNotNull { id ->
        id.removePrefix("${prefix}__").takeIf { it != id && it.isNotEmpty() && it.all(Char::isDigit) }?.toIntOrNull()
      }.maxOrNull() ?: 0
  return "${prefix}__${highest + 1}"
}

private val NUMBERED_SUFFIX = Regex("__\\d+$")

/** The closest loop that holds this group or is this group, or `null`. */
internal fun TaskGroupRef?.enclosingLoop(): LoopRef? {
  var group = this
  while (group != null) {
    if (group is LoopRef) return group
    group = group.parent
  }
  return null
}

/**
 * Settles the loops of [dag] for registration, as Python's `create_loop` does:
 * gives a loop with no gate its counting gate, finds each body's terminal task
 * and orders it before the gate, and makes the gate the loop's only way out, so
 * a task outside the loop that reads a body task waits for the last iteration.
 *
 * @return A function that puts the Dag back as it was, for when a later
 *    registration check rejects it.
 * @throws IllegalArgumentException for a loop that Airflow cannot run, with
 *    the Dag left as it was.
 */
internal fun settleLoops(dag: DagDef): () -> Unit {
  checkLoopReads(dag)
  checkLoopResults(dag)
  val loops =
    dag.groups.values
      .filterIsInstance<LoopRef>()
      .filter { it.terminal == null }
  if (loops.isEmpty()) return {}
  val upstreams = dag.tasks.values.associateWith { it.upstreams.toList() }
  val labels = dag.tasks.values.associateWith { it.upstreamLabels.toMap() }
  val gateless = loops.filter { it.gate == null }
  val undo = {
    for (loop in loops) loop.terminal = null
    for (loop in gateless) loop.gate?.let(loop::removeGate)
    for ((task, before) in upstreams) {
      task.upstreams.clear()
      task.upstreams += before
    }
    for ((task, before) in labels) {
      task.upstreamLabels.clear()
      task.upstreamLabels += before
    }
  }
  try {
    settle(dag, loops, gateless)
  } catch (e: Throwable) {
    undo()
    throw e
  }
  return undo
}

private fun settle(
  dag: DagDef,
  loops: List<LoopRef>,
  gateless: List<LoopRef>,
) {
  // First, since such a body can also fail the check on how it ends, which would hide the reason.
  for (loop in loops) {
    loop.nodes().firstOrNull { it.isSetup || it.isTeardown }?.let { task ->
      throw IllegalArgumentException(
        "The body of loop '${loop.id}' of Dag '${dag.id}' holds ${if (task.isSetup) "setup" else "teardown"} task " +
          "'${task.id}'; a loop body cannot hold a setup or teardown task",
      )
    }
  }
  for (loop in gateless) {
    loop.addGate(TaskDef(dag.findUniqueTaskId(loop.qualify(FIXED_COUNT_GATE_ID)), FixedCountGate::class.java))
  }
  val expansion = dag.expandGroupEdges()
  for (loop in loops) {
    val gate = loop.gate!!
    GATE_TIMING_KEYS.firstOrNull { it in gate.configValues }?.let { key ->
      throw IllegalArgumentException(
        "The gate '${gate.id}' of loop '${loop.id}' of Dag '${dag.id}' sets '$key', which would change when " +
          "the gate runs; the gate has to run after every iteration",
      )
    }
    // Python's operator sets depends_on_past along with wait_for_downstream, so the gate cannot wait either.
    require(gate.configValues["wait_for_downstream"] != true) {
      "The gate '${gate.id}' of loop '${loop.id}' of Dag '${dag.id}' sets 'wait_for_downstream', which sets " +
        "depends_on_past and would change when the gate runs; the gate has to run after every iteration"
    }
    val members = loop.nodes().toSet()
    val body = members - gate
    require(body.isNotEmpty()) { "Loop '${loop.id}' of Dag '${dag.id}' holds no task besides its gate" }
    val feeding = body.flatMapTo(mutableSetOf()) { expansion.upstreamsOf(it) }
    val leaves = body.filter { it.id !in feeding }
    require(leaves.size == 1) {
      "The body of loop '${loop.id}' of Dag '${dag.id}' has to end in exactly one task, its terminal task, but " +
        "it ends in ${leaves.joinToString { "'${it.id}'" }}; order one task after the others"
    }
    val terminal = leaves.single()
    loop.terminal = terminal
    gate.dependsOn(terminal)
    // A mapped terminal task's iteration answers with every instance's result, as a sequence.
    val result = if (terminal.isMapped) XComSequence::class.java else terminal.resultClass
    for (task in members) {
      val declared = task.loopValueClass ?: continue
      require(result == null || declared == Any::class.java || declared.isAssignableFrom(result)) {
        "Task '${task.id}' of Dag '${dag.id}' declares Loop<${declared.simpleName}>, but the terminal task " +
          "'${terminal.id}' of loop '${loop.id}' returns ${result?.simpleName}"
      }
    }

    for ((up, down) in dag.groupEdges) {
      if (up.isInBodyOf(loop) && !down.isInside(loop)) {
        throw IllegalArgumentException(exitMessage(dag, loop, up.diagnosticName, down.diagnosticName))
      }
    }
    for (task in dag.tasks.values) {
      if (task in members) continue
      for (upstream in task.upstreams.filter { it in body }) {
        val carriesData = task.readsOutputOf(upstream)
        require(carriesData) { exitMessage(dag, loop, upstream.diagnosticName, task.diagnosticName) }
        task.upstreams -= upstream
        task.upstreams += gate
        task.upstreamLabels.remove(upstream)?.let { task.upstreamLabels[gate] = it }
      }
    }
  }
}

private fun exitMessage(
  dag: DagDef,
  loop: LoopRef,
  from: String,
  to: String,
): String =
  "In Dag '${dag.id}', $from is in the body of loop '${loop.id}', so an edge that only orders cannot lead from it " +
    "to $to outside the loop; order the whole loop with its LoopRef instead"

private fun Endpoint.isInside(loop: LoopRef): Boolean =
  when (this) {
    is TaskDef -> this in loop.nodes()
    is TaskGroupRef -> this === loop || parent.enclosingLoop() === loop
  }

private fun Endpoint.isInBodyOf(loop: LoopRef): Boolean =
  when (this) {
    is TaskDef -> this !== loop.gate && this in loop.nodes()
    is TaskGroupRef -> this !== loop && parent.enclosingLoop() === loop
  }

/** Rejects a Dag result task in a loop's body, as Python's `@result` does. */
private fun checkLoopResults(dag: DagDef) {
  for (group in dag.groups.values) {
    val loop = group.enclosingLoop() ?: continue
    for (taskId in group.taskIds) {
      val task = dag.tasks.getValue(taskId)
      require(!task.returnsDagResult) {
        "Task '${task.id}' of Dag '${dag.id}' is inside loop '${loop.id}' and cannot be a Dag result; " +
          "publish the result through a task outside the loop"
      }
    }
  }
}

/**
 * Rejects a task that reads a loop body task the wrong way for where it sits.
 * From outside the loop it reads every iteration, so its parameter has to be an
 * [XComSequence]; from inside, or of a task in no loop, it reads one value. Only
 * an input with a name, which wiring gives it, can be checked.
 */
private fun checkLoopReads(dag: DagDef) {
  val loopOf = { def: TaskDef ->
    dag.groups.values
      .firstOrNull { def.id in it.taskIds }
      .enclosingLoop()
  }
  for (task in dag.tasks.values) {
    val readerLoop = loopOf(task)
    task.mapped?.inputs?.filterIsInstance<MappedInput.Expand>()?.flatMap { it.source.tasks }?.forEach { source ->
      val sourceLoop = loopOf(source)
      require(sourceLoop == null || sourceLoop === readerLoop) {
        "Task '${task.id}' cannot expand over task '${source.id}' of loop '${sourceLoop?.id}' from " +
          "outside the loop; only a task of the same loop can expand over its output"
      }
    }
    val reads =
      task.mapped?.let { mapped ->
        task.inputNames.zip(mapped.inputs).mapNotNull { (name, input) ->
          (input as? MappedInput.Task)?.let {
            name to
              it.def
          }
        }
      }
        ?: task.inputNames.zip(task.inputs).mapNotNull { (name, input) ->
          when (input) {
            is TaskRef<*> -> name to input.def
            is MappedTaskRef<*> -> name to input.def
            is LiteralArg<*> -> null
          }
        }
    for ((name, producer) in reads) {
      // A mapped task's output is a sequence wherever it is read: that iteration's from inside the loop, every
      // iteration's from outside it. Only an XComSequence parameter takes one, which javac checks.
      if (producer.isMapped) continue
      val producerLoop = loopOf(producer)
      val outside = producerLoop != null && producerLoop !== readerLoop
      val sequence = name in task.sequenceInputNames
      require(outside == sequence) {
        when {
          outside ->
            "Task '${task.id}' of Dag '${dag.id}' reads task '${producer.id}' of loop '${producerLoop?.id}' from " +
              "outside the loop, so it reads every iteration; declare parameter '$name' as an XComSequence"
          producerLoop != null ->
            "Task '${task.id}' of Dag '${dag.id}' reads task '${producer.id}' in the same loop " +
              "'${producerLoop.id}', so parameter '$name' takes one iteration's result, not an XComSequence"
          else ->
            "Task '${task.id}' of Dag '${dag.id}' reads task '${producer.id}', which is in no loop, as an " +
              "XComSequence; an XComSequence reads every iteration of a loop task from outside its loop"
        }
      }
    }
  }
}

/** Whether a parameter of this task reads the output of [upstream], whole or as the elements it expands over. */
private fun TaskDef.readsOutputOf(upstream: TaskDef): Boolean =
  inputs.any { (it as? TaskRef<*>)?.def === upstream || (it as? MappedTaskRef<*>)?.def === upstream } ||
    (
      mapped?.inputs?.any { input ->
        when (input) {
          is MappedInput.Value -> false
          is MappedInput.Task -> input.def === upstream
          is MappedInput.Expand -> upstream in input.source.tasks
        }
      } ?: false
    )
