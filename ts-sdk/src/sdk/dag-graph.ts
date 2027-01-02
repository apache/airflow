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

// A Dag's task graph, resolved from the edges its author declared. Both the serializer, which writes
// it into the serialized Dag, and the operators that act on a task's downstream read it.

import {
  getDagLoops,
  getDagOrderEdges,
  getDagTaskGroups,
  getDagTaskInputs,
  getDagTaskMappings,
  getDagTaskRecords,
  isTaskRef,
  type Dag,
  type LoopRecord,
  type TaskGroupRecord,
} from "./dag.js";
import { getSourceNode, getSourceRefs, isMappedTaskRef } from "./mapping.js";

/**
 * Each task's direct downstream task IDs, with every group endpoint expanded, as
 * `downstream_task_ids` of the serialized Dag records them.
 */
export function getDagDownstreamTaskIds(dag: Dag): ReadonlyMap<string, ReadonlySet<string>> {
  return buildDagGraph(dag).downstreamTaskIds;
}

export interface GroupEdgeSets {
  readonly upstreamGroups: Set<string>;
  readonly downstreamGroups: Set<string>;
  readonly upstreamTasks: Set<string>;
  readonly downstreamTasks: Set<string>;
}

/** Both views of a Dag's edges: the task graph, and what each group records. */
export interface DagGraph {
  /** Each task's downstream task IDs, with every group endpoint expanded. */
  readonly downstreamTaskIds: Map<string, Set<string>>;
  readonly groupEdges: Map<string, GroupEdgeSets>;
  /**
   * For each labelled edge between a task and a group, the tasks at the group's end of the edge:
   * the group's roots when the group is downstream, its leaves when the group is upstream. Keyed
   * by the upstream ID and then by the downstream ID. The roots and leaves are the ones the group
   * has when that edge is expanded. To find them, every edge between two tasks counts, whenever
   * it was drawn. An edge to or from a group counts only if it was drawn before the labelled
   * edge.
   */
  readonly groupEndsReached: Map<string, Map<string, readonly string[]>>;
  /**
   * For each loop, keyed by its group ID, the body tasks with no downstream task in the body. A
   * valid loop has exactly one, its terminal task, which the gate is then linked after.
   */
  readonly loopTerminals: Map<string, readonly string[]>;
}

/**
 * Resolve a Dag's two kinds of edge into the two views a serialized Dag holds.
 *
 * An order-only edge with a group at either end lands in both: the group object
 * records it for the UI, and the task graph records it expanded, because the
 * scheduler only ever reads task-to-task edges. A group expands to its *roots*
 * when it is downstream and its *leaves* when it is upstream — an edge into a
 * group reaches the tasks that start it, and one out of a group leaves from the
 * tasks that finish it — which is what `TaskGroup.set_upstream` does in Python.
 */
export function buildDagGraph(dag: Dag): DagGraph {
  const groups = getDagTaskGroups(dag);
  const loops = getDagLoops(dag);
  const downstreamTaskIds = new Map<string, Set<string>>();
  const groupEdges = new Map<string, GroupEdgeSets>();
  const groupEndsReached = new Map<string, Map<string, readonly string[]>>();
  const link = (upstream: string, downstream: string): void => {
    // Two arguments fed by the same upstream are one edge, as is an order-only
    // edge redeclaring one the wiring already drew.
    const edges = downstreamTaskIds.get(upstream) ?? new Set<string>();
    edges.add(downstream);
    downstreamTaskIds.set(upstream, edges);
  };

  for (const [taskId, inputs] of getDagTaskInputs(dag)) {
    for (const value of Object.values(inputs)) {
      if (isTaskRef(value) || isMappedTaskRef(value)) link(value.taskId, taskId);
    }
  }
  // A mapped task also waits for every task its expand sources read, however deep in a map, zip or
  // concat they sit.
  for (const [taskId, mapping] of getDagTaskMappings(dag)) {
    for (const source of [...Object.values(mapping.expand ?? {}), mapping.expandKwargs]) {
      const node = getSourceNode(source);
      if (node === undefined) continue;
      for (const ref of getSourceRefs(node)) link(ref.taskId, taskId);
    }
  }
  const orderEdges = getDagOrderEdges(dag);
  for (const { upstream, downstream } of orderEdges) {
    if (!groups.has(upstream) && !groups.has(downstream)) link(upstream, downstream);
  }

  // Roots and leaves are read off the task-to-task graph, which holds every
  // edge that can sit inside a group by now: wiring, and any order-only edge
  // between two tasks. Python resolves them at `>>` time and so is equally
  // order-sensitive, which is what keeps the two in step.
  const teardowns = new Set<string>();
  const setups = new Set<string>();
  for (const [id, record] of getDagTaskRecords(dag)) {
    if (record.isTeardown) teardowns.add(id);
    else if (record.isSetup) setups.add(id);
  }
  const ends = new GroupEnds(groups, loops, downstreamTaskIds, teardowns, setups);

  // Which group edges each endpoint has, for stepping over a group that holds
  // no tasks.
  const upstreamsOf = new Map<string, Set<string>>();
  const downstreamsOf = new Map<string, Set<string>>();
  for (const { upstream, downstream } of orderEdges) {
    addTo(downstreamsOf, upstream, downstream);
    addTo(upstreamsOf, downstream, upstream);
  }

  /**
   * The tasks an edge endpoint stands for: the task itself, or a group's leaves
   * when it is upstream and its roots when it is downstream.
   *
   * A group holding no tasks has neither, so the edge steps over it and
   * continues along the group edges beyond — `x >> empty >> y` still runs `y`
   * after `x`, as Python's `find_leaves` walk does.
   *
   * On the upstream side that walk has one more step: a group that still comes
   * up empty stands for the group holding it, so an edge out of an empty
   * nested group reaches the tasks around it. Python gives a group standing
   * downstream no such fallback, and neither does this.
   */
  const tasksAt = (id: string, side: "upstream" | "downstream"): string[] => {
    if (!groups.has(id)) return [id];
    const own = side === "upstream" ? ends.leaves(id) : ends.roots(id);
    return own.length > 0 ? own : tasksBeyond(id, side, new Set());
  };
  const tasksBeyond = (
    id: string,
    side: "upstream" | "downstream",
    seen: Set<string>,
  ): string[] => {
    if (seen.has(id)) return [];
    seen.add(id);
    const next = side === "upstream" ? upstreamsOf.get(id) : downstreamsOf.get(id);
    const beyond = [...(next ?? [])].flatMap((other) => {
      if (!groups.has(other)) return [other];
      const own = side === "upstream" ? ends.leaves(other) : ends.roots(other);
      return own.length > 0 ? own : tasksBeyond(other, side, seen);
    });
    if (beyond.length > 0 || side === "downstream") return beyond;
    const parent = groups.get(id)?.parentGroupId;
    if (parent === undefined) return [];
    const own = ends.leaves(parent);
    return own.length > 0 ? own : tasksBeyond(parent, side, seen);
  };
  const setsFor = (groupId: string): GroupEdgeSets => {
    let sets = groupEdges.get(groupId);
    if (!sets) {
      sets = {
        upstreamGroups: new Set(),
        downstreamGroups: new Set(),
        upstreamTasks: new Set(),
        downstreamTasks: new Set(),
      };
      groupEdges.set(groupId, sets);
    }
    return sets;
  };

  for (const { upstream, downstream, label } of orderEdges) {
    const upstreamIsGroup = groups.has(upstream);
    const downstreamIsGroup = groups.has(downstream);
    if (!upstreamIsGroup && !downstreamIsGroup) continue;

    const from = tasksAt(upstream, "upstream");
    const to = tasksAt(downstream, "downstream");
    // A group whose last tasks are all teardowns that follow only setups has no task to leave
    // from. With none upstream of it, or of a group that holds it, either, Python leaves from the
    // last tasks of the whole Dag as they stand when the edge is declared: that fails with a cycle
    // error when the edge leads to one of them, and otherwise draws edges from unrelated tasks, or
    // none. Either way the tasks after the group do not wait for it, so the edge throws whatever it
    // leads to. A group that holds no task, or no setup or teardown, is left as it was: with tasks
    // and no last task, it holds a cycle, which the cycle check reports.
    if (
      upstreamIsGroup &&
      from.length === 0 &&
      [...ends.members(upstream)].some((id) => setups.has(id) || teardowns.has(id))
    ) {
      throw new Error(
        `The edge from task group "${upstream}" to ${downstreamIsGroup ? "task group" : "task"} ` +
          `"${downstream}" of Dag "${dag.dagId}" leaves from no task: each last task of the group ` +
          "is a teardown that follows only setups, and no task is found upstream of the group or " +
          "in a group that holds it. Add a task after the setups that is not a teardown, or an " +
          "upstream to the group",
      );
    }
    if (upstreamIsGroup !== downstreamIsGroup && label !== undefined) {
      const reached = groupEndsReached.get(upstream) ?? new Map<string, readonly string[]>();
      reached.set(downstream, upstreamIsGroup ? ends.leaves(upstream) : ends.roots(downstream));
      groupEndsReached.set(upstream, reached);
    }
    for (const tail of from) {
      for (const head of to) link(tail, head);
    }

    if (downstreamIsGroup) {
      const sets = setsFor(downstream);
      for (const tail of from) sets.upstreamTasks.add(tail);
      if (upstreamIsGroup) sets.upstreamGroups.add(upstream);
    }
    // Only a group whose downstream is a plain task records it as a task; when
    // both ends are groups the pair is recorded as a group edge on this side
    // and as the expanded tasks on the other, which is how Python leaves it.
    if (upstreamIsGroup) {
      const sets = setsFor(upstream);
      if (downstreamIsGroup) sets.downstreamGroups.add(downstream);
      else sets.downstreamTasks.add(downstream);
    }
  }
  const loopTerminals = new Map<string, readonly string[]>();
  for (const loop of loops.values()) {
    loopTerminals.set(loop.groupId, linkLoop(loop, ends.members(loop.groupId), downstreamTaskIds));
  }
  return { downstreamTaskIds, groupEdges, groupEndsReached, loopTerminals };
}

/**
 * Put a loop's gate after its terminal task, and make the gate the loop's only way out.
 *
 * Python's `create_loop` does both: `terminal >> gate`, then `redirect_outside_edges_to_gate`. A
 * task outside the loop that reads a body task waits for the gate instead, because the gate is what
 * creates the next iteration: depending on the body task alone, it would run after the first
 * iteration and see only some of them. Its argument still names the body task.
 *
 * Returns the body's leaves, which the gate is linked after only when there is exactly one.
 */
function linkLoop(
  loop: LoopRecord,
  members: ReadonlySet<string>,
  downstreamTaskIds: Map<string, Set<string>>,
): string[] {
  const { gateTaskId } = loop;
  const body = [...members].filter((task) => task !== gateTaskId);
  const leaves = body.filter(
    (task) =>
      ![...(downstreamTaskIds.get(task) ?? [])].some(
        (other) => other !== gateTaskId && members.has(other),
      ),
  );
  if (leaves.length === 1) addTo(downstreamTaskIds, leaves[0]!, gateTaskId);
  for (const task of body) {
    const edges = downstreamTaskIds.get(task);
    if (edges === undefined) continue;
    for (const other of [...edges]) {
      if (members.has(other)) continue;
      edges.delete(other);
      addTo(downstreamTaskIds, gateTaskId, other);
    }
  }
  return leaves;
}

function addTo(index: Map<string, Set<string>>, key: string, value: string): void {
  const existing = index.get(key) ?? new Set<string>();
  existing.add(value);
  index.set(key, existing);
}

/** The tasks an edge reaches when it points at a group, cached per group. */
class GroupEnds {
  readonly #groups: ReadonlyMap<string, TaskGroupRecord>;
  readonly #loops: ReadonlyMap<string, LoopRecord>;
  readonly #gates: ReadonlySet<string>;
  readonly #downstream: ReadonlyMap<string, ReadonlySet<string>>;
  readonly #members = new Map<string, Set<string>>();
  readonly #teardowns: ReadonlySet<string>;
  readonly #setups: ReadonlySet<string>;

  constructor(
    groups: ReadonlyMap<string, TaskGroupRecord>,
    loops: ReadonlyMap<string, LoopRecord>,
    downstream: ReadonlyMap<string, ReadonlySet<string>>,
    teardowns: ReadonlySet<string>,
    setups: ReadonlySet<string>,
  ) {
    this.#teardowns = teardowns;
    this.#setups = setups;
    this.#groups = groups;
    this.#loops = loops;
    this.#gates = new Set([...loops.values()].map((loop) => loop.gateTaskId));
    this.#downstream = downstream;
  }

  /** Every task the group holds, nested groups included. */
  members(groupId: string): ReadonlySet<string> {
    return this.#membersOf(groupId);
  }

  /**
   * Tasks in the group with no upstream inside it: where an edge in arrives.
   *
   * A loop's gate is never one: it runs after the loop's terminal task, which is linked to it only
   * once every edge is drawn.
   */
  roots(groupId: string): string[] {
    const members = this.#membersOf(groupId);
    const hasInternalUpstream = new Set<string>();
    for (const [upstream, downstream] of this.#downstream) {
      if (!members.has(upstream)) continue;
      for (const task of downstream) {
        if (members.has(task)) hasInternalUpstream.add(task);
      }
    }
    return [...members].filter((task) => !hasInternalUpstream.has(task) && !this.#gates.has(task));
  }

  /**
   * Tasks in the group with no downstream inside it: where an edge out leaves. A loop's is its gate.
   *
   * A nested loop is linked only once every edge is drawn: its terminal task then leads to its gate,
   * and its body's edges out leave from the gate. So a body task is never a leaf, and the gate is
   * judged by the edges it will have, as Python's `create_loop` has already moved them.
   */
  leaves(groupId: string): string[] {
    const loop = this.#loops.get(groupId);
    if (loop !== undefined) return [loop.gateTaskId];
    const members = this.#membersOf(groupId);
    const bodies = new Set<string>();
    const gateExits = new Map<string, Set<string>>();
    // A loop the group holds has its gate among the group's tasks; a loop holding the group does not.
    for (const nested of this.#loops.values()) {
      if (!members.has(nested.gateTaskId)) continue;
      const loopMembers = this.#membersOf(nested.groupId);
      const exits = new Set(this.#downstream.get(nested.gateTaskId));
      for (const task of loopMembers) {
        if (task === nested.gateTaskId) continue;
        bodies.add(task);
        for (const other of this.#downstream.get(task) ?? []) {
          if (!loopMembers.has(other)) exits.add(other);
        }
      }
      gateExits.set(nested.gateTaskId, exits);
    }
    const exitsOf = (task: string): ReadonlySet<string> =>
      gateExits.get(task) ?? this.#downstream.get(task) ?? new Set<string>();
    const last = [...members].filter(
      (task) => !bodies.has(task) && ![...exitsOf(task)].some((other) => members.has(other)),
    );
    if (this.#teardowns.size === 0) return last;

    // A teardown is no end of the group: the last tasks that are not teardowns are, as Python's
    // `TaskGroup.get_leaves` finds them, so that a teardown runs beside what follows the group.
    const hasNonTeardownDownstream = (task: string, exclude: string): boolean =>
      [...exitsOf(task)].some(
        (other) => other !== exclude && members.has(other) && !this.#teardowns.has(other),
      );
    // The upstream tasks of each task in the group, indexed once: looking them up by scanning the
    // group for each teardown made a large group of teardowns take seconds to resolve.
    // A body task of a nested loop is left out: only the loop's gate, through gateExits, stands for
    // the loop, as the filter for the group's last tasks has it.
    const upstreams = new Map<string, string[]>();
    for (const task of members) {
      if (bodies.has(task)) continue;
      for (const other of exitsOf(task)) {
        if (!members.has(other)) continue;
        const known = upstreams.get(other);
        if (known === undefined) upstreams.set(other, [task]);
        else known.push(task);
      }
    }
    const teardowns = this.#teardowns;
    const setups = this.#setups;
    // A teardown is expanded once. What it stands for depends on it alone, and a cycle among
    // teardowns, which the cycle check reports later, would otherwise recurse without end.
    const expanded = new Set<string>();
    function* firstNonTeardown(task: string): Generator<string> {
      if (expanded.has(task)) return;
      expanded.add(task);
      for (const upstream of upstreams.get(task) ?? []) {
        if (teardowns.has(upstream)) {
          yield* firstNonTeardown(upstream);
        } else if (teardowns.has(task) && setups.has(upstream)) {
          // Not through the path from a teardown to its setup.
          continue;
        } else if (!hasNonTeardownDownstream(upstream, task)) {
          yield upstream;
        }
      }
    }
    const leaves = new Set<string>();
    for (const task of last) {
      if (!this.#teardowns.has(task)) leaves.add(task);
      else for (const found of firstNonTeardown(task)) leaves.add(found);
    }
    return [...leaves];
  }

  /** Every task the group holds, nested groups included. */
  #membersOf(groupId: string): Set<string> {
    const cached = this.#members.get(groupId);
    if (cached) return cached;
    const members = new Set<string>();
    const pending = [groupId];
    for (let i = 0; i < pending.length; i += 1) {
      const group = this.#groups.get(pending[i]!);
      if (!group) continue;
      for (const taskId of group.taskIds) members.add(taskId);
      pending.push(...group.childGroupIds);
    }
    this.#members.set(groupId, members);
    return members;
  }
}
