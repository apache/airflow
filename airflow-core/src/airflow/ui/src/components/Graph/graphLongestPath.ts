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

import { findLongestPath } from "./longestPath";

type GraphNode = {
  children?: Array<GraphNode> | null;
  id: string;
  is_loop?: boolean | null;
  type: string;
};

type GraphEdge = {
  source_id: string;
  target_id: string;
};

type PathResult =
  | { duration: number; path: Array<string>; status: "found" }
  | { status: "missingHistory" | "unreachable" | "unsupported" };

const reachable = (origin: string, adjacency: Map<string, Array<string>>) => {
  const visited = new Set<string>([origin]);
  const queue = [origin];

  for (const current of queue) {
    for (const next of adjacency.get(current) ?? []) {
      if (!visited.has(next)) {
        visited.add(next);
        queue.push(next);
      }
    }
  }

  return visited;
};

export const calculateGraphLongestPath = ({
  durations,
  edges,
  end,
  nodes,
  start,
}: {
  durations: Map<string, number>;
  edges: Array<GraphEdge>;
  end: string;
  nodes: Array<GraphNode>;
  start: string;
}): PathResult => {
  const nodeMap = new Map<string, { insideLoop: boolean; node: GraphNode }>();

  const pending = nodes.map((node) => ({
    insideLoop: false,
    node,
  }));

  for (const entry of pending) {
    nodeMap.set(entry.node.id, entry);

    for (const child of entry.node.children ?? []) {
      pending.push({
        insideLoop: entry.insideLoop || entry.node.is_loop === true,
        node: child,
      });
    }
  }

  const dependencies = edges.map((edge) => ({
    source: edge.source_id,
    target: edge.target_id,
  }));

  const forward = new Map<string, Array<string>>();
  const backward = new Map<string, Array<string>>();

  for (const { source, target } of dependencies) {
    forward.set(source, [...(forward.get(source) ?? []), target]);
    backward.set(target, [...(backward.get(target) ?? []), source]);
  }

  const downstream = reachable(start, forward);

  if (!downstream.has(end)) {
    return { status: "unreachable" };
  }

  const upstream = reachable(end, backward);
  const relevantIds = new Set([...downstream].filter((id) => upstream.has(id)));

  const tasks: Array<{ duration: number; id: string }> = [];

  for (const id of relevantIds) {
    const entry = nodeMap.get(id);

    if (entry === undefined || entry.insideLoop || entry.node.is_loop) {
      return { status: "unsupported" };
    }

    if (entry.node.type === "join") {
      tasks.push({ duration: 0, id });
      continue;
    }

    if (entry.node.type !== "task" || (entry.node.children !== undefined && entry.node.children !== null)) {
      return { status: "unsupported" };
    }

    const duration = durations.get(id);

    if (duration === undefined) {
      return { status: "missingHistory" };
    }

    tasks.push({ duration, id });
  }

  const relevantEdges = dependencies.filter(
    ({ source, target }) => relevantIds.has(source) && relevantIds.has(target),
  );

  const result = findLongestPath({ edges: relevantEdges, end, start, tasks });

  if (result === undefined) {
    return { status: "unsupported" };
  }

  return {
    duration: result.duration,
    path: result.path,
    status: "found",
  };
};
