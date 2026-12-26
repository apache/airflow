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

type WeightedTask = {
  duration: number;
  id: string;
};

type Dependency = {
  source: string;
  target: string;
};

export const findLongestPath = ({
  edges,
  end,
  start,
  tasks,
}: {
  edges: Array<Dependency>;
  end: string;
  start: string;
  tasks: Array<WeightedTask>;
}) => {
  const durations = new Map(tasks.map((task) => [task.id, task.duration]));

  if (!durations.has(start) || !durations.has(end)) {
    return undefined;
  }

  const adjacency = new Map<string, Array<string>>();
  const indegree = new Map<string, number>();

  for (const task of tasks) {
    adjacency.set(task.id, []);
    indegree.set(task.id, 0);
  }

  for (const { source, target } of edges) {
    if (!adjacency.has(source) || !adjacency.has(target)) {
      return undefined;
    }

    adjacency.get(source)?.push(target);
    indegree.set(target, (indegree.get(target) ?? 0) + 1);
  }

  const queue = tasks.filter((task) => indegree.get(task.id) === 0).map((task) => task.id);

  const distance = new Map<string, number>();
  const parent = new Map<string, string>();

  distance.set(start, durations.get(start) ?? 0);

  for (const current of queue) {
    for (const next of adjacency.get(current) ?? []) {
      const currentDistance = distance.get(current);

      if (currentDistance !== undefined) {
        const candidate = currentDistance + (durations.get(next) ?? 0);

        if (candidate > (distance.get(next) ?? -Infinity)) {
          distance.set(next, candidate);
          parent.set(next, current);
        }
      }

      const remaining = (indegree.get(next) ?? 0) - 1;

      indegree.set(next, remaining);

      if (remaining === 0) {
        queue.push(next);
      }
    }
  }

  const duration = distance.get(end);

  if (queue.length !== tasks.length || duration === undefined) {
    return undefined;
  }

  const path: Array<string> = [];
  let pathNode: string | undefined = end;

  while (pathNode !== undefined) {
    path.push(pathNode);
    pathNode = parent.get(pathNode);
  }

  return {
    duration,
    path: path.reverse(),
  };
};
