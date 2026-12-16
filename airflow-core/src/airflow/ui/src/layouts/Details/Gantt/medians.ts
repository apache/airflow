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
import type {
  EdgeResponse,
  GridRunsResponse,
  GridTISummaries,
  LightGridTaskInstanceSummary,
} from "openapi/requests";

import { median } from "src/utils/median";

import type { GanttDataItem } from "./utils";

const collectDurations = (
  tasks: Array<LightGridTaskInstanceSummary>,
  samples: Map<string, Array<number>>,
) => {
  for (const task of tasks) {
    const values = samples.get(task.task_id);

    if (
      values &&
      values.length < 3 &&
      task.state === "success" &&
      task.min_start_date !== null &&
      task.max_end_date !== null &&
      (task.mapped_count ?? 0) === 0 &&
      (task.loop_iterations_count ?? 0) === 0
    ) {
      const duration = Date.parse(task.max_end_date) - Date.parse(task.min_start_date);

      if (duration > 0) {
        values.push(duration);
      }
    }
  }
};

// Only use successful executions in earlier Grid columns. Queuing time isn't execution time.
type HistoryRun = Pick<GridRunsResponse, "dag_id" | "run_after" | "run_id" | "state">;

export const getTaskMedians = ({
  history,
  items,
  pending,
  runs,
  selectedRun,
}: {
  history: ReadonlyMap<string, GridTISummaries> | undefined;
  items: Array<GanttDataItem>;
  pending?: ReadonlySet<string>;
  runs: Array<HistoryRun>;
  selectedRun: HistoryRun | undefined;
}): Map<string, number> => {
  if (!history || !selectedRun || (selectedRun.state !== "running" && selectedRun.state !== "failed")) {
    return new Map();
  }
  const samples = new Map<string, Array<number>>();

  pending?.forEach((id) => samples.set(id, []));
  for (const item of items) {
    if (
      (item.state === "running" || item.state === "failed") &&
      !item.isGroup &&
      !item.isMapped &&
      (item.mapIndex ?? -1) === -1 &&
      !item.loopIteration
    ) {
      samples.set(item.taskId, []);
    }
  }
  if (!samples.size) {
    return new Map();
  }
  const previous = runs
    .filter((run) => Date.parse(run.run_after) < Date.parse(selectedRun.run_after))
    .sort((first, second) => Date.parse(second.run_after) - Date.parse(first.run_after));

  for (const run of previous) {
    const summary = history.get(run.run_id);

    if (summary?.dag_id === selectedRun.dag_id) {
      collectDurations(summary.task_instances, samples);
    }
  }

  const medians = new Map<string, number>();

  for (const [id, values] of samples) {
    if (values.length > 0) {
      medians.set(id, median(values));
    }
  }

  return medians;
};

export const withRunningMedians = (items: Array<GanttDataItem>, medians: ReadonlyMap<string, number>) =>
  items.map((item) => {
    const medianMs = medians.get(item.taskId);

    return item.state === "running" && medianMs !== undefined ? { ...item, medianMs } : item;
  });

export type Estimate = { blocked?: boolean; end: number; retryAt?: number; start: number; waitFrom?: number };

// A pending task becomes predictable only when every direct predecessor has a known finish.
// Missing history, blocked branches and cycles remain unresolved.
export const estimatePendingTasks = ({
  edges,
  failed = new Set<string>(),
  items,
  medians,
  now,
  pending,
  retries,
  upstreamFailed,
}: {
  edges: ReadonlyArray<EdgeResponse>;
  failed?: ReadonlySet<string>;
  items: Array<GanttDataItem>;
  medians: ReadonlyMap<string, number>;
  now: number;
  pending: ReadonlySet<string>;
  retries?: ReadonlyMap<string, number>;
  upstreamFailed?: ReadonlySet<string>;
}) => {
  const estimates = new Map<string, Estimate>();
  const blocked = new Set(upstreamFailed);
  const failures = new Map<string, GanttDataItem>();
  const children = new Map<string, Array<string>>();
  const remaining = new Map<string, number>();
  const readyAt = new Map<string, number>();
  const finish = new Map<string, number>();
  const lastEnd = new Map<string, number>();

  for (const item of items) {
    if (
      failed.has(item.taskId) &&
      item.state === "failed" &&
      item.x[1] > (failures.get(item.taskId)?.x[1] ?? -Infinity)
    ) {
      failures.set(item.taskId, item);
    }
    if (retries?.has(item.taskId)) {
      lastEnd.set(item.taskId, Math.max(lastEnd.get(item.taskId) ?? 0, item.x[1]));
    }
    if (item.state === "success" && !pending.has(item.taskId)) {
      finish.set(item.taskId, now);
    }
    if (item.state === "running" && item.medianMs !== undefined) {
      finish.set(item.taskId, Math.max(now, item.x[0] + item.medianMs));
    }
  }
  // An archived attempt may precede a successful retry. Only current failures block children.
  for (const [taskId, item] of failures) {
    const duration = medians.get(taskId);

    if (duration !== undefined) {
      const end = item.x[0] + duration;

      if (end > item.x[1]) {
        estimates.set(taskId, { blocked: true, end, start: item.x[1] });
      }
      finish.set(taskId, Math.max(now, item.x[1], end));
    }
  }
  for (const { source_id: source, target_id: target } of edges) {
    if (pending.has(target)) {
      const next = children.get(source) ?? [];

      next.push(target);
      children.set(source, next);
      remaining.set(target, (remaining.get(target) ?? 0) + 1);
    }
  }
  const queue = [...finish.keys(), ...[...pending].filter((id) => !remaining.has(id))];

  for (const id of queue) {
    const duration = medians.get(id);

    if (pending.has(id) && duration !== undefined) {
      const retryAt = retries?.get(id);
      const start = Math.max(readyAt.get(id) ?? now, retryAt ?? now, lastEnd.get(id) ?? now);
      const end = start + duration;

      estimates.set(id, {
        ...(blocked.has(id) ? { blocked: true } : {}),
        end,
        retryAt: retryAt !== undefined && retryAt > now ? retryAt : undefined,
        start,
        waitFrom: lastEnd.get(id),
      });
      finish.set(id, end);
    }
    const ready = finish.get(id);

    if (ready !== undefined) {
      children.get(id)?.forEach((child) => {
        if (failed.has(id) || blocked.has(id)) {
          blocked.add(child);
        }
        readyAt.set(child, Math.max(readyAt.get(child) ?? now, ready));
        const count = (remaining.get(child) ?? 0) - 1;

        remaining.set(child, count);
        if (count === 0) {
          queue.push(child);
        }
      });
    }
  }

  return estimates;
};

// Parallel branches overlap. The last outstanding task to finish determines the Dag estimate.
export const estimateDagCompletion = ({
  estimates,
  items,
  now,
  tasks,
}: {
  estimates: ReadonlyMap<string, Estimate>;
  items: Array<GanttDataItem>;
  now: number;
  tasks: ReadonlyArray<Pick<LightGridTaskInstanceSummary, "state" | "task_id">>;
}): number | null => {
  const finishes = new Map<string, number>();

  for (const item of items) {
    if (item.state === "running" && item.medianMs !== undefined) {
      finishes.set(item.taskId, item.x[0] + item.medianMs);
    }
  }
  let latest = now;

  for (const task of tasks) {
    if (
      task.state === "running" ||
      task.state === "up_for_retry" ||
      task.state === "queued" ||
      task.state === "scheduled" ||
      task.state === null
    ) {
      const end = task.state === "running" ? finishes.get(task.task_id) : estimates.get(task.task_id)?.end;

      if (end === undefined) {
        return null;
      }
      latest = Math.max(latest, end);
    } else if (task.state !== "success" && task.state !== "skipped" && task.state !== "removed") {
      return null;
    }
  }

  return latest > now ? latest : null;
};
