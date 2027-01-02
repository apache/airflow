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
import type { GanttForecast, GanttTaskInstance, LightGridTaskInstanceSummary } from "openapi/requests";

import type { GanttDataItem } from "./utils";

export type Estimate = { blocked?: boolean; end: number; retryAt?: number; start: number; waitFrom?: number };

type Attempt = Pick<GanttTaskInstance, "end_date" | "start_date" | "task_id" | "try_number">;
type Summary = Pick<
  LightGridTaskInstanceSummary,
  "loop_iterations_count" | "mapped_count" | "retry_at" | "state" | "task_id"
>;

// The API returns durations in dependency order. Only live progress changes between chart refreshes.
export const projectForecast = ({
  attempts,
  forecast,
  items,
  now,
  summaries,
}: {
  attempts: ReadonlyArray<Attempt>;
  forecast: GanttForecast | undefined;
  items: Array<GanttDataItem>;
  now: number;
  summaries: ReadonlyArray<Summary>;
}) => {
  const estimates = new Map<string, Estimate>();
  const running = new Map<string, number>();
  const finishes = new Map<string, number>();
  const blocked = new Set<string>();
  const current = new Map(summaries.map((task) => [task.task_id, task]));
  const latest = new Map<string, Attempt>();

  for (const attempt of attempts) {
    if (attempt.try_number > (latest.get(attempt.task_id)?.try_number ?? -1)) {
      latest.set(attempt.task_id, attempt);
    }
  }

  let end = now;

  for (const { median_seconds: seconds, task_id: id, upstream_task_ids: parents } of forecast?.tasks ?? []) {
    const task = current.get(id);

    if (!task) {
      continue;
    }
    const { state } = task;

    if (state === "success" || state === "skipped" || state === "removed") {
      finishes.set(id, now);
      continue;
    }
    if (state === "failed" || state === "upstream_failed") {
      blocked.add(id);
    }
    if (seconds === null || Boolean(task.mapped_count) || Boolean(task.loop_iterations_count)) {
      continue;
    }
    const duration = seconds * 1000;
    const attempt = latest.get(id);
    let finish: number;

    if (state === "running" || state === "failed") {
      if (!attempt?.start_date) {
        continue;
      }
      finish = Date.parse(attempt.start_date) + duration;
      if (state === "running") {
        // Once the median is exceeded there is no reliable finish for dependent tasks.
        if (finish <= now) {
          continue;
        }
        running.set(id, duration);
      } else if (attempt.end_date && Date.parse(attempt.end_date) < finish) {
        estimates.set(id, { blocked: true, end: finish, start: Date.parse(attempt.end_date) });
      }
    } else if (
      state === null ||
      state === "queued" ||
      state === "scheduled" ||
      state === "up_for_retry" ||
      state === "upstream_failed"
    ) {
      if (parents.some((parent) => !finishes.has(parent)) || (state === "up_for_retry" && !task.retry_at)) {
        continue;
      }
      if (parents.some((parent) => blocked.has(parent))) {
        blocked.add(id);
      }
      const retryAt = state === "up_for_retry" && task.retry_at ? Date.parse(task.retry_at) : undefined;
      const waitFrom = retryAt !== undefined && attempt?.end_date ? Date.parse(attempt.end_date) : undefined;
      const start = parents.reduce(
        (ready, parent) => Math.max(ready, finishes.get(parent) ?? now),
        Math.max(now, retryAt ?? now, waitFrom ?? now),
      );

      finish = start + duration;
      estimates.set(id, {
        blocked: blocked.has(id),
        end: finish,
        retryAt: retryAt !== undefined && retryAt > now ? retryAt : undefined,
        start,
        waitFrom,
      });
    } else {
      continue;
    }
    finishes.set(id, Math.max(now, finish));
    end = Math.max(end, finish);
  }

  return {
    blocked: blocked.size > 0,
    end: !blocked.size && finishes.size === forecast?.tasks.length && end > now ? end : null,
    estimates,
    items: items.map((item) => {
      const medianMs = running.get(item.taskId);

      return item.state === "running" &&
        medianMs !== undefined &&
        !item.isGroup &&
        !item.isMapped &&
        (item.mapIndex ?? -1) === -1 &&
        !item.loopIteration
        ? { ...item, medianMs }
        : item;
    }),
  };
};
