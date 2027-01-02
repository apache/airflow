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
import type { GridRunsResponse, LightGridTaskInstanceSummary } from "openapi/requests";

import type { GridTask } from "src/layouts/Details/Grid/utils";

import { gridSummariesToTaskIdMap } from "./utils";

export type RunComparison = {
  onChange: (runId: string | undefined) => void;
  runId: string | undefined;
};

export const canCompare = (run: GridRunsResponse, selectedId: string) =>
  run.run_id !== selectedId &&
  run.start_date !== null &&
  run.end_date !== null &&
  (run.state === "success" || run.state === "failed");

export const hasFailure = (task: LightGridTaskInstanceSummary) =>
  task.state === "failed" ||
  task.state === "upstream_failed" ||
  Boolean(task.child_states?.failed) ||
  Boolean(task.child_states?.upstream_failed);

export type ComparisonSpan = {
  duration: number;
  failure?: "both" | "reference" | "selected" | undefined;
  selectedDuration: number;
  x: [number, number];
};

// Grid reports one elapsed interval per task or group, including gaps between tries.
// Use the tree to distinguish groups from mapped tasks, which also have child_states.
export const comparisonSpans = ({
  nodes,
  reference,
  runOffset,
  selected,
}: {
  nodes: Array<GridTask>;
  reference: Array<LightGridTaskInstanceSummary>;
  runOffset: number | undefined;
  selected: Array<LightGridTaskInstanceSummary>;
}) => {
  const spans = new Map<string, ComparisonSpan>();
  const current = gridSummariesToTaskIdMap(selected);
  const previous = gridSummariesToTaskIdMap(reference);

  for (const node of nodes) {
    const task = current.get(node.id);
    const other = previous.get(node.id);

    if (
      node.mapParent !== undefined ||
      Boolean(node.is_mapped) ||
      !task?.min_start_date ||
      !task.max_end_date ||
      !other?.min_start_date ||
      !other.max_end_date ||
      Boolean(node.isGroup) !== Boolean(task.child_states) ||
      Boolean(node.isGroup) !== Boolean(other.child_states) ||
      Boolean(task.loop_iterations_count) ||
      Boolean(other.loop_iterations_count) ||
      ![task, other].every(({ state }) => state === "success" || state === "failed")
    ) {
      continue;
    }
    const selectedStart = Date.parse(task.min_start_date);
    const start = Date.parse(other.min_start_date);
    const duration = Date.parse(other.max_end_date) - start;
    const selectedDuration = Date.parse(task.max_end_date) - selectedStart;
    const left = runOffset === undefined ? selectedStart : start + runOffset;

    if (duration > 0 && selectedDuration > 0 && Number.isFinite(left)) {
      const failed = hasFailure(task);
      const referenceFailed = hasFailure(other);
      const failure = referenceFailed ? (failed ? "both" : "reference") : failed ? "selected" : undefined;

      spans.set(node.id, { duration, failure, selectedDuration, x: [left, left + duration] });
    }
  }

  return spans;
};
