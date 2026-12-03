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
import { http, HttpResponse, type HttpHandler } from "msw";

const dagRunBeforeFilter = {
  conf: null,
  dag_display_name: "test_dag",
  dag_id: "test_dag",
  dag_run_id: "run_before_filter",
  dag_versions: [],
  data_interval_end: null,
  data_interval_start: null,
  duration: 1.5,
  end_date: "2024-12-31T00:00:01Z",
  logical_date: "2024-12-31T00:00:00Z",
  partition_key: null,
  run_after: "2024-12-31T00:00:00Z",
  run_type: "manual",
  start_date: "2024-12-31T00:00:00Z",
  state: "success",
  triggering_user_name: "admin",
};

const dagRunInRange = {
  conf: { batch: 42, env: "prod" },
  dag_display_name: "test_dag",
  dag_id: "test_dag",
  dag_run_id: "run_in_range",
  dag_versions: [],
  data_interval_end: null,
  data_interval_start: null,
  duration: 2.0,
  end_date: "2025-01-15T00:00:01Z",
  logical_date: "2025-01-15T00:00:00Z",
  partition_key: null,
  run_after: "2025-01-15T00:00:00Z",
  run_type: "manual",
  start_date: "2025-01-15T00:00:00Z",
  state: "success",
  triggering_user_name: "admin",
};

const dagRunTaggedDag = {
  conf: null,
  dag_display_name: "tagged_dag",
  dag_id: "tagged_dag",
  dag_run_id: "run_tagged_dag",
  dag_versions: [],
  data_interval_end: null,
  data_interval_start: null,
  duration: 1.0,
  end_date: "2025-01-15T00:00:01Z",
  logical_date: "2025-01-15T00:00:00Z",
  partition_key: null,
  run_after: "2025-01-15T00:00:00Z",
  run_type: "manual",
  start_date: "2025-01-15T00:00:00Z",
  state: "success",
  triggering_user_name: "admin",
};

const dagRunMultiTaggedDag = {
  ...dagRunTaggedDag,
  dag_display_name: "multi_tagged_dag",
  dag_id: "multi_tagged_dag",
  dag_run_id: "run_multi_tagged_dag",
};

// Maps dag_id to the tags its Dag is annotated with, so the "tags" query
// param can be simulated without a real Dags table backing the mock.
const dagIdTags: Record<string, Array<string>> = {
  multi_tagged_dag: ["example_tag", "other_tag"],
  tagged_dag: ["example_tag"],
  test_dag: [],
};

export const buildDagRun = (dagId: string, dagRunId: string) => ({
  ...dagRunInRange,
  bundle_version: null,
  conf: null,
  dag_display_name: dagId,
  dag_id: dagId,
  dag_run_id: dagRunId,
  last_scheduling_decision: null,
  note: null,
  partition_date: null,
  queued_at: dagRunInRange.start_date,
  triggered_by: "ui",
});

export const handlers: Array<HttpHandler> = [
  http.get("/api/v2/dags/:dagId/dagRuns/:dagRunId", ({ params }) =>
    HttpResponse.json(buildDagRun(String(params.dagId), String(params.dagRunId))),
  ),
  http.get("/api/v2/dags/:dagId/dagRuns/:dagRunId/hitlDetails", () =>
    HttpResponse.json({ hitl_details: [], total_entries: 0 }),
  ),
  http.get("/ui/dags/:dagId/dagRuns/:dagRunId/deadlines", () =>
    HttpResponse.json({ deadlines: [], total_entries: 0 }),
  ),
  http.get("/api/v2/dags/:dagId/dagRuns", ({ request }) => {
    const url = new URL(request.url);
    const logicalDateGte = url.searchParams.get("logical_date_gte");
    const logicalDateLte = url.searchParams.get("logical_date_lte");
    const tags = url.searchParams.getAll("tags");
    const tagsMatchMode = url.searchParams.get("tags_match_mode");

    const allRuns = [dagRunBeforeFilter, dagRunInRange, dagRunTaggedDag, dagRunMultiTaggedDag];

    const filtered = allRuns.filter((run) => {
      const logicalDate = new Date(run.logical_date);

      if (logicalDateGte !== null && logicalDate < new Date(logicalDateGte)) {
        return false;
      }
      if (logicalDateLte !== null && logicalDate > new Date(logicalDateLte)) {
        return false;
      }
      if (tags.length > 0) {
        const runTags = dagIdTags[run.dag_id] ?? [];
        const matches =
          tagsMatchMode === "all"
            ? tags.every((tag) => runTags.includes(tag))
            : tags.some((tag) => runTags.includes(tag));

        if (!matches) {
          return false;
        }
      }

      return true;
    });

    return HttpResponse.json({
      dag_runs: filtered,
      total_entries: filtered.length,
    });
  }),
];
