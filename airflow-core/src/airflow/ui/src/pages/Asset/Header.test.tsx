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
import "@testing-library/jest-dom/vitest";
import { fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import { http, HttpResponse } from "msw";
import { beforeAll, describe, expect, it } from "vitest";

import { assetWithDependencies } from "src/mocks/handlers/assets";
import { buildDagRun } from "src/mocks/handlers/dag_runs";
import { buildTaskInstance } from "src/mocks/handlers/task_instances";
import { server } from "src/mocks/server";
import { AppWrapper, preloadAppRoutes } from "src/utils/AppWrapper";

beforeAll(() => preloadAppRoutes(["/assets/1"]));

// The assets mock handler (see src/mocks/handlers/assets.ts) serves asset 1 with one
// alias and one watcher, and asset 2 with neither.
describe("Asset header", () => {
  it("lists the aliases and watchers of an asset", async () => {
    render(<AppWrapper initialEntries={["/assets/1"]} />);

    await waitFor(() => expect(screen.getByRole("button", { name: "1 alias" })).toBeInTheDocument());

    expect(screen.getByRole("button", { name: "1 watcher" })).toBeInTheDocument();
  });

  it("links each watcher to its trigger and shows the trigger's status", async () => {
    render(<AppWrapper initialEntries={["/assets/1"]} />);

    fireEvent.click(await screen.findByRole("button", { name: "1 watcher" }));

    expect(await screen.findByRole("link", { name: "my_watcher" })).toHaveAttribute("href", "/triggers/5");
    expect(screen.getByTestId("trigger-status-badge")).toHaveTextContent("states.running");
  });

  it.each([
    { button: "2 watcherFailing", statuses: ["failing", "orphaned", "failing", "running"] },
    { button: "1 watcherOrphaned", statuses: ["orphaned", "running"] },
  ])("says on the watchers button that $button", async ({ button, statuses }) => {
    const watchers = statuses.map((status, index) => ({
      created_date: "2025-01-01T00:00:00Z",
      name: `watcher_${index}`,
      status,
      trigger_id: index,
    }));

    server.use(
      http.get("/api/v2/assets/:assetId", () => HttpResponse.json({ ...assetWithDependencies, watchers })),
    );
    render(<AppWrapper initialEntries={["/assets/1"]} />);

    fireEvent.click(await screen.findByRole("button", { name: button }));

    expect(await screen.findAllByTestId("trigger-status-badge")).toHaveLength(statuses.length);
  });

  it("omits the aliases and watchers stats for an asset that has none", async () => {
    render(<AppWrapper initialEntries={["/assets/2"]} />);

    await waitFor(() => expect(screen.getAllByText("plain_asset").length).toBeGreaterThan(0));

    expect(screen.queryByRole("button", { name: /alias/iu })).not.toBeInTheDocument();
    expect(screen.queryByRole("button", { name: /watcher/iu })).not.toBeInTheDocument();
  });
});

const serveProducedAsset = (dagIds: Array<string>) =>
  http.get("/api/v2/assets/:assetId", () =>
    HttpResponse.json({
      ...assetWithDependencies,
      producing_tasks: dagIds.map((dagId) => ({
        created_at: "2025-01-01T00:00:00Z",
        dag_id: dagId,
        task_id: "producer_task",
        updated_at: "2025-01-01T00:00:00Z",
      })),
    }),
  );

const findLastProducingTaskRun = async () => {
  const label = await screen.findByText("lastProducingTaskRun");

  return within(label.closest("[data-testid='stat']") as HTMLElement);
};

const taskInstancesReply = (taskInstances: Array<object>) =>
  HttpResponse.json({ task_instances: taskInstances, total_entries: taskInstances.length });

const buildMappedSummary = (taskId: string, state: string) => ({
  child_states: { [state]: 1, success: 2 },
  dag_version_number: 1,
  has_note: false,
  max_end_date: "2025-01-15T00:00:05Z",
  min_start_date: "2025-01-15T00:00:00Z",
  state,
  task_display_name: taskId,
  task_id: taskId,
});

// The interval is in seconds; the default of 3 would outlast a test.
const refreshFast = http.get("/ui/config", () => HttpResponse.json({ auto_refresh_interval: 0.05 }));

describe("Asset header last producing task run", () => {
  it.each([
    {
      // A string sort ranks "…00Z" above "…00.500000Z", though the latter is half a second newer.
      failingRunAfter: "2025-01-12T00:00:00.500000Z",
      name: "is newer than a successful one by a fraction of a second",
    },
    { failingRunAfter: "2025-01-12T00:00:00Z", name: "ties with a successful one from the same run time" },
  ])("shows a failed producing task run that $name", async ({ failingRunAfter }) => {
    const runs: Record<string, { runAfter: string; state: string }> = {
      failing_dag: { runAfter: failingRunAfter, state: "failed" },
      passing_dag: { runAfter: "2025-01-12T00:00:00Z", state: "success" },
    };

    server.use(
      serveProducedAsset(["passing_dag", "failing_dag"]),
      http.get("/api/v2/dags/:dagId/dagRuns/~/taskInstances", ({ params, request }) => {
        const query = new URL(request.url).searchParams;
        const run = runs[String(params.dagId)];

        // Without these the API answers with any task of the Dag, in no useful order.
        if (
          run === undefined ||
          query.get("order_by") !== "-run_after" ||
          query.get("task_id") !== "producer_task"
        ) {
          return taskInstancesReply([]);
        }

        return taskInstancesReply([
          {
            ...buildTaskInstance({ ...params, dagRunId: "run_1", taskId: "producer_task" }, -1),
            run_after: run.runAfter,
            state: run.state,
          },
        ]);
      }),
    );
    render(<AppWrapper initialEntries={["/assets/1"]} />);

    const stat = await findLastProducingTaskRun();

    expect(stat.getByRole("link")).toHaveAttribute(
      "href",
      "/dags/failing_dag/runs/run_1/tasks/producer_task",
    );
    expect(stat.getByTestId("state-badge")).toHaveTextContent("states.failed");
    expect(stat.getByTestId("time-display")).toHaveAttribute("datetime", "2025-01-15T00:00:01Z");
  });

  it("follows a producing task that is still running until it finishes", async () => {
    let finished = false;

    server.use(
      refreshFast,
      serveProducedAsset(["slow_dag"]),
      http.get("/api/v2/dags/slow_dag/dagRuns/~/taskInstances", ({ params }) =>
        taskInstancesReply([
          {
            ...buildTaskInstance({ ...params, dagRunId: "run_1", taskId: "producer_task" }, -1),
            state: finished ? "success" : "running",
          },
        ]),
      ),
    );
    render(<AppWrapper initialEntries={["/assets/1"]} />);

    const stat = await findLastProducingTaskRun();

    expect(stat.getByTestId("state-badge")).toHaveTextContent("states.running");

    finished = true;

    await waitFor(() => expect(stat.getByTestId("state-badge")).toHaveTextContent("states.success"));
  });

  it("shows a mapped producing task with the state of its whole expansion until the run finishes", async () => {
    const coordinates = { dagId: "mapped_dag", dagRunId: "run_1", taskId: "producer_task" };
    let finished = false;

    server.use(
      refreshFast,
      serveProducedAsset(["mapped_dag"]),
      // The one map index the list returns has succeeded; another index of the same run has not.
      http.get("/api/v2/dags/mapped_dag/dagRuns/~/taskInstances", () =>
        taskInstancesReply([buildTaskInstance(coordinates, 0)]),
      ),
      http.get("/api/v2/dags/mapped_dag/dagRuns/run_1", () =>
        HttpResponse.json({
          ...buildDagRun("mapped_dag", "run_1"),
          state: finished ? "failed" : "running",
        }),
      ),
      http.get("/ui/grid/ti_summaries/mapped_dag", () => {
        const summaries = {
          dag_id: "mapped_dag",
          run_id: "run_1",
          task_instances: [
            buildMappedSummary("upstream_task", "success"),
            buildMappedSummary("producer_task", finished ? "failed" : "running"),
          ],
        };

        return new HttpResponse(`${JSON.stringify(summaries)}\n`, {
          headers: { "Content-Type": "application/x-ndjson" },
        });
      }),
    );
    render(<AppWrapper initialEntries={["/assets/1"]} />);

    const stat = await findLastProducingTaskRun();

    await waitFor(() => expect(stat.getByTestId("state-badge")).toHaveTextContent("states.running"));
    expect(stat.getByRole("link")).toHaveAttribute(
      "href",
      "/dags/mapped_dag/runs/run_1/tasks/producer_task/mapped",
    );
    // Some map index has ended, but the expansion has not: the start is the only settled time.
    expect(stat.getByTestId("time-display")).toHaveAttribute("datetime", "2025-01-15T00:00:00Z");

    finished = true;

    await waitFor(() => expect(stat.getByTestId("state-badge")).toHaveTextContent("states.failed"));
    expect(stat.getByTestId("time-display")).toHaveAttribute("datetime", "2025-01-15T00:00:05Z");
  });

  it.each([
    { dagIds: ["other_dag"], name: "no producing task has run", status: 200 },
    // Shown anyway, the successful run could be older than the one that was not returned.
    { dagIds: ["passing_dag", "other_dag"], name: "a producing task could not be looked up", status: 403 },
  ])("omits the stat when $name", async ({ dagIds, status }) => {
    let answered = 0;

    server.use(
      serveProducedAsset(dagIds),
      http.get("/api/v2/dags/:dagId/dagRuns/~/taskInstances", ({ params }) => {
        answered += 1;

        return params.dagId === "passing_dag"
          ? taskInstancesReply([
              buildTaskInstance({ ...params, dagRunId: "run_1", taskId: "producer_task" }, -1),
            ])
          : HttpResponse.json({ task_instances: [], total_entries: 0 }, { status });
      }),
    );
    render(<AppWrapper initialEntries={["/assets/1"]} />);

    await waitFor(() => expect(answered).toBe(dagIds.length));
    // Give a stat that should not be there the time to render before concluding it is absent.
    await expect(screen.findByText("lastProducingTaskRun", {}, { timeout: 300 })).rejects.toThrow();
  });
});
