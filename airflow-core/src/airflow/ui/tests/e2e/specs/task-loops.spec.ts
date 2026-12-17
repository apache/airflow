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
import { expect } from "tests/e2e/fixtures";
import { test } from "tests/e2e/fixtures/task-loops-data";

test.setTimeout(300_000);

test.describe("A mapped task in a loop", () => {
  test.use({ loopRunOptions: { dagId: "mapped_task_loop", expectedState: "success" } });

  test("restarts map indexes in each iteration", async ({ loopRun, page, taskLoopsPage }) => {
    await taskLoopsPage.navigateToMappedTask(loopRun.dagId, loopRun.runId, "process_batch.process");
    await expect(taskLoopsPage.taskInstanceRows).toHaveCount(4);
    const instances = await taskLoopsPage.taskInstanceRows.evaluateAll((rows) =>
      rows.map((row) => {
        const cell = (column: string) =>
          row.querySelector(`[data-testid="table-cell-${column}"]`)?.textContent;

        return `${cell("loop_iteration")}:${cell("rendered_map_index")}`;
      }),
    );

    expect([...instances].sort()).toEqual(["1:0", "1:1", "2:0", "2:1"]);
    await expect(taskLoopsPage.taskInstanceRows.getByText("Success")).toHaveCount(4);

    await taskLoopsPage.taskInstanceRows
      .filter({ has: page.getByTestId("table-cell-loop_iteration").getByText("2", { exact: true }) })
      .getByTestId("table-cell-rendered_map_index")
      .getByRole("link", { exact: true, name: "1" })
      .click();
    await expect(taskLoopsPage.headerStat("Iteration")).toHaveText("2/2");
    // process returns its item plus the iteration: item 4 in iteration 2 is unique to this instance.
    await expect(page.getByTestId("virtualized-list")).toContainText("Done. Returned value was: 6", {
      timeout: 30_000,
    });
  });
});
