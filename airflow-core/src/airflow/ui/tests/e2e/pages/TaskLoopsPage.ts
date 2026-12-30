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
import { expect, type Locator, type Page } from "@playwright/test";

import { BasePage } from "tests/e2e/pages/BasePage";

/** The Dag run views of a task loop. */
export class TaskLoopsPage extends BasePage {
  public readonly detailsPanel: Locator;
  public readonly headerCard: Locator;
  public readonly taskInstanceRows: Locator;

  public constructor(page: Page) {
    super(page);
    this.detailsPanel = page.getByTestId("details-panel");
    this.headerCard = page.getByTestId("header-card");
    this.taskInstanceRows = this.detailsPanel.locator("table tbody tr");
  }

  /** The value of one statistic in the page header, such as "Iteration" or "Decision". */
  public headerStat(label: string): Locator {
    return this.headerCard
      .getByTestId("stat")
      .filter({ has: this.page.getByText(label, { exact: true }) })
      .locator("> :last-child");
  }

  public async navigateToMappedTask(dagId: string, runId: string, taskId: string): Promise<void> {
    await this.navigateTo(`/dags/${dagId}/runs/${runId}/tasks/${taskId}/mapped`);
    await expect(this.headerCard).toBeVisible({ timeout: 30_000 });
  }
}
