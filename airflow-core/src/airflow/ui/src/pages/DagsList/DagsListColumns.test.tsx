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
import { describe, expect, it } from "vitest";

import { createColumns } from "./DagsListColumns";

describe("createColumns", () => {
  it("shows the bundle a Dag is loaded from", () => {
    const columns = createColumns((key) => key, { multiTeam: false, showRecentTasks: false });
    const bundleColumn = columns.find(
      (column) => "accessorKey" in column && column.accessorKey === "bundle_name",
    );

    expect(bundleColumn).toBeDefined();
    expect(bundleColumn?.enableSorting).toBe(false);
  });

  it("lets only columns with a header be hidden, so the columns menu has no unnamed entries", () => {
    const unnamedHideable = createColumns((key) => key, { multiTeam: true, showRecentTasks: true })
      .filter((column) => column.enableHiding !== false && column.header === "")
      .map((column) => ("accessorKey" in column ? column.accessorKey : column.id));

    expect(unnamedHideable).toEqual([]);
  });
});
