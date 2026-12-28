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

// Handlers for `ts_mapped_tasks_stub`, a Python Dag whose mapped `@task.stub` tasks run here.
// Python does the mapping, so a handler only gets finished arguments: `map()` has already run, and an
// element it skipped never reaches a handler.

import { TaskHandler, getClient, type XComSequence } from "@apache-airflow/ts-sdk";

const DAG_ID = "ts_mapped_tasks_stub";

async function transform({ region, row }: { region: string; row: string }) {
  await getClient().setRenderedMapIndex(row);
  return `${region}:${row}`;
}

async function picky({ region }: { region: string }) {
  return region;
}

async function report({ totals }: { totals: XComSequence<string> }) {
  return await totals.length();
}

async function pair({ item }: { item: [string, number] }) {
  return `${item[0].trim()}:${item[1]}`;
}

// The stub's default for `bucket` is "raw", and it wins over the default written here.
async function load({ path, bucket = "never" }: { path: string; bucket?: string }) {
  return `${bucket}/${path}`;
}

async function first({ region }: { region: string }) {
  return `first:${region}`;
}

async function second({ previous, region }: { previous: string; region: string }) {
  return `${previous}>${region}`;
}

async function reportRegions({ values }: { values: XComSequence<string> }) {
  return await values.slice();
}

/** One handler for each `@task.stub` task of `ts_mapped_tasks_stub`. */
export const mappedStubHandlers = [
  new TaskHandler(DAG_ID, "transform", transform),
  new TaskHandler(DAG_ID, "picky", picky),
  new TaskHandler(DAG_ID, "report", report),
  new TaskHandler(DAG_ID, "pair", pair),
  new TaskHandler(DAG_ID, "load", load),
  new TaskHandler(DAG_ID, "per_region.first", first),
  new TaskHandler(DAG_ID, "per_region.second", second),
  new TaskHandler(DAG_ID, "report_regions", reportRegions),
];
