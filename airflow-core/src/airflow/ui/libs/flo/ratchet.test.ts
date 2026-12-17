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
import { readdirSync, readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";

// Comments that turn off one of Flo's lint rules have a recorded count. A count that grows fails here, so
// raising one is a change a reviewer sees in ratchet.json. A count that drops fails too, until ratchet.json
// records the lower number, so it can't grow back unseen. A new comment that replaces a fixed one keeps the
// total, so review still reads each one, and the rules' settings in .oxlintrc.json are review's to watch.

const UI_ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "../..");
const RATCHET_FILE = path.join(UI_ROOT, "libs/flo/ratchet.json");

type Ratchet = {
  readonly overrideComments: Record<string, number>;
};

const sourceTexts = (): Array<string> =>
  readdirSync(path.join(UI_ROOT, "src"), { recursive: true, withFileTypes: true })
    .filter((entry) => entry.isFile() && /\.(?:jsx?|tsx?)$/u.test(entry.name))
    .map((entry) => readFileSync(path.join(entry.parentPath, entry.name), "utf8"));

// Comments that turn a rule off for a line, the next line or the rest of a file.
const overrideComments = (rule: string, texts: ReadonlyArray<string>): number => {
  const comment = new RegExp(
    `(?:oxlint|eslint)-disable(?:-next-line|-line)?\\b[^\\n]*${rule}(?![\\w-])`,
    "gu",
  );

  return texts.reduce((total, text) => total + (text.match(comment)?.length ?? 0), 0);
};

const mismatch = (what: string, recorded: number, now: number): Array<string> => {
  if (now > recorded) {
    return [
      `${what}: ${now}, past the ${recorded} recorded. Raise it in libs/flo/ratchet.json only with a reviewer's agreement.`,
    ];
  }
  if (now < recorded) {
    return [`${what}: ${now}, below the ${recorded} recorded. Lower it to ${now} in libs/flo/ratchet.json.`];
  }

  return [];
};

describe("Flo's ratchet", () => {
  it("matches the recorded count of override comments", () => {
    const ratchet = JSON.parse(readFileSync(RATCHET_FILE, "utf8")) as Ratchet;
    const texts = sourceTexts();
    const problems = Object.entries(ratchet.overrideComments).flatMap(([rule, recorded]) =>
      mismatch(`Comments that turn off ${rule} in src/`, recorded, overrideComments(rule, texts)),
    );

    expect(problems).toEqual([]);
  });

  it("counts every form of override comment", () => {
    const texts = [
      "// oxlint-disable-next-line airflow/flo-boundary -- why",
      "/* eslint-disable airflow/flo-boundary */",
      "x; // oxlint-disable-line airflow/naming-convention, airflow/flo-boundary",
      "// oxlint-disable-next-line airflow/flo-boundary-other",
    ];

    expect(overrideComments("airflow/flo-boundary", texts)).toBe(3);
    expect(overrideComments("airflow/naming-convention", texts)).toBe(1);
  });
});
