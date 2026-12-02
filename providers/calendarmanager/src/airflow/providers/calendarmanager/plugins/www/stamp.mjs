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
// After a build: record a hash of the sources the bundle was built from, so a test can tell when the committed bundle
// is out of date (the source was edited but `npm run build` was not run).
import { createHash } from "node:crypto";
import { readFileSync, readdirSync, writeFileSync } from "node:fs";
import { join, relative } from "node:path";

const files = [];
const walk = (dir) => {
  // code-point order, like Python
  const byName = (a, b) => (a.name < b.name ? -1 : a.name > b.name ? 1 : 0);
  for (const entry of readdirSync(dir, { withFileTypes: true }).sort(byName)) {
    const path = join(dir, entry.name);
    entry.isDirectory() ? walk(path) : files.push(path);
  }
};
walk("src");
files.push("package.json", "vite.config.ts", "tsconfig.json");
const hash = createHash("sha256");
for (const file of files) {
  hash.update(relative(".", file).split("\\").join("/"));
  hash.update("\0");
  hash.update(readFileSync(file));
  hash.update("\0");
}
writeFileSync("dist/source.sha256", hash.digest("hex") + "\n");
console.log("stamped", files.length, "source files");
