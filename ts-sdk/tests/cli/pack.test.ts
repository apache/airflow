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

import { execFileSync, spawnSync } from "node:child_process";
import { createHash } from "node:crypto";
import {
  copyFileSync,
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  realpathSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { build } from "esbuild";
import { afterEach, describe, expect, it, vi } from "vitest";

import {
  EMBEDDED_LAYOUT_PREFIX,
  EMBEDDED_METADATA_PREFIX,
  EMBEDDED_SOURCE_CLOSE,
  EMBEDDED_SOURCE_MARKER,
  encodeBundle,
} from "../../src/cli/bundle-encoder.js";
import { parsePackArgs, runPack } from "../../src/cli/pack.js";
import { SUPERVISOR_API_VERSION } from "../../src/coordinator/protocol.js";
import { AIRFLOW_METADATA_SENTINEL } from "../../src/coordinator/manifest.js";

const FIXTURE_ENTRY = fileURLToPath(new URL("fixtures/entry.ts", import.meta.url));
const GOLDEN_BUNDLE = fileURLToPath(new URL("fixtures/bundle-v1.min.mjs", import.meta.url));
const NOISY_ENTRY = fileURLToPath(new URL("fixtures/noisy-entry.ts", import.meta.url));
const EMPTY_ENTRY = fileURLToPath(new URL("fixtures/empty-entry.ts", import.meta.url));
const SDK_INDEX = fileURLToPath(new URL("../../src/index.ts", import.meta.url));
const TS_SDK_DIR = fileURLToPath(new URL("../..", import.meta.url));
const CLI_MAIN = path.join(TS_SDK_DIR, "src/cli/main.ts");

// Shaped like what airflow-ts-pack ships: a code region nobody could read, and a source region
// that needs escaping. Real esbuild output is not used here because the assertion is byte-exact
// and would churn on every esbuild bump. The runPack tests cover real output.
const GOLDEN_CODE = Buffer.from(
  [
    'var e=async function(){return"extracted"};await e();',
    // esbuild relocates dependencies' banners to the end, putting a comment terminator in the
    // code region. Only the source region may not hold one, and the fixture pins that.
    "/*! Licensed to the Apache Software Foundation (ASF) under one or more",
    " * contributor license agreements. See the NOTICE file distributed with",
    " * this work for additional information regarding copyright ownership.",
    " */",
    "",
  ].join("\n"),
);

// Carries both escape branches: the doc comment ends in a terminator, and the regex holds a star
// followed by a backslash. The Python reader is then validated against real encoder output.
const GOLDEN_SOURCE = [
  "/** Handlers for the test Dag. */",
  'import { Bundle, Dag } from "@apache-airflow/ts-sdk";',
  "",
  "const TERMINATOR = /\\*\\//;",
  'const dag = new Dag("test_dag");',
  'dag.task("test_task", async () => TERMINATOR.source);',
  "",
  "await new Bundle(dag).serve();",
  "",
].join("\n");
const SDK_VERSION = (
  JSON.parse(readFileSync(new URL("../../package.json", import.meta.url), "utf-8")) as {
    version: string;
  }
).version;

interface TestBundleHeader {
  code: { end: string; sha256: string; start: string };
  metadata: { end: string; sha256: string; start: string };
  sources: Array<{ end: string; path: string; sha256: string; start: string }>;
}

function parseHeader(line: string): TestBundleHeader {
  return JSON.parse(line.slice(EMBEDDED_LAYOUT_PREFIX.length)) as TestBundleHeader;
}

function openMarkerFor(path: string): string {
  return `${EMBEDDED_SOURCE_MARKER}${path}\n`;
}

describe("parsePackArgs", () => {
  it("parses entry with defaults", () => {
    expect(parsePackArgs(["src/main.ts"])).toEqual({
      entry: "src/main.ts",
      outfile: path.join("dist", "bundle.min.mjs"),
    });
  });

  it("parses --outdir override", () => {
    expect(parsePackArgs(["src/main.ts", "--outdir", "build"])).toEqual({
      entry: "src/main.ts",
      outfile: path.join("build", "bundle.min.mjs"),
    });
  });

  it("parses --outfile as the exact output path", () => {
    expect(parsePackArgs(["src/main.ts", "--outfile", "out/sales.min.mjs"])).toEqual({
      entry: "src/main.ts",
      outfile: "out/sales.min.mjs",
    });
  });

  it("parses --print-manifest", () => {
    expect(parsePackArgs(["src/main.ts", "--print-manifest"])).toEqual({
      entry: "src/main.ts",
      outfile: path.join("dist", "bundle.min.mjs"),
      printManifest: true,
    });
  });

  it.each([
    [[], "Missing entry file"],
    [["--outdir"], "--outdir requires a value"],
    [["--outfile"], "--outfile requires a value"],
    [["a.ts", "b.ts"], "Unexpected argument b.ts"],
    [["a.ts", "--bogus"], "Unknown option --bogus"],
    [
      ["a.ts", "--outdir", "dist", "--outfile", "dist/sales.min.mjs"],
      "--outdir and --outfile are mutually exclusive",
    ],
    // A bundle written without the suffix would never be found.
    [["a.ts", "--outfile", "dist/sales.mjs"], "--outfile name must end in .min.mjs"],
    [["a.ts", "--outfile", "dist/sales.min.js"], "--outfile name must end in .min.mjs"],
    [["a.ts", "--outfile", "dist/min.mjs.txt"], "--outfile name must end in .min.mjs"],
  ])("rejects %j", (argv, message) => {
    expect(() => parsePackArgs(argv)).toThrow(message);
  });
});

describe("encodeBundle", () => {
  it("assembles header, metadata, and executable in physical order", () => {
    const executable = Buffer.from('console.log("hello");\n');
    const source = "const x = 1;\nconsole.log(x);\n";
    const bundle = encodeBundle({
      bundleManifest: {
        supervisor_schema_version: "2026-06-16",
        task_handlers: { my_dag: { tasks: ["a", 'b"c'] } },
        dag_source_paths: { my_dag: "src/my_dag.ts" },
      },
      sdkVersion: "0.1.0",
      entrypointPath: "src/my_dag.ts",
      sourceFiles: { "src/my_dag.ts": source },
      executable,
    });

    const firstNewline = bundle.indexOf("\n");
    const header = parseHeader(bundle.subarray(0, firstNewline).toString("ascii"));
    const offset = (value: string): number => Number.parseInt(value, 16);
    const metadataStart = offset(header.metadata.start);
    const metadataEnd = offset(header.metadata.end);
    expect(header.sources).toHaveLength(1);
    const sourceRegion = header.sources[0]!;
    const sourceStart = offset(sourceRegion.start);
    const sourceEnd = offset(sourceRegion.end);
    const executableStart = offset(header.code.start);
    const executableEnd = offset(header.code.end);

    expect(metadataStart).toBe(firstNewline + 1 + Buffer.byteLength(EMBEDDED_METADATA_PREFIX));
    expect(sourceRegion.path).toBe("src/my_dag.ts");
    expect(sourceStart).toBe(metadataEnd + 1 + Buffer.byteLength(openMarkerFor("src/my_dag.ts")));
    expect(executableStart).toBe(sourceEnd + Buffer.byteLength(EMBEDDED_SOURCE_CLOSE));
    expect(executableEnd).toBe(bundle.length);
    expect(bundle.subarray(executableStart, executableEnd)).toEqual(executable);
    expect(bundle.subarray(sourceStart, sourceEnd).toString("utf-8")).toBe(source);

    const metadata = bundle.subarray(metadataStart, metadataEnd).toString("utf-8");
    expect(metadata).toBe(
      '{"airflow_bundle_metadata_version":"1.0","sdk":{"language":"typescript","version":"0.1.0","supervisor_schema_version":"2026-06-16"},"entrypoint_path":"src/my_dag.ts","dag_source_paths":{"my_dag":"src/my_dag.ts"},"task_handlers":{"my_dag":{"tasks":["a","b\\"c"]}}}',
    );

    expect(header).not.toHaveProperty("version");
    expect(header).not.toHaveProperty("source");
  });

  it("embeds one source region per author-owned Dag file, each with its path", () => {
    const bundle = encodeBundle({
      bundleManifest: {
        supervisor_schema_version: "2026-06-16",
        task_handlers: {
          orders_dag: { tasks: ["record"] },
          reports_dag: { tasks: ["generate"] },
        },
        dag_source_paths: {
          orders_dag: "src/main.ts",
          reports_dag: "src/dags/reports.ts",
        },
      },
      sdkVersion: "0.1.0",
      entrypointPath: "src/main.ts",
      sourceFiles: {
        "src/main.ts": "// orders\nconst orders = 1;\n",
        "src/dags/reports.ts": "// reports\nconst reports = 2;\n",
      },
      executable: Buffer.from("export {};\n"),
    });

    const header = parseHeader(bundle.subarray(0, bundle.indexOf("\n")).toString("ascii"));
    expect(header.sources.map((region) => region.path)).toEqual([
      "src/main.ts",
      "src/dags/reports.ts",
    ]);
    const offset = (value: string): number => Number.parseInt(value, 16);
    for (const region of header.sources) {
      const contents = bundle.subarray(offset(region.start), offset(region.end)).toString("utf-8");
      // Each region carries its own file byte-for-byte, and its open marker
      // ends with the region's path — a human scanning the bundle can find it
      // without cross-referencing the header.
      expect(bundle.slice(0, offset(region.start)).toString("utf-8")).toContain(
        openMarkerFor(region.path),
      );
      if (region.path === "src/main.ts") {
        expect(contents).toBe("// orders\nconst orders = 1;\n");
      } else {
        expect(contents).toBe("// reports\nconst reports = 2;\n");
      }
    }
  });

  it("embeds only the entrypoint region when a bundle serves only task handlers", () => {
    const bundle = encodeBundle({
      bundleManifest: {
        supervisor_schema_version: "2026-06-16",
        task_handlers: { py_dag: { tasks: ["stub"] } },
        // Mixed-language: the Dag lives in Python, so no Dag carries a source path.
        dag_source_paths: {},
      },
      sdkVersion: "0.1.0",
      // The entrypoint is still embedded, so a reader has a fallback source.
      entrypointPath: "src/main.ts",
      sourceFiles: { "src/main.ts": "// registers handlers\n" },
      executable: Buffer.from("export {};\n"),
    });
    const header = parseHeader(bundle.subarray(0, bundle.indexOf("\n")).toString("ascii"));

    expect(header.sources.map((region) => region.path)).toEqual(["src/main.ts"]);
    const region = header.sources[0]!;
    const offset = (value: string): number => Number.parseInt(value, 16);
    expect(bundle.subarray(offset(region.start), offset(region.end)).toString("utf-8")).toBe(
      "// registers handlers\n",
    );
    const metadata = JSON.parse(
      bundle.subarray(offset(header.metadata.start), offset(header.metadata.end)).toString("utf-8"),
    );
    expect(metadata.entrypoint_path).toBe("src/main.ts");
    expect(metadata.dag_source_paths).toEqual({});
  });

  it("rejects an entrypoint missing from the packed source files", () => {
    expect(() =>
      encodeBundle({
        bundleManifest: {
          supervisor_schema_version: "2026-06-16",
          task_handlers: { d: { tasks: ["a"] } },
          dag_source_paths: {},
        },
        sdkVersion: "0.1.0",
        entrypointPath: "src/main.ts",
        sourceFiles: {},
        executable: Buffer.from("export {};\n"),
      }),
    ).toThrow("must be among the packed source files");
  });

  it.each([
    { label: "a block comment terminator", source: "/** doc */\nexport {};\n" },
    { label: "an escaped slash after a star", source: 'const s = "*\\\\/";\n' },
    { label: "a double backslash after a star", source: 'const s = "*\\\\\\\\";\n' },
  ])("escapes $label so the source region cannot close early", ({ source }) => {
    const bundle = encodeBundle({
      bundleManifest: {
        supervisor_schema_version: "2026-06-16",
        task_handlers: {},
        dag_source_paths: { d: "entry.ts" },
      },
      sdkVersion: "0.1.0",
      entrypointPath: "entry.ts",
      sourceFiles: { "entry.ts": source },
      executable: Buffer.from("export {};\n"),
    });
    const header = parseHeader(bundle.subarray(0, bundle.indexOf("\n")).toString("ascii"));
    const region = header.sources[0]!;
    const payload = bundle
      .subarray(Number.parseInt(region.start, 16), Number.parseInt(region.end, 16))
      .toString("utf-8");

    // Anything else would end the comment where Node reads the file.
    expect(payload).not.toContain("*/");
    // Reversing the escaping recovers the entrypoint byte for byte.
    expect(payload.replaceAll(/\*\\([\\/])/g, "*$1")).toBe(source);
  });

  it("rejects a single source region over the per-file size limit", () => {
    expect(() =>
      encodeBundle({
        bundleManifest: {
          supervisor_schema_version: "2026-06-16",
          task_handlers: {},
          dag_source_paths: { d: "entry.ts" },
        },
        sdkVersion: "0.1.0",
        entrypointPath: "entry.ts",
        sourceFiles: { "entry.ts": "x".repeat(1024 * 1024 + 1) },
        executable: Buffer.from("export {};\n"),
      }),
    ).toThrow("over the 1048576 byte limit");
  });

  it("matches the golden bundle", () => {
    const bundle = encodeBundle({
      bundleManifest: {
        supervisor_schema_version: "2026-06-16",
        task_handlers: { test_dag: { tasks: ["test_task"] } },
        dag_source_paths: { test_dag: "entry.ts" },
      },
      sdkVersion: "0.1.0",
      entrypointPath: "entry.ts",
      sourceFiles: { "entry.ts": GOLDEN_SOURCE },
      executable: GOLDEN_CODE,
    });

    expect(bundle).toEqual(readFileSync(GOLDEN_BUNDLE));
    const firstNewline = bundle.indexOf("\n");
    const header = parseHeader(bundle.subarray(0, firstNewline).toString("ascii"));
    const offset = (value: string): number => Number.parseInt(value, 16);
    const region = header.sources[0]!;
    const source = bundle.subarray(offset(region.start), offset(region.end));
    // Stored escaped and reversible: the byte-level agreement the Python reader is checked against.
    expect(source.toString("utf-8")).not.toContain("*/");
    expect(source.toString("utf-8")).not.toBe(GOLDEN_SOURCE);
    expect(source.toString("utf-8").replaceAll(/\*\\([\\/])/g, "*$1")).toBe(GOLDEN_SOURCE);
    // A terminator in the code region is fine. Only the source comment cannot hold one.
    expect(
      bundle.subarray(offset(header.code.start), offset(header.code.end)).toString("utf-8"),
    ).toContain("*/");

    for (const section of [header.metadata, region, header.code]) {
      expect(section.start).toMatch(/^[0-9a-f]{16}$/);
      expect(section.end).toMatch(/^[0-9a-f]{16}$/);
    }
  });

  it("escapes JavaScript line separators inside the metadata comment", () => {
    const bundle = encodeBundle({
      bundleManifest: {
        supervisor_schema_version: "2026-06-16",
        task_handlers: { "line\u2028separator": { tasks: ["paragraph\u2029separator"] } },
        dag_source_paths: {},
      },
      sdkVersion: "0.1.0",
      entrypointPath: "entry.ts",
      sourceFiles: { "entry.ts": "export {};\n" },
      executable: Buffer.from("export {};\n"),
    });
    const metadataLine = bundle.toString("utf-8").split("\n")[1]!;

    expect(metadataLine).not.toContain("\u2028");
    expect(metadataLine).not.toContain("\u2029");
    expect(metadataLine).toContain("\\u2028");
    expect(metadataLine).toContain("\\u2029");
    expect(JSON.parse(metadataLine.slice(EMBEDDED_METADATA_PREFIX.length))).toHaveProperty(
      "task_handlers.line\u2028separator.tasks",
      ["paragraph\u2029separator"],
    );
  });
});

function readEmbeddedMetadata(bundlePath: string): string {
  const bundle = readFileSync(bundlePath);
  const firstNewline = bundle.indexOf("\n");
  const header = parseHeader(bundle.subarray(0, firstNewline).toString("utf-8"));
  const start = Number.parseInt(header.metadata.start, 16);
  const end = Number.parseInt(header.metadata.end, 16);
  return bundle.subarray(start, end).toString("utf-8");
}

/** Collect what runPack writes to stderr; returns a reader for the text so far. */
function captureStderr(): () => string {
  const chunks: string[] = [];
  vi.spyOn(process.stderr, "write").mockImplementation((chunk: string | Uint8Array) => {
    chunks.push(typeof chunk === "string" ? chunk : Buffer.from(chunk).toString("utf-8"));
    return true;
  });
  return () => chunks.join("");
}

describe("runPack", () => {
  let outdir: string;

  afterEach(() => {
    vi.restoreAllMocks();
    if (outdir) rmSync(outdir, { recursive: true, force: true });
  });

  it("bundles the entry and embeds metadata from the bundle's bundle", async () => {
    outdir = mkdtempSync(path.join(tmpdir(), "ts-pack-"));
    const nested = path.join(outdir, "dist");
    await runPack([FIXTURE_ENTRY, "--outdir", nested]);

    const bundlePath = path.join(nested, "bundle.min.mjs");
    expect(existsSync(path.join(nested, "airflow-metadata.yaml"))).toBe(false);

    const [layoutLine, metadataLine] = readFileSync(bundlePath, "utf-8").split("\n");
    expect(layoutLine!.startsWith(EMBEDDED_LAYOUT_PREFIX)).toBe(true);
    expect(metadataLine!.startsWith(EMBEDDED_METADATA_PREFIX)).toBe(true);
    const metadata = JSON.parse(metadataLine!.slice(EMBEDDED_METADATA_PREFIX.length));
    expect(metadata).toEqual({
      airflow_bundle_metadata_version: "1.0",
      sdk: {
        language: "typescript",
        version: SDK_VERSION,
        supervisor_schema_version: SUPERVISOR_API_VERSION,
      },
      // The entry file is always embedded, so its path is recorded for fallback.
      entrypoint_path: expect.stringMatching(/entry\.ts$/),
      // The one native Dag declared in the entry file gets its source path
      // recorded. Task-handler-only Dags (`fixture_dag`) live in Python and are
      // absent here.
      dag_source_paths: {
        other_dag: expect.stringMatching(/entry\.ts$/),
      },
      task_handlers: {
        fixture_dag: { tasks: ["extract", "transform"] },
        other_dag: { tasks: ["solo"] },
      },
    });

    const dumped = execFileSync(process.execPath, [bundlePath, "--airflow-metadata"], {
      encoding: "utf-8",
    });
    expect(dumped.startsWith(AIRFLOW_METADATA_SENTINEL)).toBe(true);
    expect(
      JSON.parse(dumped.slice(AIRFLOW_METADATA_SENTINEL.length)).supervisor_schema_version,
    ).toBe(SUPERVISOR_API_VERSION);
  });

  it("embeds verifiable metadata and code regions", async () => {
    outdir = mkdtempSync(path.join(tmpdir(), "ts-pack-"));
    await runPack([FIXTURE_ENTRY, "--outdir", outdir]);

    const bundle = readFileSync(path.join(outdir, "bundle.min.mjs"));
    const firstNewline = bundle.indexOf("\n");
    const layoutLine = bundle.subarray(0, firstNewline).toString("utf-8");
    expect(layoutLine.startsWith(EMBEDDED_LAYOUT_PREFIX)).toBe(true);

    const layout = parseHeader(layoutLine);
    const offset = (value: string): number => Number.parseInt(value, 16);

    expect(layout).not.toHaveProperty("version");
    const code = bundle.subarray(offset(layout.code.start), offset(layout.code.end));
    expect(createHash("sha256").update(code).digest("hex")).toBe(layout.code.sha256);

    const metadataPayload = bundle.subarray(
      offset(layout.metadata.start),
      offset(layout.metadata.end),
    );
    expect(createHash("sha256").update(metadataPayload).digest("hex")).toBe(layout.metadata.sha256);
    expect(JSON.parse(metadataPayload.toString("utf-8"))).toHaveProperty(
      "task_handlers.fixture_dag",
    );

    // One source region per author-owned Dag file. The fixture declares one
    // native Dag (`other_dag`) in the entry, so exactly one region ships and
    // its path ends in `entry.ts`.
    expect(layout.sources).toHaveLength(1);
    const region = layout.sources[0]!;
    expect(region.path).toMatch(/entry\.ts$/);
    const source = bundle.subarray(offset(region.start), offset(region.end));
    expect(createHash("sha256").update(source).digest("hex")).toBe(region.sha256);
    // Stored escaped, because the fixture's own license header ends in a comment terminator.
    expect(source.toString("utf-8").replaceAll(/\*\\([\\/])/g, "*$1")).toBe(
      readFileSync(FIXTURE_ENTRY, "utf-8"),
    );
  });

  it("minifies the code region and keeps it runnable", async () => {
    outdir = mkdtempSync(path.join(tmpdir(), "ts-pack-"));
    await runPack([FIXTURE_ENTRY, "--outdir", outdir]);

    const bundlePath = path.join(outdir, "bundle.min.mjs");
    const bundle = readFileSync(bundlePath);
    const layout = parseHeader(bundle.subarray(0, bundle.indexOf("\n")).toString("utf-8"));
    const code = bundle
      .subarray(Number.parseInt(layout.code.start, 16), Number.parseInt(layout.code.end, 16))
      .toString("utf-8");

    // esbuild indents unminified output; minified output has no indented line.
    expect(code).not.toContain("\n  ");
    // Minification must not strip the dependencies' license banners.
    expect(code).toContain("/*!");
    // A digest over minified bytes only means something if those bytes still execute.
    const dumped = execFileSync(process.execPath, [bundlePath, "--airflow-metadata"], {
      encoding: "utf-8",
    });
    expect(
      JSON.parse(dumped.slice(AIRFLOW_METADATA_SENTINEL.length)).supervisor_schema_version,
    ).toBe(SUPERVISOR_API_VERSION);
  });

  it("writes the bundle to an explicit --outfile", async () => {
    outdir = mkdtempSync(path.join(tmpdir(), "ts-pack-"));
    const target = path.join(outdir, "nested", "sales.min.mjs");

    await runPack([FIXTURE_ENTRY, "--outfile", target]);

    expect(existsSync(target)).toBe(true);
    expect(existsSync(path.join(outdir, "nested", "bundle.min.mjs"))).toBe(false);
    // Staging is written beside the target and cleaned up there.
    expect(existsSync(path.join(outdir, "nested", "bundle.pack-staging.mjs"))).toBe(false);
    expect(readFileSync(target).subarray(0, EMBEDDED_LAYOUT_PREFIX.length).toString()).toBe(
      EMBEDDED_LAYOUT_PREFIX,
    );
    expect(JSON.parse(readEmbeddedMetadata(target))).toHaveProperty("task_handlers.fixture_dag");
  });

  it("prints only the manifest on stdout with --print-manifest, and still writes the bundle", async () => {
    outdir = mkdtempSync(path.join(tmpdir(), "ts-pack-"));
    const stdout: string[] = [];
    vi.spyOn(process.stdout, "write").mockImplementation((chunk: string | Uint8Array) => {
      stdout.push(typeof chunk === "string" ? chunk : Buffer.from(chunk).toString("utf-8"));
      return true;
    });
    const stderr = captureStderr();

    await runPack([FIXTURE_ENTRY, "--outdir", outdir, "--print-manifest"]);

    const bundlePath = path.join(outdir, "bundle.min.mjs");
    expect(JSON.parse(stdout.join(""))).toEqual({
      supervisor_schema_version: SUPERVISOR_API_VERSION,
      dag_source_paths: {
        other_dag: expect.stringMatching(/entry\.ts$/),
      },
      task_handlers: {
        fixture_dag: { tasks: ["extract", "transform"] },
        other_dag: { tasks: ["solo"] },
      },
    });
    expect(stderr()).toContain(`Wrote ${bundlePath}`);
    expect(existsSync(bundlePath)).toBe(true);
  });

  it("keeps a shebang entry runnable and reads the manifest past import-time logging", async () => {
    outdir = mkdtempSync(path.join(tmpdir(), "ts-pack-"));
    await runPack([NOISY_ENTRY, "--outdir", outdir]);

    const bundlePath = path.join(outdir, "bundle.min.mjs");
    const bundle = readFileSync(bundlePath, "utf-8");
    expect(bundle.startsWith(EMBEDDED_LAYOUT_PREFIX)).toBe(true);
    // The entrypoint is embedded as written and opens with a shebang, so check only the code region.
    const codeRegion = readFileSync(bundlePath).subarray(
      Number.parseInt(parseHeader(bundle.split("\n")[0]!).code.start, 16),
    );
    expect(codeRegion.toString("utf-8")).not.toContain("#!/usr/bin/env node");
    expect(existsSync(path.join(outdir, "bundle.pack-staging.mjs"))).toBe(false);

    const metadataLine = bundle.split("\n")[1]!;
    const metadata = JSON.parse(metadataLine.slice(EMBEDDED_METADATA_PREFIX.length));
    expect(metadata).toHaveProperty("task_handlers.noisy_dag");

    execFileSync(process.execPath, [bundlePath, "--airflow-metadata"], { encoding: "utf-8" });
  });

  it("maps a stack trace from the bundle back to the author's files", async () => {
    outdir = mkdtempSync(path.join(tmpdir(), "ts-pack-"));
    const entry = path.join(outdir, "entry.ts");
    const failing = path.join(outdir, "failing.ts");
    writeFileSync(
      entry,
      [
        // Dropped from the code region, which moves every line the map points at.
        "#!/usr/bin/env node",
        `import { Bundle, Dag } from ${JSON.stringify(SDK_INDEX)};`,
        'import { failWhenAsked } from "./failing.js";',
        "failWhenAsked();",
        'const dag = new Dag("mapped_dag");',
        'dag.task("solo", async () => undefined);',
        // Line breaks V8 counts besides "\n", embedded above the code with the rest of this file.
        "/* \r \u2028 \u2029 \r\n */",
        "await new Bundle(dag).serve();",
      ].join("\n"),
    );
    writeFileSync(
      failing,
      [
        "export function failWhenAsked(): void {",
        "  if (process.env.AIRFLOW_TS_PACK_TEST_FAIL) {",
        '    throw new Error("asked to fail");',
        "  }",
        "}",
      ].join("\n"),
    );
    await runPack([entry, "--outdir", path.join(outdir, "dist")]);
    // Deployed somewhere else than where it was packed, as in a Dags folder.
    const deployed = path.join(outdir, "dags", "deeper", "bundle.min.mjs");
    mkdirSync(path.dirname(deployed), { recursive: true });
    copyFileSync(path.join(outdir, "dist", "bundle.min.mjs"), deployed);

    const result = spawnSync(process.execPath, ["--enable-source-maps", deployed], {
      encoding: "utf-8",
      env: { ...process.env, AIRFLOW_TS_PACK_TEST_FAIL: "1" },
    });

    const projectPath = (file: string) =>
      path.relative(process.cwd(), realpathSync(file)).split(path.sep).join("/");
    expect(result.stderr).toContain(`ts-project:${projectPath(failing)}:3:`);
    expect(result.stderr).toContain(`ts-project:${projectPath(entry)}:4:`);
    expect(existsSync(path.join(outdir, "dist", "bundle.pack-staging.mjs.map"))).toBe(false);
  });

  it("leaves no bundle behind when the metadata exceeds the embedded size limit", async () => {
    outdir = mkdtempSync(path.join(tmpdir(), "ts-pack-"));
    const entry = path.join(outdir, "huge-entry.ts");
    writeFileSync(
      entry,
      [
        `import { Bundle, Dag } from ${JSON.stringify(SDK_INDEX)};`,
        'const bigDag = new Dag("big_dag");',
        'for (let i = 0; i < 5000; i += 1) bigDag.task(String(i).padStart(240, "t"), async () => undefined);',
        "await new Bundle(bigDag).serve();",
      ].join("\n"),
    );

    await expect(runPack([entry, "--outdir", outdir])).rejects.toThrow(
      "over the 1048576 byte limit",
    );
    expect(existsSync(path.join(outdir, "bundle.min.mjs"))).toBe(false);
    expect(existsSync(path.join(outdir, "bundle.pack-staging.mjs"))).toBe(false);
  });

  it("leaves no bundle behind when the entry serves nothing", async () => {
    outdir = mkdtempSync(path.join(tmpdir(), "ts-pack-"));

    await expect(runPack([EMPTY_ENTRY, "--outdir", outdir])).rejects.toThrow(
      "served nothing; register Dags or task handlers",
    );
    expect(existsSync(path.join(outdir, "bundle.min.mjs"))).toBe(false);
    expect(existsSync(path.join(outdir, "bundle.pack-staging.mjs"))).toBe(false);
  });

  it.each([
    {
      label: "Dag",
      dagId: "bad id!",
      taskId: "valid_task",
      expected:
        'warning: dag id "bad id!" must be made of alphanumeric characters, dashes, dots, and underscores; the Airflow server will reject it\n',
    },
    {
      label: "task",
      dagId: "valid_dag",
      taskId: "bad id!",
      expected:
        'warning: task id "bad id!" in dag "valid_dag" must be made of alphanumeric characters, dashes, dots, and underscores; the Airflow server will reject it\n',
    },
  ])("warns on a suspicious $label ID but still packs", async ({ dagId, taskId, expected }) => {
    outdir = mkdtempSync(path.join(tmpdir(), "ts-pack-"));
    const entry = path.join(outdir, "suspicious-id-entry.ts");
    writeFileSync(
      entry,
      [
        `import { Bundle, Dag } from ${JSON.stringify(SDK_INDEX)};`,
        `const suspiciousDag = new Dag(${JSON.stringify(dagId)});`,
        `suspiciousDag.task(${JSON.stringify(taskId)}, async () => undefined);`,
        "await new Bundle(suspiciousDag).serve();",
      ].join("\n"),
    );
    const stderr = captureStderr();

    await runPack([entry, "--outdir", outdir]);

    expect(stderr()).toContain(expected);
    expect(existsSync(path.join(outdir, "bundle.min.mjs"))).toBe(true);
  });

  it("reports the last error from a failed bundle", async () => {
    outdir = mkdtempSync(path.join(tmpdir(), "ts-pack-"));
    const entry = path.join(outdir, "multiple-errors-entry.ts");
    writeFileSync(
      entry,
      ['console.error("Error: earlier failure");', 'throw new Error("final failure");'].join("\n"),
    );

    await expect(runPack([entry, "--outdir", outdir])).rejects.toHaveProperty(
      "message",
      "Error: final failure",
    );
    expect(existsSync(path.join(outdir, "bundle.min.mjs"))).toBe(false);
    expect(existsSync(path.join(outdir, "bundle.pack-staging.mjs"))).toBe(false);
  });

  it("reports the error from a bundle that fails on a minified line over 64 KiB", async () => {
    outdir = mkdtempSync(path.join(tmpdir(), "ts-pack-"));
    const entry = path.join(outdir, "long-line-entry.ts");
    writeFileSync(
      entry,
      [
        `(globalThis as Record<string, unknown>).padding = ${JSON.stringify("x".repeat(70_000))};`,
        'throw new Error("final failure");',
      ].join("\n"),
    );
    const stderr = captureStderr();

    await expect(runPack([entry, "--outdir", outdir])).rejects.toHaveProperty(
      "message",
      "Error: final failure",
    );
    expect(stderr()).toBe("");
  });

  it("passes on what a working bundle writes to stderr", async () => {
    outdir = mkdtempSync(path.join(tmpdir(), "ts-pack-"));
    const entry = path.join(outdir, "warning-entry.ts");
    writeFileSync(
      entry,
      [
        `import { Bundle, Dag } from ${JSON.stringify(SDK_INDEX)};`,
        'console.warn("heads up");',
        'const warningDag = new Dag("warning_dag");',
        'warningDag.task("solo", async () => undefined);',
        "await new Bundle(warningDag).serve();",
      ].join("\n"),
    );
    const stderr = captureStderr();

    await runPack([entry, "--outdir", outdir]);

    expect(stderr()).toBe("heads up\n");
    expect(existsSync(path.join(outdir, "bundle.min.mjs"))).toBe(true);
  });

  it("passes on only the last MiB of a working bundle's stderr", async () => {
    outdir = mkdtempSync(path.join(tmpdir(), "ts-pack-"));
    const entry = path.join(outdir, "noisy-entry.ts");
    writeFileSync(
      entry,
      [
        `import { Bundle, Dag } from ${JSON.stringify(SDK_INDEX)};`,
        'process.stderr.write("x".repeat(1_100_000) + "\\nlast warning\\n");',
        'const noisyDag = new Dag("noisy_dag");',
        'noisyDag.task("solo", async () => undefined);',
        "await new Bundle(noisyDag).serve();",
      ].join("\n"),
    );
    const stderr = captureStderr();

    await runPack([entry, "--outdir", outdir]);

    const omitted = 1_100_000 + "\nlast warning\n".length - 1024 * 1024;
    expect(stderr()).toMatch(
      new RegExp(
        `^\\[first ${omitted} bytes of the bundle's stderr omitted\\]\\nx+\\nlast warning\\n$`,
      ),
    );
    expect(stderr().length).toBeLessThan(1024 * 1024 + 100);
  });

  it("reports the end of stderr from a bundle that fails without an error line", async () => {
    outdir = mkdtempSync(path.join(tmpdir(), "ts-pack-"));
    const entry = path.join(outdir, "exit-entry.ts");
    writeFileSync(
      entry,
      'process.stderr.write("x".repeat(5000) + "\\nlast words\\n");\nprocess.exit(1);',
    );

    await expect(runPack([entry, "--outdir", outdir])).rejects.toThrow(
      /^Running the bundle with --airflow-metadata failed: [^]*\nx{1,1999}\nlast words$/,
    );
  });

  // A bundle can print the sentinel itself, so nothing on that line is trusted.
  it.each([
    [
      '{ supervisor_schema_version: "1", task_handlers: { broken_dag: {} }, dag_source_paths: {} }',
      "malformed entry",
    ],
    [
      '{ supervisor_schema_version: "1", task_handlers: { broken_dag: { tasks: ["ok", 7] } }, dag_source_paths: {} }',
      "malformed entry",
    ],
    [
      '{ supervisor_schema_version: "1", task_handlers: { broken_dag: { tasks: [""] } }, dag_source_paths: {} }',
      "malformed entry",
    ],
    [
      '{ supervisor_schema_version: "1", task_handlers: [{ tasks: ["a"] }], dag_source_paths: {} }',
      "incomplete",
    ],
    // Missing dag_source_paths entirely.
    ['{ supervisor_schema_version: "1", task_handlers: { d: { tasks: ["a"] } } }', "incomplete"],
    // dag_source_paths is not an object — an array passes typeof but should not.
    [
      '{ supervisor_schema_version: "1", task_handlers: { d: { tasks: ["a"] } }, dag_source_paths: [] }',
      "incomplete",
    ],
    // A source path that is empty leaves nothing to read.
    [
      '{ supervisor_schema_version: "1", task_handlers: { d: { tasks: ["a"] } }, dag_source_paths: { d: "" } }',
      "incomplete",
    ],
    // Was read off before the document itself was checked, so it surfaced as a
    // raw TypeError.
    ["null", "incomplete"],
    // Truthy, but not the non-empty string the schema requires.
    [
      '{ supervisor_schema_version: true, task_handlers: { d: { tasks: ["a"] } }, dag_source_paths: {} }',
      "incomplete",
    ],
    [
      '{ supervisor_schema_version: 20260616, task_handlers: { d: { tasks: ["a"] } }, dag_source_paths: {} }',
      "incomplete",
    ],
  ])("rejects the metadata line %s", async (manifest, message) => {
    outdir = mkdtempSync(path.join(tmpdir(), "ts-pack-"));
    const entry = path.join(outdir, "malformed-entry.ts");
    writeFileSync(
      entry,
      `console.log(${JSON.stringify(AIRFLOW_METADATA_SENTINEL)} + JSON.stringify(${manifest}));`,
    );

    await expect(runPack([entry, "--outdir", outdir])).rejects.toThrow(message);
    expect(existsSync(path.join(outdir, "bundle.min.mjs"))).toBe(false);
    expect(existsSync(path.join(outdir, "bundle.pack-staging.mjs"))).toBe(false);
  });

  it("warns but still packs a registered Dag with no tasks, as airflow-go-pack does", async () => {
    outdir = mkdtempSync(path.join(tmpdir(), "ts-pack-"));
    const entry = path.join(outdir, "mixed-entry.ts");
    writeFileSync(
      entry,
      [
        `import { Bundle, Dag } from ${JSON.stringify(SDK_INDEX)};`,
        'const salesDag = new Dag("sales_dag");',
        'salesDag.task("extract", async () => undefined);',
        'await new Bundle(salesDag, new Dag("empty_dag")).serve();',
      ].join("\n"),
    );
    const stderr = captureStderr();

    await runPack([entry, "--outdir", outdir]);

    expect(stderr()).toContain('warning: dag "empty_dag" has no tasks\n');
    expect(JSON.parse(readEmbeddedMetadata(path.join(outdir, "bundle.min.mjs")))).toHaveProperty(
      "task_handlers.empty_dag.tasks",
      [],
    );
  });

  it("takes an omitted task id from the handler name, through minification", async () => {
    outdir = mkdtempSync(path.join(tmpdir(), "ts-pack-"));
    const entry = path.join(outdir, "named-entry.ts");
    writeFileSync(
      entry,
      [
        `import { Bundle, Dag } from ${JSON.stringify(SDK_INDEX)};`,
        'const salesDag = new Dag("sales_dag");',
        "salesDag.task(async function extractRows() {});",
        "async function loadRows() {}",
        "salesDag.task(loadRows, undefined, { retries: 2 });",
        "await new Bundle(salesDag).serve();",
      ].join("\n"),
    );
    const stderr = captureStderr();

    await runPack([entry, "--outdir", outdir]);

    // Read back off the packed artifact, so this asserts what minification
    // left behind rather than what the source said.
    expect(JSON.parse(readEmbeddedMetadata(path.join(outdir, "bundle.min.mjs")))).toHaveProperty(
      "task_handlers.sales_dag.tasks",
      ["extractRows", "loadRows"],
    );
    expect(stderr()).toBe("");
  });

  it("fails the pack when a handler is anonymous and names no task", async () => {
    outdir = mkdtempSync(path.join(tmpdir(), "ts-pack-"));
    const entry = path.join(outdir, "anonymous-entry.ts");
    writeFileSync(
      entry,
      [
        `import { Bundle, Dag } from ${JSON.stringify(SDK_INDEX)};`,
        'const salesDag = new Dag("sales_dag");',
        "salesDag.task(async () => undefined);",
        "await new Bundle(salesDag).serve();",
      ].join("\n"),
    );

    await expect(runPack([entry, "--outdir", outdir])).rejects.toThrow(
      /has no id: its handler has no name/,
    );
  });

  it("takes a computed task id as the id it evaluates to", async () => {
    outdir = mkdtempSync(path.join(tmpdir(), "ts-pack-"));
    const entry = path.join(outdir, "computed-entry.ts");
    writeFileSync(
      entry,
      [
        `import { Bundle, Dag } from ${JSON.stringify(SDK_INDEX)};`,
        'const salesDag = new Dag("sales_dag");',
        'const region = "north";',
        "salesDag.task(`extract_${region}`, async () => undefined);",
        'salesDag.task("load_".concat(region), async () => undefined);',
        "await new Bundle(salesDag).serve();",
      ].join("\n"),
    );

    await runPack([entry, "--outdir", outdir]);

    expect(JSON.parse(readEmbeddedMetadata(path.join(outdir, "bundle.min.mjs")))).toHaveProperty(
      "task_handlers.sales_dag.tasks",
      ["extract_north", "load_north"],
    );
  });

  it("packs a CommonJS dependency that requires a Node built-in", async () => {
    outdir = mkdtempSync(path.join(tmpdir(), "ts-pack-"));
    const dependencyDir = path.join(outdir, "node_modules", "cjs-dependency");
    mkdirSync(dependencyDir, { recursive: true });
    writeFileSync(
      path.join(dependencyDir, "package.json"),
      JSON.stringify({ name: "cjs-dependency", main: "index.js" }),
    );
    writeFileSync(
      path.join(dependencyDir, "index.js"),
      'require("process");\nexports.dagId = "cjs_dag";\n',
    );
    const entry = path.join(outdir, "cjs-entry.ts");
    writeFileSync(
      entry,
      [
        `import { Bundle, Dag } from ${JSON.stringify(SDK_INDEX)};`,
        'import { dagId } from "cjs-dependency";',
        "const dag = new Dag(dagId);",
        'dag.task("extract", async () => undefined);',
        "await new Bundle(dag).serve();",
      ].join("\n"),
    );

    await runPack([entry, "--outdir", outdir]);

    expect(JSON.parse(readEmbeddedMetadata(path.join(outdir, "bundle.min.mjs")))).toHaveProperty(
      "dag_source_paths.cjs_dag",
    );
  });

  it("packs only the Dags the served bundle holds", async () => {
    outdir = mkdtempSync(path.join(tmpdir(), "ts-pack-"));
    const entry = path.join(outdir, "forgotten-entry.ts");
    writeFileSync(
      entry,
      [
        `import { Bundle, Dag } from ${JSON.stringify(SDK_INDEX)};`,
        'const salesDag = new Dag("sales_dag");',
        'salesDag.task("extract", async () => undefined);',
        'const billingDag = new Dag("billing_dag");',
        'billingDag.task("charge", async () => undefined);',
        "await new Bundle(salesDag).serve();",
      ].join("\n"),
    );

    await runPack([entry, "--outdir", outdir]);

    const metadata = JSON.parse(readEmbeddedMetadata(path.join(outdir, "bundle.min.mjs")));
    expect(metadata).toHaveProperty("task_handlers.sales_dag");
    expect(metadata).not.toHaveProperty("task_handlers.billing_dag");
  });

  it("embeds the entrypoint source for a mixed-language bundle with no native Dag", async () => {
    outdir = mkdtempSync(path.join(tmpdir(), "ts-pack-"));
    const entry = path.join(outdir, "mixed-lang-entry.ts");
    writeFileSync(
      entry,
      [
        `import { Bundle, TaskHandler } from ${JSON.stringify(SDK_INDEX)};`,
        "const bundle = new Bundle();",
        'bundle.register(new TaskHandler("py_dag", "build", async () => undefined));',
        "await bundle.serve();",
      ].join("\n"),
    );

    await runPack([entry, "--outdir", outdir]);

    const bundlePath = path.join(outdir, "bundle.min.mjs");
    const bundle = readFileSync(bundlePath);
    const layout = parseHeader(bundle.subarray(0, bundle.indexOf("\n")).toString("utf-8"));
    const metadata = JSON.parse(readEmbeddedMetadata(bundlePath));

    // No native Dag, so nothing is attributed a file, but the entrypoint is still embedded.
    expect(metadata.dag_source_paths).toEqual({});
    const entrypointPath = metadata.entrypoint_path as string;
    expect(entrypointPath).toMatch(/mixed-lang-entry\.ts$/);
    expect(layout.sources.map((region) => region.path)).toEqual([entrypointPath]);
    const region = layout.sources[0]!;
    const content = bundle
      .subarray(Number.parseInt(region.start, 16), Number.parseInt(region.end, 16))
      .toString("utf-8");
    expect(content).toContain("new TaskHandler");
  });

  it("embeds one source region per Dag file when Dags are spread across imports", async () => {
    outdir = mkdtempSync(path.join(tmpdir(), "ts-pack-"));
    const dagsDir = path.join(outdir, "src", "dags");
    const entry = path.join(outdir, "src", "main.ts");
    const reports = path.join(dagsDir, "reports.ts");
    mkdirSync(dagsDir, { recursive: true });
    // Layout: `src/main.ts` declares one Dag inline, `src/dags/reports.ts`
    // declares the other. Under the old encoder shape, only the entry file
    // survived in the source region; here both should. Paths use the pack
    // step's cwd (this test's cwd) rather than chdir, so parallel tests do
    // not race on process.cwd().
    writeFileSync(
      entry,
      [
        `import { Bundle, Dag } from ${JSON.stringify(SDK_INDEX)};`,
        'import { reportsDag } from "./dags/reports.js";',
        "",
        'const ordersDag = new Dag("orders_dag");',
        'ordersDag.task("record_order", async () => undefined);',
        "",
        "await new Bundle(ordersDag, reportsDag).serve();",
      ].join("\n"),
    );
    writeFileSync(
      reports,
      [
        `import { Dag } from ${JSON.stringify(SDK_INDEX)};`,
        "",
        'export const reportsDag = new Dag("reports_dag");',
        'reportsDag.task("generate", async () => undefined);',
      ].join("\n"),
    );

    await runPack([entry, "--outdir", path.join(outdir, "dist")]);

    const bundlePath = path.join(outdir, "dist", "bundle.min.mjs");
    const bundle = readFileSync(bundlePath);
    const layout = parseHeader(bundle.subarray(0, bundle.indexOf("\n")).toString("utf-8"));

    // Paths in the header come out relative to the pack step's cwd. Assert on
    // the segments the layout imposes rather than a full path prefix so the
    // test does not depend on where vitest runs.
    const paths = layout.sources.map((region) => region.path);
    expect(paths).toHaveLength(2);
    const mainPath = paths.find((p) => p.endsWith("src/main.ts"))!;
    const reportsPath = paths.find((p) => p.endsWith("src/dags/reports.ts"))!;
    expect(mainPath).toBeDefined();
    expect(reportsPath).toBeDefined();

    // Metadata carries the dag-to-source map, so the reader can pick the
    // right source per Dag without guessing.
    const metadata = JSON.parse(readEmbeddedMetadata(bundlePath));
    expect(metadata.dag_source_paths).toEqual({
      orders_dag: mainPath,
      reports_dag: reportsPath,
    });

    // Each region carries the file's original text — a reader with just the
    // bundle can present a Code tab per Dag.
    for (const region of layout.sources) {
      const start = Number.parseInt(region.start, 16);
      const end = Number.parseInt(region.end, 16);
      const content = bundle.subarray(start, end).toString("utf-8");
      if (region.path === mainPath) {
        expect(content).toContain('new Dag("orders_dag")');
      } else {
        expect(content).toContain('new Dag("reports_dag")');
      }
    }
  });
});

describe("airflow-ts-pack", () => {
  let cliDir: string;

  afterEach(() => {
    if (cliDir) rmSync(cliDir, { recursive: true, force: true });
  });

  // On macOS a piped stderr is written asynchronously, so exiting straight away dropped the
  // error printed after a bundle's long warnings. Under tsx the drop does not happen, so run
  // the CLI bundled, with plain node.
  it("keeps the error after a bundle's long warnings when stderr is a pipe", async () => {
    cliDir = mkdtempSync(path.join(TS_SDK_DIR, ".cli-test-"));
    const cli = path.join(cliDir, "main.mjs");
    await build({
      entryPoints: [CLI_MAIN],
      outfile: cli,
      bundle: true,
      platform: "node",
      format: "esm",
      packages: "external",
      logLevel: "silent",
    });
    const entry = path.join(cliDir, "warns-without-serving.ts");
    writeFileSync(entry, 'console.warn("w".repeat(500_000));');

    const result = spawnSync(process.execPath, [cli, entry, "--outdir", cliDir], {
      cwd: TS_SDK_DIR,
      encoding: "utf-8",
      stdio: ["ignore", "pipe", "pipe"],
    });

    expect(result.status).toBe(1);
    expect(result.stderr).toContain("w".repeat(500_000));
    expect(result.stderr.trimEnd()).toMatch(/^Bundle produced no --airflow-metadata output$/m);
  });
});
