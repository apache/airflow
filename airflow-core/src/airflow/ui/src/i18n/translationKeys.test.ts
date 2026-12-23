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
import i18next from "i18next";
import { describe, expect, it } from "vitest";

const sourceFiles: Record<string, string> = import.meta.glob("../**/*.{ts,tsx}", {
  eager: true,
  import: "default",
  query: "?raw",
});

const englishNamespaces: Record<string, object> = import.meta.glob("../../public/i18n/locales/en/*.json", {
  eager: true,
  import: "default",
});

const NAMESPACE_FILE = /\/(?<namespace>[^/]+)\.json$/u;
const USE_TRANSLATION = /useTranslation\((?<args>[^)]*)\)/gu;
const QUOTED_NAME = /"(?<name>[^"]+)"/gu;
// Only a key passed as a plain string literal; keys built from template literals or variables
// cannot be checked statically.
const LITERAL_KEY = /\btranslate\(\s*"(?<key>[^"]+)"/gu;
const SOURCE_PREFIX = /^\.\.\//u;

const resources = Object.fromEntries(
  Object.entries(englishNamespaces).map(([file, content]) => [
    NAMESPACE_FILE.exec(file)?.groups?.namespace ?? file,
    content,
  ]),
);

const i18n = i18next.createInstance();

await i18n.init({ defaultNS: "common", lng: "en", ns: Object.keys(resources), resources: { en: resources } });

// A file's `translate` only looks in the namespaces passed to its own `useTranslation`. Helpers
// that receive `translate` from a caller have no `useTranslation`, so their namespace is unknown
// here and they are skipped.
const findNamespaces = (source: string): Array<string> =>
  [...source.matchAll(USE_TRANSLATION)].flatMap((match) => {
    const names = [...(match.groups?.args ?? "").matchAll(QUOTED_NAME)].map(
      (name) => name.groups?.name ?? "",
    );

    return names.length === 0 ? ["common"] : names;
  });

const keyExists = (key: string, namespaces: Array<string>) =>
  [key, `${key}_one`, `${key}_other`].some((candidate) => i18n.exists(candidate, { ns: namespaces }));

const findMissingKeys = (file: string, source: string): Array<string> => {
  const namespaces = findNamespaces(source);

  if (namespaces.length === 0) {
    return [];
  }

  return [...source.matchAll(LITERAL_KEY)]
    .map((match) => match.groups?.key ?? "")
    .filter((key) => !keyExists(key, namespaces))
    .map((key) => `${file.replace(SOURCE_PREFIX, "")}: ${key}`);
};

describe("translation keys", () => {
  it("only uses literal keys that exist in the English locale", () => {
    const missing = Object.entries(sourceFiles)
      .filter(([file]) => !file.includes(".test."))
      .flatMap(([file, source]) => findMissingKeys(file, source));

    expect(missing).toEqual([]);
  });
});
