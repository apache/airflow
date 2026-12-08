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
/* eslint-disable @typescript-eslint/no-unsafe-enum-comparison -- AST node types are compared as strings so the plugin does not need `@typescript-eslint/utils` at runtime, which oxlint JS plugins cannot rely on. */

/**
 * @import { TSESLint, TSESTree } from "@typescript-eslint/utils";
 */
import path from "node:path";

const FLO_DIR = `${path.sep}libs${path.sep}flo${path.sep}`;
const APP_ALIASES = ["src", "openapi", "tests"];
const CHAKRA = "@chakra-ui/react";

/** @param {string} file */
const isInFlo = (file) => path.normalize(file).includes(FLO_DIR);

/**
 * Where a relative import lands, or undefined for a bare or aliased one.
 *
 * @param {string} file
 * @param {string} source
 */
const resolveRelative = (file, source) =>
  source.startsWith(".") ? path.resolve(path.dirname(file), source) : undefined;

/**
 * Keep Flo and the app apart. Flo is the UI's component layer: app code imports it only through the
 * `flo` alias, Flo never reaches into the app, and a component Flo owns is imported from `flo`, never
 * straight from Chakra.
 *
 * Options: `owned`, the Chakra exports Flo owns (each name also covers its `Props` type), and
 * `namespaceImportAllowedIn`, files allowed `import * as X from "@chakra-ui/react"` while Flo owns
 * components (the plugin registry hands all of Chakra to plugins).
 *
 * @type {TSESLint.RuleModule<"appImport" | "deepImport" | "namespaceImport" | "ownedByFlo", [{ namespaceImportAllowedIn?: Array<string>; owned?: Array<string> }]>}
 */
export const floBoundary = {
  create: (context) => {
    const file = context.filename;
    const inFlo = isInFlo(file);
    /** @type {ReadonlyArray<{ namespaceImportAllowedIn?: Array<string>; owned?: Array<string> } | undefined>} */
    const optionList = context.options;
    const [options] = optionList;
    const owned = new Set(options?.owned ?? []);
    const namespaceAllowed = (options?.namespaceImportAllowedIn ?? []).some((allowed) =>
      path.normalize(file).endsWith(path.normalize(allowed)),
    );

    /** @param {string} name */
    const isOwned = (name) => owned.has(name) || (name.endsWith("Props") && owned.has(name.slice(0, -5)));

    /**
     * @param {TSESTree.Node} node
     * @param {string} source
     * @param {Array<TSESTree.ImportClause | TSESTree.ExportSpecifier>} specifiers
     */
    const check = (node, source, specifiers) => {
      const target = resolveRelative(file, source);

      if (inFlo) {
        const aliased = APP_ALIASES.some((alias) => source === alias || source.startsWith(`${alias}/`));

        if (aliased || (target !== undefined && !isInFlo(`${target}${path.sep}`))) {
          context.report({ data: { source }, messageId: "appImport", node });
        }

        return;
      }

      if (source.startsWith("flo/") || (target !== undefined && isInFlo(`${target}${path.sep}`))) {
        context.report({ data: { source }, messageId: "deepImport", node });

        return;
      }

      if (source !== CHAKRA || owned.size === 0) {
        return;
      }

      for (const specifier of specifiers) {
        if (specifier.type === "ImportNamespaceSpecifier") {
          if (!namespaceAllowed) {
            context.report({ messageId: "namespaceImport", node });
          }
        } else if (specifier.type === "ImportSpecifier" || specifier.type === "ExportSpecifier") {
          const imported = specifier.type === "ImportSpecifier" ? specifier.imported : specifier.local;
          const name = imported.type === "Identifier" ? imported.name : String(imported.value);

          // Reported on the whole import, so one override comment above it covers the names it brings in.
          if (isOwned(name)) {
            context.report({ data: { name }, messageId: "ownedByFlo", node });
          }
        }
      }
    };

    return {
      /** @param {TSESTree.ExportAllDeclaration} node */
      ExportAllDeclaration(node) {
        check(node, node.source.value, []);
      },
      /** @param {TSESTree.ExportNamedDeclaration} node */
      ExportNamedDeclaration(node) {
        if (node.source) {
          check(node, node.source.value, node.specifiers);
        }
      },
      /** @param {TSESTree.ImportDeclaration} node */
      ImportDeclaration(node) {
        check(node, node.source.value, node.specifiers);
      },
    };
  },
  defaultOptions: [{}],
  meta: {
    docs: {
      description: "Keep Flo and the app apart, and import Flo's components from `flo`",
    },
    messages: {
      appImport: "Flo can't import app code (`{{ source }}`). Move what it needs into Flo.",
      deepImport: "Import Flo through `flo`, not `{{ source }}`. Add what you need to Flo's barrel.",
      namespaceImport:
        "A namespace import of Chakra includes components Flo owns. Import what you need by name, and Flo's components from `flo`.",
      ownedByFlo: "Flo owns `{{ name }}`. Import it from `flo`, not from Chakra.",
    },
    schema: [
      {
        additionalProperties: false,
        properties: {
          namespaceImportAllowedIn: { items: { type: "string" }, type: "array" },
          owned: { items: { type: "string" }, type: "array" },
        },
        type: "object",
      },
    ],
    type: "problem",
  },
};
