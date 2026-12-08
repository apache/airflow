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
import { readFileSync } from "node:fs";
import path from "node:path";

const FLO_DIR = `${path.sep}libs${path.sep}flo${path.sep}`;

// A color written out: hex, or a CSS color function.
const COLOR =
  /(?<![\w&])#(?:[\da-f]{8}|[\da-f]{6}|[\da-f]{3,4})(?![\w-])|\b(?:rgba?|hsla?|oklch|oklab|hwb|lab|lch)\([^)]*\)/giu;
// A length with a unit, the way a raw spacing, radius or font size is written.
const LENGTH = /^-?(?:\d+\.?\d*|\.\d+)(?:px|rem|em)$/u;
// Spacing values a number may take and stay on Chakra's spacing scale.
const SPACING_SCALE = new Set([
  0, 0.5, 1, 1.5, 2, 2.5, 3, 3.5, 4, 4.5, 5, 6, 7, 8, 9, 10, 11, 12, 14, 16, 20, 24, 28, 32, 36, 40, 44, 48,
  52, 56, 60, 64, 72, 80, 96,
]);
// Attributes whose strings are never colors, even when they look like one (`href="#add"`).
const NOT_STYLE = new Set(["href", "id", "key", "to"]);

/** @param {string} name */
const kindOf = (name) => {
  if (
    /^(?:m|p)[blrtxyse]?$|^(?:margin|padding)(?:Block|Inline|Top|Right|Bottom|Left|X|Y)?(?:Start|End)?$|^(?:gap|rowGap|columnGap)$/u.test(
      name,
    )
  ) {
    return "spacing";
  }
  if (/^rounded|Radius$/u.test(name)) {
    return "radius";
  }
  if (name === "fontSize") {
    return "fontSize";
  }

  return undefined;
};

/**
 * The raw values in one written value: colors anywhere, and lengths or off-scale numbers under a
 * spacing, radius or font size prop.
 *
 * @param {string | number} value
 * @param {string | undefined} kind
 */
const rawIn = (value, kind) => {
  if (typeof value === "number") {
    if (kind === "fontSize" || kind === "radius") {
      return value === 0 ? [] : [String(value)];
    }

    return kind === "spacing" && !SPACING_SCALE.has(Math.abs(value)) ? [String(value)] : [];
  }

  const colors = [...value.matchAll(COLOR)].map((match) => match[0].toLowerCase());

  if (kind === undefined) {
    return colors;
  }

  return [...colors, ...value.split(/\s+/u).filter((part) => LENGTH.test(part))];
};

/**
 * Raw style values belong in Flo's tokens. Outside Flo, a color, spacing, radius or font size written
 * as a raw value fails, unless the exemption list holds it for that file. The list records the raw
 * values the UI held when the rule was added, and shrinks as they move onto tokens.
 *
 * Options: `exemptions`, a map of file (relative to `root`, the working directory by default) to the raw
 * values it may hold and how many times; or `exemptionsFile`, a JSON file holding that map.
 *
 * @type {TSESLint.RuleModule<"rawValue", [{ exemptions?: Record<string, Record<string, number>>; exemptionsFile?: string; root?: string }]>}
 */
export const noRawStyleValues = {
  create: (context) => {
    const file = context.filename;

    if (path.normalize(file).includes(FLO_DIR)) {
      return {};
    }

    /** @typedef {Record<string, Record<string, number>>} Exemptions */
    /** @type {ReadonlyArray<{ exemptions?: Exemptions; exemptionsFile?: string; root?: string } | undefined>} */
    const optionList = context.options;
    const [options] = optionList;
    const cwd = options?.root ?? context.cwd;
    /** @type {Exemptions} */
    const exemptions =
      options?.exemptions ??
      (options?.exemptionsFile === undefined
        ? {}
        : /** @type {Exemptions} */ (
            JSON.parse(readFileSync(path.resolve(cwd, options.exemptionsFile), "utf8"))
          ));
    /** @type {Record<string, number>} */
    const allowed = { ...exemptions[path.relative(cwd, file).split(path.sep).join("/")] };

    /**
     * @param {TSESTree.Node} node
     * @param {string | number} value
     * @param {string | undefined} kind
     */
    const check = (node, value, kind) => {
      for (const raw of rawIn(value, kind)) {
        if ((allowed[raw] ?? 0) > 0) {
          allowed[raw] -= 1;
        } else {
          context.report({ data: { value: raw }, messageId: "rawValue", node });
        }
      }
    };

    /**
     * The string or number an expression writes out, if it is a literal.
     *
     * @param {TSESTree.Node | null | undefined} node
     */
    const literalOf = (node) => {
      if (!node) {
        return undefined;
      }
      if (node.type === "Literal" && (typeof node.value === "string" || typeof node.value === "number")) {
        return node.value;
      }
      if (node.type === "TemplateLiteral") {
        return node.quasis.map((quasi) => quasi.value.cooked ?? "").join(" ");
      }
      if (node.type === "JSXExpressionContainer") {
        return literalOf(node.expression);
      }
      if (node.type === "UnaryExpression" && node.operator === "-" && node.argument.type === "Literal") {
        return typeof node.argument.value === "number" ? -node.argument.value : undefined;
      }

      return undefined;
    };

    /** @type {WeakSet<TSESTree.Node>} */
    const seen = new WeakSet();

    return {
      /** @param {TSESTree.JSXAttribute} node */
      JSXAttribute(node) {
        const name = node.name.type === "JSXIdentifier" ? node.name.name : node.name.name.name;
        const value = node.value?.type === "JSXExpressionContainer" ? node.value.expression : node.value;

        if (NOT_STYLE.has(name) || !value) {
          if (value) {
            seen.add(value);
          }

          return;
        }

        const literal = literalOf(value);

        if (literal !== undefined) {
          seen.add(value);
          check(node, literal, kindOf(name));
        }
      },
      /** @param {TSESTree.Literal} node */
      Literal(node) {
        if (typeof node.value === "string" && !seen.has(node) && node.parent.type !== "ImportDeclaration") {
          check(node, node.value, undefined);
        }
      },
      /** @param {TSESTree.Property} node */
      Property(node) {
        const name =
          node.key.type === "Identifier"
            ? node.key.name
            : node.key.type === "Literal"
              ? String(node.key.value)
              : "";
        const literal = literalOf(node.value);
        const kind = kindOf(name);

        if (literal !== undefined && kind !== undefined) {
          seen.add(node.value);
          check(node, literal, kind);
        }
      },
      /** @param {TSESTree.TemplateLiteral} node */
      TemplateLiteral(node) {
        if (!seen.has(node)) {
          check(node, node.quasis.map((quasi) => quasi.value.cooked ?? "").join(" "), undefined);
        }
      },
    };
  },
  defaultOptions: [{}],
  meta: {
    docs: {
      description: "Disallow new raw colors, spacing, radii and font sizes outside Flo",
    },
    messages: {
      rawValue:
        "`{{ value }}` is a raw style value. Use a Flo token instead, or ask for one in Flo if none fits.",
    },
    schema: [
      {
        additionalProperties: false,
        properties: {
          exemptions: { type: "object" },
          exemptionsFile: { type: "string" },
          root: { type: "string" },
        },
        type: "object",
      },
    ],
    type: "problem",
  },
};
