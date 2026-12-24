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

const formats = {
  camelCase: /^[a-z][\dA-Za-z]*$/u,
  PascalCase: /^[A-Z][\dA-Za-z]*$/u,
  UPPER_CASE: /^[A-Z][\dA-Z_]*$/u,
};

/** @typedef {keyof typeof formats} Format */

/** @type {Array<Format>} */
const valueFormats = ["camelCase", "PascalCase", "UPPER_CASE"];

/**
 * Collect the identifiers a binding pattern declares, skipping the property keys it reads, so
 * `const { dag_id: dagId } = dag` checks `dagId` only.
 *
 * @param {TSESTree.Node | null} node
 * @returns {Array<TSESTree.Identifier>}
 */
const getBoundIdentifiers = (node) => {
  if (node?.type === "Identifier") {
    return [node];
  }
  if (node?.type === "ArrayPattern") {
    return node.elements.flatMap(getBoundIdentifiers);
  }
  if (node?.type === "ObjectPattern") {
    return node.properties.flatMap((property) =>
      getBoundIdentifiers(property.type === "Property" ? property.value : property),
    );
  }
  if (node?.type === "AssignmentPattern") {
    return getBoundIdentifiers(node.left);
  }
  if (node?.type === "RestElement") {
    return getBoundIdentifiers(node.argument);
  }
  if (node?.type === "TSParameterProperty") {
    return getBoundIdentifiers(node.parameter);
  }

  return [];
};

/**
 * Require camelCase, PascalCase or UPPER_CASE names for what the UI declares, while leaving
 * imports and object keys alone because API models and generated clients use snake_case.
 *
 * @type {TSESLint.RuleModule<"badName">}
 */
export const namingConvention = {
  create: (context) => {
    /**
     * @param {TSESTree.Identifier | null | undefined} identifier
     * @param {Array<Format>} allowed
     */
    const check = (identifier, allowed) => {
      if (identifier?.type !== "Identifier") {
        return;
      }
      const name = identifier.name.replace(/^_/u, "");

      // `_` alone is the placeholder for an unused parameter.
      if (identifier.name === "_") {
        return;
      }
      if (!identifier.name.endsWith("_") && allowed.some((format) => formats[format].test(name))) {
        return;
      }
      context.report({
        data: { formats: allowed.join(", "), name: identifier.name },
        messageId: "badName",
        node: identifier,
      });
    };

    /** @param {TSESTree.FunctionLike} node */
    const checkFunction = (node) => {
      check(node.id, ["camelCase", "PascalCase"]);
      for (const identifier of node.params.flatMap(getBoundIdentifiers)) {
        check(identifier, ["camelCase"]);
      }
    };

    /** @param {TSESTree.ClassDeclaration | TSESTree.ClassExpression} node */
    const checkClass = (node) => check(node.id, ["PascalCase"]);

    /** @param {TSESTree.AccessorProperty | TSESTree.MethodDefinition | TSESTree.PropertyDefinition} node */
    const checkMember = (node) => {
      if (!node.computed && node.key.type === "Identifier") {
        check(node.key, ["camelCase"]);
      }
    };

    return {
      AccessorProperty: checkMember,
      ArrowFunctionExpression: checkFunction,
      ClassDeclaration: checkClass,
      ClassExpression: checkClass,
      FunctionDeclaration: checkFunction,
      FunctionExpression: checkFunction,
      MethodDefinition: checkMember,
      PropertyDefinition: checkMember,
      /** @param {TSESTree.TSEnumDeclaration} node */
      TSEnumDeclaration: (node) => check(node.id, ["PascalCase"]),
      /** @param {TSESTree.TSEnumMember} node */
      TSEnumMember: (node) => check(/** @type {TSESTree.Identifier} */ (node.id), valueFormats),
      /** @param {TSESTree.TSInterfaceDeclaration} node */
      TSInterfaceDeclaration: (node) => check(node.id, ["PascalCase"]),
      /** @param {TSESTree.TSTypeAliasDeclaration} node */
      TSTypeAliasDeclaration: (node) => check(node.id, ["PascalCase"]),
      /** @param {TSESTree.TSTypeParameter} node */
      TSTypeParameter: (node) => check(node.name, ["PascalCase"]),
      /** @param {TSESTree.VariableDeclarator} node */
      VariableDeclarator: (node) => {
        for (const identifier of getBoundIdentifiers(node.id)) {
          check(identifier, valueFormats);
        }
      },
    };
  },
  meta: {
    defaultOptions: [],
    docs: {
      description: "Enforce camelCase, PascalCase or UPPER_CASE names for declarations",
    },
    messages: {
      badName: '"{{name}}" should be one of: {{formats}}.',
    },
    schema: [],
    type: "suggestion",
  },
};
