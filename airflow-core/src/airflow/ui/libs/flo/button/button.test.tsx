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
import {
  Button as ChakraButton,
  ChakraProvider,
  CloseButton,
  createSystem,
  defaultConfig,
  IconButton,
} from "@chakra-ui/react";
import { render } from "@testing-library/react";
import { expect, it } from "vitest";

import { floConfig } from "../theme";
import { Button } from "./index";

const floSystem = createSystem(defaultConfig, floConfig);
// Chakra on its own, so a Flo variant named like Chakra's (ghost) is compared with Chakra's, not itself.
const chakraSystem = createSystem(defaultConfig);

// Each declaration emotion wrote for an element's classes, with the selector it sits under, such as
// `:hover`.
const declarationsOf = (element: Element) => {
  const text = [...document.querySelectorAll("style")].map((tag) => tag.textContent).join("\n");

  return [...element.classList].flatMap((name) =>
    [...text.matchAll(new RegExp(`\\.${name}([^{]*)\\{([^}]*)\\}`, "gu"))].flatMap(
      ([, selector = "", block = ""]) =>
        block
          .split(";")
          .map((declaration) => declaration.trim())
          .filter(Boolean)
          .map((declaration) => `${selector.trim()} ${declaration}`),
    ),
  );
};

// The palette is set apart: Flo's variant sets it in the recipe, Chakra's button takes it as a prop.
const isPalette = (declaration: string) => declaration.includes("--chakra-colors-color-palette-");

const looks = [
  ["primary", "solid", "brand"],
  ["secondary", "outline", "brand"],
  ["ghost", "ghost", "brand"],
  ["link", "plain", "brand"],
  ["destructive", "solid", "danger"],
] as const;

// Each of Flo's variants draws exactly the Chakra look it stands for, at the UI's default size sm, in its
// palette.
it.each(looks)("%s draws Chakra's %s in %s", (variant, chakraVariant, palette) => {
  const { getByText } = render(
    <>
      <ChakraProvider value={floSystem}>
        <Button variant={variant}>flo</Button>
      </ChakraProvider>
      <ChakraProvider value={chakraSystem}>
        <ChakraButton colorPalette={palette} size="sm" variant={chakraVariant}>
          chakra
        </ChakraButton>
      </ChakraProvider>
    </>,
  );
  const flo = declarationsOf(getByText("flo"));
  const chakra = declarationsOf(getByText("chakra"));

  expect(chakra.filter((declaration) => !isPalette(declaration)).length).toBeGreaterThan(0);
  expect(flo.filter((declaration) => !isPalette(declaration)).sort()).toEqual(
    chakra.filter((declaration) => !isPalette(declaration)).sort(),
  );
  expect(flo.join("\n")).toContain(
    `--chakra-colors-color-palette-solid:var(--chakra-colors-${palette}-solid)`,
  );
});

// IconButton and CloseButton draw with Button's recipe. With no variant, IconButton takes the recipe's
// default, primary, and CloseButton passes ghost itself, so each draws what it drew before, in brand.
const defaults = [
  ["IconButton", "solid", IconButton],
  ["CloseButton", "ghost", CloseButton],
] as const;

it.each(defaults)("%s with no variant draws Chakra's %s in brand", (_name, chakraVariant, component) => {
  const Component = component;
  const { getByLabelText } = render(
    <>
      <ChakraProvider value={floSystem}>
        <Component aria-label="flo" />
      </ChakraProvider>
      <ChakraProvider value={chakraSystem}>
        <Component aria-label="chakra" colorPalette="brand" size="sm" variant={chakraVariant} />
      </ChakraProvider>
    </>,
  );
  const flo = declarationsOf(getByLabelText("flo"));
  const chakra = declarationsOf(getByLabelText("chakra"));

  expect(chakra.filter((declaration) => !isPalette(declaration)).length).toBeGreaterThan(0);
  expect(flo.filter((declaration) => !isPalette(declaration)).sort()).toEqual(
    chakra.filter((declaration) => !isPalette(declaration)).sort(),
  );
  expect(flo.join("\n")).toContain("--chakra-colors-color-palette-solid:var(--chakra-colors-brand-solid)");
});
