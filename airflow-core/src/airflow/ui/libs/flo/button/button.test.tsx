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
import { ChakraProvider, createSystem, defaultConfig } from "@chakra-ui/react";
import { render } from "@testing-library/react";
import { expect, it } from "vitest";

import { floConfig } from "../theme";
import { Button } from "./index";

const system = createSystem(defaultConfig, floConfig);

// The declarations emotion wrote for an element's classes, read from the style tags' text.
const cssFor = (element: Element) => {
  const text = [...document.querySelectorAll("style")].map((tag) => tag.textContent).join("\n");

  return [...element.classList]
    .flatMap((name) =>
      [...text.matchAll(new RegExp(`\\.${name}[^{]*\\{([^}]*)\\}`, "gu"))].map((match) => match[1]),
    )
    .join("\n");
};

const looks = [
  ["primary", "solid", "brand"],
  ["secondary", "outline", "brand"],
  ["ghost", "ghost", "brand"],
  ["link", "plain", "brand"],
  ["destructive", "solid", "danger"],
] as const;

// Each of Flo's variants draws the Chakra look it stands for, in its palette.
it.each(looks)("%s draws Chakra's %s in %s", (variant, chakraVariant, palette) => {
  const { getByText } = render(
    <ChakraProvider value={system}>
      <Button variant={variant}>flo</Button>
      {/* @ts-expect-error -- Chakra's own variant and palette, which Flo's types leave out */}
      <Button colorPalette={palette} variant={chakraVariant}>
        chakra
      </Button>
    </ChakraProvider>,
  );
  const flo = cssFor(getByText("flo"));
  const chakra = cssFor(getByText("chakra"));

  expect(flo).toContain(`--chakra-colors-color-palette-solid:var(--chakra-colors-${palette}-solid)`);
  expect(chakra).toContain(`--chakra-colors-color-palette-solid:var(--chakra-colors-${palette}-solid)`);
});
