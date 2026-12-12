<!--
 Licensed to the Apache Software Foundation (ASF) under one
 or more contributor license agreements.  See the NOTICE file
 distributed with this work for additional information
 regarding copyright ownership.  The ASF licenses this file
 to you under the Apache License, Version 2.0 (the
 "License"); you may not use this file except in compliance
 with the License.  You may obtain a copy of the License at

   http://www.apache.org/licenses/LICENSE-2.0

 Unless required by applicable law or agreed to in writing,
 software distributed under the License is distributed on an
 "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 KIND, either express or implied.  See the License for the
 specific language governing permissions and limitations
 under the License.
 -->

# Flo

Flo is the Airflow UI's component layer over [Chakra UI](https://chakra-ui.com). It holds the theme
and the components the whole UI shares, so the UI looks the same wherever a component is used.

## What belongs in Flo

- The theme: color tokens, the spacing, radius, font size, line height and shadow scales, and the
  recipes of the components Flo owns.
- Chakra's components, with Chakra's props as Chakra documents them, except where Flo's guidance is
  hard: there Flo's types offer only the guided values, and the look of each lives in Flo's recipe.
  Flo never renames a prop.
- Nothing from the app. Flo can't import `src/`, `openapi/` or `tests/`.

## Using Flo

- Import from `flo`, never from a path inside `libs/flo`.
- Import a component Flo owns from `flo`, not from `@chakra-ui/react`.
- Use a token for colors, spacing, radii and font sizes. A raw value outside Flo fails lint.

Two lint rules hold these: `airflow/flo-boundary` and `airflow/no-raw-style-values`.

## Moving a component into Flo

1. Give it a folder in Flo, such as `libs/flo/button/`. Move its recipe there from `src/theme.ts`, at
   the same values, and add the recipe to `floConfig` in `theme/index.ts`.
2. Re-export every export of its Chakra docs page from that folder, and export the folder from Flo's
   barrel, `index.ts`. Narrow a prop's type only where Flo's guidance is hard.
3. Add each re-exported name to `owned` in the `airflow/flo-boundary` options in `.oxlintrc.json`.
   `barrel.test.ts` fails until the two lists match.
4. Switch its imports to `flo`.
5. Add its section under [Components](#components).

## Exceptions

- **Raw values.** The raw values the UI had when the rule landed are listed in
  `rules/airflow-plugin/raw-style-values.exemptions.json`. The list only shrinks. If no token fits a
  new value, propose the token in Flo in the same PR.
- **Owned components.** When a use needs something outside Flo's values, import Chakra's component
  directly, with an override comment on the line above that says why:

  ```ts
  // oxlint-disable-next-line airflow/flo-boundary -- shows the selected option by switching variant
  import { Button } from "@chakra-ui/react";
  ```

  If the same need comes up in many places, it belongs in Flo instead.
- **Plugins.** `src/utils/registerPluginDependencies.ts` hands all of Chakra to plugins, so it may
  import Chakra as a namespace.

## Components

Each component Flo owns gets a section here when it moves in: the values it takes and which to use
for which job.

### Button

`variant` takes five values, one for each job a button does. Each carries its palette, so Button takes no
`colorPalette`.

| Variant | Job | Look |
| --- | --- | --- |
| `primary` (default) | The main action of a view | Chakra's `solid`, brand |
| `secondary` | Any other action | Chakra's `outline`, brand |
| `ghost` | A quiet action in dense content: a row, card, list or popover | Chakra's `ghost`, brand |
| `link` | An action that reads as text | Chakra's `plain`, brand |
| `destructive` | The confirm of a delete | Chakra's `solid`, danger |

A selected or current button imports Chakra's Button with an override, until Flo draws a selected
look. Chakra's IconButton and CloseButton draw with this recipe too, and take Chakra's own variants.

## Review checklist

- Imports come from `flo`, never from a path inside it or from Chakra for an owned component, unless an
  override comment says why.
- No new raw style values, and the exemption list doesn't grow.
- A Flo component takes Chakra's documented props, except the values its guidance narrows.
- A token, scale or recipe change attaches before and after screenshots, since it changes every place that
  uses it.
