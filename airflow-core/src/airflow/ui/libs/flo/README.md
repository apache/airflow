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

Flo is the Airflow UI's layer over [Chakra UI](https://chakra-ui.com): a home for the theme that styles every
Chakra component the UI uses, and for the few components whose interface Airflow narrows. App code imports most
components straight from Chakra, and the theme makes them look the same wherever they are used.

## What belongs in Flo

- **The theme.** Color tokens and the recipes, which set each component's defaults and variants. Each
  recipe merges over Chakra's own, so it names only what Airflow changes.
- **Opinionated components,** of two kinds. A component goes into Flo only when it meets the bar for its
  kind:
  - **Wrappers that narrow:** a few named jobs replace two or more Chakra props, Flo can name them without the app's
    types, and call sites draw one job several ways or committers ask for it. For a button, five named
    variants could replace Chakra's `variant` and `colorPalette`. Guidance on one prop alone, such as which sizes to use,
    goes in the theme and review, not in types.
  - **Composed:** it fixes a layout or content decision that call sites would otherwise each make, such as
    where a modal's actions go. A wrapper that only assembles Chakra's parts, or sets behavior defaults such
    as a portal or an arrow, stays in `src/system-components/`.

  Flo's types then offer only the values the guidance allows. Flo never renames a Chakra prop.
- **Nothing from the app.** Flo can't import `src/`, `openapi/`, `openapi-gen/`, `tests/`, or any path
  outside `libs/flo`.

Layout primitives such as `Box`, `Flex` and `Stack`, and any component Airflow has no opinion on, stay in
Chakra. So do the wrappers in `src/system-components/`, until one meets the bar above.

## Where a look goes

When a look repeats, put it in the theme, at the first level that fits:

1. **A token,** for a single value: a color, a spacing, a radius.
2. **A recipe default,** when most uses of a component share it, such as a table's size.
3. **A recipe variant,** when a component has a few looks for different jobs. Restyle a variant name
   Chakra's recipe already has: Chakra types `variant` from its own theme, so a new name fails `tsc` unless
   a Flo component types it.
4. **A text style or layer style,** when the same type or surface settings repeat across components.
5. **A Flo component,** only when the interface itself needs narrowing, as above.

## Using Flo

- Import Flo's components from `flo`, never from a path inside `libs/flo`, and not from `@chakra-ui/react`.
- Import everything else from Chakra. The theme styles it.
- Use a token, a variant or a style for colors, spacing, radii and font sizes.

The `airflow/flo-boundary` lint rule holds the imports, and `ratchet.test.ts` records how many override
comments turn it off.

## Changing the theme

Recipes live in `theme/recipes.ts`, except that a component Flo wraps keeps its recipe in its own folder, such
as `button/`. The color tokens sit beside them. A change there that alters a look
changes every place that uses it, so the PR attaches before and after screenshots of those places. Plugins render with the
host's theme, so a change restyles them too.

How Chakra merges a theme change:

- A recipe merges over Chakra's own, so it names only what Airflow changes. Slot lists merge by position, so
  `slots: []` keeps Chakra's list.
- A `colorPalette` in `defaultVariants` sets nothing; put it in `base`. A default for a property a Chakra
  variant already sets goes in that variant, since the variant overrides `base`.
- On some recipes the size variant applies after the variant, so a size can override what a variant sets,
  such as padding.
- A text style or layer style overrides a style prop on the same element. Chakra applies props in the order
  they are written, and lint sorts props alphabetically, so
  `<Text fontSize="md" textStyle="xs">` renders `xs`.

## Making a component opinionated

1. Give it a folder in Flo, such as `libs/flo/button/`. Move its recipe there from `theme/recipes.ts`, at the
   same values, and add it to `floConfig` in `theme/index.ts`.
2. Export the component from that folder, typed to the values its guidance allows, and export the folder
   from Flo's barrel, `index.ts`.
3. Add the Chakra exports it replaces to `owned` in the `airflow/flo-boundary` options in `.oxlintrc.json`.
   `barrel.test.ts` checks the list against Flo's barrel.
4. Switch its imports to `flo`. A site whose look falls outside the guidance keeps Chakra's component, with
   an override comment.
5. Add its section under [Components](#components).

## Exceptions

- **Opinionated components.** When a use needs something outside Flo's values, import Chakra's component
  directly, with an override comment on the line above that says why:

  ```ts
  // oxlint-disable-next-line airflow/flo-boundary -- shows the selected option by switching variant
  import { Button } from "@chakra-ui/react";
  ```

  If the same need comes up in many places, it belongs in Flo's guidance instead.
- **Plugins.** `src/utils/registerPluginDependencies.ts` hands all of Chakra to plugins, so it may
  import Chakra as a namespace.
- **The ratchet.** `ratchet.json` records how many override comments turn off each lint rule in `src/`.
  `ratchet.test.ts` fails when a count changes. A PR that raises a count says why, and a reviewer agrees to it
  there; a PR that lowers one records the lower number. A new comment that replaces a fixed one keeps the
  total, so review reads each new comment, and watches the rules' settings in `.oxlintrc.json`.

## Components

Each opinionated component gets a section here when it moves in: the values it takes and which to use for
which job.

### Button

`variant` takes five values, one for each job a button does. Each draws in brand, or danger for `destructive`,
so Button takes no `colorPalette`.

| Variant | Job | Look |
| --- | --- | --- |
| `primary` (default) | The main action of a view | Chakra's `solid`, brand |
| `secondary` | Any other action | Chakra's `outline`, brand |
| `ghost` | A quiet action in dense content: a row, card, list or popover | Chakra's `ghost`, brand |
| `link` | An action that reads as text | Chakra's `plain`, brand |
| `destructive` | The confirm of a delete | Chakra's `solid`, danger |

Import Chakra's Button instead, with an override comment, when a button:

- shows a selected or current state by switching variant, until Flo draws a selected look
- needs a look outside the five, such as an outline in the danger palette
- shares its variant with an IconButton

Chakra's IconButton and CloseButton draw with this recipe too, and until they move into Flo their types take
Chakra's six variants. IconButton defaults to `primary`, which draws the same as Chakra's `solid` in brand;
CloseButton sets `ghost` itself.

## Review checklist

- Flo's components come from `flo`, never from a path inside it or from Chakra, unless an override comment
  says why.
- `ratchet.json` doesn't grow unless the PR says why.
- A new override comment says why, even when the total holds.
- A repeated look goes in the theme at the first level that fits, not in a new component.
- A Flo component takes Chakra's documented props, except the props and values its guidance narrows.
- A token or recipe change that alters a look attaches before and after screenshots, since it changes every
  place that uses it.
