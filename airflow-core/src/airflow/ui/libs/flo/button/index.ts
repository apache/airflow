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
import type { ComponentProps, ForwardRefExoticComponent, Provider, RefAttributes } from "react";

import {
  Button as ChakraButton,
  ButtonGroup as ChakraButtonGroup,
  ButtonPropsProvider as ChakraButtonPropsProvider,
  type ButtonGroupProps as ChakraButtonGroupProps,
  type ButtonProps as ChakraButtonProps,
  type ConditionalValue,
  defaultConfig,
  defineRecipe,
  type SystemStyleObject,
} from "@chakra-ui/react";

/**
 * The five jobs a button does in Airflow. Each draws in brand, or danger for destructive, so a button
 * takes no `colorPalette`. A button outside these imports Chakra's Button directly, with a lint
 * override comment that says why.
 */
export type ButtonVariant = "destructive" | "ghost" | "link" | "primary" | "secondary";

type Narrowed<Props> = { readonly variant?: ConditionalValue<ButtonVariant> } & Omit<
  Props,
  "colorPalette" | "variant"
>;

export type ButtonProps = Narrowed<ChakraButtonProps>;
export type ButtonGroupProps = Narrowed<ChakraButtonGroupProps>;

const chakraVariant = (name: string): SystemStyleObject => {
  const style = (
    defaultConfig.theme?.recipes?.button?.variants?.variant as Record<string, SystemStyleObject> | undefined
  )?.[name];

  if (style === undefined) {
    throw new Error(`Chakra's button recipe has no ${name} variant`);
  }

  return style;
};

// Each variant is the Chakra look the UI already uses for that job, in its palette. Chakra's IconButton
// and CloseButton draw with this recipe too, and until they move into Flo their types take Chakra's six
// variants. IconButton defaults to primary, which draws the same as Chakra's solid in brand; CloseButton
// sets ghost itself.
export const buttonRecipe = defineRecipe({
  base: {
    colorPalette: "brand",
  },
  defaultVariants: { size: "sm", variant: "primary" } as Record<string, string>,
  variants: {
    variant: {
      destructive: { ...chakraVariant("solid"), colorPalette: "danger" },
      // The same name as Chakra's, so IconButton's ghost stays exactly as it was.
      ghost: chakraVariant("ghost"),
      link: { ...chakraVariant("plain"), colorPalette: "brand" },
      primary: { ...chakraVariant("solid"), colorPalette: "brand" },
      secondary: { ...chakraVariant("outline"), colorPalette: "brand" },
    },
  },
});

// Chakra's components, typed to the five variants. At runtime they are Chakra's own.
export const Button = ChakraButton as unknown as ForwardRefExoticComponent<
  ButtonProps & RefAttributes<HTMLButtonElement>
>;
export const ButtonGroup = ChakraButtonGroup as unknown as ForwardRefExoticComponent<
  ButtonGroupProps & RefAttributes<HTMLDivElement>
>;
export const ButtonPropsProvider = ChakraButtonPropsProvider as unknown as Provider<
  Narrowed<ComponentProps<typeof ChakraButtonPropsProvider>["value"]>
>;
