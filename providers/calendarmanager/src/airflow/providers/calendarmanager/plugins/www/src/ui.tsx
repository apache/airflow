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
/*
 * Small Chakra building blocks used across the page. They use only Chakra components and the semantic tokens of
 * the Airflow UI's theme, so the page looks like the rest of Airflow in light and dark mode.
 */
import { Box, Button, Text, chakra, type BoxProps, type ButtonProps, type TextProps } from "@chakra-ui/react";

export const Page = (props: BoxProps) => (
  <Box maxW="1100px" pt={2} pb={8} px={1} color="fg" fontSize="sm" lineHeight="1.5" {...props} />
);

export const Hint = (props: TextProps) => <Text color="fg.muted" my={1} {...props} />;
export const ErrorText = (props: TextProps) => <Text color="fg.error" my={2} {...props} />;
export const OkText = (props: TextProps) => <Text color="fg.success" my={2} {...props} />;
export const Note = (props: TextProps) => (
  <Text
    bg="bg.warning"
    borderWidth="1px"
    borderColor="border.warning"
    borderRadius="l3"
    px={3}
    py={2}
    my={2}
    {...props}
  />
);

/** Airflow's outline button; `PrimaryButton` is the solid brand button for the main action. */
export const OutlineButton = (props: ButtonProps) => <Button size="sm" variant="outline" {...props} />;
export const PrimaryButton = (props: ButtonProps) => <Button size="sm" colorPalette="brand" {...props} />;
export const DangerButton = (props: ButtonProps) => (
  <Button size="sm" variant="outline" colorPalette="danger" {...props} />
);
export const LinkButton = (props: ButtonProps) => (
  <Button
    size="sm"
    variant="plain"
    colorPalette="brand"
    color="colorPalette.fg"
    px={1}
    textDecoration="underline"
    {...props}
  />
);

/** A label wrapping its field, so the label names the field for assistive technology. */
export const Field = chakra("label", {
  base: { display: "flex", flexDirection: "column", gap: 1, my: 2.5, fontWeight: "medium" },
});
/** A label next to a checkbox or radio button. */
export const InlineField = chakra("label", {
  base: { display: "inline-flex", alignItems: "center", gap: 1.5, fontWeight: "normal", mr: 3, my: 1 },
});
export const Fieldset = chakra("fieldset", {
  base: {
    borderWidth: "1px",
    borderColor: "border",
    borderRadius: "l3",
    bg: "bg.subtle",
    my: 3,
    px: 3.5,
    pt: 2,
    pb: 3.5,
  },
});
export const Legend = chakra("legend", { base: { fontWeight: "medium", px: 1.5 } });

const fieldStyle = {
  minH: 9,
  px: 2.5,
  bg: "bg",
  color: "fg",
  borderWidth: "1px",
  borderColor: "border",
  borderRadius: "l2",
  _focusVisible: { outline: "2px solid", outlineColor: "colorPalette.focusRing", outlineOffset: "1px" },
  _disabled: { opacity: 0.5, cursor: "not-allowed" },
  colorPalette: "brand",
} as const;
export const TextInput = chakra("input", { base: fieldStyle });
export const Select = chakra("select", { base: { ...fieldStyle, maxW: "100%" } });
export const TextArea = chakra("textarea", { base: { ...fieldStyle, py: 2 } });
/** Native checkbox and radio inputs, in the brand colour. */
export const Check = chakra("input", { base: { accentColor: "brand.solid", m: 0 } });

export const Row = (props: BoxProps) => <Box display="flex" gap={4} flexWrap="wrap" {...props} />;
export const Actions = (props: BoxProps) => (
  <Box display="flex" alignItems="center" gap={2.5} mt={4} flexWrap="wrap" {...props} />
);
export const CodeBlock = chakra("pre", {
  base: {
    bg: "bg.muted",
    borderWidth: "1px",
    borderColor: "border",
    borderRadius: "l3",
    px: 3,
    py: 2.5,
    overflowX: "auto",
    fontFamily: "mono",
    fontSize: "xs",
  },
});
