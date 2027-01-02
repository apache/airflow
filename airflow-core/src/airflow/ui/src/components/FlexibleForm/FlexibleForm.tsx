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
import { useEffect, useState, type ReactNode } from "react";

import { Heading, Icon, Stack, StackSeparator, Text } from "@chakra-ui/react";
import { MdError } from "react-icons/md";

import type { ParamsSpec, ParamSpec } from "src/queries/useDagParams";
import { useParamStore } from "src/queries/useParamStore";

import ReactMarkdown from "../ReactMarkdown";
import { FieldRow } from "./FieldRow";
import { HiddenInput } from "./HiddenInput";
import { isRequired } from "./isParamRequired";

const FlatSection = ({
  children,
  hasError,
  title,
}: {
  readonly children: ReactNode;
  readonly hasError: boolean;
  readonly title: string;
}) => (
  <Stack gap={2}>
    <Heading color={hasError ? "fg.error" : undefined} size="lg">
      {title}
      {hasError ? (
        <Icon color="fg.error" margin="-1" ml={1}>
          <MdError />
        </Icon>
      ) : undefined}
    </Heading>
    {children}
  </Stack>
);

const computeSectionErrors = (
  params: Record<string, ParamSpec>,
  defaultSection: string,
): Map<string, boolean> => {
  const errors = new Map<string, boolean>();

  Object.values(params).forEach((element) => {
    if (isRequired(element) && (element.value === null || element.value === "")) {
      errors.set(element.schema.section ?? defaultSection, true);
    }
  });

  return errors;
};

export type FlexibleFormProps = {
  readonly disabled?: boolean;
  readonly flexFormDescription?: string;
  readonly flexibleFormDefaultSection: string;
  readonly initialParamsDict: { paramsDict: ParamsSpec };
  readonly isHITL?: boolean;
  readonly key?: string;
  readonly namespace?: string;
  readonly setError: (error: boolean) => void;
  readonly subHeader?: string;
};

export const FlexibleForm = ({
  disabled,
  flexFormDescription,
  flexibleFormDefaultSection,
  initialParamsDict,
  isHITL,
  namespace = "default",
  setError,
  subHeader,
}: FlexibleFormProps) => {
  const { paramsDict: params, setDisabled, setInitialParamDict, setParamsDict } = useParamStore(namespace);
  const [sectionError, setSectionError] = useState<Map<string, boolean>>(new Map());
  const [hasValidationError, setHasValidationError] = useState(false);

  useEffect(() => {
    // Initialize paramsDict and initialParamDict when modal opens
    if (Object.keys(initialParamsDict.paramsDict).length > 0 && Object.keys(params).length === 0) {
      const paramsCopy = structuredClone(initialParamsDict.paramsDict);

      setParamsDict(paramsCopy);
      setInitialParamDict(initialParamsDict.paramsDict);
    }
  }, [initialParamsDict, params, setParamsDict, setInitialParamDict]);

  useEffect(
    () => () => {
      // Clear paramsDict and initialParamDict when the component is unmounted or modal closes
      setParamsDict({});
      setInitialParamDict({});
    },
    [setParamsDict, setInitialParamDict],
  );

  useEffect(() => {
    const newSectionError = computeSectionErrors(params, flexibleFormDefaultSection);

    setSectionError(newSectionError);
    setError(hasValidationError || newSectionError.size > 0);
  }, [params, flexibleFormDefaultSection, setError, hasValidationError]);

  useEffect(() => {
    setDisabled(disabled ?? false);
  }, [disabled, setDisabled]);

  const onUpdate = (_value?: string, error?: unknown) => {
    const newSectionError = computeSectionErrors(params, flexibleFormDefaultSection);

    setHasValidationError(Boolean(error));
    setSectionError(newSectionError);
    setError(Boolean(error) || newSectionError.size > 0);
  };

  const hiddenParams: Array<string> = [];
  const sections = new Map<string, Array<string>>();

  for (const [name, { schema }] of Object.entries(params)) {
    if (schema.const !== undefined) {
      hiddenParams.push(name);
      continue;
    }

    const section = schema.section ?? flexibleFormDefaultSection;
    const names = sections.get(section);

    if (names) {
      names.push(name);
    } else {
      sections.set(section, [name]);
    }
  }

  return (
    <>
      {hiddenParams.map((name) => (
        <HiddenInput key={name} name={name} namespace={namespace} onUpdate={onUpdate} />
      ))}
      {Array.from(sections, ([section, names]) => (
        <FlatSection hasError={Boolean(sectionError.get(section))} key={section} title={section}>
          {subHeader ? (
            <Text color="fg.muted" fontSize="xs">
              {subHeader}
            </Text>
          ) : undefined}
          <Stack separator={<StackSeparator py={2} />}>
            {flexFormDescription ? <ReactMarkdown>{flexFormDescription}</ReactMarkdown> : undefined}
            {names.map((name) => (
              <FieldRow key={name} name={name} namespace={namespace} onUpdate={onUpdate} />
            ))}
          </Stack>
        </FlatSection>
      ))}
      {sections.size === 0 && isHITL ? (
        <FlatSection
          hasError={Boolean(sectionError.get(flexibleFormDefaultSection))}
          title={flexibleFormDefaultSection}
        >
          {flexFormDescription ? <ReactMarkdown>{flexFormDescription}</ReactMarkdown> : undefined}
        </FlatSection>
      ) : undefined}
    </>
  );
};
