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
import { useEffect, useState } from "react";

import { Input, Button, Box, Spacer, HStack, Field, Heading, Stack, VStack, Spinner } from "@chakra-ui/react";
import { Select } from "chakra-react-select";
import { useForm, Controller } from "react-hook-form";
import { useTranslation } from "react-i18next";
import { FiSave } from "react-icons/fi";

import { Accordion } from "src/system-components";

import { SensitiveExtraJson } from "src/pages/Connections/SensitiveExtraJson";

import { ErrorAlert } from "src/components/ErrorAlert";
import { FlexibleForm } from "src/components/FlexibleForm";
import { SensitiveFieldsProvider } from "src/components/FlexibleForm/SensitiveFieldsContext";
import { TeamSelector } from "src/components/TeamSelector.tsx";

import { useConfig } from "src/queries/useConfig.tsx";
import { useConnectionTypeMeta } from "src/queries/useConnectionTypeMeta";
import { useParamStore } from "src/queries/useParamStore";

import StandardFields from "./ConnectionStandardFields";
import type { ConnectionBody } from "./Connections";

type AddConnectionFormProps = {
  readonly error: unknown;
  readonly initialConnection: ConnectionBody;
  readonly isEditMode?: boolean;
  readonly isPending: boolean;
  readonly mutateConnection: (requestBody: ConnectionBody) => void;
};

const ConnectionForm = ({
  error,
  initialConnection,
  isEditMode = false,
  isPending,
  mutateConnection,
}: AddConnectionFormProps) => {
  const [errors, setErrors] = useState<{ conf?: string }>({});
  const {
    formattedData: connectionTypeMeta,
    hookNames: hookNameMap,
    isPending: isMetaPending,
    keysList: connectionTypes,
  } = useConnectionTypeMeta();
  const { conf: extra, setConf } = useParamStore();
  const {
    control,
    formState: { isDirty, isValid },
    handleSubmit,
    setValue,
    watch,
  } = useForm<ConnectionBody>({
    defaultValues: initialConnection,
    mode: "onBlur",
  });

  const { t: translate } = useTranslation(["admin", "common"]);
  const selectedConnType = watch("conn_type"); // Get the selected connection type
  const standardFields = connectionTypeMeta[selectedConnType]?.standard_fields ?? {};
  const paramsDic = { paramsDict: connectionTypeMeta[selectedConnType]?.extra_fields ?? {} };
  const connectionTypeFieldsSection = translate("connections.form.connectionTypeFields", {
    connectionType: hookNameMap[selectedConnType] ?? selectedConnType,
  });

  const [formErrors, setFormErrors] = useState(false);
  const multiTeamEnabled = Boolean(useConfig("multi_team"));

  useEffect(() => {
    setValue("conn_type", selectedConnType, {
      shouldDirty: true,
    });
    try {
      setConf(JSON.stringify(JSON.parse(initialConnection.extra), undefined, 2));
    } catch {
      setConf(initialConnection.extra);
    }
  }, [selectedConnType, initialConnection, setConf, setValue]);

  // Automatically reset form when conf is fetched
  useEffect(() => {
    setValue("extra", extra, {
      shouldDirty: true,
    });
  }, [extra, setValue]);

  const onSubmit = (data: ConnectionBody) => {
    mutateConnection(data);
  };

  // Check if extra fields have changed by comparing with initial connection
  let isExtraFieldsDirty: boolean;

  try {
    const initialParsed = JSON.parse(initialConnection.extra) as Record<string, unknown>;
    const currentParsed = JSON.parse(extra) as Record<string, unknown>;

    isExtraFieldsDirty = JSON.stringify(initialParsed) !== JSON.stringify(currentParsed);
  } catch {
    // If parsing fails, fall back to string comparison
    isExtraFieldsDirty = extra !== initialConnection.extra;
  }

  const validateAndPrettifyJson = (value: string) => {
    try {
      setErrors((prev) => ({ ...prev, conf: undefined }));

      if (value.trim() === "") {
        return value;
      }

      const parsedJson = JSON.parse(value) as Record<string, unknown>;
      const formattedJson = JSON.stringify(parsedJson, undefined, 2);

      if (formattedJson !== extra) {
        setConf(formattedJson); // Update only if the value is different
      }

      return formattedJson;
    } catch (error_) {
      const errorMessage =
        error_ instanceof Error ? error_.message : translate("common:error.defaultMessage");

      setErrors((prev) => ({
        ...prev,
        conf: `Invalid JSON format: ${errorMessage}`,
      }));

      return value;
    }
  };

  const connTypesOptions = connectionTypes.map((conn) => ({
    label: hookNameMap[conn],
    value: conn,
  }));

  return (
    <>
      <VStack gap={5} p={3}>
        <Controller
          control={control}
          name="connection_id"
          render={({ field, fieldState }) => (
            <Field.Root invalid={Boolean(fieldState.error)} orientation="horizontal" required>
              <Stack>
                <Field.Label fontSize="md" style={{ flexBasis: "30%" }}>
                  {translate("connections.columns.connectionId")} <Field.RequiredIndicator />
                </Field.Label>
              </Stack>
              <Stack css={{ flexBasis: "70%" }}>
                <Input {...field} disabled={Boolean(initialConnection.connection_id)} required size="sm" />
                {fieldState.error ? <Field.ErrorText>{fieldState.error.message}</Field.ErrorText> : undefined}
              </Stack>
            </Field.Root>
          )}
          rules={{
            required: translate("connections.form.connectionIdRequired"),
            validate: (value) => value.trim() !== "" || translate("connections.form.connectionIdRequirement"),
          }}
        />

        <Controller
          control={control}
          name="conn_type"
          render={({ field: { onChange, value }, fieldState }) => (
            <Field.Root invalid={Boolean(fieldState.error)} orientation="horizontal" required>
              <Stack>
                <Field.Label fontSize="md" style={{ flexBasis: "30%" }}>
                  {translate("connections.columns.connectionType")} <Field.RequiredIndicator />
                </Field.Label>
              </Stack>
              <Stack css={{ flexBasis: "70%" }}>
                <Stack>
                  {isMetaPending ? (
                    <Spinner size="sm" style={{ left: "60%", position: "absolute", top: "20%" }} />
                  ) : undefined}
                  <Select
                    {...Field}
                    isDisabled={isMetaPending}
                    onChange={(val) => onChange(val?.value)}
                    options={connTypesOptions}
                    placeholder={translate("connections.form.selectConnectionType")}
                    value={connTypesOptions.find((type) => type.value === value)}
                  />
                </Stack>
                <Field.HelperText>{translate("connections.form.helperText")}</Field.HelperText>
              </Stack>
            </Field.Root>
          )}
          rules={{
            required: translate("connections.form.connectionTypeRequired"),
          }}
        />

        {selectedConnType && !isMetaPending ? (
          <Stack gap={6} key={selectedConnType} mb={4} mt={4} width="100%">
            <Stack gap={2}>
              <Heading size="lg">{translate("connections.form.standardFields")}</Heading>
              <StandardFields control={control} standardFields={standardFields} />
            </Stack>
            {/* Scoped here on purpose: only Connection extra fields carry secrets that are typed
                into a free-form key. The provider asks the backend, which owns the masker rules. */}
            <SensitiveFieldsProvider>
              <FlexibleForm
                flexibleFormDefaultSection={connectionTypeFieldsSection}
                initialParamsDict={paramsDic}
                setError={setFormErrors}
                subHeader={isEditMode ? translate("connections.form.helperTextForRedactedFields") : undefined}
              />
            </SensitiveFieldsProvider>
            <Accordion.Root collapsible overflow="visible" size="lg" variant="enclosed">
              <Accordion.Item key="extraJson" value="extraJson">
                <Accordion.ItemTrigger cursor="button">
                  {translate("connections.form.extraFieldsJson")}
                </Accordion.ItemTrigger>
                <Accordion.ItemContent>
                  <Controller
                    control={control}
                    name="extra"
                    render={({ field }) => (
                      <Field.Root invalid={Boolean(errors.conf)}>
                        <SensitiveExtraJson
                          onBlur={() => {
                            field.onChange(validateAndPrettifyJson(field.value));
                            field.onBlur();
                          }}
                          onChange={field.onChange}
                          value={field.value}
                        />
                        {Boolean(errors.conf) ? <Field.ErrorText>{errors.conf}</Field.ErrorText> : undefined}
                        {isEditMode ? (
                          <Field.HelperText>
                            {translate("connections.form.helperTextForRedactedFields")}
                          </Field.HelperText>
                        ) : undefined}
                      </Field.Root>
                    )}
                  />
                </Accordion.ItemContent>
              </Accordion.Item>
            </Accordion.Root>
          </Stack>
        ) : undefined}

        {multiTeamEnabled ? <TeamSelector control={control} /> : undefined}
      </VStack>
      <ErrorAlert error={error} />
      <Box as="footer" display="flex" justifyContent="flex-end" mr={3} mt={4}>
        <HStack w="full">
          <Spacer />
          <Button
            disabled={
              Boolean(errors.conf) || formErrors || isPending || !isValid || (!isDirty && !isExtraFieldsDirty)
            }
            onClick={() => void handleSubmit(onSubmit)()}
          >
            <FiSave /> {translate("formActions.save")}
          </Button>
        </HStack>
      </Box>
    </>
  );
};

export default ConnectionForm;
