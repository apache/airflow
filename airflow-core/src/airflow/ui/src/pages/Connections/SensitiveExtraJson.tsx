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

import { Button, Code, Field, HStack } from "@chakra-ui/react";
import { useTranslation } from "react-i18next";

import { useSensitiveFields } from "src/components/FlexibleForm/SensitiveFieldsContext";
import { JsonEditor } from "src/components/JsonEditor";

export const REDACTED_VALUE = "***";

const objectKeys = (value?: string): Array<string> => {
  try {
    const parsed: unknown = JSON.parse(value ?? "{}");

    if (parsed !== null && typeof parsed === "object" && !Array.isArray(parsed)) {
      return Object.keys(parsed);
    }
  } catch {
    // The field is mid-edit and not valid JSON yet; there is nothing to inspect.
  }

  return [];
};

const maskValues = (value: string | undefined, names: ReadonlySet<string>): string => {
  try {
    const parsed: unknown = JSON.parse(value ?? "{}");

    if (parsed === null || typeof parsed !== "object" || Array.isArray(parsed)) {
      return value ?? "";
    }
    // An empty string has nothing to hide; every other value is replaced, including the objects
    // a key file can be stored as.
    const isMaskable = (key: string, entry: unknown) => names.has(key) && entry !== "";
    const entries = Object.entries(parsed as Record<string, unknown>);
    const masked = Object.fromEntries(
      entries.map(([key, entry]) => [key, isMaskable(key, entry) ? REDACTED_VALUE : entry]),
    );

    // Keep the original document when nothing is masked, so the editor does not reformat it.
    return entries.some(([key, entry]) => isMaskable(key, entry))
      ? JSON.stringify(masked, undefined, 2)
      : (value ?? "");
  } catch {
    return value ?? "";
  }
};

type SensitiveExtraJsonProps = {
  readonly onBlur: () => void;
  readonly onChange: (value: string) => void;
  readonly value?: string;
};

/**
 * `JsonEditor` for a Connection's `extra`, with the values of sensitive keys hidden.
 *
 * The form fields mask secrets as they are typed, but the raw JSON view would render the same
 * values as plain text. Swapping the editor's document under the person typing it breaks their
 * cursor, so masking only applies while the document is at rest: while they are typing the editor
 * shows exactly what they typed, and the masked preview takes over when they leave the field. A
 * masked document is not editable without destroying the values it hides, so editing goes through
 * an explicit reveal, which the person opening the panel has to ask for. As with the form fields,
 * the backend decides which names are secret, so a document at rest stays blank until the verdict
 * is in.
 */
export const SensitiveExtraJson = ({ onBlur, onChange, value }: SensitiveExtraJsonProps) => {
  const { t: translate } = useTranslation(["admin", "common"]);
  const sensitiveFields = useSensitiveFields();
  const [isEditing, setIsEditing] = useState(false);
  const [isRevealed, setIsRevealed] = useState(false);

  const keys = objectKeys(value);

  useEffect(() => {
    keys.forEach((key) => sensitiveFields?.register(key));
  }, [keys, sensitiveFields]);

  const sensitiveKeys = new Set(keys.filter((key) => sensitiveFields?.isSensitive(key) ?? false));
  const awaitingVerdict = keys.some((key) => !(sensitiveFields?.isKnown(key) ?? false));
  const preview = maskValues(value, sensitiveKeys);

  // An empty value has nothing to hide, so the document only counts as masked when the mask
  // would actually change it.
  const isMasked = !isEditing && !isRevealed && preview !== value;

  const handleChange = (next: string) => {
    // Only user edits reach this handler; JsonEditor drops echoes of the documents it pushes.
    setIsEditing(true);

    onChange(next);
  };

  return (
    <>
      <JsonEditor
        editable={isEditing || (!awaitingVerdict && !isMasked)}
        onBlur={() => {
          setIsEditing(false);

          onBlur();
        }}
        onChange={handleChange}
        value={isEditing ? value : awaitingVerdict ? "" : isMasked ? preview : value}
      />
      {!isEditing && awaitingVerdict ? (
        <Field.HelperText>{translate("connections.form.sensitiveJsonChecking")}</Field.HelperText>
      ) : undefined}
      {!isEditing && !awaitingVerdict && preview !== value ? (
        <HStack>
          <Field.HelperText>
            {isMasked
              ? translate("connections.form.sensitiveJsonHidden", {
                  fields: [...sensitiveKeys].join(", "),
                })
              : translate("connections.form.sensitiveJsonRevealed")}
          </Field.HelperText>
          <Button onClick={() => setIsRevealed((previous) => !previous)} size="xs" variant="outline">
            <Code>
              {isMasked
                ? translate("connections.form.revealValues")
                : translate("connections.form.hideValues")}
            </Code>
          </Button>
        </HStack>
      ) : undefined}
    </>
  );
};
