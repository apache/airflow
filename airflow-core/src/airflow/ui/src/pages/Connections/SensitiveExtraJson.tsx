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
import { useCallback, useEffect, useMemo, useState } from "react";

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
    const masked = Object.fromEntries(
      Object.entries(parsed as Record<string, unknown>).map(([key, entry]) => [
        key,
        names.has(key) ? REDACTED_VALUE : entry,
      ]),
    );

    return JSON.stringify(masked, undefined, 2);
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
 * The form fields are masked while they are typed, but the raw JSON view renders the same secrets as
 * plain text. A masked document is not editable without destroying the values it hides, so while
 * anything is hidden the editor is a read-only preview; editing goes through an explicit reveal,
 * which the person opening the panel has to ask for. As with the form fields, the backend decides
 * which names are secret.
 */
export const SensitiveExtraJson = ({ onBlur, onChange, value }: SensitiveExtraJsonProps) => {
  const { t: translate } = useTranslation(["admin", "common"]);
  const sensitiveFields = useSensitiveFields();
  const [isRevealed, setIsRevealed] = useState(false);

  const keys = useMemo(() => objectKeys(value), [value]);
  const invalidJson = useMemo(() => {
    if (value === undefined || value.trim() === "") {
      return false;
    }
    try {
      JSON.parse(value);

      return false;
    } catch {
      return true;
    }
  }, [value]);

  useEffect(() => {
    keys.forEach((key) => sensitiveFields?.register(key));
  }, [keys, sensitiveFields]);

  const sensitiveKeys = useMemo(
    () => new Set(keys.filter((key) => sensitiveFields?.isSensitive(key) ?? false)),
    [keys, sensitiveFields],
  );

  const awaitingVerdict = keys.some((key) => !(sensitiveFields?.isKnown(key) ?? false));
  const preview = useMemo(() => maskValues(value, sensitiveKeys), [value, sensitiveKeys]);

  const reveal = useCallback(() => setIsRevealed(true), []);
  const hide = useCallback(() => setIsRevealed(false), []);

  const isMasked = (sensitiveKeys.size > 0 || invalidJson) && !isRevealed;

  // Swapping the editor's document (the empty placeholder while the verdict is pending, the
  // masked preview while hidden) reaches Monaco as a content change, which JsonEditor reports
  // through this handler. Those swaps are not edits: forwarded, they would write the mask
  // itself into the form and destroy the value it hides.
  const handleChange = (next: string) => {
    if (isMasked || awaitingVerdict) {
      return;
    }

    onChange(next);
  };

  return (
    <>
      <JsonEditor
        editable={!awaitingVerdict && !isMasked}
        onBlur={onBlur}
        onChange={handleChange}
        value={awaitingVerdict || (invalidJson && isMasked) ? "" : isMasked ? preview : value}
      />
      {awaitingVerdict ? (
        <Field.HelperText>{translate("connections.form.sensitiveJsonChecking")}</Field.HelperText>
      ) : undefined}
      {sensitiveKeys.size > 0 || invalidJson ? (
        <HStack>
          <Field.HelperText>
            {invalidJson && isMasked
              ? translate("connections.form.sensitiveJsonInvalid")
              : isMasked
                ? translate("connections.form.sensitiveJsonHidden", {
                    fields: [...sensitiveKeys].join(", "),
                  })
                : translate("connections.form.sensitiveJsonRevealed")}
          </Field.HelperText>
          <Button onClick={isMasked ? reveal : hide} size="xs" variant="outline">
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
