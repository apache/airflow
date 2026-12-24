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
import { useRef } from "react";

import Editor, { type EditorProps } from "src/components/MonacoEditor";

import { useMonacoTheme } from "src/context/colorMode";

type JsonEditorProps = {
  readonly editable?: boolean;
  readonly height?: string;
  readonly id?: string;
  readonly name?: string;
  readonly onBlur?: () => void;
  readonly onChange?: (value: string) => void;
  readonly onError?: (error: string | undefined) => void;
  readonly prettify?: boolean;
  readonly value?: string;
};

export const JsonEditor = ({
  editable = true,
  height = "200px",
  onBlur,
  onChange,
  onError,
  prettify = false,
  value,
  ...rest
}: JsonEditorProps) => {
  const { beforeMount, theme } = useMonacoTheme();
  const onBlurRef = useRef(onBlur);
  const onChangeRef = useRef(onChange);
  const lastPushed = useRef(value);

  onBlurRef.current = onBlur;
  // The editor reports model content changes through a listener registered when it mounted,
  // so a handler captured then can outlive the render that pushed the current document.
  // Dispatching through the ref keeps those reports going to the latest onChange.
  onChangeRef.current = onChange;
  // The library syncs a read-only editor with a plain setValue, which its own change listener
  // reports back as an edit. Reading the latest pushed document through the ref (instead of the
  // value captured by that listener) lets those echoes of our own pushes be dropped.
  lastPushed.current = value;

  const options: EditorProps["options"] = {
    automaticLayout: true,
    folding: true,
    fontSize: 14,
    lineNumbers: "on",
    minimap: { enabled: false },
    readOnly: !editable,
    renderLineHighlight: "none",
    scrollBeyondLastLine: false,
  };

  const handleChange = (val: string | undefined = "") => {
    if (val === lastPushed.current) {
      return;
    }

    if (!prettify) {
      onChangeRef.current?.(val);

      return;
    }

    try {
      const formattedJson = JSON.stringify(JSON.parse(val) as unknown, undefined, 2);

      onError?.(undefined);
      if (formattedJson !== value) {
        onChangeRef.current?.(formattedJson);
      }
    } catch (error) {
      onError?.(error instanceof Error ? error.message : String(error));
    }
  };

  return (
    <div
      style={{
        border: "1px solid var(--chakra-colors-border-emphasized)",
        borderRadius: "8px",
        overflow: "hidden",
        width: "100%",
      }}
      {...rest}
    >
      <Editor
        beforeMount={beforeMount}
        height={height}
        language="json"
        onChange={handleChange}
        onMount={(editor) => {
          editor.onDidBlurEditorText(() => {
            onBlurRef.current?.();
          });
        }}
        options={options}
        theme={theme}
        value={value}
      />
    </div>
  );
};
