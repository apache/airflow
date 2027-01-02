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
import type { ReactElement } from "react";

import { Button, Heading, VStack, type ButtonProps } from "@chakra-ui/react";

import { Dialog, IconButton, MARKDOWN_DIALOG_STORAGE_KEY, ResizableWrapper } from "src/system-components";

import ReactMarkdown from "./ReactMarkdown";

const DisplayMarkdownButton = ({
  header,
  icon,
  mdContent,
  text,
  ...rest
}: {
  readonly header: string;
  readonly icon?: ReactElement;
  readonly mdContent: string;
  readonly text: string;
} & ButtonProps) => (
  <div>
    <Dialog.Root data-testid="markdown-modal" lazyMount size="md">
      <Dialog.Trigger asChild>
        {icon === undefined ? (
          <Button {...rest} data-testid="markdown-button">
            {text}
          </Button>
        ) : (
          <IconButton {...rest} data-testid="markdown-button" label={text}>
            {icon}
          </IconButton>
        )}
      </Dialog.Trigger>
      <Dialog.Content backdrop maxHeight="none" maxWidth="none" padding={0} width="auto">
        <ResizableWrapper storageKey={MARKDOWN_DIALOG_STORAGE_KEY}>
          <Dialog.Header alignItems="center" flexShrink={0} justifyContent="space-between">
            <Dialog.Title asChild>
              <Heading size="xl">{header}</Heading>
            </Dialog.Title>
            <Dialog.CloseTrigger closeButtonProps={{ size: "xl" }} />
          </Dialog.Header>
          <Dialog.Body alignItems="flex-start" as={VStack} flex="1" gap="0" overflow="auto">
            <ReactMarkdown>{mdContent}</ReactMarkdown>
          </Dialog.Body>
        </ResizableWrapper>
      </Dialog.Content>
    </Dialog.Root>
  </div>
);

export default DisplayMarkdownButton;
