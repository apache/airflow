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
// oxlint-disable-next-line airflow/flo-boundary -- shares its props with an IconButton, which takes Chakra's variants until Icon Button moves into Flo
import { useDisclosure, Button, type ButtonProps } from "@chakra-ui/react";
import { useTranslation } from "react-i18next";
import { FiPlay } from "react-icons/fi";

import type { AssetResponse } from "openapi/requests/types.gen";

import { IconButton } from "src/system-components";

import { CreateAssetEventModal } from "./CreateAssetEventModal";

type Props = {
  readonly asset?: AssetResponse;
  readonly withText?: boolean;
} & ButtonProps;

export const CreateAssetEvent = ({ asset, withText = false, ...rest }: Props) => {
  const { onClose, onOpen, open } = useDisclosure();
  const { t: translate } = useTranslation("assets");

  return (
    <>
      {withText ? (
        <Button {...rest} disabled={asset === undefined} onClick={onOpen}>
          <FiPlay />
          {translate("createEvent.button")}
        </Button>
      ) : (
        <IconButton
          {...rest}
          disabled={asset === undefined}
          label={translate("createEvent.button")}
          onClick={onOpen}
        >
          <FiPlay />
        </IconButton>
      )}

      {asset === undefined || !open ? undefined : (
        <CreateAssetEventModal asset={asset} onClose={onClose} open={open} />
      )}
    </>
  );
};
