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
import { Link, Text } from "@chakra-ui/react";
import { useTranslation } from "react-i18next";

import { Tooltip } from "src/system-components";

// A git bundle stores the full 40-char hexsha, so show the prefix an author recognises and keep
// the whole value on hover.
const SHORT_VERSION_LENGTH = 7;

type Props = {
  readonly bundleUrl: string | null;
  readonly lastRefreshed?: string | null;
  readonly shortenOnlySha?: boolean;
  readonly version: string | null;
};

/** A bundle version, linked to its source when the matching URL is available. */
export const DagBundleVersion = ({ bundleUrl, lastRefreshed, shortenOnlySha = false, version }: Props) => {
  const { t: translate } = useTranslation("browse");

  if (version === null) {
    // A versioning-capable bundle also reports null until its first successful refresh, so an
    // absent last_refreshed is what separates "not refreshed yet" from "not versioned".
    return (
      <Text color="fg.muted">
        {lastRefreshed === null
          ? translate("dagBundles.notRefreshedYet")
          : translate("dagBundles.notVersioned")}
      </Text>
    );
  }

  const isSha = (version.length === 40 || version.length === 64) && !/[^\da-f]/iu.test(version);
  const abbreviate = !shortenOnlySha || isSha;
  const label = abbreviate ? version.slice(0, SHORT_VERSION_LENGTH) : version;

  return (
    <Tooltip content={version} disabled={!abbreviate} portalled>
      {bundleUrl === null ? (
        <Text
          as="span"
          fontFamily="mono"
          maxW="20ch"
          overflowWrap="anywhere"
          tabIndex={abbreviate ? 0 : undefined}
        >
          {label}
        </Text>
      ) : (
        <Link
          color="fg.info"
          fontFamily="mono"
          href={bundleUrl}
          maxW="20ch"
          overflowWrap="anywhere"
          rel="noopener noreferrer"
          target="_blank"
        >
          {label}
        </Link>
      )}
    </Tooltip>
  );
};
