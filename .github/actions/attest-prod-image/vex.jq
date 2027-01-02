# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
#
# Turns vex-statements.json into an OpenVEX 0.2.0 document for one released image. Every statement
# names the image by its tag, by the digest of the multi-platform image and by the digest of each
# platform image: scanners match the product against the image they analyse, which is usually one
# platform image, and the other tags of the same image share its digests. A statement only covers
# the subcomponents it lists, never the whole image.
# Arguments: $repo (apache/airflow), $tag, $digest (sha256:...), $platform_digests (JSON array of
# sha256:... digests) and $timestamp (RFC 3339).
[("pkg:docker/\($repo)@\($tag)"), (($digest, $platform_digests[]) | "pkg:docker/\($repo)@\(.)")] as $images
| {
    "@context": "https://openvex.dev/ns/v0.2.0",
    "@id": "https://openvex.dev/docs/public/vex-\($digest | ltrimstr("sha256:"))",
    "author": "Apache Airflow <dev@airflow.apache.org>",
    "timestamp": $timestamp,
    "version": 1,
    "statements": map(
      . as $statement
      | {
          "vulnerability": .vulnerability,
          "products": [$images[] | {"@id": ., "subcomponents": [$statement.subcomponents[] | {"@id": .}]}],
          "status": .status,
          "justification": .justification,
          "impact_statement": .impact_statement
        }
    )
  }
