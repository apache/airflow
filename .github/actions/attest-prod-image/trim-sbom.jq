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
# Removes the files from an SPDX 2.3 SBOM, and the relationships that name them, keeping every package.
# The file entries make up half of the SBOM of a PROD image and push it over the 16MB a signed
# attestation can hold. A package whose files were analysed loses its verification code, as it is
# computed over files the document no longer lists.
(reduce (.files // [])[].SPDXID as $id ({}; .[$id] = true)) as $files
| del(.files)
| .relationships |= map(select(($files[.spdxElementId] or $files[.relatedSpdxElement]) | not))
| .packages |= map(if .filesAnalyzed then .filesAnalyzed = false | del(.packageVerificationCode) else . end)
