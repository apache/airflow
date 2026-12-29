<!--
 Licensed to the Apache Software Foundation (ASF) under one
 or more contributor license agreements.  See the NOTICE file
 distributed with this work for additional information
 regarding copyright ownership.  The ASF licenses this file
 to you under the Apache License, Version 2.0 (the
 "License"); you may not use this file except in compliance
 with the License.  You may obtain a copy of the License at

   http://www.apache.org/licenses/LICENSE-2.0

 Unless required by applicable law or agreed to in writing,
 software distributed under the License is distributed on an
 "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 KIND, either express or implied.  See the License for the
 specific language governing permissions and limitations
 under the License.
 -->

# Override: release-archive-sweep — Airflow providers dist/dev

## What this overrides

Adds a sweep of the providers RC staging area in `dist/dev` to the `release-archive-sweep`
skill, following [Clean up dist/dev](../dev/README_RELEASE_PROVIDERS.md#clean-up-distdev).
Everything else in the skill, including its golden rules and hard rules, still applies.

## Sweep dist/dev/airflow/providers

- List the dated folders in `https://dist.apache.org/repos/dist/dev/airflow/providers/` with the
  number of files in each, using the read-only commands in the README section. Present the
  result before proposing any removal.
- Propose removing every dated folder except those of waves whose `[VOTE]` thread on
  `dev@airflow.apache.org` is still open. Check the thread for each folder you propose; when you
  cannot tell whether a vote is open, leave the folder and say why.
- For a folder that still holds files, check in
  `https://dist.apache.org/repos/dist/release/airflow/providers/` that none of them is the only copy
  of a released version, and list the files with the proposal.
- Emit one `svn rm -m "<message>" <url> ...` naming each folder for the release manager to run
  after confirming. Never run `svn rm` or commit to `dist` yourself.
- Keep the commands zsh-safe: quote every URL and variable, and do not rely on word splitting or
  unquoted globs.
