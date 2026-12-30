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

# Override: release-promote — Airflow providers waves

## What this overrides

Adds the `dist/dev` cleanup to the promotion of an Airflow providers wave, as described in
[Publish release to SVN](../dev/README_RELEASE_PROVIDERS.md#publish-release-to-svn), and chooses how to
promote a wave voted on in ATR. Everything
else in the skill, including its golden rules and hard rules, still applies.

## Waves voted on in ATR

Follow [Publish a wave voted on in ATR](../dev/README_RELEASE_PROVIDERS.md#publish-a-wave-voted-on-in-atr).
First establish from the vote result whether any provider was excluded:

- None was excluded: emit the steps that publish from ATR.
- Some were excluded: tell the release manager to cancel the vote in ATR once the voted files are
  downloaded, and emit the steps that commit the files by hand. Do not emit
  `atr vote resolve ... passed`, `atr announce` or a publish from ATR, because ATR cannot leave out the
  excluded providers.

Such a wave has no folder in `dist/dev`, so skip the next section.

## Remove the wave's folder from dist/dev

- A providers wave is staged in one folder, `dev/airflow/providers/<YYYY-MM-DD>/`, named by the
  wave's preparation date. The `svn mv` of the released files to `release/airflow/providers/`
  empties it but leaves the folder behind.
- After the `svn mv` commands, emit `ls -A "${SOURCE_DIR}"`, which must print nothing, and then
  `svn rm "${SOURCE_DIR}"`, so the folder is removed in the same `svn commit` as the release.
  If the listing shows files, stop and report them: they were neither released nor removed.
- Providers dropped from the wave during the vote are removed from the folder before the
  `svn mv`, as the README describes, so they do not block the cleanup.
- Emit the commands for the release manager to run. Never run `svn` or commit to `dist` yourself.

## Waves that are not released

When a wave's vote fails or is cancelled, or the wave is replaced by a new one, promotion never
runs. Point the release manager to
[Clean up dist/dev](../dev/README_RELEASE_PROVIDERS.md#clean-up-distdev) for that wave's folder,
and to [`release-archive-sweep.md`](release-archive-sweep.md) for anything else left behind.
Do not propose deleting the wave tag or its RC tags: they stay as the record of the candidate.
