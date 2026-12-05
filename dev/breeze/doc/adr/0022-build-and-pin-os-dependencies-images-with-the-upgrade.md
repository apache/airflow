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

<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->

- [22. Build and pin the OS-dependencies images with the upgrade](#22-build-and-pin-the-os-dependencies-images-with-the-upgrade)
  - [Status](#status)
  - [Context](#context)
  - [Decision](#decision)
  - [Alternatives considered](#alternatives-considered)
  - [Consequences](#consequences)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# 22. Build and pin the OS-dependencies images with the upgrade

Date: 2026-12-04

## Status

Accepted. Amends [ADR 21](0021-pin-os-dependencies-images.md).

## Context

[ADR 21](0021-pin-os-dependencies-images.md) pins the OS dependencies of the CI and release images
in prebuilt images. They were built daily by the "Mirror hardened base images" workflow, which also
mirrored the base images every six hours and started the `main` upgrade check whenever a tag moved -
in practice about once a day. The pins moved only in the "Upgrade important CI environment" PR, which
also carries `uv.lock`, provider, prek and other bumps, and often stays red for days.

That left a gap. A PR changing the OS-dependency scripts builds from `BASE_IMAGE`, but every *other*
build kept starting from the pinned image, built from the older scripts, until the next upgrade PR
merged. The marker in `install_os_dependencies.sh` then ran the whole changed installation again on
top of the old one. That tests additions only, and every installer has to work when run over its own
earlier result. In November and December 2026 the pins stayed unmoved for more than three weeks
while three changes to the script landed. Two installers - gdb and rustup - failed when run a second
time, and each broke the image build of every PR, Dependabot ones included, until it was fixed.

The mirror and the daily builds also produced images far more often than anything pinned them, and
the upgrade they triggered ran far more often than anyone reviewed it.

## Decision

1. **A pin is used only while it matches the tree.** The publish step sets the hash of an image's
   inputs - the scripts, repository keys, Dockerfile stage and build args, which are already in its
   tag - as the `org.apache.airflow.os-deps.inputs-hash` annotation of its index. The upgrade check
   copies it into the pin next to the digest, and does not pin an image without it. Breeze compares
   it with the hash of the tree being built and, when they differ, builds from `BASE_IMAGE`, exactly
   as a PR changing the scripts does. Installing on top of a pinned image is left to the marker, for
   whatever the hash does not cover.

2. **The pins get a PR of their own.** On `main`, a `breeze ci upgrade` that moves the
   OS-dependencies pins also opens `[main] Move the pinned OS-dependencies images`, with the same
   pins and nothing else. It is a draft, like the upgrade PR, and passes or fails on the images
   alone. Once it is merged, the same change in the upgrade PR is a no-op.

3. **The upgrade check is the only regular run of the mirror.** The mirror workflow loses its
   schedule. The upgrade check runs it and waits for it - for `main` with the OS-dependencies image
   build, for a release branch without, as only `main` pins those images - so images are mirrored
   and built right before an upgrade pins them, and the mirror no longer starts upgrade checks of its
   own. A manual run can still ask it to.

4. **The upgrade check runs twice a week** - `main` on Monday and Friday, the release branches on
   Tuesday and Thursday - and, as before, on demand before every beta and RC.

5. **`main`'s image cache follows the pins.** The registry cache PRs build from was pushed only by
   the scheduled canary, so for up to six hours after the pins, a Dockerfile or `scripts/docker/`
   changed, every PR rebased on it rebuilt the lower layers and everything above them. The "Refresh
   image registry cache" workflow now also runs on such a push to `main`, so PR image builds take
   about the same time whichever day they run, and miss the cache only for what the PR itself
   changes. Builds write their cache twice: to `cache-<platform>` as before, and to
   `cache-<platform>-<key>`, where the key hashes those inputs (breeze's `IMAGE_CACHE_KEY_INPUTS`).
   They read the keyed cache first, so a build of older inputs that finishes last - a canary that
   started before the merge, say - cannot replace the cache of the newer ones; the plain tag stays
   as the fallback for a PR that changes the inputs itself. The refresh workflow then prunes the
   keyed tags to the newest three per image and platform.

## Alternatives considered

* **Keep the daily build and auto-merge a pins PR after every build.** It keeps the pins at most a
  day behind, but means a bot PR - and a full CI run - every day, and the base images and OS
  dependencies of `main` changing daily, which is what pinning set out to avoid.
* **Only fix the installers that fail on a second run.** Each fix covers one installer; the next
  change to the script finds the next one, and a second run still never tests removals.
* **Fold the mirror into the upgrade workflow as a reusable workflow.** The mirror has to run from
  `main`, as it builds from `main`'s scripts and pushes to the shared registry, whichever branch's
  upgrade needs it, so the upgrade keeps dispatching it on `main` and waiting for it.

## Consequences

* After a change to the OS-dependency scripts, image builds install the OS dependencies from the
  apt repositories until the next pins PR merges - a few extra minutes per build for up to about
  half a week, or less when the pins PR is run on demand. No build installs them on top of an older
  image any more.
* The OS-dependencies images move at most twice a week, with `main`'s upgrade check, and the base
  image mirror with every scheduled upgrade check - `main`'s and the release branches', so a few times
  a week - and both only right before an upgrade. The upgrade check for `main` takes longer when the
  images have to be rebuilt, as it waits for the build.
* A pins file written before this change cannot be used: its pins carry no hash. It is emptied, and
  the first upgrade after the change pins annotated images. Images published before it lack the
  annotation, and as their content tags would not change, a format version in the inputs hash makes
  the first build after the change rebuild and annotate all of them.
* The upgrade pins the OS-dependencies images of both the Python patch releases it moves to and the
  ones the branch builds on now, so the pins PR works on its own, ahead of the patchlevel bump in the
  upgrade PR.
* Contributors who need a newer Python patch release mirrored straight away run the mirror workflow
  by hand, as before.
* Cache publishers need no ordering between them: a canary and a refresh of different image inputs
  write different keyed tags. Only the plain fallback tag can still be overwritten by an older build,
  and only PRs that change the image inputs themselves read it.
* Each change to the image inputs leaves a keyed cache tag per image and platform. The pruning deletes
  a package version only when all its tags are keyed cache tags, so the plain cache tag and `latest`
  are never removed with it. It needs the repository's workflows to have admin access to the
  packages; without it the deletions fail, the pruning job reports them, and nothing is removed.
