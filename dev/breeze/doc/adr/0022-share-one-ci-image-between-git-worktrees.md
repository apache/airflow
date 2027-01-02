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

- [22. Share one CI image between git worktrees](#22-share-one-ci-image-between-git-worktrees)
  - [Status](#status)
  - [Context](#context)
  - [Decision](#decision)
  - [Consequences](#consequences)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# 22. Share one CI image between git worktrees

Date: 2026-12-22

## Status

Proposed

Builds on [19. Isolate Docker resources per git worktree](0019-isolate-docker-resources-per-git-worktree.md)

## Context

The CI image takes a lot of disk space when a contributor works with many git worktrees, for example with
several coding agents in parallel:

* **Every version of the image is almost a full copy.** The image is about 12.5 GB. All third-party
  packages are installed in one layer, so another version adds about 7.5 GB, even if only one package
  changed.
* **New versions keep coming.** `uv.lock` on `main` changed 33 times in the last 30 days. The 32 worktrees
  on the machine measured for this decision would need 12 different images, about 98 GB in total
  (calculated).
* **Breeze does not remove old images on its own.** Since
  [#78380](https://github.com/apache/airflow/pull/78380) it lists the unused ones, but contributors have to
  remove them by hand.
* **Keeping only the latest image has its own cost.** Worktrees on other commits have to rebuild it, or they
  run with package versions that do not match their own `uv.lock`.

The CI image used to install the dependencies from the tip of the branch first, so that later builds
could reuse that layer. [#45266](https://github.com/apache/airflow/pull/45266) removed it, because `uv`
made rebuilds fast enough. This decision brings a shared base back to save disk space.

The goal is to store the same content only once, however many worktrees there are. Every worktree still has to
run with the versions from its own `uv.lock`, and reopening it must not need a rebuild or another sync.

## Decision

Worktrees of the same target branch and Python version share one CI image as their base. Breeze stores
only the packages in which a worktree differs from that base. When the container starts, it mounts them
over `/usr` with overlayfs.

### Layers

From top to bottom:

| Layer | Stored in | How many |
|---|---|---|
| Writable layer, for changes made inside the container | Docker volume | one per worktree |
| Difference between the worktree and the base, read-only | folder in the volume of the package store | one per worktree |
| Package store, read-only | Docker volume | one per machine |
| Base | CI image | one per target branch and Python version |

In this example both worktrees need a newer `modal` than the base has, and worktree B also needs another
`cadwyn`. The store has one copy of each:

```mermaid
flowchart TB
    subgraph B["Worktree B"]
        B4["Writable layer"] --> B3["Difference<br/>modal 1.7.1<br/>cadwyn 8.2.0"]
    end
    subgraph A["Worktree A"]
        A4["Writable layer"] --> A3["Difference<br/>modal 1.7.1"]
    end
    A3 -- mounted over --> Base["Base (CI image)<br/>Python<br/>system packages<br/>most dependencies"]
    B3 -- mounted over --> Base
    A3 -. hardlinks to .-> Store[("Package store<br/>modal 1.7.1<br/>cadwyn 8.2.0")]
    B3 -. hardlinks to .-> Store
```

`uv sync` decides what goes where. A package that the base has in the right version is not stored again.
Any other package goes to the package store, and the difference contains hardlinks to it. Two worktrees
that need the same package therefore share one copy. A package that the worktree does not have is hidden
by the overlay.

The writable layer protects the store. Because of the hardlinks, editing an installed package in place
would otherwise change it for every worktree.

### Preparation

Breeze runs `uv sync` when a worktree starts for the first time, and again when its `uv.lock` or its base
changes. Other starts only mount what is already there.

When the difference changes, Breeze also empties the writable layer, because old files in it could hide the
new versions. Packages that were installed by hand have to be installed again.

### Permissions

The base is part of the image, so only the container itself can mount something over it. This needs two
settings that Docker does not give by default:

* the `SYS_ADMIN` capability;
* `apparmor=unconfined`, because Docker's default AppArmor profile refuses mounts even with `SYS_ADMIN`.

The entrypoint drops `SYS_ADMIN` right after mounting, before it runs anything else.

If Docker refuses the mount, `uv sync` runs at every start instead. Behind the gateway that agent
sandboxes put in front of Docker, Breeze does not ask for these settings and behaves as it does today.

A start of the container then looks like this:

```mermaid
flowchart TD
    Allowed(["Can the container mount?"]) -- no --> Every["Run uv sync<br/>at every start"]
    Allowed -- yes --> Ready(["Is there a difference for<br/>this uv.lock and base?"])
    Ready -- no --> Sync["Run uv sync once and<br/>keep the difference"]
    Ready -- yes --> Mount["Mount the layers over /usr,<br/>then drop SYS_ADMIN"]
    Sync --> Mount
    Mount --> Shell["Run the command"]
    Every --> Shell
```

### Replacing the base

The base is installed from the `uv.lock` of the target branch, not from the one in the worktree. Breeze
builds a new base when a worktree on the machine has merged a commit of the target branch where:

* the pinned Python or OS dependencies images changed, or
* `uv.lock` is more than 100 packages away from the current base, or
* `AIRFLOW_CI_BUILD_EPOCH` in `Dockerfile.ci` was increased. Maintainers can use it to force a new base.

All worktrees of that target branch and Python version then move to the new base, including those that have
not merged that commit. Otherwise the old base, another 12.5 GB, would have to stay until the last of them has
merged it. Breeze never goes back to an older base.

At its next start, each worktree prepares its difference again. Worktrees from before a large update then
differ from the base in many packages, but the store has each of them only once. Three of the measured
worktrees are about 240 packages behind. Separate copies for these three would take 8.1 GB, while the store
and the differences of all 32 worktrees take 4.0 GB.

Replayed over the last 90 days of `main`, this rule gives 8 bases, and `main` is never more than 99 packages
away from the latest one.

### Cleanup

Breeze removes the difference and the writable layer together with their worktree, as in ADR 19. A replaced
base is removed when no container uses it any more, and a package when no difference links to it. Nothing is
removed only because it is old.

### Scope

This applies to local development with Breeze. The images and containers used in CI and the PROD image do
not change.

### Alternatives considered

The sizes are for the same 32 worktrees and include one base image. The decision above takes about 16.5 GB.

* **A virtual environment of symlinks for each worktree**, pointing into the image and into the package
  store. A prototype works with Docker's default permissions. It takes 178 MiB of links per worktree,
  about 22 GB in total (estimated). Packages from the store cannot be edited in place, and edits to
  packages from the image are lost when the container stops. This is the best option if the two settings
  above are not acceptable.
* **Only the package store, with a smaller local image.** It needs no extra permissions and takes about
  19 GB (estimated). It adds a second kind of CI image, and the first start downloads every package, which
  took about 9 minutes.
* **An image for each set of versions, on a shared base layer.** The first layer has the dependencies of the
  target branch and changes only with the pinned Python and OS dependencies images. The second layer runs
  `uv sync`. This uses only standard image layers and needs no extra permissions, but takes about 28 GB
  (calculated). Every set of versions needs a build, and two images cannot share a package that the base does
  not have. After an update of the pinned images, the old first layer has to stay for the worktrees that have
  not merged it. If they moved to the new one, each different `uv.lock` would store its older packages again.
* **`uv sync` at every start, without keeping the result.** This is the smallest change, but every start
  repeats the work. A worktree that is far from the image writes about 2.5 GB each time. It is only the
  fallback for when the mount is refused.

## Consequences

* Differences and the package store took 4.0 GB for 32 worktrees, on top of a 12.5 GB base. Another target
  branch or Python version needs its own base, up to 12.5 GB.
* After the base is replaced, every worktree has to sync once more. Worktrees that have not merged the update
  run with newer system packages than their own commit has. In the test, all 32 worktrees synced on one base,
  and the 114 Dag tests of the oldest one passed.
* A worktree is ready in a few seconds when it is reopened. The first start takes longer when the worktree
  is far from the base. One that was a month old took about 8 minutes, mostly for downloads.
* On Linux, the development container runs without AppArmor. `docker exec` sessions still have `SYS_ADMIN`,
  because Docker gives them the capabilities that the container was created with. The Breeze container
  already has access to the Docker socket, so it could control the Docker daemon before this change too.
* Changes to `Dockerfile.ci` or the installation scripts on the target branch no longer rebuild the image on
  their own. Until the base is replaced, a worktree can run with an older version of a tool from the image,
  such as `pnpm`. If a change has to reach everyone at once, the same commit can increase
  `AIRFLOW_CI_BUILD_EPOCH`. `breeze ci-image build` still builds the image from the worktree.
