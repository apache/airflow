<!-- SPDX-License-Identifier: Apache-2.0
     https://www.apache.org/licenses/LICENSE-2.0 -->

# Verify CI image install filtering

Use when provider exclusions affect CI image installation, either during interpreter addition or a provider-only amendment. Keep metadata generation in [the provider workflow](provider-compatibility.md#4-regenerate-provider-support-metadata); this procedure verifies the install boundary.

## Why metadata exclusions are insufficient

`excluded-python-versions` produces provider `Requires-Python` exclusions and marker-gated root dependencies. The filtered CI install uses those manifests to select workspace members and their dependencies. The ordinary `uv sync --all-packages --group ci-image` path selects every member, so the installer uses it when the image interpreter can install every provider. `EXCLUDED_PROVIDERS` controls test selection.

## Follow the image install path

The owning installer is [install_airflow_when_building_images.sh](../../../../scripts/docker/install_airflow_when_building_images.sh), with [filter_ci_install_set.py](../../../../scripts/docker/filter_ci_install_set.py) resolving the kept members' requirements.

1. `has_providers_excluded_for_python` calls the helper with `--root <sources> --probe`. The helper evaluates provider `Requires-Python` against the full image interpreter version. Exit `0` selects filtering, `10` selects ordinary sync, and any other result fails the build.
2. `prepare_filtered_install_set` calls the helper with `--packages <file> --editables <file> --uv-pip-config <file>`. The helper writes the kept package names and editable directories, along with the pip configuration for build isolation and cooldown settings. For a probe outside the target image, pass `--python-version <major.minor.patch>` explicitly.
3. The installer runs `uv export --frozen --group ci-image --no-emit-workspace`, passing one `--package` per kept member. The export contains the third-party closure from `uv.lock`, including environment markers and artifact hashes.
4. The installer uses `uv pip install --exact --no-deps --require-hashes` with the export and generated pip configuration. It forces source builds of `lxml` and `xmlsec`, installs the kept members as editables with `--no-deps`, then runs `uv pip check`.

When exclusions apply, the frozen build checks the committed lock and re-locks a stale one only when fallback is enabled. An upgrade build resolves with `uv lock --resolution highest` before exporting the filtered set. The earlier third-party-only image layer skips installation when filtering requires the full workspace sources.

`uv pip check` checks declared `Requires-Python` as well as dependencies. When a dependency's Python bound fails this check, trace each kept member that requests it. Exclude the owning provider or apply a marker-scoped split to the extra that requests the package. Preserve required dependencies of every advertised profile.

## Prove the exclusion at the image boundary

Save the lock export, kept packages, editables, and build logs under `files/`. Verify the following on Linux amd64 and arm64.

- Excluded providers are absent from editables, and their recorded incompatible third-party dependencies are absent from requirements and the installed image. Repair any retained member that still requests a blocker.
- Kept members appear in the editable set. Their required runtime, dev, and extra dependencies install at the pins selected by the lock for the target environment.
- For new-interpreter activation, apply [the wheel audit](readiness-preflight.md#4-detect-dependencies-without-target-wheels), preferring compatible upgrades and target-specific floors before exclusions.
- [Helper tests](../../../../scripts/tests/docker/test_filter_ci_install_set.py) cover member selection and the generated pip configuration. [Installer tests](../../../../scripts/tests/docker/test_install_airflow_when_building_images.py) cover the probe, filtered export, hash-checked install, and the frozen and upgrade paths.
- Frozen builds, `uv pip check`, imports, and relevant test collection pass on both architectures. Diagnose the first error with `breeze ci-image build --python <minor> --platform <platform> --no-upgrade-on-failure --answer yes`.
- Required upgrade builds and affected existing interpreters pass before merge.

**Gate:** current evidence establishes target membership, metadata compatibility, image builds, and affected existing-interpreter regressions. Metadata checks or resolver success alone do not establish a usable image.
