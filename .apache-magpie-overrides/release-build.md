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

# Apache Airflow — release-build configuration (providers train)

Build and verification facts for a providers wave, read by `release-verify-rc`.
Scope and source of truth are the same as in
[`release-management-config.md`](release-management-config.md): providers train
only, taken from [`dev/README_RELEASE_PROVIDERS.md`](../dev/README_RELEASE_PROVIDERS.md).

## Source archive

| Key | Value |
|---|---|
| `source_archive_method` | `custom` |
| `source_archive_format` | `tar.gz` |
| `source_archive_prefix` | `apache_airflow_providers-<YYYY-MM-DD>` |

The source tarball is produced by Breeze, not by `repro-archive`; Breeze honours
the `export-ignore` entries in the root `.gitattributes`.

## Build invocation

Run at the `providers/<YYYY-MM-DD>` tag:

```bash
breeze release-management prepare-provider-distributions --include-removed-providers \
  --distribution-format both --version-suffix ""
breeze release-management prepare-tarball --tarball-type apache_airflow_providers \
  --version "<YYYY-MM-DD>"
```

## Convenience artefacts

```yaml
convenience_artefacts:
  - name: apache_airflow_providers_<provider>-<version>-py3-none-any.whl
    kind: wheel
    staging: dist-dev
    reproducibility: byte-identical
    publish_channel: pypi
  - name: apache_airflow_providers_<provider>-<version>.tar.gz
    kind: sdist
    staging: dist-dev
    reproducibility: byte-identical
    publish_channel: pypi
```

Both are built by the second command of the build invocation above.

They declare no `version_scheme`. Each provider has its own version, and an artefact without a
`version` takes the release version, which for a wave is its date: `version_scheme: python` would
then reject `<YYYY-MM-DD>` as a package version. Pre-flight warns that the versions are not
validated; the version check of each provider is the SVN check in
[release-verify-rc override, Step 1a](release-verify-rc.md#step-1a--svn-check-against-the-vote-required),
which compares every staged file with the PyPI links in the vote email.

## Source-tree validators

None configured.

## Expected artefact list

- `apache_airflow_providers-*-source.tar.gz`, canonical source artefact (required, signed, checksummed).
- `apache_airflow_providers_*.tar.gz`, convenience sdist, one per provider (required, signed, checksummed).
- `apache_airflow_providers_*-py3-none-any.whl`, convenience wheel, one per provider (required, signed, checksummed).

The list comes first because the loader reads the section's first block as the list. The files are
uploaded to the wave's ATR candidate, or staged in the wave's folder under `dev/airflow/providers/`
on dist.apache.org for an SVN wave. Step 1 matches each entry as an `fnmatch` glob, so entries carry
no placeholders.

Because the source entry is a glob, pass the real unpacked directory to
`release-management verify-rc args`, e.g.
`--unpacked-dir apache_airflow_providers-2026-11-10-source`.

The globs only prove that one sdist and one wheel are staged. That every
provider in the vote has both is the SVN check in
[release-verify-rc override, Step 1a](release-verify-rc.md#step-1a--svn-check-against-the-vote-required).

## Digest set

- `sha512`, required.

## Reproducibility checks

| Key | Value |
|---|---|
| `reproducibility_source` | `on` |
| `reproducibility_binaries` | `byte-identical` |

Rebuild with the build invocation at the tag and compare byte-for-byte, per
[`README_RELEASE_PROVIDERS.md` § Reproducible package builds checks](../dev/README_RELEASE_PROVIDERS.md#reproducible-package-builds-checks).

## Binary-exclude list

Baseline only; no additional globs or accepted exceptions.

## Apache RAT configuration

- **RAT excludes file:** `.rat-excludes` at the repository root.
- **RAT config file:** none. RAT runs as the standalone jar, not through Maven, per
  [README_RELEASE_PROVIDERS.md § Licence check](../dev/README_RELEASE_PROVIDERS.md#licence-check):
  download the apache-rat-0.18 binary tarball from archive.apache.org, check its sha512, unpack the
  source tarball, and run:

```bash
java -jar apache-rat-0.18/apache-rat-0.18.jar --input-exclude-file <unpacked-source>/.rat-excludes <unpacked-source>/
```

The list above names no other file on purpose: the loader takes the first backticked token that is
not the excludes file as the RAT config path.
