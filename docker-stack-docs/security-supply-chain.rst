 .. Licensed to the Apache Software Foundation (ASF) under one
    or more contributor license agreements.  See the NOTICE file
    distributed with this work for additional information
    regarding copyright ownership.  The ASF licenses this file
    to you under the Apache License, Version 2.0 (the
    "License"); you may not use this file except in compliance
    with the License.  You may obtain a copy of the License at

 ..   http://www.apache.org/licenses/LICENSE-2.0

 .. Unless required by applicable law or agreed to in writing,
    software distributed under the License is distributed on an
    "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
    KIND, either express or implied.  See the License for the
    specific language governing permissions and limitations
    under the License.

Supply chain metadata
=====================

The reference images released to `Docker Hub <https://hub.docker.com/r/apache/airflow>`_ carry
supply chain metadata of the same kinds as the `Docker Hardened Images <https://dhi.io>`_ they are built
on: a list of what is installed in them, a record of how they were built, and signatures that let you
check both. Images released before this metadata was added (December 2026) do not have it; the
:doc:`changelog` names the first versions that do.

Attestations
------------

An attestation is a statement about an image - what is in it, or how it was built - bound to the image
by its digest. It follows the `in-toto <https://in-toto.io/>`_ format: a *subject* (the image digest), a
*predicate type* saying what kind of statement it is, and the *predicate*, the statement itself.

Each released image carries five of them, two stored in the image itself and three signed ones stored next
to it:

.. list-table::
   :header-rows: 1
   :widths: 18 22 20 40

   * - Attestation
     - Subject
     - Signed
     - What it tells you
   * - SBOM
     - Each platform image (``linux/amd64``, ``linux/arm64``)
     - Through the signed provenance
     - Every Debian package and Python distribution installed in the image, with versions and licenses,
       in the `SPDX <https://spdx.dev/>`_ format. BuildKit generates it while building the image.
   * - Build provenance
     - Each platform image
     - Through the signed provenance
     - How BuildKit built the image: the ``Dockerfile``, every build argument (including the Airflow
       version and the constraints used), the commit, and the digest of every image the build started
       from - among them the hardened base image.
   * - Signed provenance
     - The multi-platform image
     - Yes, with `Sigstore <https://www.sigstore.dev/>`_
     - A `SLSA <https://slsa.dev/spec/v1.0/provenance>`_ provenance issued by GitHub Actions: the
       repository, workflow, branch, commit and run that built and published the image.
   * - Signed SBOM
     - Each platform image
     - Yes, with Sigstore
     - The SBOM without its list of files: every package, with its version, license and package URL, but
       not the files each package installed.
   * - Signed VEX
     - The multi-platform image
     - Yes, with Sigstore
     - `OpenVEX <https://openvex.dev/>`_ statements on vulnerabilities that scanners report for the
       image but that do not affect it - see `VEX statements`_.

The SBOM and the build provenance are what Docker Hub, Docker Scout and other scanners read: a scanner
that finds an SBOM lists the packages from it rather than guessing them from the files of the image.
Anyone able to push an image could attach such attestations to it, though, so on their own they tell you
what an image contains, not who made it.

The signed provenance adds that. The release workflow gets a short-lived certificate from Sigstore for
the identity GitHub Actions gives it - the ``apache/airflow`` repository and the workflow file that ran -
signs the provenance with it, and records the signature in Sigstore's public transparency log. The signed
provenance is stored in Docker Hub next to the image and in GitHub's attestation store of the
``apache/airflow`` repository. Verifying it shows that the image was published by Airflow's release
workflow, from the commit it names, and has not changed since.

Its subject is the digest of the multi-platform image, whose index lists, by their digests, the image of
each platform and the attestation manifests holding the SBOM and the build provenance of each. A digest
changes with any byte of what it covers, so the SBOM and the build provenance of a verified image are
verified too.

The SBOM in the image lists every file each package installed, which makes it larger than the 16 MB a
signed GitHub attestation can hold. The signed SBOM is a copy without the files, signed for each platform
image, the same way as the signed provenance. It lists the same packages, which is what vulnerability
scanners match, and can be used without reading the image.

The image also has OCI annotations: the ``org.opencontainers.image.*`` labels of the image (version,
revision, source, creation date, license) are repeated on the multi-platform image, where registries show
them, together with ``org.opencontainers.image.base.name`` and ``org.opencontainers.image.base.digest``
naming the image the final stage of the ``Dockerfile`` is built from.

Verifying the image
-------------------

The commands below use the ``gh attestation`` command of the `GitHub CLI <https://cli.github.com/>`_.
With ``--bundle-from-oci`` it reads the signed provenance from Docker Hub, next to the image, instead of
from GitHub's attestation store.

A tag can be moved to another image at any time, so work with the digest of the image: look it up once,
then verify, deploy and inspect that digest.

.. code-block:: bash

    DIGEST=$(docker buildx imagetools inspect apache/airflow:3.5.0-python3.13 \
        --format '{{json .Manifest}}' | jq -r .digest)

Verify that the image was published by Airflow's release workflow:

.. code-block:: bash

    gh attestation verify "oci://docker.io/apache/airflow@${DIGEST}" \
        --repo apache/airflow \
        --signer-workflow apache/airflow/.github/workflows/release_single_dockerhub_image.yml \
        --bundle-from-oci

``--repo`` alone accepts any workflow of the repository; ``--signer-workflow`` narrows it to the one that
releases images. Use ``apache/airflow@${DIGEST}`` in your deployments, so the image you verified is the
image you run.

To see what was verified - the workflow, branch and commit the image was built from, and the run that
published it - add ``--format json``:

.. code-block:: bash

    gh attestation verify "oci://docker.io/apache/airflow@${DIGEST}" \
        --repo apache/airflow \
        --signer-workflow apache/airflow/.github/workflows/release_single_dockerhub_image.yml \
        --bundle-from-oci --format json \
        | jq '.[0].verificationResult.signature.certificate'

The SBOM and the build provenance of the verified image are read from the same digest:

.. code-block:: bash

    docker buildx imagetools inspect "apache/airflow@${DIGEST}" \
        --format '{{ json (index .SBOM "linux/amd64").SPDX }}'

The signed SBOM is verified against the digest of one platform image, with its predicate type. The SBOM
is in the ``predicate`` of the verified statement:

.. code-block:: bash

    PLATFORM_DIGEST=$(docker buildx imagetools inspect "apache/airflow@${DIGEST}" --raw \
        | jq -r '.manifests[] | select(.platform.os == "linux" and .platform.architecture == "amd64")
                 | .digest')

    gh attestation verify "oci://docker.io/apache/airflow@${PLATFORM_DIGEST}" \
        --repo apache/airflow \
        --signer-workflow apache/airflow/.github/workflows/release_single_dockerhub_image.yml \
        --predicate-type https://spdx.dev/Document/v2.3 \
        --bundle-from-oci --format json \
        | jq '.[0].verificationResult.statement.predicate'

To keep the signed provenance - for example with the records of a deployment - save it to a file, named
after the digest of the image, and verify against the file later with ``--bundle``:

.. code-block:: bash

    gh attestation download "oci://docker.io/apache/airflow@${DIGEST}" --repo apache/airflow

    gh attestation verify "oci://docker.io/apache/airflow@${DIGEST}" \
        --repo apache/airflow \
        --signer-workflow apache/airflow/.github/workflows/release_single_dockerhub_image.yml \
        --bundle "${DIGEST}.jsonl"

Reading the SBOM and the build provenance
-----------------------------------------

Show the build provenance and the SBOM of the ``linux/amd64`` image:

.. code-block:: bash

    docker buildx imagetools inspect apache/airflow:3.5.0-python3.13 --format '{{ json .Provenance }}'
    docker buildx imagetools inspect apache/airflow:3.5.0-python3.13 \
        --format '{{ json (index .SBOM "linux/amd64").SPDX }}'

``docker scout sbom apache/airflow:3.5.0-python3.13`` lists the packages from the SBOM, and
``docker scout cves`` checks them for known vulnerabilities.

VEX statements
--------------

A scanner matches the versions of the packages it finds against vulnerability databases. It cannot tell
whether the vulnerable code is actually in the image. A VEX statement records the answer for one
vulnerability and one package: ``not_affected``, with the reason.

The release workflow publishes VEX statements only where the vulnerable code is not in the image at all.
They are kept in
`vex-statements.json <https://github.com/apache/airflow/blob/main/.github/actions/attest-prod-image/vex-statements.json>`_,
with the reason for each. For example, ``pip`` bundles the ``pkg_resources`` module of ``setuptools``
70.3.0 and declares ``setuptools`` 70.3.0 in its own SBOM, so scanners report the vulnerabilities of that
version of ``setuptools``, although the modules they are in are not part of ``pip``.

Docker Scout reads the statements and leaves these vulnerabilities out of its results. The signed copy
can be verified like the signed provenance, with its predicate type:

.. code-block:: bash

    gh attestation verify "oci://docker.io/apache/airflow@${DIGEST}" \
        --repo apache/airflow \
        --signer-workflow apache/airflow/.github/workflows/release_single_dockerhub_image.yml \
        --predicate-type https://openvex.dev/ns/v0.2.0 \
        --bundle-from-oci --format json \
        | jq '.[0].verificationResult.statement.predicate'

A statement does not make a vulnerability go away from an image released before it was written: VEX
statements are published with each release and apply to the images of that release.

What the attestations do not tell you
-------------------------------------

The signatures prove where an image comes from and that it has not changed; they do not make it free of
vulnerabilities. Released images are not rebuilt when vulnerabilities are found in their dependencies -
see :doc:`security-release-time` and :doc:`security-scan-results`. The SBOM lists what BuildKit's scanner
finds in the image; software installed without a package manager's metadata, such as files bundled inside
another distribution, may be missing from it.

What comes from the base image
------------------------------

The hardened base image has supply chain metadata of its own, published by Docker: its SBOM,
provenance, signatures and VEX statements, which say which vulnerabilities reported for its packages do
not affect it. The Airflow image does not copy them: the build provenance of the Airflow image records the
digest of the base image, where they can be looked up. The VEX statements Airflow publishes cover only
what the Airflow image adds to its base image.
