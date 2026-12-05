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

Each released image carries four of them, two stored in the image itself and two signed ones stored next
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
     - No - part of the image index, so pinned by the image digest
     - Every Debian package and Python distribution installed in the image, with versions and licenses,
       in the `SPDX <https://spdx.dev/>`_ format. BuildKit generates it while building the image.
   * - Build provenance
     - Each platform image
     - No - part of the image index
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
     - The same SPDX SBOM as above, signed in the workflow that released the image.

The unsigned attestations are what Docker Hub, Docker Scout and other scanners read: a scanner that
finds an SBOM lists the packages from it rather than guessing them from the files of the image.
Anyone able to push an image could attach such attestations to it, though, so they tell you what an
image contains, not who made it.

The signed attestations add that. The release workflow gets a short-lived certificate from Sigstore for
the identity GitHub Actions gives it - the ``apache/airflow`` repository and the workflow file that ran -
signs the attestations with it, and records the signature in Sigstore's public transparency log. The
attestations are stored in Docker Hub next to the image and in GitHub's attestation store of the
``apache/airflow`` repository. Verifying them shows that the image was published by Airflow's release
workflow, from the commit they name, and has not changed since.

The image also has OCI annotations: the ``org.opencontainers.image.*`` labels of the image (version,
revision, source, creation date, license) are repeated on the multi-platform image, where registries show
them, together with ``org.opencontainers.image.base.name`` and ``org.opencontainers.image.base.digest``
naming the image the final stage of the ``Dockerfile`` is built from.

Verifying the signed attestations
---------------------------------

The commands below use the ``gh attestation`` command of the `GitHub CLI <https://cli.github.com/>`_.
With ``--bundle-from-oci`` it reads the attestations from Docker Hub, next to the image, instead of from
GitHub's attestation store.

Verify that an image was published by Airflow's release workflow:

.. code-block:: bash

    gh attestation verify oci://docker.io/apache/airflow:3.5.0-python3.13 \
        --repo apache/airflow \
        --signer-workflow apache/airflow/.github/workflows/release_single_dockerhub_image.yml \
        --bundle-from-oci

``--repo`` alone accepts any workflow of the repository; ``--signer-workflow`` narrows it to the one that
releases images. The command resolves the tag to its digest first, so it checks the image the tag points
to now. Pin images by that digest in your deployments, so the image you verified is the image you run:

.. code-block:: bash

    docker buildx imagetools inspect apache/airflow:3.5.0-python3.13 --format '{{json .Manifest}}' \
        | jq -r .digest

To see what the provenance says - for example the commit and the branch the image was built from - add
``--format json``:

.. code-block:: bash

    gh attestation verify oci://docker.io/apache/airflow:3.5.0-python3.13 \
        --repo apache/airflow --bundle-from-oci --format json \
        | jq '.[0].verificationResult.statement.predicate.buildDefinition'

The signed SBOM is attached to each platform image, so it is verified against the digest of that
platform. List the platform digests, then verify the SBOM of one of them:

.. code-block:: bash

    docker buildx imagetools inspect apache/airflow:3.5.0-python3.13 --raw \
        | jq -r '.manifests[] | select(.platform.os == "linux") | "\(.platform.architecture) \(.digest)"'

    gh attestation verify oci://docker.io/apache/airflow@sha256:<digest of the linux/amd64 image> \
        --repo apache/airflow --bundle-from-oci \
        --predicate-type https://spdx.dev/Document/v2.3

To keep the attestations - for example with the records of a deployment - save them to a file, named
after the digest of the image, and verify against the file later with ``--bundle``:

.. code-block:: bash

    gh attestation download oci://docker.io/apache/airflow:3.5.0-python3.13 --repo apache/airflow

    gh attestation verify oci://docker.io/apache/airflow:3.5.0-python3.13 \
        --repo apache/airflow --bundle sha256:<digest>.jsonl

Reading the unsigned attestations
---------------------------------

Show the build provenance and the SBOM of the ``linux/amd64`` image:

.. code-block:: bash

    docker buildx imagetools inspect apache/airflow:3.5.0-python3.13 --format '{{ json .Provenance }}'
    docker buildx imagetools inspect apache/airflow:3.5.0-python3.13 \
        --format '{{ json (index .SBOM "linux/amd64").SPDX }}'

``docker scout sbom apache/airflow:3.5.0-python3.13`` lists the packages from the SBOM, and
``docker scout cves`` checks them for known vulnerabilities.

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
digest of the base image, where they can be looked up. Airflow does not publish VEX statements for its
own images.
