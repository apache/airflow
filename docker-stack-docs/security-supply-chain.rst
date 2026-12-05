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
the same kinds of supply chain metadata as the `Docker Hardened Images <https://dhi.io>`_ they are built
on. Images released before Airflow 3.5.0 do not have it.

What a released image carries
-----------------------------

* **SBOM** - a Software Bill of Materials in the SPDX format for each platform of the image, listing the
  Debian packages and the Python distributions installed in it. Docker Hub, Docker Scout and other
  scanners read it instead of guessing the content of the image from its files.
* **Provenance** - a SLSA provenance attestation describing how the image was built: the
  ``Dockerfile``, every build argument, the commit it was built from, and the digests of the images the
  build started from, including the hardened base image.
* **OCI annotations** - the ``org.opencontainers.image.*`` labels of the image (version, revision,
  source, creation date, license) are also set as annotations of the multi-platform image, together with
  ``org.opencontainers.image.base.name`` and ``org.opencontainers.image.base.digest`` naming the image the
  final stage of the ``Dockerfile`` is built from.
* **Signed attestations** - the provenance of the image and the SBOM of each of its platforms are also
  signed with `Sigstore <https://www.sigstore.dev/>`_ in the GitHub Actions workflow that releases the
  image, and pushed to Docker Hub next to it. The signature proves that the image was built by that
  workflow in the ``apache/airflow`` repository.

Inspecting and verifying the image
----------------------------------

Show the provenance and the SBOM of the ``linux/amd64`` platform of an image:

.. code-block:: bash

    docker buildx imagetools inspect apache/airflow:3.5.0 --format '{{ json .Provenance }}'
    docker buildx imagetools inspect apache/airflow:3.5.0 \
        --format '{{ json (index .SBOM "linux/amd64").SPDX }}'

Verify the signed provenance of an image with the `GitHub CLI <https://cli.github.com/>`_:

.. code-block:: bash

    gh attestation verify oci://docker.io/apache/airflow:3.5.0 --repo apache/airflow

The signed SBOM is attached to each platform of the image, so it is verified against the image of
that platform:

.. code-block:: bash

    gh attestation verify oci://docker.io/apache/airflow@<digest of the linux/amd64 image> \
        --repo apache/airflow --predicate-type https://spdx.dev/Document/v2.3

What comes from the base image
------------------------------

The hardened base image has supply chain metadata of its own, published by Docker: its SBOM,
provenance, signatures and VEX statements, which say which vulnerabilities reported for its packages do
not affect it. The Airflow image does not copy them: the provenance of the Airflow image records the
digest of the base image, where they can be looked up. Airflow does not publish VEX statements for its
own images.
