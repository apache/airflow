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

SMB Filesystem
==============

Use ``ObjectStoragePath`` with SMB shares through the SMB implementation that ships with
`fsspec <https://filesystem-spec.readthedocs.io/>`__, which uses the ``smbprotocol`` package this
provider already depends on.

URL format: ``smb://connection_id@/share/path/to/file``. A connection id is required. The first part
of the path is the share. The host and port come from the connection, and a host in the URL is not
used. The Share field of the connection is not used either.

Configuration
-------------

Uses the standard Samba connection: host, port (445 by default), login and password. The
``auth_protocol`` extra sets how to authenticate, one of ``negotiate`` (the default), ``ntlm`` or
``kerberos``. With ``kerberos`` the system's ticket cache is used, login and password are optional,
and the ``kerberos`` extra of this provider is needed, for example
``pip install 'apache-airflow-providers-samba[kerberos]'``.

See :doc:`/connections` for details.

A copy within the connection runs on the server, also between shares. A move works within one share
only, since SMB cannot rename a file into another share, and it overwrites an existing file. Writing or
moving a file creates its missing folders.

Reading a file shares it with other clients. It can be read while another program writes it, which can
return a partly written file, and the read does not block that program. Pass ``share_access`` to
``open`` to change this, for example ``share_access=""`` to open the file exclusively. A copy within the
connection does not share its source for writing, so it fails while another program writes the file.

Example
-------

.. code-block:: python

    from airflow.sdk import ObjectStoragePath

    path = ObjectStoragePath("smb://my_conn@/share/data/file.csv")

    # write
    with path.open("w") as f:
        f.write("content")

    # read
    with path.open() as f:
        data = f.read()

    # list
    for p in path.parent.iterdir():
        print(p.name)

    # copy
    path.copy(ObjectStoragePath("file:///tmp/local.csv"))
