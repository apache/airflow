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

 .. NOTE TO CONTRIBUTORS:
    Please, only add notes to the Changelog just below the "Changelog" header when there
    are some breaking changes and you want to add an explanation to the users on how they
    are supposed to deal with them. The changelog is updated and maintained semi-automatically
    by release manager.

``apache-airflow-providers-huggingface``


Changelog
---------

.. note::
    When a Hugging Face connection has no password, the hook now checks
    ``HF_TOKEN`` and ``HF_HUB_TOKEN`` before falling back to the Hub SDK. To
    make requests anonymously, ensure the task environment and worker login do
    not provide a token.

0.2.0
.....

Features
~~~~~~~~

* ``Add OpenLineage Dataset Version Facet for Hugging Face Provider (#78299, #79321)``
* ``Add async metadata calls to the Hugging Face hook (#77089)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Give the new Hugging Face hook async tests specced mocks (#78494)``

0.1.1
.....

.. note::
    ``StreamDatasetOperator`` now passes ``embed_external_files=False`` to ``push_to_hub`` when the source
    is a Hub repository. Rows that reference a media file by path are published with that path, not the
    file's bytes. With `Hugging Face Datasets <https://huggingface.co/docs/datasets/>`__ 5.0 and 5.1 this
    includes a Hub image folder, which those versions stream as file references; 5.2.0 streams it as
    bytes. Set ``push_kwargs={"embed_external_files": True}`` to use the library's default as before.

Bug Fixes
~~~~~~~~~

* ``Make embedding external files opt-in for Hugging Face Hub publications (#77646)``

Doc-only
~~~~~~~~

* ``Add docstrings for missing methods for hf provider. (#77536)``
* ``Add a note about the example Dags dashboard to the Hugging Face docs (#77319)``
* ``Normalize the license header format in the provider documentation files (#75838)``
* ``Document that clearing a task deletes the stored publication state by default and when 'keep_task_state' keeps it (#76968)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):

0.1.0
.....

Initial version of the provider.
