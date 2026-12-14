# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
from __future__ import annotations

from airflow.api_fastapi.core_api.base import BaseModel


class ConfigOption(BaseModel):
    """Config option."""

    key: str
    value: str
    source: str | None = None

    @property
    def text_format(self):
        # The source goes on its own comment line so the text output stays parseable as an ini file.
        if self.source:
            return f"# source: {self.source}\n{self.key} = {self.value}"
        return f"{self.key} = {self.value}"


class ConfigSection(BaseModel):
    """Config Section Schema."""

    name: str
    options: list[ConfigOption]

    @property
    def text_format(self):
        """
        Convert the config section to text format.

        Example:
        ```
        [section_name]
        key1 = value1
        key2 = value2
        ```
        """
        return f"[{self.name}]\n" + "\n".join(option.text_format for option in self.options) + "\n"


class Config(BaseModel):
    """List of config sections with their options."""

    sections: list[ConfigSection]

    @property
    def text_format(self):
        # convert all config sections to text
        return "\n".join(section.text_format for section in self.sections)
