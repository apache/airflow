#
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


def is_empty_password(password: str) -> bool:
    """
    Return whether the password is empty or made only of NUL bytes.

    A password made only of NUL bytes counts as empty because ``scrypt`` and PBKDF2 hash it like the
    empty password.
    """
    return not password.strip("\x00")


def is_valid_password_format(password: str) -> bool:
    r"""
    Return whether the password is in a format that can be checked against an account.

    The password must be encodable as UTF-8, the encoding that password hashing and LDAP binds use.
    JSON can carry a lone surrogate such as ``"\ud800"``, which has no UTF-8 encoding.
    """
    try:
        password.encode("utf-8")
    except UnicodeEncodeError:
        return False
    return True
