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

import json
from typing import cast

from fastapi import HTTPException, status
from fastapi.exceptions import RequestValidationError
from pydantic import ValidationError
from sqlalchemy import select

from airflow._shared.secrets_masker import merge
from airflow.api_fastapi.core_api.datamodels.common import (
    BulkActionNotOnExistence,
    BulkActionOnExistence,
    BulkActionResponse,
    BulkCreateAction,
    BulkDeleteAction,
    BulkUpdateAction,
)
from airflow.api_fastapi.core_api.datamodels.variables import (
    VariableBody,
    VariableBodyPartial,
)
from airflow.api_fastapi.core_api.services.public.common import BulkService
from airflow.models.variable import Variable


def update_orm_from_pydantic(
    old_variable: Variable, patch_body: VariableBody, update_mask: list[str] | None
) -> Variable:
    """
    Update an existing Variable.

    :param old_variable: The existing Variable ORM object to update.
    :param patch_body: The patch request body containing fields to update.
    :param update_mask: List of fields to update. If None, all provided fields will be updated.
    :return: The updated Variable object.
    :raises HTTPException: If attempting to update restricted fields (e.g., ``key``).
    """
    if update_mask:
        fields_to_update = patch_body.model_fields_set & set(update_mask)
        try:
            VariableBodyPartial(**patch_body.model_dump(include=fields_to_update))
        except ValidationError as e:
            raise RequestValidationError(errors=e.errors())
    else:
        try:
            VariableBody(**patch_body.model_dump())
        except ValidationError as e:
            raise RequestValidationError(errors=e.errors())
    non_update_fields = {"key"}

    # The UI edit form is filled from the redacted response, so saving it unchanged would otherwise
    # write ``***`` over every sensitive field.
    if (
        "value" in patch_body.model_fields_set
        and (not update_mask or "value" in update_mask)
        and isinstance(patch_body.value, str)
        and (old_value := old_variable.val) is not None
    ):
        try:
            new_obj, old_obj = json.loads(patch_body.value), json.loads(old_value)
        except json.JSONDecodeError:
            merged_value = merge(patch_body.value, old_value, old_variable.key)
        else:
            merged = merge(new_obj, old_obj, old_variable.key)
            # Keep the caller's formatting when there was nothing to restore. indent=2 matches VariableBody.
            merged_value = patch_body.value if merged == new_obj else json.dumps(merged, indent=2)
        patch_body = patch_body.model_copy(update={"value": merged_value})

    # Apply patch via utility
    return cast(
        "Variable",
        BulkService.apply_patch_with_update_mask(
            model=old_variable,
            patch_body=patch_body,
            update_mask=update_mask,
            non_update_fields=non_update_fields,
        ),
    )


class BulkVariableService(BulkService[VariableBody]):
    """Service for handling bulk operations on variables."""

    def categorize_keys(self, keys: set) -> tuple[dict, set, set]:
        """Categorize the given keys into matched_keys and not_found_keys based on existing keys."""
        existing_variables = self.session.execute(select(Variable).filter(Variable.key.in_(keys))).scalars()
        existing_variables_dict = {variable.key: variable for variable in existing_variables}
        matched_keys = set(existing_variables_dict.keys())
        not_found_keys = keys - matched_keys
        return existing_variables_dict, matched_keys, not_found_keys

    def handle_bulk_create(self, action: BulkCreateAction, results: BulkActionResponse) -> None:
        """Bulk create variables."""
        to_create_keys = {variable.key for variable in action.entities}
        _, matched_keys, not_found_keys = self.categorize_keys(to_create_keys)

        try:
            if action.action_on_existence == BulkActionOnExistence.FAIL and matched_keys:
                raise HTTPException(
                    status_code=status.HTTP_409_CONFLICT,
                    detail=f"The variables with these keys: {matched_keys} already exist.",
                )
            if action.action_on_existence == BulkActionOnExistence.SKIP:
                create_keys = not_found_keys
            else:
                create_keys = to_create_keys

            for variable in action.entities:
                if variable.key in create_keys:
                    # VariableBody already JSON-encodes non-string values, so no serialize_json here.
                    if action.action_on_existence == BulkActionOnExistence.OVERWRITE:
                        Variable.set(
                            key=variable.key,
                            value=variable.value,
                            description=variable.description,
                            session=self.session,
                        )
                    else:
                        # Insert, not upsert: a database whose collation finds a row for a key that
                        # did not match above (MySQL ignores case and trailing spaces) must reject it
                        # rather than overwrite that row.
                        self.session.add(
                            Variable(key=variable.key, val=variable.value, description=variable.description)
                        )
                        self.session.flush()
                    results.success.append(variable.key)

        except HTTPException as e:
            results.errors.append({"error": f"{e.detail}", "status_code": e.status_code})

    def handle_bulk_update(self, action: BulkUpdateAction, results: BulkActionResponse) -> None:
        """Bulk Update variables."""
        to_update_keys = {variable.key for variable in action.entities}
        existing_variables_dict, matched_keys, not_found_keys = self.categorize_keys(to_update_keys)
        try:
            if action.action_on_non_existence == BulkActionNotOnExistence.FAIL and not_found_keys:
                raise HTTPException(
                    status_code=status.HTTP_404_NOT_FOUND,
                    detail=f"The variables with these keys: {not_found_keys} were not found.",
                )
            if action.action_on_non_existence == BulkActionNotOnExistence.SKIP:
                update_keys = matched_keys
            else:
                update_keys = to_update_keys

            for variable in action.entities:
                if variable.key not in update_keys:
                    continue
                updated_variable = update_orm_from_pydantic(
                    existing_variables_dict[variable.key], variable, action.update_mask
                )

                results.success.append(updated_variable.key)

        except HTTPException as e:
            results.errors.append({"error": f"{e.detail}", "status_code": e.status_code})

        except ValidationError as e:
            results.errors.append({"error": f"{e.errors()}"})

    def handle_bulk_delete(self, action: BulkDeleteAction, results: BulkActionResponse) -> None:
        """Bulk delete variables."""
        to_delete_keys = set(action.entities)
        existing_variables_dict, matched_keys, not_found_keys = self.categorize_keys(to_delete_keys)

        try:
            if action.action_on_non_existence == BulkActionNotOnExistence.FAIL and not_found_keys:
                raise HTTPException(
                    status_code=status.HTTP_404_NOT_FOUND,
                    detail=f"The variables with these keys: {not_found_keys} were not found.",
                )
            if action.action_on_non_existence == BulkActionNotOnExistence.SKIP:
                delete_keys = matched_keys
            else:
                delete_keys = to_delete_keys

            for key in delete_keys:
                existing_variable = existing_variables_dict.get(key)
                if existing_variable:
                    self.session.delete(existing_variable)
                    results.success.append(key)

        except HTTPException as e:
            results.errors.append({"error": f"{e.detail}", "status_code": e.status_code})
