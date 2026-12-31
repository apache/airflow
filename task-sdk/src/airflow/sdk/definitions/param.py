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

import contextlib
import copy
import datetime
import functools
import json
import logging
import operator
import warnings
from collections.abc import ItemsView, Iterable, Mapping, MutableMapping, ValuesView
from typing import TYPE_CHECKING, Any, ClassVar, Literal

from airflow.sdk._shared.timezones import timezone
from airflow.sdk._shared.timezones.rfc3339 import is_iso8601_datetime, is_rfc3339_datetime
from airflow.sdk.definitions._internal.mixins import ResolveMixin
from airflow.sdk.definitions._internal.types import NOTSET, is_arg_set
from airflow.sdk.exceptions import ParamValidationError, RemovedInAirflow4Warning
from airflow.sdk.log import mask_secret

if TYPE_CHECKING:
    from collections.abc import Callable

    from airflow.sdk.definitions.context import Context
    from airflow.sdk.definitions.dag import DAG
    from airflow.sdk.types import Operator

logger = logging.getLogger(__name__)

# The ajv-formats keywords that bound a date param by another param, given as {"$data": "1/<param>"}.
# Keep in sync with airflow-core/src/airflow/serialization/definitions/param.py.
_DATE_BOUNDS: dict[str, tuple[Callable[[Any, Any], bool], str]] = {
    "formatMinimum": (operator.ge, "on or after"),
    "formatExclusiveMinimum": (operator.gt, "after"),
}
_DATE_PARSERS: dict[str, Callable[[str], Any]] = {
    "date": datetime.date.fromisoformat,
    "date-time": functools.partial(timezone.parse, strict=True),
}


def _check_date_time(value: Any) -> bool:
    if is_rfc3339_datetime(value):
        return True
    if not is_iso8601_datetime(value):
        return False
    # stacklevel=1: a deeper level lands in a jsonschema frame, where the warning is dropped.
    warnings.warn(
        f"Param value {value!r} for format='date-time' is deprecated. Use RFC 3339 with a timezone offset.",
        RemovedInAirflow4Warning,
        stacklevel=1,
    )
    return True


class Param:
    """
    Class to hold the default value of a Param and rule set to do the validations.

    Without the rule set it always validates and returns the default value.

    :param default: The value this Param object holds
    :param description: Optional help text for the Param
    :param schema: The validation schema of the Param, if not given then all kwargs except
        default & description will form the schema
    """

    __version__: ClassVar[int] = 1

    CLASS_IDENTIFIER = "__class"

    def __init__(
        self,
        default: Any = NOTSET,
        description: str | None = None,
        source: Literal["dag", "task"] | None = None,
        **kwargs,
    ):
        if default is not NOTSET:
            self._check_json(default)
        self.value = default
        self.description = description
        self.schema = kwargs.pop("schema") if "schema" in kwargs else kwargs
        self.source = source

    def __copy__(self) -> Param:
        return Param(
            self.value,
            self.description,
            schema=self.schema,
            source=self.source,
        )

    @staticmethod
    def _check_json(value):
        try:
            json.dumps(value)
        except Exception:
            raise ParamValidationError(
                f"All provided parameters must be json-serializable. The value '{value}' is not serializable."
            )

    def resolve(self, value: Any = NOTSET, suppress_exception: bool = False) -> Any:
        """
        Run the validations and returns the Param's final value.

        May raise ValueError on failed validations, or TypeError
        if no value is passed and no value already exists.
        We first check that value is json-serializable; if not, warn.
        In future release we will require the value to be json-serializable.

        :param value: The value to be updated for the Param
        :param suppress_exception: To raise an exception or not when the validations fails.
            If true and validations fails, the return value would be None.
        """
        from jsonschema import FormatChecker, validate
        from jsonschema.exceptions import ValidationError

        if value is not NOTSET:
            self._check_json(value)
        final_val = self.value if value is NOTSET else value
        if not is_arg_set(final_val):
            if suppress_exception:
                return None
            raise ParamValidationError("No value passed and Param has no default value")
        format_checker = FormatChecker()
        format_checker.checks("date-time")(_check_date_time)
        try:
            validate(
                final_val,
                self.schema,
                format_checker=format_checker,
            )

        except ValidationError as err:
            if suppress_exception:
                return None
            raise ParamValidationError(err) from None
        self.value = final_val
        return final_val

    def dump(self) -> dict:
        """Dump the Param as a dictionary."""
        out_dict: dict[str, str | None] = {
            self.CLASS_IDENTIFIER: f"{self.__module__}.{self.__class__.__name__}"
        }
        out_dict.update(self.__dict__)
        # Ensure that not set is translated to None
        if self.value is NOTSET:
            out_dict["value"] = None
        return out_dict

    @property
    def has_value(self) -> bool:
        return self.value is not NOTSET and self.value is not None

    def serialize(self) -> dict:
        return {
            "value": self.value,
            "description": self.description,
            "schema": self.schema,
            "source": self.source,
        }

    @staticmethod
    def deserialize(data: dict[str, Any], version: int) -> Param:
        if version > Param.__version__:
            raise TypeError("serialized version > class version")

        return Param(
            default=data["value"],
            description=data["description"],
            schema=data["schema"],
            source=data.get("source", None),
        )


class ParamsDict(MutableMapping[str, Any]):
    """
    Class to hold all params for dags or tasks.

    All the keys are strictly string and values are converted into Param's object
    if they are not already. This class is to replace param's dictionary implicitly
    and ideally not needed to be used directly.

    :param dict_obj: A dict or dict like object to init ParamsDict
    :param suppress_exception: Flag to suppress value exceptions while initializing the ParamsDict
    """

    __version__: ClassVar[int] = 1
    __slots__ = ["__dict", "suppress_exception"]

    def __init__(self, dict_obj: Mapping[str, Any] | None = None, suppress_exception: bool = False):
        self.__dict = {k: v if isinstance(v, Param) else Param(v) for k, v in (dict_obj or {}).items()}
        self.suppress_exception = suppress_exception

    def __bool__(self) -> bool:
        return bool(self.__dict)

    def __eq__(self, other: Any) -> bool:
        if isinstance(other, ParamsDict):
            return self.dump() == other.dump()
        if isinstance(other, dict):
            return self.dump() == other
        return NotImplemented

    def __hash__(self):
        return hash(self.dump())

    def __copy__(self) -> ParamsDict:
        return ParamsDict(self.__dict, self.suppress_exception)

    def __deepcopy__(self, memo: dict[int, Any] | None) -> ParamsDict:
        return ParamsDict(copy.deepcopy(self.__dict, memo), self.suppress_exception)

    def __contains__(self, o: object) -> bool:
        return o in self.__dict

    def __len__(self) -> int:
        return len(self.__dict)

    def __delitem__(self, v: str) -> None:
        del self.__dict[v]

    def __iter__(self):
        return iter(self.__dict)

    def __repr__(self):
        return repr(self.dump())

    def __setitem__(self, key: str, value: Any) -> None:
        """
        Override for dictionary's ``setitem`` method to ensure all values are of Param's type only.

        :param key: A key which needs to be inserted or updated in the dict
        :param value: A value which needs to be set against the key. It could be of any
            type but will be converted and stored as a Param object eventually.
        """
        if isinstance(value, Param):
            param = value
        elif key in self.__dict:
            param = self.__dict[key]
            try:
                param.resolve(value=value, suppress_exception=self.suppress_exception)
            except ParamValidationError as ve:
                raise ParamValidationError(f"Invalid input for param {key}: {ve}") from None
        else:
            # if the key isn't there already and if the value isn't of Param type create a new Param object
            param = Param(value)

        self.__dict[key] = param

    def __getitem__(self, key: str) -> Any:
        """
        Override for dictionary's ``getitem`` method to call the resolve method after fetching the key.

        :param key: The key to fetch
        """
        param = self.__dict[key]
        return param.resolve(suppress_exception=self.suppress_exception)

    def get_param(self, key: str) -> Param:
        """Get the internal :class:`.Param` object for this key."""
        return self.__dict[key]

    def items(self):
        return ItemsView(self.__dict)

    def values(self):
        return ValuesView(self.__dict)

    def update(self, *args, **kwargs) -> None:
        if len(args) == 1 and not kwargs and isinstance(args[0], ParamsDict):
            return super().update(args[0].__dict)
        super().update(*args, **kwargs)

    def dump(self) -> dict[str, Any]:
        """Dump the ParamsDict object as a dictionary, while suppressing exceptions."""
        return {k: v.resolve(suppress_exception=True) for k, v in self.items()}

    def validate(self) -> dict[str, Any]:
        """Validate & returns all the Params object stored in the dictionary."""
        resolved_dict = {}
        try:
            for k, v in self.items():
                resolved_dict[k] = v.resolve(suppress_exception=self.suppress_exception)
        except ParamValidationError as ve:
            raise ParamValidationError(f"Invalid input for param {k}: {ve}") from None

        if not self.suppress_exception:
            for k, v in self.items():
                _check_date_bounds(k, v.schema, resolved_dict)
        return resolved_dict

    def serialize(self) -> dict[str, Any]:
        return self.dump()

    @staticmethod
    def deserialize(data: dict, version: int) -> ParamsDict:
        if version > ParamsDict.__version__:
            raise TypeError("serialized version > class version")

        return ParamsDict(data)

    def _fill_missing_param_source(
        self,
        source: Literal["dag", "task"] | None = None,
    ) -> None:
        for key in self.__dict:
            if self.__dict[key].source is None:
                self.__dict[key].source = source

    @staticmethod
    def filter_params_by_source(params: ParamsDict, source: Literal["dag", "task"]) -> ParamsDict:
        return ParamsDict(
            {key: param for key, param in params.__dict.items() if param.source == source},
        )


def _check_date_bounds(name: str, schema: Mapping[str, Any], resolved: Mapping[str, Any]) -> None:
    """Check a date param against the params its date bounds reference; an empty value on either side passes."""
    parse = _DATE_PARSERS.get(schema.get("format", ""))
    if parse is None or (value := resolved[name]) is None:
        return
    for keyword, (compare, relation) in _DATE_BOUNDS.items():
        # A literal bound such as "2020-01-01" was never enforced; keep ignoring it so existing Dags still load.
        if not isinstance(schema.get(keyword), dict):
            continue
        pointer = schema[keyword].get("$data", "")
        other = pointer.removeprefix("1/")
        if not pointer.startswith("1/") or other not in resolved:
            raise ParamValidationError(
                f'Invalid input for param {name}: {keyword} must be {{"$data": "1/<param>"}}, not {schema[keyword]!r}'
            )
        if (bound := resolved[other]) is None:
            continue
        try:
            holds = compare(parse(value), parse(bound))
        except (TypeError, ValueError) as e:
            raise ParamValidationError(f"Invalid input for param {name}: {e}") from None
        if not holds:
            raise ParamValidationError(
                f"Invalid input for param {name}: {value!r} must be {relation} {other} ({bound!r})"
            )


class DagParam(ResolveMixin):
    """
    Dag run parameter reference.

    This binds a simple Param object to a name within a Dag instance, so that it
    can be resolved during the runtime via the ``{{ context }}`` dictionary. The
    ideal use case of this class is to implicitly convert args passed to a
    method decorated by ``@dag``.

    It can be used to parameterize a Dag. The value comes from the task's ``params``,
    so a task-level param with the same name wins over it. You can overwrite it by
    setting it on conf when you trigger your DagRun, unless
    ``[core] dag_run_conf_overrides_params`` is ``False``.

    This can also be used in templates by accessing ``{{ context.params }}``.

    **Example**:

        with DAG(...) as dag:
          EmailOperator(subject=dag.param('subject', 'Hi from Airflow!'))

    :param current_dag: Dag being used for parameter.
    :param name: key value which is used to set the parameter
    :param default: Default value used if no parameter was set.
    """

    def __init__(self, current_dag: DAG, name: str, default: Any = NOTSET):
        if default is not NOTSET:
            current_dag.params[name] = default
        self._name = name
        self._default = default
        self.current_dag = current_dag

    def iter_references(self) -> Iterable[tuple[Operator, str]]:
        return ()

    def resolve(self, context: Context) -> Any:
        """Pull DagParam value from the task's params. This method is run during ``op.execute()``."""
        with contextlib.suppress(KeyError):
            return context["params"][self._name]
        if self._default is not NOTSET:
            return self._default
        raise RuntimeError(f"No value could be resolved for parameter {self._name}")

    def serialize(self) -> dict:
        """Serialize the DagParam object into a dictionary."""
        return {
            "dag_id": self.current_dag.dag_id,
            "name": self._name,
            "default": self._default,
        }

    @classmethod
    def deserialize(cls, data: dict, dags: dict) -> DagParam:
        """
        Deserializes the dictionary back into a DagParam object.

        :param data: The serialized representation of the DagParam.
        :param dags: A dictionary of available Dags to look up the Dag.
        """
        dag_id = data["dag_id"]
        # Retrieve the current Dag from the provided Dags dictionary
        current_dag = dags.get(dag_id)
        if not current_dag:
            raise ValueError(f"Dag with id {dag_id} not found.")

        return cls(current_dag=current_dag, name=data["name"], default=data["default"])


def process_params(
    dag: DAG,
    task: Operator,
    dagrun_conf: dict[str, Any] | None,
    *,
    suppress_exception: bool,
) -> dict[str, Any]:
    """Merge, validate params, and convert them into a simple dict."""
    from airflow.sdk.configuration import conf

    dagrun_conf = dagrun_conf or {}

    params = ParamsDict(suppress_exception=suppress_exception)
    with contextlib.suppress(AttributeError):
        params.update(dag.params)
    if task.params:
        params.update(task.params)

    if dagrun_conf:
        # Mask dagrun_conf's password-format values unconditionally, regardless of
        # dag_run_conf_overrides_params: dag_run.conf remains accessible to task code and
        # templates via context["dag_run"].conf even when this setting is False, so those values
        # need to be registered with the masker either way, not only when merged into task params.
        _mask_password_values(params, dagrun_conf)

    if conf.getboolean("core", "dag_run_conf_overrides_params") and dagrun_conf:
        # Mask params' own current values before logging params below: dag.params/task.params
        # may carry a password-format default that was never overridden by dagrun_conf, and that
        # default would otherwise be logged raw here before the final masking call after validate().
        _mask_password_values(params, params.dump())
        logger.debug("Updating task params (%s) with DagRun.conf (%s)", params, dagrun_conf)
        params.update(dagrun_conf)

    resolved_params = params.validate()
    _mask_password_values(params, resolved_params)
    return resolved_params


def _mask_password_values(params: ParamsDict, values: dict[str, Any]) -> None:
    """Register string values declared with schema format="password" as secrets."""
    for key, value in values.items():
        if not isinstance(value, str):
            continue
        try:
            param_schema = params.get_param(key).schema
        except KeyError:
            continue
        schema_type = param_schema.get("type")
        is_string = schema_type == "string" or (isinstance(schema_type, list) and "string" in schema_type)
        if is_string and param_schema.get("format") == "password":
            mask_secret(value)
