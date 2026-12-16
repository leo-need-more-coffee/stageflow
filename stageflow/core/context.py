from __future__ import annotations

from typing import Any

import immutables

from ..exceptions import PipelineDefinitionError
from ..i18n import _


def copy_json(value: Any, memo: dict[int, Any] | None = None) -> Any:
    """Detach JSON containers without invoking copy hooks on host objects."""
    if type(value) is not list and type(value) is not dict:
        return value
    if memo is None:
        memo = {}
    key = id(value)
    if key in memo:
        return memo[key]

    # Bulk-copy scalar slots in C. Only containers require a recursive call.
    result = memo[key] = value.copy()
    entries = enumerate(value) if type(value) is list else value.items()
    for name, item in entries:
        if type(item) is list or type(item) is dict:
            result[name] = copy_json(item, memo)
    return result


class Context:
    """A persistent frame. JSON values are detached on the way in and out.
    Host objects keep their identity and must be treated as immutable.
    """

    __slots__ = ("_vars",)

    def __init__(self, vars: immutables.Map | dict | None = None):
        self._vars = (immutables.Map((k, copy_json(v)) for k, v in vars.items())
                      if vars else immutables.Map())

    @classmethod
    def _from_owned(cls, values: immutables.Map) -> "Context":
        # Share unchanged values across frames without re-copying the map.
        ctx = cls.__new__(cls)
        ctx._vars = values
        return ctx

    @property
    def vars(self) -> immutables.Map:
        return immutables.Map((k, copy_json(v)) for k, v in self._vars.items())

    def get_var(self, name: str, default: Any = None) -> Any:
        if name not in self._vars:
            return default
        return copy_json(self._vars[name])

    def has_var(self, name: str) -> bool:
        return name in self._vars

    def with_var(self, name: str, value: Any) -> "Context":
        return self._from_owned(self._vars.set(name, copy_json(value)))

    def _with_owned(self, name: str, value: Any) -> "Context":
        """Internal transfer only. The value must belong exclusively to frames."""
        return self._from_owned(self._vars.set(name, value))

    def without_var(self, name: str) -> "Context":
        if name not in self._vars:
            return self
        return self._from_owned(self._vars.delete(name))

    def var_names(self) -> frozenset[str]:
        return frozenset(self._vars.keys())

    def to_dict(self) -> dict[str, Any]:
        return {"vars": {k: copy_json(v) for k, v in self._vars.items()}}

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "Context":
        if "local" in data and "vars" not in data:
            raise PipelineDefinitionError(
                _("Snapshot contains the 'local' scope (pre-0.7.0); "
                  "the frame is now called 'vars'")
            )
        return cls(vars=data.get("vars", {}))

    def __repr__(self) -> str:
        return f"Context(vars={dict(self._vars)!r})"
