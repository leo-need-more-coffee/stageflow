from __future__ import annotations

from typing import TYPE_CHECKING

from ...exceptions import PipelineDefinitionError
from ...i18n import _
from ..context import Context
from ..registry import Registry
from .recovery import Retrier

if TYPE_CHECKING:  # pragma: no cover
    from ..pipeline import Pipeline
    from ..session import Session

_node_types: Registry[type["Node"]] = Registry("node type")


def register_node(type_str: str):
    def decorator(cls: type["Node"]) -> type["Node"]:
        cls.type = type_str
        _node_types.add(type_str, cls)
        return cls

    return decorator


def get_node_types() -> dict[str, type["Node"]]:
    return _node_types.as_dict()


class Node:
    """Base class for graph nodes. Subclasses implement `_parse`, `execute`
    and `validate`; `register_node(type)` makes a type available in JSON.
    """

    type: str = "node"

    def __init__(
        self,
        id: str,
        metadata: dict | None = None,
        retry: list[Retrier] | None = None,
        expose: dict[str, str] | None = None,
    ):
        self.id = id
        self.metadata = metadata or {}
        self.retry = retry or []
        self.expose = expose or {}

    @staticmethod
    def from_dict(data: dict) -> "Node":
        node_type = data.get("type")
        if node_type not in _node_types:
            raise PipelineDefinitionError(
                _("Unknown node type: {type}", type=repr(node_type))
            )
        return _node_types.get(node_type)._parse(data)

    @classmethod
    def _parse(cls, data: dict) -> "Node":  # pragma: no cover
        raise NotImplementedError

    @staticmethod
    def _common(data: dict) -> dict:
        return dict(
            id=data["id"],
            metadata=data.get("metadata", {}),
            retry=[Retrier.from_dict(r) for r in data.get("retry", [])],
            expose=data.get("expose", {}),
        )

    async def execute(
        self, session: "Session", ctx: Context
    ) -> tuple["Node | None", Context]:  # pragma: no cover
        raise NotImplementedError

    def order_targets(self) -> list[str]:
        return [self.next] if getattr(self, "next", None) else []

    def enclosed(self, pipeline: "Pipeline") -> frozenset[str]:
        """Nodes this node runs as part of itself (a block's body), as
        opposed to nodes it moves on to. Empty for most nodes."""
        return frozenset()

    def validate(self, pipeline: "Pipeline") -> list[str]:
        return self._validate_common(pipeline)

    def _validate_common(self, pipeline: "Pipeline") -> list[str]:
        errors: list[str] = []
        for src, dst in self.expose.items():
            malformed = False
            # Separate messages per side so translations stay grammatical.
            for path, message in (
                (src, _("{node}: expose source '{path}' must be a variable name")),
                (dst, _("{node}: expose destination '{path}' must be a variable name")),
            ):
                if not isinstance(path, str) or not path.isidentifier():
                    errors.append(message.format(node=self.id, path=path))
                    malformed = True
            if malformed:
                continue
            ts = pipeline.typesystem
            src_type = ts.declared(src)
            dst_type = ts.declared(dst)
            if src_type and dst_type and not ts.expose_compatible(src_type, dst_type):
                errors.append(
                    _("{node}: expose {source} -> {target}: incompatible types "
                      "'{source_type}' and '{target_type}'",
                      node=self.id, source=src, target=dst,
                      source_type=src_type, target_type=dst_type)
                )
        return errors

    def apply_expose(self, session: "Session", ctx: Context) -> Context:
        types = session.pipeline.typesystem
        for src, dst in self.expose.items():
            if types.declared(dst) is not None:
                types.check_write(dst, ctx.get_var(src), self.id)
            ctx = ctx._with_owned(dst, ctx._vars.get(src))
        return ctx

    def _goto(self, session: "Session", node_id: str | None) -> "Node | None":
        return session.pipeline.get_node(node_id) if node_id else None

    def __repr__(self) -> str:
        return f"<{type(self).__name__} {self.id}>"
