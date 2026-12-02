from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

from ...exceptions import PipelineDefinitionError
from ...i18n import _
from ..context import Context
from .base import Node, register_node
from .recovery import error_full_name, error_name, matches_error

if TYPE_CHECKING:  # pragma: no cover
    from ..pipeline import Pipeline
    from ..session import Session


@dataclass(slots=True)
class ExceptHandler:
    """One `except` entry: which errors it catches and where to go."""

    error_equals: list[str]
    next: str
    result_var: str | None = None

    @classmethod
    def from_dict(cls, data: dict) -> "ExceptHandler":
        if "next" not in data:
            raise PipelineDefinitionError(_("except: field 'next' is required"))
        return cls(
            error_equals=list(data.get("error_equals", ["*"])),
            next=data["next"],
            result_var=data.get("result_var"),
        )

    def matches(self, exc: BaseException) -> bool:
        return matches_error(self.error_equals, exc)

    def error_payload(self, exc: BaseException, node_id: str) -> dict:
        """Error details for the handler's `result_var`. `node_id` is the
        node of this block's scope that failed (for a failure in a nested
        block, the node containing it)."""
        return {
            "type": error_name(exc),
            "full_type": error_full_name(exc),
            "message": str(exc),
            "node": node_id,
        }


@register_node("try")
class TryNode(Node):
    """Runs a region (everything reachable from `body` but not from `next`);
    on an error, runs the first matching handler, then continues at `next`.
    """

    def __init__(
        self,
        id: str,
        body: str,
        handlers: list[ExceptHandler] | None = None,
        next: str | None = None,
        **common,
    ):
        super().__init__(id, **common)
        self.body = body
        self.handlers = handlers or []
        self.next = next
        self._scope: frozenset[str] | None = None
        self._handler_scopes: dict[str, frozenset[str]] = {}

    @classmethod
    def _parse(cls, data: dict) -> "TryNode":
        body = data.get("body")
        if not body:
            raise PipelineDefinitionError(
                _("Node '{node}': field 'body' is required", node=data.get("id"))
            )
        return cls(
            body=body,
            handlers=[ExceptHandler.from_dict(h) for h in data.get("except", [])],
            next=data.get("next"),
            **Node._common(data),
        )

    def scope(self, pipeline: "Pipeline") -> frozenset[str]:
        if self._scope is None:
            self._scope = self._region(pipeline, self.body)
        return self._scope

    def handler_scope(self, pipeline: "Pipeline", handler: ExceptHandler) -> frozenset[str]:
        """The nodes of a handler: reachable from the handler, not from `next`.
        When a handler's road ends, execution continues at the block's `next`."""
        if handler.next not in self._handler_scopes:
            self._handler_scopes[handler.next] = self._region(pipeline, handler.next)
        return self._handler_scopes[handler.next]

    def enclosed(self, pipeline: "Pipeline") -> frozenset[str]:
        found = set(self.scope(pipeline))
        for handler in self.handlers:
            found |= self.handler_scope(pipeline, handler)
        return frozenset(found)

    def _region(self, pipeline: "Pipeline", start: str) -> frozenset[str]:
        return pipeline.block_region(self.id, [start], self.next)

    def order_targets(self) -> list[str]:
        targets = [self.body, *(h.next for h in self.handlers)]
        if self.next:
            targets.append(self.next)
        return [t for t in targets if t]

    def validate(self, pipeline: "Pipeline") -> list[str]:
        errors = self._validate_common(pipeline)
        if not pipeline.has_node(self.body):
            errors.append(
                _("{node}: body '{target}' not found in the graph",
                  node=self.id, target=self.body)
            )
        elif self.body not in self.scope(pipeline):
            errors.append(
                _("{node}: '{target}' is also reached after the block, from its "
                  "next '{next}': the block would run nothing",
                  node=self.id, target=self.body, next=self.next)
            )
        if not self.handlers:
            errors.append(
                _("{node}: at least one handler is required in 'except'", node=self.id)
            )
        for handler in self.handlers:
            if not pipeline.has_node(handler.next):
                errors.append(
                    _("{node}: except.next '{target}' not found in the graph",
                      node=self.id, target=handler.next)
                )
            elif pipeline.has_node(self.body) and handler.next in self.scope(pipeline):
                errors.append(
                    _("{node}: handler '{target}' is inside the block body",
                      node=self.id, target=handler.next)
                )
        if self.next and not pipeline.has_node(self.next):
            errors.append(
                _("{node}: next '{target}' not found in the graph",
                  node=self.id, target=self.next)
            )
        return errors

    async def execute(self, session: "Session", ctx: Context) -> tuple[Node | None, Context]:
        scope = self.scope(session.pipeline)
        ctx = self.apply_expose(session, ctx)
        session.emit_node_event("try_entered", self, {"body": self.body, "scope": sorted(scope)})

        from ..session import ScopeFrame

        frame = ScopeFrame(ctx)
        try:
            node, ctx = await session.run_scope(
                session.pipeline.get_node(self.body), ctx, scope, frame
            )
        except Exception as exc:  # noqa: BLE001
            handler = next((h for h in self.handlers if h.matches(exc)), None)
            if handler is None:
                raise
            ctx = frame.ctx
            session.emit_node_event(
                "try_caught",
                self,
                {"error": str(exc), "type": error_name(exc), "next": handler.next},
            )
            if handler.result_var:
                # Name the node that failed, not this block.
                ctx = ctx.with_var(
                    handler.result_var,
                    handler.error_payload(exc, frame.node_id or self.id),
                )
            node, ctx = await session.run_scope(
                session.pipeline.get_node(handler.next),
                ctx,
                self.handler_scope(session.pipeline, handler),
            )
            return self._after_region(session, node, ctx, {"handler": handler.next})

        return self._after_region(session, node, ctx, {"body": self.body})

    def _after_region(
        self, session: "Session", node: Node | None, ctx: Context, payload: dict
    ) -> tuple[Node | None, Context]:
        """Where to continue after the body or a handler finished.

        If the road left the block, follow it; if it ended, continue at the
        block's `next`; if a terminal ended the run, stop.
        """
        if node is not None:
            return node, ctx
        if session.finished:
            return None, ctx
        session.emit_node_event("try_completed", self, payload)
        return self._goto(session, self.next), ctx
