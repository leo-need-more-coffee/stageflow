from __future__ import annotations

from typing import TYPE_CHECKING

from ...exceptions import ArtifactNotFoundError, PipelineDefinitionError
from ...i18n import _
from ..context import Context
from .base import Node, register_node
from .recovery import run_with_retry

if TYPE_CHECKING:  # pragma: no cover
    from ..pipeline import Pipeline
    from ..session import Session


def _waits(subpipelines: dict, name: str) -> bool:
    """Follow calls once per definition and namespace, including back edges."""
    pending = [(subpipelines, name)]
    seen = set()
    while pending:
        namespace, target = pending.pop()
        key = (id(namespace), target)
        graph = namespace.get(target)
        if key in seen or not isinstance(graph, dict):
            continue
        seen.add(key)
        local = graph.get("subpipelines", namespace)
        for node in graph.get("nodes") or []:
            if not isinstance(node, dict):
                continue
            if node.get("type") == "wait":
                return True
            if node.get("type") == "subpipeline":
                pending.append((local, node.get("subpipeline_id")))
    return False


@register_node("subpipeline")
class SubPipelineNode(Node):
    """Runs a named subpipeline in a child session with a fresh frame, under
    the same policy and budget, and copies its artifacts back.

    The subpipeline may wait for input: a saved run keeps the whole call
    stack and goes on inside the subpipeline when restored.
    """

    def __init__(
        self,
        id: str,
        subpipeline_id: str,
        inputs: dict | None = None,
        artifact_outputs: dict | None = None,
        result_output: str | None = None,
        start: str | None = None,
        exits: dict | None = None,
        next: str | None = None,
        **common,
    ):
        super().__init__(id, **common)
        self.subpipeline_id = subpipeline_id
        self.inputs = inputs or {}
        self.artifact_outputs = artifact_outputs or {}
        self.result_output = result_output
        #: A node of the subpipeline to begin at instead of where its entry
        #: leads: a block entered at more than one place.
        self.start = start
        #: Terminal of the subpipeline -> node of this graph to go to when the
        #: child ends there; any other ending goes to `next`.
        self.exits = exits or {}
        self.next = next

    @classmethod
    def _parse(cls, data: dict) -> "SubPipelineNode":
        subpipeline_id = data.get("subpipeline_id")
        if not subpipeline_id:
            raise PipelineDefinitionError(
                _("Node '{node}': field 'subpipeline_id' is required",
                  node=data.get("id"))
            )
        return cls(
            subpipeline_id=subpipeline_id,
            inputs=data.get("inputs", {}),
            artifact_outputs=data.get("artifact_outputs", {}),
            result_output=data.get("result_output"),
            start=data.get("start"),
            exits=data.get("exits", {}),
            next=data.get("next"),
            **Node._common(data),
        )

    def order_targets(self) -> list[str]:
        targets = list(dict.fromkeys(t for t in self.exits.values() if t))
        return targets + ([self.next] if self.next and self.next not in targets else [])

    def with_start(self, data: dict) -> dict:
        """The subpipeline's JSON with its entry node leading to `start`: the
        entry still sets its variables, then the run begins at `start`."""
        entry = data.get("entry") or next(
            (n.get("id") for n in data.get("nodes") or [] if n.get("type") == "entry"), None)
        nodes = []
        for node in data.get("nodes") or []:
            if isinstance(node, dict) and node.get("id") == entry and node.get("type") == "entry":
                node = {**node, "next": self.start}
            nodes.append(node)
        return {**data, "nodes": nodes}

    def _signature_errors(self, sub: dict) -> list[str]:
        """A call checked against the subpipeline's `params` and `returns`, as a
        function call against its signature. Nothing is checked for a
        subpipeline that declares neither."""
        errors: list[str] = []
        name = self.subpipeline_id
        params = sub.get("params")
        if isinstance(params, list):
            entry = sub.get("entry")
            defaults: set[str] = set()
            for node in sub.get("nodes") or []:
                if isinstance(node, dict) and node.get("type") == "entry" \
                        and (node.get("id") == entry or not entry):
                    defaults |= {k[:-2] if k.endswith(".$") else k
                                 for k in (node.get("variables") or {})}
            for arg in self.inputs:
                if arg not in params:
                    errors.append(
                        _("{node}: '{arg}' is not a parameter of '{name}' (it takes: {params})",
                          node=self.id, arg=arg, name=name,
                          params=", ".join(params) or "-")
                    )
            for param in params:
                if param not in self.inputs and param not in defaults:
                    errors.append(
                        _("{node}: '{name}' needs '{param}', and it has no default",
                          node=self.id, name=name, param=param)
                    )
        returns = sub.get("returns")
        if isinstance(returns, list):
            for parent, child in self.artifact_outputs.items():
                if child not in returns:
                    errors.append(
                        _("{node}: '{name}' does not return '{value}' (it returns: {returns})",
                          node=self.id, name=name, value=child,
                          returns=", ".join(returns) or "-")
                    )
            for node in sub.get("nodes") or []:
                if isinstance(node, dict) and node.get("type") == "terminal":
                    missing = [r for r in returns if r not in (node.get("artifacts") or [])]
                    if missing:
                        errors.append(
                            _("{node}: terminal '{terminal}' of '{name}' does not return {missing}",
                              node=self.id, terminal=node.get("id"), name=name,
                              missing=", ".join(missing))
                        )
        return errors

    def validate(self, pipeline: "Pipeline") -> list[str]:
        errors = self._validate_common(pipeline)
        sub = pipeline.subpipelines.get(self.subpipeline_id)
        if isinstance(sub, dict):
            kinds = {n.get("id"): n.get("type") for n in sub.get("nodes") or []
                     if isinstance(n, dict)}
            if self.start and self.start not in kinds:
                errors.append(
                    _("{node}: start '{target}' is not a node of subpipeline '{name}'",
                      node=self.id, target=self.start, name=self.subpipeline_id)
                )
            errors.extend(self._signature_errors(sub))
            for terminal, target in self.exits.items():
                if kinds.get(terminal) != "terminal":
                    errors.append(
                        _("{node}: exit '{terminal}' is not a terminal of subpipeline '{name}'",
                          node=self.id, terminal=terminal, name=self.subpipeline_id)
                    )
                if not pipeline.has_node(target):
                    errors.append(
                        _("{node}: exit '{terminal}' leads to '{target}', not found in the graph",
                          node=self.id, terminal=terminal, target=target)
                    )
        if self.subpipeline_id not in pipeline.subpipelines:
            errors.append(
                _("{node}: subpipeline '{name}' not found",
                  node=self.id, name=self.subpipeline_id)
            )
        elif _waits(pipeline.subpipelines, self.subpipeline_id):
            for block in pipeline.nodes:
                if self.id in block.enclosed(pipeline):
                    errors.append(
                        _("{node}: subpipeline '{name}' has a wait node, so it "
                          "cannot be called inside the {type} node '{block}'",
                          node=self.id, name=self.subpipeline_id,
                          type=block.type, block=block.id)
                    )
        elif self.subpipeline_id == pipeline.entry:
            errors.append(
                _("{node}: a subpipeline cannot reference the root entry node",
                  node=self.id)
            )
        if self.next and not pipeline.has_node(self.next):
            errors.append(
                _("{node}: next '{target}' not found in the graph",
                  node=self.id, target=self.next)
            )
        return errors

    async def execute(self, session: "Session", ctx: Context) -> tuple[Node | None, Context]:
        async def body() -> tuple[Node | None, Context]:
            child_ctx = Context()
            for child_name, parent_name in self.inputs.items():
                child_ctx = child_ctx._with_owned(child_name, ctx._vars.get(parent_name))

            child_result = await session.run_subpipeline(self, child_ctx)

            types = session.pipeline.typesystem
            new_ctx = ctx
            for parent_name, child_name in self.artifact_outputs.items():
                if child_name not in child_result.artifacts:
                    raise ArtifactNotFoundError(
                        _("{node}: subpipeline '{name}' did not return "
                          "artifact '{artifact}' (available: {available})",
                          node=self.id, name=self.subpipeline_id, artifact=child_name,
                          available=sorted(child_result.artifacts))
                    )
                value = child_result.artifacts[child_name]
                types.check_write(parent_name, value, self.id)
                new_ctx = new_ctx.with_var(parent_name, value)
            if self.result_output:
                types.check_write(self.result_output, child_result.result, self.id)
                new_ctx = new_ctx.with_var(self.result_output, child_result.result)
            new_ctx = self.apply_expose(session, new_ctx)

            session.emit_node_event(
                "subpipeline_completed", self, {"subpipeline_id": self.subpipeline_id}
            )
            return self._goto(session, self.exits.get(child_result.terminal, self.next)), new_ctx

        return await run_with_retry(self, session, ctx, body)
