"""Reusable, policy-independent plans for JSON pipelines."""
from __future__ import annotations

from collections import deque
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from ..exceptions import PipelineDefinitionError
from .cel import CelEngine
from .context import copy_json
from .nodes import (
    ConditionNode, EntryNode, MapNode, Node, ParallelNode, StageNode,
    SubPipelineNode, SwitchNode, TryNode, WaitNode,
)
from .nodes.bindings import CEL_SUFFIX, argument_plan
from .pipeline import Pipeline

if TYPE_CHECKING:
    from .policy import Policy
    from .session import SessionResult


class _PreparedGraph(Pipeline):
    """Private graph owned by one plan. Only the builder writes these tables."""

    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self.calls: dict[str, _PreparedGraph] = {}
        self.regions: dict[tuple, frozenset[str]] = {}
        self.programs = CelEngine()

    def prepare_node(self, node: Node) -> None:
        """Precompute scopes and bindings without evaluating expressions."""
        if isinstance(node, (MapNode, TryNode, ParallelNode)):
            node.enclosed(self)
        if isinstance(node, EntryNode):
            node._seeds = tuple(node.seed_plan())
            self.programs._prepare(spec for _, expr, spec in node._seeds if expr)
        elif isinstance(node, ConditionNode):
            self.programs._prepare([node.condition])
        elif isinstance(node, SwitchNode):
            self.programs._prepare(case["when"] for case in node.cases if "when" in case)
        elif isinstance(node, MapNode):
            self.programs._prepare([node.items])
        elif isinstance(node, (StageNode, WaitNode)):
            if isinstance(node, StageNode):
                node._bindings = argument_plan(node.arguments)
                self.programs._prepare(source for _, kind, source in node._bindings if kind == "cel")
            self.programs._prepare(v for k, v in node.outputs.items() if k.endswith(CEL_SUFFIX))

    def _new_cel(self) -> CelEngine:
        return self.programs._fork()

    def _child(self, node: SubPipelineNode) -> Pipeline:
        if node.id in self.calls:
            return self.calls[node.id]
        return super()._child(node)

    def block_region(self, owner, starts, next):
        key = (owner, tuple(starts), next)
        if key not in self.regions:
            self.regions[key] = super().block_region(owner, starts, next)
        return self.regions[key]


@dataclass(frozen=True, slots=True)
class CompiledPipeline:
    """A reusable plan. Pass it to Session just like a Pipeline."""

    _root: _PreparedGraph

    @classmethod
    def _build(cls, pipeline: Pipeline) -> "CompiledPipeline":
        if not pipeline.raw_json:
            raise ValueError("compile() requires a pipeline built with Pipeline.from_dict()")
        root = _PreparedGraph.from_dict(copy_json(pipeline.raw_json))
        pending = deque([root])
        # Each variant has a finite key even for A -> B -> A. Register it
        # before following its calls. Ordinary order edges stay in _nodes_map.
        variants: dict[tuple, _PreparedGraph] = {}
        while pending:
            graph = pending.popleft()
            for node in graph.nodes:
                graph.prepare_node(node)
                if not isinstance(node, SubPipelineNode):
                    continue
                namespace = graph.subpipelines
                key = (id(namespace), node.subpipeline_id, node.start, id(graph.raw_json.get("types")))
                if key not in variants:
                    try:
                        data = graph._child_document(node)
                        child = _PreparedGraph.from_dict(data)
                    except PipelineDefinitionError:
                        # Preserve the normal lazy error for an invalid child.
                        continue
                    if "subpipelines" not in data:
                        # This namespace was schema checked by its owner.
                        child.raw_json["subpipelines"] = child.subpipelines = namespace
                    variants[key] = child
                    pending.append(child)
                graph.calls[node.id] = variants[key]
        return cls(root)

    def validate(self, policy: Policy | None = None) -> None:
        self._root.validate(policy)

    async def run(self, id: str, **options: Any) -> SessionResult:
        """Create a fresh session. Options are forwarded to Session."""
        from .session import Session

        return await Session(id=id, pipeline=self, **options).run()
