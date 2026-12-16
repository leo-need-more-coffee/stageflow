from __future__ import annotations

from typing import TYPE_CHECKING

from ...exceptions import PipelineDefinitionError, RegistryError
from ...i18n import _
from ..context import Context
from ..spec import StageContract, stage_contract
from ..stage import BaseStage, get_stage
from .base import Node, register_node
from .bindings import ArgumentPlan, CEL_SUFFIX, apply_outputs, bind_plan, normalize_bucket, resolve_arguments
from .recovery import run_with_retry

if TYPE_CHECKING:  # pragma: no cover
    from ..pipeline import Pipeline
    from ..session import Session


@register_node("stage")
class StageNode(Node):
    """Runs a stage: binds arguments from the frame, writes outputs back."""

    def __init__(
        self,
        id: str,
        stage: str,
        arguments: dict | None = None,
        outputs: dict | None = None,
        consume: list[str] | None = None,
        next: str | None = None,
        **common,
    ):
        super().__init__(id, **common)
        self.stage = stage
        self.arguments = arguments or {}
        self._bindings: ArgumentPlan | None = None
        self.outputs = outputs or {}
        self.consume = consume or []
        self.next = next

    @classmethod
    def _parse(cls, data: dict) -> "StageNode":
        stage = data.get("stage")
        if not stage:
            raise PipelineDefinitionError(
                _("Node '{node}': field 'stage' is required", node=data.get("id"))
            )
        return cls(
            stage=stage,
            arguments=data.get("arguments", {}),
            outputs=data.get("outputs", {}),
            consume=data.get("consume", []),
            next=data.get("next"),
            **Node._common(data),
        )

    def get_stage_class(self) -> type[BaseStage]:
        return get_stage(self.stage)

    def validate(self, pipeline: "Pipeline") -> list[str]:
        errors = self._validate_common(pipeline)
        try:
            contract = stage_contract(get_stage(self.stage))
        except RegistryError as exc:
            errors.append(_("{node}: {reason}", node=self.id, reason=exc))
        else:
            errors.extend(self._validate_arguments(pipeline, contract))
            errors.extend(self._validate_output_fields(contract))
            errors.extend(self._validate_variable_types(pipeline, contract))
        if self.next and not pipeline.has_node(self.next):
            errors.append(
                _("{node}: next '{target}' not found in the graph",
                  node=self.id, target=self.next)
            )
        for bucket in ("vars", "const"):
            value = self.arguments.get(bucket)
            if value is not None and not isinstance(value, (dict, list)):
                errors.append(
                    _("{node}: arguments.{bucket} must be an object or a list",
                      node=self.id, bucket=bucket)
                )
        if self.outputs and not isinstance(self.outputs, dict):
            errors.append(_("{node}: outputs must be an object", node=self.id))
        errors.extend(self._validate_legacy_scope())
        return errors

    def _validate_arguments(self, pipeline: "Pipeline", contract: StageContract) -> list[str]:
        hints = contract.arguments
        seen: set[str] = set()
        refs = self.arguments.get("vars")
        plain_refs = set(refs) if isinstance(refs, (dict, list)) else set()
        errors = []
        for bucket in ("const", "vars"):
            values = self.arguments.get(bucket)
            if not isinstance(values, (dict, list)):
                continue
            for key in values:
                name = key.removesuffix(CEL_SUFFIX)
                # Plain vars deliberately override same-name constants.
                # A CEL key would silently discard a computed binding.
                if bucket == "const" and key == name and name in plain_refs:
                    continue
                if name in seen:
                    errors.append(
                        _("{node}: argument '{argument}' is bound more than once",
                          node=self.id, argument=name)
                    )
                seen.add(name)
                if hints and name not in hints and "*" not in hints:
                    errors.append(
                        _("{node}: unknown argument '{argument}' of stage {stage} "
                          "(available: {available})", node=self.id, argument=name,
                          stage=self.stage, available=sorted(hints))
                    )
                if bucket == "const" and isinstance(values, dict) and key == name:
                    hint = hints.get(name, hints.get("*"))
                    if not pipeline.typesystem.literal_compatible(values[key], hint):
                        errors.append(
                            _("{node}: argument '{argument}' of stage {stage} expects "
                              "'{expected}', got literal of type '{actual}'",
                              node=self.id, argument=name, stage=self.stage,
                              expected=hint, actual=type(values[key]).__name__)
                        )
        for name in sorted(contract.required_arguments - seen):
            errors.append(
                _("{node}: required argument '{argument}' of stage {stage} is missing",
                  node=self.id, argument=name, stage=self.stage)
            )
        return errors

    def _validate_legacy_scope(self) -> list[str]:
        return [
            _("{node}: the '{scope}' scope level in outputs was removed in 0.7.0 — "
              'keys are flat: {{"result_field": "variable"}}', node=self.id, scope=key)
            for key in ("local", "global")
            if isinstance((self.outputs or {}).get(key), dict)
        ]

    def _validate_output_fields(self, contract: StageContract) -> list[str]:
        declared = set(contract.outputs)
        if not declared or "*" in declared:
            return []

        return [
            _("{node}: stage {stage} does not return field '{field}' "
              "(available: {available})",
              node=self.id, stage=self.stage, field=key, available=sorted(declared))
            for key in (self.outputs or {})
            if not key.endswith(CEL_SUFFIX) and key not in declared
        ]

    def _validate_variable_types(self, pipeline: "Pipeline", contract: StageContract) -> list[str]:
        ts = pipeline.typesystem
        if not ts.has_declarations():
            return []
        arg_hints = contract.arguments
        out_hints = contract.outputs
        errors: list[str] = []

        bucket = self.arguments.get("vars")
        if isinstance(bucket, (dict, list, type(None))):
            for arg_name, var_ref in normalize_bucket(bucket).items():
                if arg_name.endswith(CEL_SUFFIX):
                    continue
                declared = ts.declared(var_ref)
                hint = arg_hints.get(arg_name, arg_hints.get("*"))
                if declared is not None and not ts.hint_compatible(declared, hint):
                    errors.append(
                        _("{node}: argument '{argument}' of stage {stage} expects "
                          "'{expected}', but vars.{variable} is declared as '{declared}'",
                          node=self.id, argument=arg_name, stage=self.stage,
                          expected=hint, variable=var_ref, declared=declared)
                    )

        for out_field, dest in (self.outputs or {}).items():
            if not isinstance(dest, str) or out_field.endswith(CEL_SUFFIX):
                continue
            declared = ts.declared(dest)
            hint = out_hints.get(out_field)
            if declared is not None and not ts.hint_compatible(declared, hint):
                errors.append(
                    _("{node}: output '{output}' of stage {stage} has type "
                      "'{type}', but is written to vars.{variable} typed '{declared}'",
                      node=self.id, output=out_field, stage=self.stage,
                      type=hint, variable=dest, declared=declared)
                )
        return errors

    async def execute(self, session: "Session", ctx: Context) -> tuple[Node | None, Context]:
        async def body() -> tuple[Node | None, Context]:
            kwargs = (bind_plan(self._bindings, ctx, session.cel) if self._bindings is not None
                      else resolve_arguments(self.arguments, ctx, session.cel))
            result = await session.run_stage(self, kwargs)

            new_ctx = apply_outputs(
                self.outputs, ctx, result, session.cel,
                types=session.pipeline.typesystem, owner=self.id,
            )
            for name in self.consume:
                new_ctx = new_ctx.without_var(name)
            new_ctx = self.apply_expose(session, new_ctx)
            return self._goto(session, self.next), new_ctx

        return await run_with_retry(self, session, ctx, body)
