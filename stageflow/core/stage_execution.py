"""Lifecycle of a single stage attempt, including resource accounting."""
from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING

from ..exceptions import StageContractError
from ..i18n import _
from .budget import BudgetExceeded
from .context import Context
from .spec import stage_contract

if TYPE_CHECKING:
    from .nodes import StageNode
    from .session import Session

_NO_FRAME = Context()


async def run_stage(session: Session, node: StageNode, kwargs: dict) -> dict:
    session.policy.check_stage(node.stage, node.id)
    stage_cls = node.get_stage_class()

    # Reserve before running: refuse a stage that cannot be paid for
    # rather than cut it off halfway through.
    reserved = _reservation(session, stage_cls, kwargs, node)
    over = session.budget.affordable(reserved)
    if over is not None:
        raise BudgetExceeded(*over)
    session.budget.charge_all(reserved)

    stage = stage_cls(stage_id=node.id, arguments=kwargs, session=session)
    stage.idempotency_key = session.invocations.stage_key(node.id)
    session.emit_node_event("stage_started", node, {"stage": node.stage})
    try:
        await _run_stage_body(session, stage)
    except asyncio.TimeoutError:
        # A timeout caused by the session deadline is reported as
        # BudgetExceeded, not as the stage's own timeout.
        session.budget.check_deadline()
        session.emit_node_event("stage_timeout", node, {"stage": node.stage})
        raise
    except Exception as exc:  # noqa: BLE001
        session.emit_node_event("stage_failed", node, {"stage": node.stage, "error": str(exc)})
        raise
    finally:
        # Charged meters replace the reserved amounts. Meters the stage
        # did not charge stay as reserved, even if the stage failed.
        _settle(session, reserved, stage.charged, node)
    session.emit_node_event("stage_completed", node, {"stage": node.stage})
    return stage.collected_outputs


def _reservation(session: Session, stage_cls, kwargs: dict, node: StageNode) -> dict[str, float]:
    """Evaluate the stage's `reserve` spec. Skipped when nothing is limited."""
    if session.budget.limits.unlimited:
        return {}
    declared = stage_contract(stage_cls).reserve
    if not declared:
        return {}
    amounts: dict[str, float] = {}
    for meter, spec in declared.items():
        # `reserve` expressions see `args` only (see docs/limits.md).
        value = (session.cel.eval(spec, _NO_FRAME, args=kwargs)
                 if isinstance(spec, str) else spec)
        try:
            amounts[meter] = float(value)
        except (TypeError, ValueError):
            raise StageContractError(
                _("{node}: reserve '{meter}' of stage {stage} "
                  "is not a number: {value}",
                  node=node.id, meter=meter, stage=node.stage, value=repr(value))
            ) from None
    return amounts


def _settle(session: Session, reserved: dict, charged: dict, node: StageNode) -> None:
    if not charged:
        return
    for meter, amount in charged.items():
        session.budget.charge(meter, amount - reserved.get(meter, 0.0))
    session.emit_node_event("stage_charged", node, {"stage": node.stage, **charged})


async def _run_stage_body(session: Session, stage) -> None:
    """Run the stage under its timeout, measured in busy time.

    The timeout is paused while the session is idle (waiting for input),
    see `Budget.pausable`. The stage runs in the current task.
    """
    timeout = session.budget.timeout_for(stage.timeout)
    if timeout is None:
        await stage.run()
        return
    async with asyncio.timeout(timeout) as deadline:
        with session.budget.pausable(deadline):
            await stage.run()
