from __future__ import annotations

import asyncio
import threading
from typing import Any, Callable

from ..i18n import _
from .context import Context

RUN = "run"
STEP = "step"


def call_path(session) -> list[dict]:
    """The subpipeline calls a session is inside, outermost first. A child
    session shares the debugger, so its node ids alone would not say which
    graph they are in."""
    path = []
    while session is not None and getattr(session, "_parent", None) is not None:
        node = session._parent.pipeline.get_node(session._call_node) \
            if session._call_node and session._parent.pipeline.has_node(session._call_node) else None
        path.append({"node": session._call_node,
                     "subpipeline": getattr(node, "subpipeline_id", None)})
        session = session._parent
    return path[::-1]


class StepDebugger:
    """Step-by-step debugging: pause before each node, inspect and edit the
    frame, step or resume. Its control methods are thread-safe.
    """

    def __init__(
        self,
        *,
        mode: str = RUN,
        delay: float = 0.0,
        on_event: Callable[[dict], None] | None = None,
    ):
        self.mode = STEP if mode == STEP else RUN
        self.delay = max(0.0, float(delay))
        self._on_event = on_event or (lambda event: None)

        self._lock = threading.Lock()
        self._go = asyncio.Event()
        self._steps = 0
        self._pending_set: dict[str, Any] = {}
        self._pending_drop: set[str] = set()
        self._loop: asyncio.AbstractEventLoop | None = None

        self.node: str | None = None
        #: The subpipeline calls the current node is inside, outermost first:
        #: [{"node": <calling node>, "subpipeline": <its subpipeline>}, ...];
        #: empty in the main graph.
        self.path: list[dict] = []
        self.vars: dict[str, Any] = {}
        self.waiting = False

    @property
    def state(self) -> dict:
        return {
            "mode": self.mode,
            "delay": self.delay,
            "node": self.node,
            "path": list(self.path),
            "vars": dict(self.vars),
            "waiting": self.waiting,
        }

    async def before_node(self, session, node, ctx: Context) -> Context:
        self._loop = asyncio.get_running_loop()
        self.node = node.id
        self.path = call_path(session)
        self.vars = dict(ctx.vars)
        self._emit("node_enter", node=node.id, node_type=node.type, path=self.path,
                   vars=self.vars)

        if self.mode == STEP:
            await self._wait_step()
        elif self.delay:
            await asyncio.sleep(self.delay)

        ctx = self._apply_pending(session, ctx)
        self.vars = dict(ctx.vars)
        return ctx

    async def after_node(self, session, node, ctx: Context) -> Context:
        self.vars = dict(ctx.vars)
        self._emit("node_exit", node=node.id, node_type=node.type, path=call_path(session),
                   vars=self.vars)
        return ctx

    def step(self, count: int = 1) -> None:
        with self._lock:
            self.mode = STEP
            self._steps += max(1, int(count))
        self._wake()

    def resume(self) -> None:
        with self._lock:
            self.mode = RUN
            self._steps = 0
        self._wake()

    def pause(self) -> None:
        with self._lock:
            self.mode = STEP
            self._steps = 0

    def set_delay(self, seconds: float) -> None:
        self.delay = max(0.0, float(seconds))

    def set_vars(self, values: dict[str, Any] | None = None, drop=()) -> None:
        with self._lock:
            self._pending_set.update(values or {})
            self._pending_drop.update(drop or ())
            for name in (values or {}):
                self._pending_drop.discard(name)
            for name in drop or ():
                self._pending_set.pop(name, None)

    async def _wait_step(self) -> None:
        while True:
            with self._lock:
                if self.mode == RUN:
                    return
                if self._steps > 0:
                    self._steps -= 1
                    self._go.clear()
                    return
                self.waiting = True
            self._emit("paused", node=self.node, path=list(self.path), vars=dict(self.vars))
            await self._go.wait()
            with self._lock:
                self.waiting = False
                self._go.clear()

    def _apply_pending(self, session, ctx: Context) -> Context:
        with self._lock:
            values = self._pending_set
            drops = self._pending_drop
            self._pending_set = {}
            self._pending_drop = set()
        if not values and not drops:
            return ctx

        for name in sorted(drops):
            ctx = ctx.without_var(name)
            self._emit("var_dropped", name=name)
        types = getattr(session.pipeline, "typesystem", None)
        for name, value in values.items():
            try:
                if types is not None:
                    types.check_write(
                        name, value,
                        _("debugger before node '{node}'", node=self.node),
                    )
            except Exception as exc:  # noqa: BLE001
                self._emit("var_rejected", name=name, error=str(exc))
                continue
            ctx = ctx.with_var(name, value)
            self._emit("var_set", name=name, value=value)
        return ctx

    def _wake(self) -> None:
        loop = self._loop
        if loop is None or loop.is_closed():
            self._go.set()
            return
        try:
            loop.call_soon_threadsafe(self._go.set)
        except RuntimeError:  # pragma: no cover
            self._go.set()

    def _emit(self, type_: str, **payload: Any) -> None:
        self._on_event({**payload, "type": type_})
