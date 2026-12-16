"""Session snapshots, nested calls and optimistic ownership of a durable run.

Only the root owns a store. Suspended children contribute call frames to
the same checkpoint, sharing the root's budget and input queue.
"""
from __future__ import annotations

from typing import TYPE_CHECKING, Iterator

from .context import copy_json
from .durable import (
    FAILED,
    FINISHED,
    RUNNING,
    WAITING,
    Checkpoint,
    CheckpointConflict,
    CheckpointError,
    CheckpointStore,
)
from .event import Event

if TYPE_CHECKING:
    from .session import Session, SessionResult


def root(session: Session) -> "Session":
    """The session of the main graph: the one with the store."""
    while session._parent is not None:
        session = session._parent
    return session


def stack(session: Session) -> Iterator[Session]:
    """This session and the ones that called it, innermost first."""
    while session is not None:
        yield session
        session = session._parent


def _frame(session: Session) -> dict:
    """The fields shared by the root and every nested call in a snapshot."""
    child = session._child
    call = ({"node": child._call_node, **_frame(child)}
            if child is not None else copy_json(session._resume_call))
    return {
        "current_node_id": session._current_node_id,
        "context": session.context.to_dict(),
        "artifacts": copy_json(session.artifacts),
        "waits": dict(session._waits),
        "node_starts": dict(session.invocations.root.starts),
        "call": call,
    }


def load_call_state(session: Session, saved: dict) -> None:
    session._current_node_id = saved.get("current_node_id")
    session.artifacts = dict(saved.get("artifacts") or {})
    session._waits = dict(saved.get("waits") or {})
    session.invocations.root.starts = dict(saved.get("node_starts") or {})
    session._resume_call = saved.get("call")


async def _save(session: Session, state: str) -> None:
    deadline = session._suspended.deadline if state == WAITING and session._suspended else None
    checkpoint = Checkpoint(run_id=session.id, version=0, state=state,
                            snapshot=session.snapshot(history=False), deadline=deadline)
    stored = await session.store.save(checkpoint, expected=session._version)
    session._version = stored.version


async def _claim(session: Session) -> None:
    """Mark the run as running in the store before doing anything, so that
    a second process resuming it at the same time fails here."""
    if session._version is None:
        await _save(session, RUNNING)  # a new run: its id must be free
        return
    current = await session.store.load(session.id)
    if current is None:
        raise CheckpointError(f"run '{session.id}' is not in the store")
    if current.version != session._version:
        raise CheckpointConflict(
            f"run '{session.id}' changed since it was restored "
            f"(version {session._version}, now {current.version})")
    if current.state in (FINISHED, FAILED):
        raise CheckpointError(f"run '{session.id}' is already {current.state}")
    if current.state == RUNNING and not session._takeover:
        raise CheckpointConflict(
            f"run '{session.id}' is running elsewhere; restore it with "
            f"takeover=True if that process is gone")
    await _save(session, RUNNING)


async def run(session: Session) -> SessionResult:
    if session.store is None:
        return await session._run()
    await _claim(session)
    try:
        result = await session._run()
    except Exception:
        await _save(session, FAILED)
        raise
    # BaseExceptions (a cancelled run, an interpreter shutting down) leave
    # the run marked as running: `restore(takeover=True)` picks it up.
    await _save(session, WAITING if session._suspended else FINISHED)
    return result


async def between_nodes(session: Session, next_id: str) -> None:
    """Only commit complete blocks. A single parallel branch cannot checkpoint
    the progress of the other branches."""
    owner = root(session)
    if owner.store is None or any(s._nesting for s in stack(session)):
        return
    session._current_node_id = next_id
    await _save(owner, RUNNING)


def snapshot(session: Session, history: bool) -> dict:
    return {
        "session_id": session.id,
        **_frame(session),
        "result": copy_json(session.result),
        "event_history": ([event.to_dict() for event in session.event_history]
                          if history else []),
        "input_history": list(session.inputs.history),
        "pending_inputs": {k: list(v) for k, v in session.inputs.pending.items()},
        "waiting": session._suspended.as_result() if session._suspended else None,
        "stopped": session.stopped,
        "paused": session.paused,
        "skip_requested": session._skip_requested,
        "pipeline": copy_json(session.pipeline.raw_json),
        # Spent meters, so that a restored session continues from them.
        "meters": session.budget.report(),
    }


def load_snapshot(session: Session, snapshot: dict) -> None:
    session.budget.restore(snapshot.get("meters"))
    load_call_state(session, snapshot)
    session.result = snapshot.get("result")
    session.inputs.history.extend(snapshot.get("input_history", []))
    for type_, entries in (snapshot.get("pending_inputs") or {}).items():
        session.inputs.pending.setdefault(type_, []).extend(entries)
    session.event_history.extend(Event.from_dict(e) for e in snapshot.get("event_history", []))
    session._skip_requested = snapshot.get("skip_requested", False)
    if snapshot.get("stopped", False):
        session._stop_requested.set()
    if snapshot.get("paused", False):
        session._running.clear()


async def load(store: CheckpointStore, run_id: str) -> Checkpoint:
    saved = await store.load(run_id)
    if saved is None:
        raise CheckpointError(f"run '{run_id}' is not in the store")
    if saved.state in (FINISHED, FAILED):
        raise CheckpointError(f"run '{run_id}' is already {saved.state}")
    return saved


def restored(session: Session, saved: Checkpoint, takeover: bool) -> None:
    session._version = saved.version
    session._takeover = takeover
    if saved.state == WAITING:
        session.result = None  # "waiting" was the answer of the last run
    session.emit(Event(type="session_restored", session_id=saved.run_id,
                       payload={"state": saved.state, "version": saved.version}))
