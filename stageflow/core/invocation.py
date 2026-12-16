"""Stable operation identities, independent of asyncio scheduling."""
from __future__ import annotations

from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from typing import Iterator
from urllib.parse import quote


@dataclass
class _Path:
    prefix: str
    starts: dict[str, int] = field(default_factory=dict)


class Invocations:
    """Only the main path is checkpointed. On replay, each block reconstructs
    its private counters from the branch name or item index, even if the tasks
    run in a different order. A retry stays within the same node visit.
    """

    def __init__(self, run_id: str):
        self.root = _Path(quote(run_id, safe=""))
        self._path = ContextVar("invocation_path", default=self.root)

    def start(self, node: str) -> None:
        starts = self._path.get().starts
        starts[node] = starts.get(node, 0) + 1

    def stage_key(self, node: str) -> str:
        path = self._path.get()
        return f"{path.prefix}:{quote(node, safe='')}:{path.starts.get(node, 1)}"

    def child_prefix(self, node: str) -> str:
        path = self._path.get()
        visit = path.starts.get(node, 1)
        # Keep the existing key format for ordinary first calls.
        suffix = "" if visit == 1 else f"@{visit}"
        return f"{path.prefix}:{quote(node, safe='')}{suffix}"

    @contextmanager
    def branch(self, node: str, index: int | str) -> Iterator[None]:
        prefix = f"{self.child_prefix(node)}[{quote(str(index), safe='')}]"
        token = self._path.set(_Path(prefix))
        try:
            yield
        finally:
            self._path.reset(token)
