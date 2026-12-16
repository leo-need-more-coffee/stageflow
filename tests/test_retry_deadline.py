"""Retries share the run's active-time budget."""
import asyncio
import unittest
from unittest.mock import patch

from stageflow import (
    BaseStage, BudgetExceeded, Context, Limits, Pipeline, Policy, Retrier, Session,
    register_stage,
)
from stageflow.core.nodes import TerminalNode
from stageflow.core.nodes.recovery import run_with_retry

from _support import StubSession


@register_stage("RetryDeadlineStage")
class RetryDeadlineStage(BaseStage):
    async def run(self):
        raise ValueError("temporary failure")


class RetryDeadlineTests(unittest.IsolatedAsyncioTestCase):
    async def test_deadline_interrupts_backoff_and_ends_the_run(self):
        graph = Pipeline.from_dict({"entry": "guard", "nodes": [
            {"id": "guard", "type": "try", "body": "s",
             "except": [{"error_equals": ["*"], "next": "handled"}]},
            {"id": "handled", "type": "terminal", "result": {"status": "caught"}},
            {"id": "s", "type": "stage", "stage": "RetryDeadlineStage",
             "retry": [{"error_equals": ["*"], "max_attempts": 2, "interval_seconds": 30}]},
        ]})
        policy = Policy(limits=Limits(counters={"seconds": 0.1}))
        graph.validate(policy)
        session = Session(id="retry", pipeline=graph, policy=policy)
        result = await asyncio.wait_for(session.run(), timeout=2)
        self.assertEqual(result.result["status"], "budget_exceeded")
        self.assertEqual(result.result["meter"], "seconds")
        events = [event.type for event in result.history]
        self.assertEqual(events.count("stage_started"), 1)
        self.assertEqual(events.count("node_retry"), 1)

    async def test_deadline_rechecked_even_after_zero_delay(self):
        session = StubSession(limits=Limits(counters={"seconds": 10}))
        session.budget.start()
        node = TerminalNode(id="n", retry=[Retrier(error_equals=["*"], interval_seconds=0)])
        calls = []

        async def fail():
            calls.append(1)
            raise ValueError()

        async def wake_late(delay):
            session.budget.restore({"seconds": 11})

        with patch("asyncio.sleep", wake_late):
            with self.assertRaises(BudgetExceeded):
                await run_with_retry(node, session, Context(), fail)
        self.assertEqual(len(calls), 1)
