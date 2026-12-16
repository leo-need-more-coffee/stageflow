"""A logical operation keeps its key across retries and checkpoint replay."""
import asyncio
import unittest

from stageflow import BaseStage, MemoryStore, Pipeline, Policy, Session, register_stage
from stageflow.testing import isolated_stages


def mapped(mode):
    return Pipeline.from_dict({"nodes": [
        {"id": "start", "type": "entry", "variables": {"xs": [1, 2]}, "next": "loop"},
        {"id": "loop", "type": "map", "mode": mode, "body": "call", "items": "vars.xs",
         "collect": ["keys"], "next": "end"},
        {"id": "call", "type": "subpipeline", "subpipeline_id": "inner",
         "inputs": {"item": "item"}, "artifact_outputs": {"keys": "key"}},
        {"id": "end", "type": "terminal", "artifacts": ["keys"]},
    ], "subpipelines": {"inner": {"nodes": [
        {"id": "e", "type": "entry", "next": "do"},
        {"id": "do", "type": "stage", "stage": "RecordInvocation",
         "arguments": {"vars": ["item"]}, "outputs": {"key": "key"}, "next": "done",
         "retry": [{"error_equals": ["ValueError"], "max_attempts": 2, "interval_seconds": 0}]},
        {"id": "done", "type": "terminal", "artifacts": ["key"]},
    ]}}})


class InvocationTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.enterContext(isolated_stages())
        self.keys = {}
        self.pause = None
        self.ready = asyncio.Event()
        self.fail_first = False
        test = self

        @register_stage("RecordInvocation")
        class Record(BaseStage):
            async def run(self):
                item = self.get_arguments().get("item")
                calls = test.keys.setdefault(item, [])
                calls.append(self.idempotency_key)
                if item == test.pause:
                    test.ready.set()
                    await asyncio.Event().wait()
                if test.fail_first and len(calls) == 1:
                    raise ValueError()
                self.set_outputs({"key": self.idempotency_key})

    async def test_parallel_retries_belong_to_items(self):
        self.fail_first = True
        result = await Session("r", mapped("parallel")).run()
        a, b = result.artifacts["keys"]
        self.assertNotEqual(a, b)
        self.assertEqual(self.keys, {1: [a, a], 2: [b, b]})

    async def test_takeover_replays_whole_block_with_stable_keys(self):
        for mode in ("sequential", "parallel"):
            with self.subTest(mode=mode):
                self.keys.clear()
                self.ready.clear()
                self.pause = 2
                store = MemoryStore()
                run = Session("r", mapped(mode), checkpoint="every_node", store=store)
                task = asyncio.create_task(run.run())
                try:
                    await asyncio.wait_for(self.ready.wait(), 2)
                finally:
                    task.cancel()
                    await asyncio.gather(task, return_exceptions=True)
                self.pause = None
                saved = await store.load("r")
                self.assertEqual(saved.snapshot["current_node_id"], "loop")
                self.assertIsNone(saved.snapshot["call"])
                restored = await Session.restore(store, "r", policy=Policy(), takeover=True,
                                                 checkpoint="every_node")
                result = await restored.run()
                a, b = result.artifacts["keys"]
                self.assertNotEqual(a, b)
                self.assertEqual(self.keys, {1: [a, a], 2: [b, b]})

    async def test_parallel_branches_keep_keys_when_execution_order_changes(self):
        @register_stage("InvocationLabel")
        class Label(BaseStage):
            async def run(self):
                self.set_outputs(self.get_arguments())

        for order in (["one", "two"], ["two", "one"]):
            pipeline = Pipeline.from_dict({"entry": "p", "nodes": [
                {"id": "p", "type": "parallel", "branches": [
                    {"id": name, "entry": name} for name in order]},
                *[{"id": name, "type": "stage", "stage": "InvocationLabel",
                   "arguments": {"const": {"item": name}}, "outputs": {"item": "item"}, "next": "s"}
                  for name in order],
                {"id": "s", "type": "stage", "stage": "RecordInvocation",
                 "arguments": {"vars": ["item"]}, "consume": ["item"]},
            ]})
            await Session("r", pipeline).run()
        a, b = self.keys.values()
        self.assertEqual(a[0], a[1])
        self.assertEqual(b[0], b[1])
        self.assertNotEqual(a[0], b[0])
