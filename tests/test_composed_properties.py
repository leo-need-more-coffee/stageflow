"""Generated round trips through map, cyclic calls, waits and shared budgets."""
import asyncio
import unittest

try:
    from hypothesis import given, settings
    from hypothesis import strategies as st
except ImportError:  # pragma: no cover
    raise unittest.SkipTest("hypothesis is not installed")

from stageflow import BaseStage, Limits, MemoryStore, Pipeline, Policy, Session, register_stage
from stageflow.exceptions import PipelineValidationError
from stageflow.testing import isolated_stages


def rounds(width, depth, mode):
    """One batch per answer. Wrappers vary the checkpointed call depth."""
    sub = {"work": {"entry": "record", "nodes": [
        {"id": "record", "type": "stage", "stage": "RoundRecord",
         "arguments": {"vars": ["turn", "item"]}, "outputs": {"key": "key"}, "next": "end",
         "retry": [{"error_equals": ["ValueError"], "max_attempts": 2, "interval_seconds": 0}]},
        {"id": "end", "type": "terminal", "artifacts": ["key"]},
    ]}}
    inner = {"entry": "ask", "nodes": [
        {"id": "ask", "type": "wait", "input": "answer", "outputs": {"turn": "turn"}, "next": "batch"},
        {"id": "batch", "type": "map", "mode": mode, "items": str(list(range(width))),
         "body": "call", "collect": ["key"], "next": "end"},
        {"id": "call", "type": "subpipeline", "subpipeline_id": "work",
         "inputs": {"item": "item", "turn": "turn"}, "artifact_outputs": {"key": "key"}},
        {"id": "end", "type": "terminal", "artifacts": ["turn", "key"]},
    ]}
    for i in range(depth + 1):
        sub[f"step{i}"] = inner
        inner = {"entry": "next", "nodes": [
            {"id": "next", "type": "subpipeline", "subpipeline_id": f"step{i}",
             "artifact_outputs": {"turn": "turn", "key": "key"}, "next": "end"},
            {"id": "end", "type": "terminal", "artifacts": ["turn", "key"]},
        ]}
    return Pipeline.from_dict({"entry": "loop", "subpipelines": sub, "nodes": [
        dict(inner["nodes"][0], id="loop", next="again"),
        {"id": "again", "type": "condition", "condition": "vars.turn > 0", "then": "loop", "else": "end"},
        inner["nodes"][1],
    ]})


def execute(pipeline, answers, yields, policy, checkpoint=None):
    """Run once with queued inputs or resume at each wait. Record every attempt."""
    calls = {}

    @register_stage("RoundRecord")
    class Record(BaseStage):
        """
        reserve:
          calls: 1
        """
        async def run(self):
            args = self.get_arguments()
            item = args["item"]
            for _ in range(yields[item]):
                await asyncio.sleep(0)
            attempts = calls.setdefault((args["turn"], item), [])
            attempts.append(self.idempotency_key)
            if len(attempts) == 1:
                raise ValueError()
            self.set_outputs({"key": self.idempotency_key})

    async def drive():
        store = MemoryStore() if checkpoint else None
        session = Session("run", pipeline, policy=policy, store=store, checkpoint=checkpoint or "wait")
        for turn in answers:
            if store:
                result = await session.run()
                if not result.waiting:
                    return result
                session = await Session.restore(store, "run", policy=policy, checkpoint=checkpoint)
            await session.input("answer", {"turn": turn})
        return await session.run()

    async def bounded():
        return await asyncio.wait_for(drive(), 5)

    return asyncio.run(bounded()), calls


SCHEDULES = st.lists(st.integers(0, 3), min_size=1, max_size=4)
CHECKPOINTS = st.sampled_from(["wait", "every_node"])
CASES = settings(max_examples=30, deadline=None)


class CompositionTests(unittest.TestCase):
    @CASES
    @given(SCHEDULES, st.integers(1, 4), st.integers(0, 2), st.integers(1, 4), CHECKPOINTS)
    def test_schedule_and_resume_preserve_logical_operations(self, yields, count, depth, slots, checkpoint):
        width = len(yields)
        answers = list(reversed(range(count)))
        limits = Limits(counters={"calls": count * width * 2, "steps": 500}, gauges={"concurrency": slots})
        policy = Policy(stages={"RoundRecord"}, allow_cycles=True, limits=limits)
        with isolated_stages():
            baseline, expected = execute(rounds(width, depth, "sequential"), answers, [0] * width, policy)
        with isolated_stages():
            graph = rounds(width, depth, "parallel").compile()
            result, actual = execute(graph, answers, yields, policy, checkpoint)
            for restricted in (Policy(), Policy(allow_cycles=True, stages=set())):
                with self.assertRaises(PipelineValidationError):
                    graph.validate(restricted)
        self.assertEqual(set(expected), {(turn, i) for turn in answers for i in range(width)})
        self.assertEqual(actual, expected)
        self.assertEqual(len({key for key, _ in actual.values()}), count * width)
        self.assertTrue(all(first == retry for first, retry in actual.values()))
        self.assertEqual(result.artifacts, baseline.artifacts)
        self.assertEqual(result.artifacts["key"], [actual[0, i][0] for i in range(width)])
        self.assertEqual(result.meters["calls"], count * width * 2)
        self.assertEqual(result.meters["steps"] - baseline.meters["steps"], count * (depth + 2))

    @CASES
    @given(SCHEDULES, st.integers(0, 2), st.integers(1, 3), CHECKPOINTS, st.data())
    def test_reservation_ceiling_across_cycles_and_restores(self, yields, depth, slots, checkpoint, data):
        width = len(yields)
        allowed = data.draw(st.integers(2 * width, 6 * width - 1))
        limits = Limits(counters={"calls": allowed, "steps": 500}, gauges={"concurrency": slots})
        policy = Policy(allow_cycles=True, limits=limits)
        with isolated_stages():
            result, calls = execute(rounds(width, depth, "parallel"), [2, 1, 0], yields, policy, checkpoint)
        self.assertEqual(result.result["status"], "budget_exceeded")
        self.assertEqual(result.result["meter"], "calls")
        self.assertEqual(result.meters["calls"], allowed)
        self.assertLessEqual(sum(map(len, calls.values())), allowed)

    @CASES
    @given(st.integers(1, 8), st.integers(1, 80))
    def test_allowed_ring_stops_at_step_limit(self, size, steps):
        graph = Pipeline.from_dict({"entry": "n0", "nodes": [
            {"id": f"n{i}", "type": "condition", "condition": "true",
             "then": f"n{(i + 1) % size}", "else": "n0"} for i in range(size)
        ]})
        with self.assertRaises(PipelineValidationError):
            graph.validate()
        limits = Limits(counters={"steps": steps})
        policy = Policy(allow_cycles=True, limits=limits)
        result = asyncio.run(Session("ring", graph, policy=policy).run())
        compiled = graph.compile()
        with self.assertRaises(PipelineValidationError):
            compiled.validate()
        self.assertEqual(asyncio.run(compiled.run("ring", policy=policy)).result, result.result)
        self.assertEqual(result.result["status"], "budget_exceeded")
        self.assertEqual(result.result["meter"], "steps")
        self.assertEqual(result.result["spent"], steps + 1)
