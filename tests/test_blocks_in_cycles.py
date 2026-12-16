"""A block (map, try, parallel) on a cycle keeps its body.

The body of a block is "reachable from its start, but not from its next". On
a cycle the walk from `next` comes back to the block's own node; it used to go
on into the body from there, so the whole body counted as "after" and was
empty: a map ran nothing and failed at `collect`, a try caught nothing, a
parallel had empty branches. Found by stageflow-bench (a chat loop around map
nodes), bugs/map_body_in_cycle.py there.
"""
import unittest

import stageflow.builtins  # noqa: F401
from stageflow import Pipeline, Policy, Session
from stageflow.exceptions import PipelineValidationError

LOOPS = Policy(allow_cycles=True)

COUNT = {"id": "count", "type": "stage", "stage": "IncrementStage",
         "arguments": {"vars": {"current": "n"}}, "outputs": {"value": "n"}, "next": "again"}
DONE = {"id": "done", "type": "terminal", "result": {"status": "ok"}}


def looped(block, body, cyclic=True, artifacts=()):
    """start -> block (with body) -> count -> again -> block | done"""
    again = {"id": "again", "type": "condition", "condition": "vars.n < 2",
             "then": "block" if cyclic else "done", "else": "done"}
    return Pipeline.from_dict({"nodes": [
        {"id": "start", "type": "entry", "variables": {"n": 0, "items": [1, 2]}, "next": "block"},
        dict(block, id="block", next="count"), *body, COUNT, again,
        dict(DONE, artifacts=["n", *artifacts]),
    ]})


MAP = {"type": "map", "items": "vars.items", "body": "copy", "item_var": "item",
       "collect": {"out": "outs"}}
COPY = {"id": "copy", "type": "stage", "stage": "CopyValueStage",
        "arguments": {"vars": {"value": "item"}}, "outputs": {"value": "out"}, "next": None}
TRY = {"type": "try", "body": "boom",
       "except": [{"error_equals": ["*"], "next": "caught"}]}
BOOM = {"id": "boom", "type": "stage", "stage": "FailStage", "next": None}
CAUGHT = {"id": "caught", "type": "stage", "stage": "IncrementStage",
          "arguments": {"vars": {"current": "caught"}}, "outputs": {"value": "caught"},
          "next": None}
PARALLEL = {"type": "parallel", "branches": [{"id": "a", "entry": "left"},
                                             {"id": "b", "entry": "right"}]}
LEFT = {"id": "left", "type": "stage", "stage": "SetValueStage",
        "arguments": {"const": {"value": "L"}}, "outputs": {"value": "l"}, "next": None}
RIGHT = {"id": "right", "type": "stage", "stage": "SetValueStage",
         "arguments": {"const": {"value": "R"}}, "outputs": {"value": "r"}, "next": None}


class BodyTests(unittest.TestCase):
    def test_the_body_is_the_same_with_and_without_the_cycle(self):
        for name, block, body in (("map", MAP, [COPY]), ("try", TRY, [BOOM, CAUGHT]),
                                  ("parallel", PARALLEL, [LEFT, RIGHT])):
            with self.subTest(block=name):
                found = [sorted(looped(block, body, cyclic).get_node("block")
                                .enclosed(looped(block, body, cyclic)))
                         for cyclic in (False, True)]
                self.assertEqual(found[0], found[1])
                self.assertTrue(found[1])


class RunTests(unittest.IsolatedAsyncioTestCase):
    async def run_looped(self, block, body, artifacts=(), variables=None):
        pipeline = looped(block, body, artifacts=artifacts)
        pipeline.validate(LOOPS)
        normal = await Session(id="c", pipeline=pipeline, policy=LOOPS).run()
        compiled = await pipeline.compile().run("c", policy=LOOPS)
        self.assertEqual(normal.artifacts, compiled.artifacts)
        return normal

    async def test_a_map_on_a_cycle_runs_its_body_every_round(self):
        result = await self.run_looped(MAP, [COPY], artifacts=["outs"])
        self.assertEqual(result.artifacts, {"n": 2, "outs": [1, 2]})

    async def test_a_try_on_a_cycle_catches_every_round(self):
        pipeline = looped(TRY, [BOOM, CAUGHT], artifacts=["caught"])
        pipeline.raw_json["nodes"][0]["variables"]["caught"] = 0
        pipeline = Pipeline.from_dict(pipeline.raw_json)
        result = await Session(id="t", pipeline=pipeline, policy=LOOPS).run()
        compiled = await pipeline.compile().run("t", policy=LOOPS)
        self.assertEqual(result.artifacts, compiled.artifacts)
        self.assertEqual(result.artifacts, {"n": 2, "caught": 2})

    async def test_a_parallel_on_a_cycle_runs_its_branches(self):
        result = await self.run_looped(PARALLEL, [LEFT, RIGHT], artifacts=["l", "r"])
        self.assertEqual(result.artifacts, {"n": 2, "l": "L", "r": "R"})


class ValidationTests(unittest.TestCase):
    """A body that is also reached after the block is empty: said before the run."""

    def errors(self, block, body, after):
        pipeline = Pipeline.from_dict({"nodes": [
            {"id": "start", "type": "entry", "variables": {"items": [1]}, "next": "block"},
            dict(block, id="block", next="after"), *body,
            # `after` leads straight into the body: it is not the block's own
            {"id": "after", "type": "condition", "condition": "true",
             "then": after, "else": "done"},
            DONE,
        ]})
        try:
            pipeline.validate(LOOPS)
        except PipelineValidationError as exc:
            return "; ".join(exc.errors)
        return ""

    def test_an_empty_body_is_refused(self):
        for name, block, body, entry in (("map", MAP, [COPY], "copy"),
                                         ("try", TRY, [BOOM, CAUGHT], "boom"),
                                         ("parallel", PARALLEL, [LEFT, RIGHT], "left")):
            with self.subTest(block=name):
                self.assertIn(f"block: '{entry}' is also reached after the block, "
                              "from its next 'after': the block would run nothing",
                              self.errors(block, body, entry))

    def test_a_cycle_through_the_block_itself_is_fine(self):
        self.assertEqual(self.errors(MAP, [COPY], "block"), "")


if __name__ == "__main__":
    unittest.main()
