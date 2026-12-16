"""Compilation must preserve cycles, per-session policy and observable behavior."""
import asyncio
import json
import unittest
from unittest.mock import patch

from stageflow import (
    CompiledPipeline, Context, ExpressionError, Limits, MemoryStore,
    Pipeline, PipelineValidationError, Policy, Session,
)


def call(name, target, **fields):
    return {"id": name, "type": "subpipeline", "subpipeline_id": target, **fields}


def terminal(**fields):
    return {"id": "end", "type": "terminal", **fields}


def graph(*nodes, **fields):
    return {"entry": nodes[0]["id"], "nodes": list(nodes), **fields}


def observable(result):
    events = [{k: v for k, v in event.to_dict().items() if k != "timestamp"}
              for event in result.history]
    meters = {k: v for k, v in result.meters.items() if k != "seconds"}
    return (result.result, result.terminal, result.artifacts, result.context.to_dict(), events, meters)


class CompilationTests(unittest.IsolatedAsyncioTestCase):
    async def test_recursive_calls_have_finite_plans_and_independent_limits(self):
        for target in ("alpha", "beta"):
            with self.subTest(target=target):
                pipeline = Pipeline.from_dict(graph(call("outer", "alpha"), subpipelines={
                    "alpha": graph(call("again", target)),
                    "beta": graph(call("back", "alpha")),
                }))
                plan = pipeline.compile()
                self.assertIsInstance(plan, CompiledPipeline)
                for depth in (3, 5):
                    policy = Policy(limits=Limits(gauges={"depth": depth}))
                    plain = await Session("r", pipeline, policy=policy).run()
                    with patch.object(Pipeline, "from_dict", side_effect=AssertionError("reparse")):
                        result = await plan.run("r", policy=policy)
                    self.assertEqual(observable(plain), observable(result))
                    self.assertEqual(result.result["meter"], "depth")
                    self.assertEqual(result.meters["peak_depth"], depth)

    async def test_cycle_through_exit_reuses_child_without_unrolling(self):
        sub = graph(
            {"id": "s", "type": "entry", "variables": {"n": 0}, "next": "plus"},
            {"id": "plus", "type": "stage", "stage": "IncrementStage",
             "arguments": {"vars": {"current": "n"}}, "outputs": {"value": "n"}, "next": "test"},
            {"id": "test", "type": "condition", "condition": "vars.n < 4",
             "then": "more", "else": "end"},
            {"id": "more", "type": "terminal", "artifacts": ["n"]},
            terminal(artifacts=["n"]),
        )
        pipeline = Pipeline.from_dict(graph(
            call("step", "count", inputs={"n": "n"}, artifact_outputs={"n": "n"},
                 exits={"more": "step"}, next="end"),
            terminal(artifacts=["n"]), subpipelines={"count": sub},
        ))
        plan = pipeline.compile()
        policy = Policy(allow_cycles=True, limits=Limits(counters={"steps": 50}))
        with self.assertRaises(PipelineValidationError):
            plan.validate()
        options = {"context": Context({"n": 0}), "policy": policy}
        plain = await Session("exits", pipeline, **options).run()
        with patch.object(Pipeline, "from_dict", side_effect=AssertionError("reparse")):
            result = await plan.run("exits", **options)
        self.assertEqual(observable(plain), observable(result))
        self.assertEqual(result.artifacts, {"n": 4})
        with self.assertRaises(PipelineValidationError):
            await plan.run("denied", policy=Policy(allow_cycles=True, stages=set()))
        with self.assertRaises(PipelineValidationError):
            await plan.run("no-loops")

    async def test_start_variants_and_repeated_concurrent_runs(self):
        child = graph(
            {"id": "s", "type": "entry", "variables": {"x.$": "vars.seed + 1"}, "next": "end"},
            {"id": "twice", "type": "stage", "stage": "CopyValueStage",
             "arguments": {"const": {"value.$": "2 * vars.x"}},
             "outputs": {"x.$": "output.value + 1"}, "next": "end"},
            terminal(artifacts=["x"]),
        )
        data = graph(
            call("one", "sub", inputs={"seed": "seed"}, artifact_outputs={"a": "x"}, next="two"),
            call("two", "sub", start="twice", inputs={"seed": "seed"},
                 artifact_outputs={"b": "x"}, next="end"),
            terminal(artifacts=["a", "b"]), subpipelines={"sub": child},
        )
        plan = Pipeline.from_dict(data).compile()
        child["nodes"][0]["variables"]["x.$"] = "0"
        results = await asyncio.gather(*(
            plan.run(str(i), context=Context({"seed": i})) for i in range(10)))
        for i, result in enumerate(results):
            self.assertEqual(result.artifacts, {"a": i + 1, "b": 2 * (i + 1) + 1})

    async def test_local_declarations_shadow_each_other(self):
        def wrapper(value):
            return graph(call("invoke", "local", result_output="v", next="end"),
                         terminal(artifacts=["v"]),
                         subpipelines={"local": graph(terminal(result={"value": value}))})

        pipeline = Pipeline.from_dict(graph(
            call("first", "a", artifact_outputs={"x": "v"}, next="second"),
            call("second", "b", artifact_outputs={"y": "v"}, next="end"),
            terminal(artifacts=["x", "y"]), subpipelines={"a": wrapper(1), "b": wrapper(2)}))
        result = await pipeline.compile().run("r")
        self.assertEqual(result.artifacts, {"x": {"value": 1}, "y": {"value": 2}})

    async def test_call_variants_include_inherited_types(self):
        def wrapper(alias):
            return graph(call("pass", "leaf", inputs={"x": "x"}), types={"T": alias})

        pipeline = Pipeline.from_dict(graph(
            call("first", "a", inputs={"x": "i"}, next="second"),
            call("second", "b", inputs={"x": "s"}), subpipelines={
                "a": wrapper("int"), "b": wrapper("string"),
                "leaf": graph(terminal(), variables={"x": "T"}),
            }))
        frame = Context({"i": 1, "s": "hello"})
        normal = await Session("types", pipeline, context=frame).run()
        result = await pipeline.compile().run("types", context=frame)
        self.assertEqual(observable(normal), observable(result))

    async def test_cel_failure_is_lazy(self):
        pipeline = Pipeline.from_dict(graph(
            {"id": "s", "type": "entry", "variables": {"x.$": "bad("}, "next": "end"},
            terminal(artifacts=["x"])))
        plan = pipeline.compile()
        result = await plan.run("ok", context=Context({"x": 1}))
        self.assertEqual(result.artifacts, {"x": 1})
        with self.assertRaises(ExpressionError):
            await plan.run("bad")

    async def test_checkpoint_roundtrip_has_no_plan_state(self):
        child = graph({"id": "ask", "type": "wait", "input": "answer", "next": "end",
                       "outputs": {"v": "v"}}, terminal(artifacts=["v"]))
        data = graph(call("first", "sub", artifact_outputs={"x": "v"}, next="end"),
                     terminal(artifacts=["x"]), subpipelines={"sub": child})
        plan = Pipeline.from_dict(data).compile()
        store = MemoryStore()
        waiting = await plan.run("id", store=store)
        self.assertEqual(waiting.waiting["path"], ["first", "ask"])
        snapshot = json.loads(json.dumps((await store.load("id")).snapshot))
        self.assertEqual(snapshot["pipeline"], data)
        for supplied in (None, plan):
            session = Session.from_snapshot(snapshot, pipeline=supplied, policy=Policy())
            await session.input("answer", {"v": 123})
            self.assertEqual((await session.run()).artifacts, {"x": 123})

    def test_long_ring_of_calls_with_a_wait_inside_map(self):
        count = 1100
        subs = {f"s{i}": graph(call("go", f"s{(i + 1) % count}")) for i in range(count)}
        subs[f"s{count - 1}"]["nodes"].append({"id": "w", "type": "wait", "input": "answer"})
        pipeline = Pipeline.from_dict(graph(
            {"id": "m", "type": "map", "body": "invoke", "items": "[1]"},
            call("invoke", "s0"), subpipelines=subs))
        for candidate in (pipeline, pipeline.compile()):
            with self.assertRaisesRegex(PipelineValidationError, "has a wait node"):
                candidate.validate()
