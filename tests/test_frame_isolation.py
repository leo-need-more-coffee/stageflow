"""Mutable JSON arguments must stay local to a single stage invocation."""
import unittest

from stageflow import BaseStage, Context, Pipeline, Session, register_stage
from stageflow.testing import isolated_stages


@register_stage("IsolationAppend")
class Append(BaseStage):
    async def run(self):
        args = self.get_arguments()
        args["data"]["items"].append(args["label"])
        args["options"].append(args["label"])
        self.set_outputs({"seen": [args["data"], args["options"]]})


def branch(label):
    return {"id": label, "type": "stage", "stage": "IsolationAppend",
            "arguments": {"vars": {"data": "data"}, "const": {"options": [], "label": label}},
            "outputs": {"seen": label}}


class FrameIsolationTests(unittest.IsolatedAsyncioTestCase):
    def test_reads_writes_and_snapshots_detach_json_containers(self):
        source = {"items": []}
        for ctx in (Context({"x": source}), Context().with_var("x", source)):
            source["items"].append("caller")
            ctx.get_var("x")["items"].append("stage")
            ctx.vars["x"]["items"].append("debugger")
            ctx.to_dict()["vars"]["x"]["items"].append("snapshot")
            self.assertEqual(ctx.get_var("x"), {"items": []})

    def test_host_objects_stay_opaque(self):
        handle = object()
        self.assertIs(Context({"items": [handle]}).get_var("items")[0], handle)

    async def test_parallel_branches_and_repeated_runs(self):
        graph = {"nodes": [
            {"id": "e", "type": "entry", "variables": {"data": {"items": []}}, "next": "p"},
            {"id": "p", "type": "parallel", "branches": ["a", "b"], "next": "d"},
            branch("a"), branch("b"),
            {"id": "d", "type": "terminal", "result": {}, "artifacts": ["a", "b", "data"]},
        ]}
        pipeline = Pipeline.from_dict(graph)
        pipeline.validate()
        first = await Session(id="one", pipeline=pipeline).run()
        second = await Session(id="two", pipeline=pipeline).run()
        plan = pipeline.compile()
        for result in (first, second, await plan.run("three"), await plan.run("four")):
            self.assertEqual(result.artifacts["data"], {"items": []})
            for label in ("a", "b"):
                self.assertEqual(result.artifacts[label], [{"items": [label]}, [label]])
        self.assertEqual(graph["nodes"][0]["variables"]["data"], {"items": []})
        self.assertEqual(graph["nodes"][2]["arguments"]["const"]["options"], [])

    async def test_retry_gets_fresh_literals_and_variables(self):
        self.enterContext(isolated_stages())
        seen = []

        @register_stage("IsolationRetry")
        class Retry(BaseStage):
            async def run(self):
                args = self.get_arguments()
                seen.append((len(args["xs"]), len(args["ys"])))
                args["xs"].append(1)
                args["ys"].append(2)
                if len(seen) == 1:
                    raise ValueError()

        graph = Pipeline.from_dict({"nodes": [
            {"id": "e", "type": "entry", "variables": {"xs": []}, "next": "s"},
            {"id": "s", "type": "stage", "stage": "IsolationRetry",
             "arguments": {"vars": ["xs"], "const": {"ys": []}},
             "retry": [{"error_equals": ["ValueError"], "max_attempts": 2, "interval_seconds": 0}]},
        ]})
        await Session("retry", graph).run()
        self.assertEqual(seen, [(0, 0), (0, 0)])

    def test_copies_preserve_internal_aliases_and_cycles(self):
        items = []
        root = {"first": items, "second": items}
        items.append(root)
        ctx = Context({"root": root})
        result = ctx.get_var("root")
        self.assertIsNot(result["first"], items)
        self.assertIs(result["first"], result["second"])
        self.assertIs(result["first"][0], result)

    async def test_parallel_expose_shares_internally_but_reads_are_independent(self):
        first, second = branch("a"), branch("b")
        first["expose"] = {"data": "alias"}
        pipeline = Pipeline.from_dict({"nodes": [
            {"id": "e", "type": "entry", "variables": {"data": {"items": []}}, "next": "p"},
            {"id": "p", "type": "parallel", "branches": ["a", "b"], "next": "d"},
            first, second,
            {"id": "d", "type": "terminal", "result": {}, "artifacts": ["data", "alias"]},
        ]})
        pipeline.validate()
        result = await Session("shared", pipeline).run()
        frame = result.context
        self.assertIs(frame._vars["data"], frame._vars["alias"])
        for values in (frame.vars, frame.to_dict()["vars"], result.artifacts):
            values["alias"]["items"].append(1)
            self.assertEqual(values["data"]["items"], [])
        self.assertEqual(frame.get_var("alias")["items"], [])
