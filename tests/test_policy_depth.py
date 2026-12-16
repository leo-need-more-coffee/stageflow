"""Static depth of subpipeline declarations, independent of order edges."""
import unittest
from types import SimpleNamespace

from stageflow import Limits, Pipeline, Policy, Session
from stageflow.core.policy import _subpipeline_depth


def graph(*names, scope=None):
    data = {"entry": "n0", "nodes": [
        {"id": f"n{i}", "type": "subpipeline", "subpipeline_id": name}
        for i, name in enumerate(names)
    ] or [{"id": "n0", "type": "terminal"}]}
    if scope is not None:
        data["subpipelines"] = scope
    return data


def depth(data):
    return _subpipeline_depth(SimpleNamespace(raw_json=data))


class PolicyDepthTests(unittest.TestCase):
    def test_long_chain_with_recursive_tail(self):
        names = [f"child{i}" for i in range(2500)]
        scope = {name: graph(target) for name, target in zip(names, names[1:] + names[:1])}
        self.assertEqual(depth(graph(names[0], scope=scope)), len(names))

    def test_shared_tail_is_counted_on_the_longer_path_too(self):
        scope = {"left": graph("tail"), "right": graph("middle"),
                 "middle": graph("tail"), "tail": graph("leaf"), "leaf": graph()}
        self.assertEqual(depth(graph("left", "right", scope=scope)), 4)

    def test_diamond_chain_visits_each_declaration_once(self):
        class Once(list):
            def __iter__(self):
                if getattr(self, "visited", False):
                    raise AssertionError("declaration expanded twice")
                self.visited = True
                return super().__iter__()

        scope = {"end": graph()}
        for i in range(25):
            target = f"join{i + 1}" if i < 24 else "end"
            scope[f"join{i}"] = graph(f"left{i}", f"right{i}")
            scope[f"left{i}"] = graph(target)
            scope[f"right{i}"] = graph(target)
        for sub in scope.values():
            sub["nodes"] = Once(sub["nodes"])
        self.assertEqual(depth(graph("join0", scope=scope)), 51)

    def test_local_scope_can_reuse_a_name(self):
        inner = graph("same", scope={"same": graph("last"), "last": graph()})
        data = graph("same", scope={"same": inner})
        self.assertEqual(depth(data), 3)
        policy = Policy(limits=Limits(gauges={"depth": 2}))
        errors = policy.errors_for(Pipeline.from_dict(data))
        self.assertIn("subpipelines nest 3 deep, and the policy allows 2", errors)

    def test_empty_scope_hides_parent_and_missing_call_still_counts(self):
        scope = {"a": graph("b", scope={}), "b": graph("c"), "c": graph()}
        self.assertEqual(depth(graph("a", scope=scope)), 2)

    def test_sibling_scopes_with_identical_names_are_distinct(self):
        left = graph("local", scope={"local": graph()})
        right = graph("local", scope={"local": graph("extra"), "extra": graph()})
        self.assertEqual(depth(graph("left", "right", scope={"left": left, "right": right})), 3)


class RuntimeDepthTests(unittest.IsolatedAsyncioTestCase):
    async def test_recursive_call_is_still_limited_at_runtime(self):
        pipeline = Pipeline.from_dict(graph("again", scope={"again": graph("again")}))
        policy = Policy(limits=Limits(gauges={"depth": 3}))
        result = await Session("recursion", pipeline, policy=policy).run()
        self.assertEqual(result.result["status"], "budget_exceeded")
        self.assertEqual(result.result["meter"], "depth")
