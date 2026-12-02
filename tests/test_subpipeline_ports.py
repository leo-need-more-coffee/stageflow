"""A subpipeline node with several ways in (`start`) and out (`exits`): a
block cut out of a graph with branches keeps the roads the graph had."""
import unittest

import stageflow.builtins  # noqa: F401
from stageflow import Pipeline, Policy, Session
from stageflow.exceptions import PipelineValidationError

LOOPS = Policy(allow_cycles=True)


def set_(id_, var, value, next_):
    return {"id": id_, "type": "stage", "stage": "SetValueStage",
            "arguments": {"const": {"value": value}}, "outputs": {"value": var}, "next": next_}


# check: x > 0 -> "big" terminal, else -> "small"; `halve` is a second way in
CHECK = {"entry": "c_start", "nodes": [
    {"id": "c_start", "type": "entry", "variables": {"seen": "entry"}, "next": "test"},
    {"id": "test", "type": "condition", "condition": "vars.x > 0", "then": "big", "else": "small"},
    set_("halve", "seen", "halve", "small"),
    {"id": "big", "type": "terminal", "artifacts": ["seen"]},
    {"id": "small", "type": "terminal", "artifacts": ["seen"]},
]}


def main(call: dict, x: int) -> Pipeline:
    return Pipeline.from_dict({"entry": "start", "nodes": [
        {"id": "start", "type": "entry", "variables": {"x": x}, "next": "call"},
        {"id": "call", "type": "subpipeline", "subpipeline_id": "check",
         "inputs": {"x": "x"}, "artifact_outputs": {"seen": "seen"}, **call},
        set_("on_big", "road", "big", "end"),
        set_("on_small", "road", "small", "end"),
        {"id": "end", "type": "terminal", "artifacts": ["road", "seen"]},
    ], "subpipelines": {"check": CHECK}})


EXITS = {"exits": {"big": "on_big", "small": "on_small"}}


class ExitTests(unittest.IsolatedAsyncioTestCase):
    async def test_the_terminal_the_child_ended_at_picks_the_road(self):
        for x, road in ((5, "big"), (-5, "small")):
            with self.subTest(x=x):
                result = await Session(id="e", pipeline=main(EXITS, x)).run()
                self.assertEqual(result.artifacts["road"], road)

    async def test_an_ending_without_an_exit_goes_to_next(self):
        call = {"exits": {"big": "on_big"}, "next": "on_small"}
        result = await Session(id="e", pipeline=main(call, -1)).run()
        self.assertEqual(result.artifacts["road"], "small")

    async def test_the_result_names_the_terminal(self):
        result = await Session(id="t", pipeline=Pipeline.from_dict(
            {**CHECK, "nodes": [dict(CHECK["nodes"][0], variables={"x": 1, "seen": ""})]
             + CHECK["nodes"][1:]})).run()
        self.assertEqual(result.terminal, "big")


class StartTests(unittest.IsolatedAsyncioTestCase):
    async def test_start_begins_inside_after_the_entry_sets_its_variables(self):
        result = await Session(id="s", pipeline=main({**EXITS, "start": "halve"}, 5)).run()
        # `halve` ran (not the condition, which would have gone to big)
        self.assertEqual(result.artifacts, {"road": "small", "seen": "halve"})

    async def test_without_start_the_entry_leads_as_usual(self):
        result = await Session(id="s", pipeline=main(EXITS, 5)).run()
        self.assertEqual(result.artifacts, {"road": "big", "seen": "entry"})

    async def test_two_calls_two_ways_in(self):
        pipeline = Pipeline.from_dict({"entry": "start", "nodes": [
            {"id": "start", "type": "entry", "variables": {"x": 1, "n": 0}, "next": "a"},
            {"id": "a", "type": "subpipeline", "subpipeline_id": "check", "inputs": {"x": "x"},
             "artifact_outputs": {"seen": "seen"}, "next": "b"},
            {"id": "b", "type": "subpipeline", "subpipeline_id": "check", "inputs": {"x": "x"},
             "artifact_outputs": {"seen2": "seen"}, "start": "halve", "next": "end"},
            {"id": "end", "type": "terminal", "artifacts": ["seen", "seen2"]},
        ], "subpipelines": {"check": CHECK}})
        result = await Session(id="two", pipeline=pipeline).run()
        self.assertEqual(result.artifacts, {"seen": "entry", "seen2": "halve"})


class DebuggerPathTests(unittest.IsolatedAsyncioTestCase):
    async def test_node_events_say_which_graph_they_are_in(self):
        from stageflow.core.debug import StepDebugger
        events = []
        debugger = StepDebugger(on_event=events.append)
        await Session(id="d", pipeline=main(EXITS, 1), debugger=debugger).run()
        entered = [(e["node"], [p["node"] for p in e["path"]], [p["subpipeline"] for p in e["path"]])
                   for e in events if e["type"] == "node_enter"]
        self.assertEqual(entered, [
            ("start", [], []), ("call", [], []),
            ("c_start", ["call"], ["check"]), ("test", ["call"], ["check"]),
            ("big", ["call"], ["check"]),
            ("on_big", [], []), ("end", [], []),
        ])


class ValidationTests(unittest.TestCase):
    def errors(self, call):
        try:
            main(call, 1).validate()
        except PipelineValidationError as exc:
            return "; ".join(exc.errors)
        return ""

    def test_a_good_call_passes(self):
        self.assertEqual(self.errors({**EXITS, "start": "halve"}), "")

    def test_start_must_be_a_node_of_the_subpipeline(self):
        self.assertIn("start 'nope' is not a node of subpipeline 'check'",
                      self.errors({**EXITS, "start": "nope"}))

    def test_an_exit_must_be_a_terminal(self):
        self.assertIn("exit 'test' is not a terminal of subpipeline 'check'",
                      self.errors({"exits": {"test": "on_big"}}))

    def test_an_exit_must_lead_somewhere(self):
        self.assertIn("exit 'big' leads to 'gone', not found in the graph",
                      self.errors({"exits": {"big": "gone"}}))

    def test_exits_count_as_edges(self):
        # on_big is reached only through an exit: not an orphan, and a cycle
        # through an exit is a cycle
        pipeline = main(EXITS, 1)
        self.assertEqual(pipeline.get_node("call").order_targets(), ["on_big", "on_small"])


class SignatureTests(unittest.TestCase):
    """`params` and `returns`: a subpipeline called like a function."""

    SUB = {"entry": "s", "params": ["text", "tone"], "returns": ["reply"], "nodes": [
        {"id": "s", "type": "entry", "variables": {"tone": "plain"}, "next": "w"},
        {"id": "w", "type": "stage", "stage": "CopyValueStage",
         "arguments": {"vars": {"value": "text"}}, "outputs": {"value": "reply"}, "next": "e"},
        {"id": "e", "type": "terminal", "artifacts": ["reply"]},
    ]}

    def errors(self, call, sub=None):
        pipeline = Pipeline.from_dict({"entry": "start", "nodes": [
            {"id": "start", "type": "entry", "variables": {"t": "hi"}, "next": "call"},
            {"id": "call", "type": "subpipeline", "subpipeline_id": "write", **call, "next": "end"},
            {"id": "end", "type": "terminal", "artifacts": ["out"]},
        ], "subpipelines": {"write": sub or self.SUB}})
        try:
            pipeline.validate()
        except PipelineValidationError as exc:
            return "; ".join(exc.errors)
        return ""

    def test_a_good_call(self):
        self.assertEqual(self.errors({"inputs": {"text": "t"}, "artifact_outputs": {"out": "reply"}}), "")

    def test_a_required_parameter_is_missing(self):
        self.assertIn("'write' needs 'text', and it has no default",
                      self.errors({"artifact_outputs": {"out": "reply"}}))

    def test_an_unknown_parameter(self):
        self.assertIn("'mood' is not a parameter of 'write' (it takes: text, tone)",
                      self.errors({"inputs": {"text": "t", "mood": "t"}}))

    def test_an_unknown_return(self):
        self.assertIn("'write' does not return 'draft' (it returns: reply)",
                      self.errors({"inputs": {"text": "t"}, "artifact_outputs": {"out": "draft"}}))

    def test_a_terminal_must_return_everything(self):
        sub = {**self.SUB, "nodes": [*self.SUB["nodes"][:2],
                                     {"id": "e", "type": "terminal", "artifacts": []}]}
        self.assertIn("terminal 'e' of 'write' does not return reply",
                      self.errors({"inputs": {"text": "t"}}, sub))

    def test_without_a_signature_nothing_is_checked(self):
        sub = {k: v for k, v in self.SUB.items() if k not in ("params", "returns")}
        self.assertEqual(self.errors({"inputs": {"anything": "t"}}, sub), "")


if __name__ == "__main__":
    unittest.main()
