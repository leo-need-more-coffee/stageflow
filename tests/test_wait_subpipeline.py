"""A wait inside a subpipeline: the run keeps the call stack, in memory and
in a store, and goes on inside the subpipeline when restored."""
import asyncio
import unittest

from stageflow import (
    BaseStage,
    MemoryStore,
    Pipeline,
    Policy,
    Session,
    register_stage,
)
from stageflow.observability import Recorder
from stageflow.testing import isolated_stages

OPEN = Policy()
LOOPS = Policy(allow_cycles=True)
CALLS: dict[str, list[str]] = {}


@register_stage("SubWaitCountStage")
class CountStage(BaseStage):
    """
    description: "Records that it ran, and its idempotency key"
    arguments:
      tag:
        type: string
    outputs:
      tag:
        type: string
    """

    timeout = None

    async def run(self):
        tag = self.get_arguments()["tag"]
        CALLS.setdefault(tag, []).append(self.idempotency_key)
        self.charge(units=1)
        self.set_outputs({"tag": tag})


def count(id_, tag, next_):
    return {"id": id_, "type": "stage", "stage": "SubWaitCountStage",
            "arguments": {"const": {"tag": tag}}, "next": next_}


# checkout: before -> ask (wait) -> after -> done, returning the answer
CHECKOUT = {"entry": "c_start", "nodes": [
    {"id": "c_start", "type": "entry", "next": "before"},
    count("before", "before", "ask"),
    {"id": "ask", "type": "wait", "input": "approval",
     "outputs": {"ok": "approved", "by": "approver"}, "next": "after"},
    count("after", "after", "done"),
    {"id": "done", "type": "terminal", "artifacts": ["approved", "approver", "amount"]},
]}


def main(subpipeline="checkout", extra=None):
    """start -> pay (subpipeline) -> end"""
    return Pipeline.from_dict({"entry": "start", "nodes": [
        {"id": "start", "type": "entry", "variables": {"total": 120}, "next": "pay"},
        {"id": "pay", "type": "subpipeline", "subpipeline_id": subpipeline,
         "inputs": {"amount": "total"},
         "artifact_outputs": {"approved": "approved", "approver": "approver",
                              "amount": "amount"},
         "next": "end"},
        {"id": "end", "type": "terminal", "result": {"status": "done"},
         "artifacts": ["approved", "approver", "amount"]},
    ], "subpipelines": {"checkout": CHECKOUT, **(extra or {})}})


ANSWER = {"approved": True, "approver": "ann", "amount": 120}


class InMemoryTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        CALLS.clear()

    async def test_an_input_to_the_run_reaches_the_wait_in_the_subpipeline(self):
        session = Session(id="m1", pipeline=main())
        task = asyncio.create_task(session.run())
        await asyncio.sleep(0.01)
        self.assertTrue(session.is_waiting_for("approval"))
        await session.input("approval", {"ok": True, "by": "ann"})
        result = await asyncio.wait_for(task, 1)
        self.assertEqual(result.result, {"status": "done"})
        self.assertEqual(result.artifacts, ANSWER)

    async def test_an_input_sent_early_is_not_lost(self):
        session = Session(id="m2", pipeline=main())
        await session.input("approval", {"ok": True, "by": "ann"})
        result = await asyncio.wait_for(session.run(), 1)
        self.assertEqual(result.artifacts, ANSWER)


class SuspendTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        CALLS.clear()
        self.store = MemoryStore()

    async def finish(self, run_id, payload, policy=OPEN, **kwargs):
        later = await Session.restore(self.store, run_id, policy=policy, **kwargs)
        await later.input("approval", payload)
        return await asyncio.wait_for(later.run(), 1)

    async def test_the_run_goes_on_inside_the_subpipeline(self):
        first = await Session(id="r", pipeline=main(), store=self.store).run()
        self.assertEqual(first.waiting["node"], "ask")
        self.assertEqual(first.waiting["path"], ["pay", "ask"])
        self.assertEqual((await self.store.load("r")).state, "waiting")

        result = await self.finish("r", {"ok": True, "by": "ann"})
        self.assertEqual(result.result, {"status": "done"})
        self.assertEqual(result.artifacts, ANSWER)  # the input mapping survived
        self.assertEqual(len(CALLS["before"]), 1)  # not run again
        self.assertEqual(len(CALLS["after"]), 1)
        self.assertEqual(result.meters["units"], 2)
        self.assertEqual((await self.store.load("r")).state, "finished")

    async def test_restored_without_the_input_it_waits_again_in_the_same_place(self):
        await Session(id="r", pipeline=main(), store=self.store).run()
        again = await (await Session.restore(self.store, "r", policy=OPEN)).run()
        self.assertEqual(again.waiting["path"], ["pay", "ask"])
        self.assertEqual(len(CALLS["before"]), 1)
        result = await self.finish("r", {"ok": False, "by": "bo"})
        self.assertEqual(result.artifacts["approver"], "bo")

    async def test_a_subpipeline_in_a_subpipeline(self):
        outer = {"entry": "o_start", "nodes": [
            {"id": "o_start", "type": "entry", "next": "o_before"},
            count("o_before", "o_before", "inner"),
            {"id": "inner", "type": "subpipeline", "subpipeline_id": "checkout",
             "inputs": {"amount": "amount"},
             "artifact_outputs": {"approved": "approved", "approver": "approver",
                                  "amount": "amount"},
             "next": "o_done"},
            {"id": "o_done", "type": "terminal",
             "artifacts": ["approved", "approver", "amount"]},
        ]}
        pipeline = main("outer", {"outer": outer})
        first = await Session(id="n", pipeline=pipeline, store=self.store).run()
        self.assertEqual(first.waiting["path"], ["pay", "inner", "ask"])
        result = await self.finish("n", {"ok": True, "by": "ann"})
        self.assertEqual(result.artifacts, ANSWER)
        self.assertEqual(len(CALLS["o_before"]), 1)
        self.assertEqual(len(CALLS["before"]), 1)

    async def test_a_chat_loop_through_a_waiting_subpipeline(self):
        # every turn is a subpipeline that asks and hears; the main graph only loops
        turn = {"entry": "t_start", "nodes": [
            {"id": "t_start", "type": "entry", "next": "hear"},
            {"id": "hear", "type": "wait", "input": "message",
             "outputs": {"text": "text"}, "next": "record"},
            count("record", "turn", "t_done"),
            {"id": "t_done", "type": "terminal", "artifacts": ["text"]},
        ]}
        pipeline = Pipeline.from_dict({"entry": "start", "nodes": [
            {"id": "start", "type": "entry", "variables": {"text": ""}, "next": "turn"},
            {"id": "turn", "type": "subpipeline", "subpipeline_id": "turn",
             "artifact_outputs": {"text": "text"}, "next": "bye"},
            {"id": "bye", "type": "condition", "condition": "vars.text == 'bye'",
             "then": "end", "else": "turn"},
            {"id": "end", "type": "terminal", "artifacts": ["text"]},
        ], "subpipelines": {"turn": turn}})
        result = await Session(id="chat", pipeline=pipeline, policy=LOOPS,
                               store=self.store).run()
        for text in ("hi", "where is my order", "bye"):
            self.assertEqual(result.waiting["path"], ["turn", "hear"])
            session = await Session.restore(self.store, "chat", policy=LOOPS)
            await session.input("message", {"text": text})
            result = await asyncio.wait_for(session.run(), 1)
        self.assertEqual(result.artifacts, {"text": "bye"})
        self.assertEqual(len(set(CALLS["turn"])), 3)
        self.assertIsNone(result.waiting)

    async def test_the_deadline_of_a_wait_in_a_subpipeline(self):
        timed = {"entry": "w", "nodes": [
            {"id": "w", "type": "wait", "input": "approval", "timeout": "1h",
             "on_timeout": "late", "outputs": {"ok": "approved", "by": "approver"},
             "next": "done"},
            {"id": "late", "type": "terminal", "artifacts": ["amount"],
             "result": {"status": "late"}},
            {"id": "done", "type": "terminal", "artifacts": ["amount"]},
        ]}
        pipeline = Pipeline.from_dict({"entry": "start", "nodes": [
            {"id": "start", "type": "entry", "variables": {"total": 1}, "next": "pay"},
            {"id": "pay", "type": "subpipeline", "subpipeline_id": "timed",
             "inputs": {"amount": "total"}, "result_output": "outcome", "next": "end"},
            {"id": "end", "type": "terminal", "artifacts": ["outcome"]},
        ], "subpipelines": {"timed": timed}})
        from unittest import mock
        with mock.patch("stageflow.core.session.time.time", return_value=1000.0):
            await Session(id="d", pipeline=pipeline, store=self.store).run()
        self.assertEqual((await self.store.load("d")).deadline, 1000.0 + 3600)
        with mock.patch("stageflow.core.session.time.time", return_value=1000.0 + 3601):
            session = await Session.restore(self.store, "d", policy=OPEN)
            result = await session.run()
        self.assertEqual(result.artifacts, {"outcome": {"status": "late"}})

    async def test_observability_calls_the_subpipeline_waiting_not_failed(self):
        recorder = Recorder()
        await Session(id="o", pipeline=main(), store=self.store, instrument=recorder).run()
        self.assertEqual(recorder.sessions["subpipeline"].outcomes, {"waiting": 1})
        self.assertEqual(recorder.sessions["session"].outcomes, {"waiting": 1})


class CrashTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        CALLS.clear()
        self.enterContext(isolated_stages())

    async def test_a_crash_inside_a_subpipeline_goes_on_from_its_node(self):
        crashed = asyncio.Event()

        @register_stage("SubCrashOnceStage")
        class CrashOnce(BaseStage):
            timeout = None

            async def run(self):
                CALLS.setdefault("crash", []).append(self.idempotency_key)
                if not crashed.is_set():
                    crashed.set()
                    await asyncio.sleep(3600)
                self.set_outputs({})

        inner = {"entry": "a", "nodes": [
            count("a", "a", "b"),
            {"id": "b", "type": "stage", "stage": "SubCrashOnceStage", "next": "c"},
            count("c", "c", "i_end"),
            {"id": "i_end", "type": "terminal"},
        ]}
        pipeline = Pipeline.from_dict({"entry": "s", "nodes": [
            {"id": "s", "type": "entry", "next": "sub"},
            {"id": "sub", "type": "subpipeline", "subpipeline_id": "inner", "next": "end"},
            {"id": "end", "type": "terminal", "result": {"status": "ok"}},
        ], "subpipelines": {"inner": inner}})
        store = MemoryStore()
        task = asyncio.create_task(
            Session(id="c1", pipeline=pipeline, store=store, checkpoint="every_node").run())
        await asyncio.wait_for(crashed.wait(), 1)
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)

        session = await Session.restore(store, "c1", policy=OPEN, takeover=True,
                                        checkpoint="every_node")
        result = await asyncio.wait_for(session.run(), 1)
        self.assertEqual(result.result, {"status": "ok"})
        self.assertEqual(len(CALLS["a"]), 1)  # done before the crash, not repeated
        first, second = CALLS["crash"]
        self.assertEqual(first, second)
        self.assertEqual(first, "c1:sub:b:1")


if __name__ == "__main__":
    unittest.main()
