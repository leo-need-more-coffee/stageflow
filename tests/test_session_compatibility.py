"""Public session contracts across the extraction of checkpoint and stage execution."""
import unittest

from stageflow import BaseStage, Checkpoint, Limits, MemoryStore, Pipeline, Policy, Session, register_stage


def snapshot_019():
    """Frozen 0.19.0 snapshot(history=False) with a wait inside a subpipeline."""
    waiting = {"status": "waiting", "node": "ask", "input": "approval", "deadline": None,
               "path": ["pay", "ask"]}
    return {
        "session_id": "legacy", "current_node_id": "pay", "result": waiting, "artifacts": {},
        "context": {"vars": {}}, "event_history": [], "input_history": [], "pending_inputs": {},
        "waits": {}, "waiting": waiting,
        "call": {"node": "pay", "current_node_id": "ask", "context": {"vars": {}},
                 "artifacts": {}, "waits": {"ask": None}, "node_starts": {"ask": 1}, "call": None},
        "node_starts": {"pay": 1}, "stopped": False, "paused": False, "skip_requested": False,
        "pipeline": {"entry": "pay", "nodes": [
            {"id": "pay", "type": "subpipeline", "subpipeline_id": "checkout",
             "artifact_outputs": {"approved": "approved"}, "next": "end"},
            {"id": "end", "type": "terminal", "artifacts": ["approved"]}],
            "subpipelines": {"checkout": {"entry": "ask", "nodes": [
                {"id": "ask", "type": "wait", "input": "approval",
                 "outputs": {"ok": "approved"}, "next": "done"},
                {"id": "done", "type": "terminal", "artifacts": ["approved"]}]}}},
        "meters": {"steps": 2.0, "seconds": 0.0003, "peak_depth": 1.0},
    }


@register_stage("SessionCompatProbe")
class Probe(BaseStage):
    """
    reserve: {units: 4}
    """

    async def run(self):
        self.charge(units=2)
        if self.arguments.get("fail"):
            raise ValueError("boom")
        self.set_outputs({"key": self.idempotency_key})


class SessionCompatibilityTests(unittest.IsolatedAsyncioTestCase):
    async def test_nested_snapshot_layout(self):
        expected = snapshot_019()
        session = Session("legacy", Pipeline.from_dict(expected["pipeline"]), store=MemoryStore())
        result = await session.run()
        self.assertEqual(result.waiting, expected["waiting"])
        snapshot = session.snapshot(history=False)
        snapshot["meters"]["seconds"] = expected["meters"]["seconds"]
        self.assertEqual(snapshot, expected)

    async def test_restore_existing_checkpoint_and_route_child_events(self):
        store = MemoryStore()
        await store.save(Checkpoint("legacy", 0, "waiting", snapshot_019()), expected=None)
        events = []
        session = await Session.restore(store, "legacy", events.append, policy=Policy())
        await session.input("approval", {"ok": True})
        result = await session.run()
        self.assertEqual(result.artifacts, {"approved": True})
        self.assertEqual(result.meters["steps"], 6)
        self.assertEqual(events, result.history)
        self.assertEqual([e.type for e in events], [
            "session_restored", "user_input", "session_started", "session_started", "wait_completed",
            "session_terminated", "session_completed", "subpipeline_completed", "session_terminated",
            "session_completed",
        ])
        self.assertEqual(events[4].session_id, "legacy:pay")
        self.assertEqual(events[4].payload["subpipeline_node"], "pay")
        self.assertEqual((await store.load("legacy")).state, "finished")

    async def test_results_and_snapshots_cannot_edit_the_next_run(self):
        pipeline = Pipeline.from_dict({"entry": "end", "nodes": [
            {"id": "end", "type": "terminal", "result": {"tags": ["ok"]}},
        ]})
        first = Session("first", pipeline)
        snapshot = first.snapshot()
        snapshot["pipeline"]["nodes"][0]["result"]["tags"].append("edit")
        result = await first.run()
        self.assertEqual(result.result, {"tags": ["ok"]})
        result.result["tags"].clear()
        self.assertEqual((await Session("next", pipeline).run()).result, {"tags": ["ok"]})

    async def test_public_stage_hook_and_settlement_order(self):
        class HostSession(Session):
            async def run_stage(self, node, kwargs):
                return await super().run_stage(node, {**kwargs, "fail": self.id == "fail"})

        pipeline = Pipeline.from_dict({"entry": "probe", "nodes": [
            {"id": "probe", "type": "stage", "stage": "SessionCompatProbe",
             "outputs": {"key": "key"}, "next": "end"},
            {"id": "end", "type": "terminal", "artifacts": ["key"]},
        ]})
        for run_id in ("ok", "fail"):
            session = HostSession(run_id, pipeline, limits=Limits(counters={"units": 4}))
            if run_id == "ok":
                result = await session.run()
                self.assertEqual(result.artifacts["key"], "ok:probe:1")
                expected = ["stage_started", "stage_charged", "stage_completed"]
            else:
                with self.assertRaisesRegex(ValueError, "boom"):
                    await session.run()
                expected = ["stage_started", "stage_failed", "stage_charged"]
            self.assertEqual(session.budget.spent("units"), 2)
            events = [e.type for e in session.event_history if e.type.startswith("stage_")]
            self.assertEqual(events, expected)
