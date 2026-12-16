"""Full runs on the imported StageFlow. Use PYTHONPATH to compare revisions."""
from __future__ import annotations

import argparse
import asyncio
import gc
import hashlib
import json
import math
import platform
import statistics
import time
import tracemalloc
from pathlib import Path

import stageflow
from stageflow import Context, Limits, MemoryStore, Pipeline, Policy, Session


def copy_node(name, source, dest, target=None):
    return {"id": name, "type": "stage", "stage": "CopyValueStage",
            "arguments": {"vars": {"value": source}}, "outputs": {"value": dest},
            "next": target}


def workloads():
    end = {"id": "end", "type": "terminal", "artifacts": ["out"]}
    child = {"entry": "copy", "nodes": [copy_node("copy", "x", "out", "end"), end]}
    call = {"id": "call", "type": "subpipeline", "subpipeline_id": "sub",
            "inputs": {"x": "item"}, "artifact_outputs": {"v": "out"}}
    loop = {"id": "loop", "type": "map", "items": "vars.xs",
            "collect": {"v": "out"}, "body": "call", "next": "end"}
    xs = list(range(100))
    yield "calls", {"entry": "loop", "nodes": [loop, call, end],
                    "subpipelines": {"sub": child}}, {"xs": xs}, xs
    for mode in ("sequential", "parallel"):
        yield f"map_{mode}", {"entry": "loop", "nodes": [
            dict(loop, mode=mode, body="copy"), copy_node("copy", "item", "v"), end
        ]}, {"xs": xs}, xs
    for count in (0, 32, 1024):
        value = {"rows": [{"id": i, "tags": ["alpha", "beta"], "meta": {"ok": True}}
                          for i in range(count)]} if count else 42
        data = {"entry": "copy", "nodes": [copy_node("copy", "x", "out", "end"), end]}
        yield f"copy_{count}", data, {"x": value}, value
        yield f"expose_{count}", {"entry": "end", "nodes": [
            dict(end, expose={"x": "out"})
        ]}, {"x": value}, value
        yield f"child_{count}", {"entry": "call", "nodes": [
            dict(call, inputs={"x": "x"}, artifact_outputs={"out": "out"}, next="end"), end
        ], "subpipelines": {"sub": child}}, {"x": value}, value
        yield f"checkpoint_{count}", data, {"x": value}, value
        yield f"parallel_{count}", {"entry": "p", "nodes": [
            {"id": "p", "type": "parallel", "branches": ["l", "r"], "next": "end"},
            copy_node("l", "x", "out"), copy_node("r", "x", "other"), end
        ]}, {"x": value}, value
        if count:
            yield f"cel_{count}", {"entry": "e", "nodes": [
                {"id": "e", "type": "entry", "variables": {"out.$": "size(vars.x.rows)"},
                 "next": "end"}, end
            ]}, {"x": value}, count
    yield "cycle", {"entry": "inc", "nodes": [
        {"id": "inc", "type": "stage", "stage": "IncrementStage",
         "arguments": {"vars": {"current": "out"}}, "outputs": {"value": "out"},
         "next": "check"},
        {"id": "check", "type": "condition", "condition": "vars.out < 50",
         "then": "inc", "else": "end"}, end
    ]}, {"out": 0}, 50


async def measure(operation, repeats):
    for _ in range(3):
        await operation()
    samples = []
    gc.collect()
    for _ in range(repeats):
        start = time.perf_counter_ns()
        await operation()
        samples.append((time.perf_counter_ns() - start) / 1000)
    peaks = []
    for _ in range(3):
        gc.collect()
        tracemalloc.start()
        await operation()
        peaks.append(tracemalloc.get_traced_memory()[1])
        tracemalloc.stop()
    return {"median_us": statistics.median(samples),
            "p95_us": sorted(samples)[math.ceil(.95 * repeats) - 1],
            "peak_bytes": statistics.median(peaks), "samples_us": samples}


async def main(args):
    results = {}
    for name, data, variables, expected in workloads():
        if args.only and args.only != name:
            continue
        policy = Policy(allow_cycles=True, limits=Limits(counters={"steps": 2000}))
        frame = Context(variables)
        pipeline = Pipeline.from_dict(data)
        if args.compiled:
            pipeline = pipeline.compile()

        async def prepare():
            graph = Pipeline.from_dict(data)
            if args.compiled:
                graph = graph.compile()
            graph.validate(policy)

        async def execute():
            store = MemoryStore() if name.startswith("checkpoint") else None
            return await Session(id="b", pipeline=pipeline, context=frame, policy=policy,
                                 store=store, checkpoint="every_node" if store else "wait").run()

        result = await execute()
        assert result.artifacts == {"out": expected} and result.terminal == "end", name
        results[name] = {"prepare": await measure(prepare, args.repeat),
                         "execute": await measure(execute, args.repeat)}
    source = Path(stageflow.__file__).parent
    digest = hashlib.sha256()
    for path in sorted(source.rglob("*.py")):
        digest.update(path.relative_to(source).as_posix().encode())
        digest.update(path.read_bytes())
    print(json.dumps({"python": platform.python_version(), "platform": platform.platform(),
                      "source_sha256": digest.hexdigest(), "compiled": args.compiled,
                      "results": results}, indent=2))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--only", choices=[name for name, *_ in workloads()])
    parser.add_argument("--compiled", action="store_true")
    parser.add_argument("--repeat", type=int, default=51)
    asyncio.run(main(parser.parse_args()))
