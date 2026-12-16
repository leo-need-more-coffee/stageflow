"""Compare JSON ownership costs in a Git revision and the current checkout.

    python benchmarks/isolation.py --base HEAD > benchmarks/results/isolation.md
"""
from __future__ import annotations

import argparse
import gc
import json
import platform
import statistics
import subprocess
import sys
import tarfile
import tempfile
import timeit
import tracemalloc
from io import BytesIO
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def measure(operation, loops):
    operation()
    timer = timeit.Timer(operation)
    micros = statistics.median(timer.repeat(7, loops)) * 1e6 / loops
    peaks = []
    for _ in range(7):
        gc.collect()
        tracemalloc.start()
        operation()
        peaks.append(tracemalloc.get_traced_memory()[1])
        tracemalloc.stop()
    return micros, statistics.median(peaks)


def run(directory):
    sys.path.insert(0, str(directory))
    from stageflow.core.context import Context
    from stageflow.core.nodes.bindings import resolve_arguments
    from stageflow.core.nodes.base import Node
    from stageflow.core.typesys import TypeSystem
    from types import SimpleNamespace

    session = SimpleNamespace(pipeline=SimpleNamespace(typesystem=TypeSystem.empty()))
    node = Node("transfer", expose={"source": "out"})

    for count, loops in [(0, 50000), (1, 15000), (32, 500), (1024, 20)]:
        value = 42 if not count else {
            "rows": [{"id": i, "tags": ["alpha", "beta"], "meta": {"ok": True}}
                     for i in range(count)]
        }
        size = len(json.dumps(value, separators=(",", ":")).encode())
        frame = Context({"source": value})
        var = {"vars": {"x": "source"}}
        const = {"const": {"x": value}}

        def roundtrip():
            args = resolve_arguments(var, frame, None)
            return frame.with_var("out", args["x"])

        def literal():
            return resolve_arguments(const, frame, None)

        def transfer():
            return node.apply_expose(session, frame)

        for name, operation in [("read + write", roundtrip), ("const", literal), ("expose", transfer)]:
            yield count or "scalar", size, name, *measure(operation, loops)


def collect(directory):
    data = subprocess.check_output([sys.executable, __file__, "--worker", str(directory)])
    return json.loads(data)


def compare(base):
    def git(*args):
        return subprocess.check_output(["git", *args], cwd=ROOT)

    revision = git("rev-parse", "--verify", base + "^{commit}").decode().strip()
    with tempfile.TemporaryDirectory() as tmp:
        archive = git("archive", revision, "stageflow")
        with tarfile.open(fileobj=BytesIO(archive)) as files:
            files.extractall(tmp, filter="data")
        before = collect(tmp)
    after = collect(ROOT)
    print("# JSON isolation costs\n")
    print(f"Python {platform.python_version()}, {platform.system()} {platform.machine()}. "
          f"Each pair shows `{revision[:10]}` → working tree.\n")
    print("| Rows | JSON bytes | Operation | µs/op | Peak bytes/op |")
    print("|---:|---:|---|---:|---:|")
    for old, new in zip(before, after, strict=True):
        assert old[:3] == new[:3]
        count, size, name, elapsed, peak = new
        print(f"| {count} | {size} | {name} | {old[3]:.2f} → {elapsed:.2f} "
              f"| {old[4]} → {peak} |")
    print("\nRead + write binds one variable and writes it under a new name. "
          "Const binds one literal. Expose transfers an untyped variable inside a frame. "
          "Inputs and the source frame are built before measurement. "
          "Times are medians of seven warmed batches with GC disabled. "
          "Memory is the median peak of seven single calls under tracemalloc after GC. "
          "This excludes native allocations outside tracemalloc and session overhead. "
          "Absolute costs depend on data shape and hardware.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base", default="HEAD")
    parser.add_argument("--worker", type=Path, help=argparse.SUPPRESS)
    options = parser.parse_args()
    if options.worker:
        print(json.dumps(list(run(options.worker))))
    else:
        compare(options.base)
