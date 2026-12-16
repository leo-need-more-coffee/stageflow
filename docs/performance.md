# Performance

## Reusing a graph

For repeated runs of a JSON graph or repeated calls to the same subpipeline,
prepare a `CompiledPipeline` once. The two calls below use independent sessions.

```python
from stageflow import Context, Limits, Pipeline, Policy, Session

pipeline = Pipeline.from_dict(definition)
policy = Policy(allow_cycles=True, limits=Limits(
    counters={"steps": 5000}, gauges={"depth": 8},
))
pipeline.validate(policy)
plan = pipeline.compile()

first = await plan.run("ticket-1", context=Context(first_input), policy=policy)
second = await Session("ticket-2", plan, context=Context(second_input), policy=policy).run()
```

`compile()` requires a graph built with `Pipeline.from_dict()`.
Use `plan.validate(policy)` to check a prepared plan before running it.
Supply permissions and limits at run time. Customers on different tiers can
share one plan and run it under different policies.

The plan copies the JSON definition and prepares entry defaults, argument
bindings, block regions, native CEL programs and references to child graphs.
The optional celpy backend compiles expressions within each session.
Treat graph definitions and nodes as read-only. Recompile after editing the
definition. Each session validates under the supplied policy and tracks
its own budget, shared by its children. A checkpoint stores the JSON graph.
`Session.restore` can resume it without a plan.

Compilation follows each call variant once, including its namespace, `start`
and inherited types. It leaves loops intact. `allow_cycles` controls cycles
in order edges. Bound them with `steps` and bound recursive subpipeline calls
with `depth`. A plan alone places no limit on a run.

## When preparation helps

On Python 3.14.10, Linux x86-64, a local run of `benchmarks/runtime.py`
gave these medians in milliseconds over 51 warmed runs. Preparation includes
parsing and validation. Run time includes session creation. The initial
context already exists. The stages do no external I/O.

| Workload | Prepare | Prepare with compilation | Run | Run with plan |
|---|---:|---:|---:|---:|
| 100 calls to one subpipeline | 0.097 | 0.281 | 17.01 | 7.13 |
| 50 turns through a condition and increment | 0.083 | 0.181 | 0.88 | 0.85 |
| Two parallel copies of 55 KB of JSON | 0.090 | 0.179 | 4.63 | 4.64 |

A short one-off graph may finish sooner without compilation. For large inputs,
JSON copying and serialization can dominate. Unchanged values can be shared
between internal frames. Public reads, stage arguments and snapshots detach
JSON containers. Frequent checkpoints also copy the graph definition.

## Earlier benchmarks

The following measurements and charts come from the original profiling pass
in [`benchmarks/`](https://github.com/leo-need-more-coffee/stageflow/tree/main/benchmarks).
They predate JSON isolation. Run `python benchmarks/bench.py` to repeat them.

| | |
|---|---|
| a node on a straight chain | **5.8 µs** — 172 000 nodes a second |
| the same, with a policy and limits | 8.9 µs |
| one `map` iteration | 8–9 µs sequential, 11–13 µs parallel |
| a write into the frame | 0.3–0.5 µs for a scalar |
| `from_dict` + `validate` | about 3 µs per node |
| memory of a long run | about 3 MiB, and it stops growing |

## What each feature costs

![What each feature costs](img/bench-overhead.png)

A policy, limits, declared types, the debugger and the in-memory `Recorder`
each add one to three microseconds per node. OpenTelemetry adds about 28 µs —
the cost of creating a real span per node in the SDK.

## Concurrency

![A parallel map of 500 × 1 ms calls](img/bench-concurrency.png)

A parallel `map` over 500 one-millisecond calls stays within a factor of two
of the ideal throughput at every `concurrency` limit.

## Memory

![A long run's memory stops growing](img/bench-memory.png)

A run keeps a window of its last 10 000 events — about 330 bytes each, two
per stage — and little else, so its memory levels off at about 3 MiB however
many nodes it walks.

## How it got here

The first run of the benchmarks measured 160 µs per node. Profiling found the
causes — a stage's docstring re-parsed as YAML on every validation and every
stage run, two tasks per node in the main loop, a task per stage for its
timeout, JSON Schema evaluating nine conditional branches per node (valid
documents are now checked by the Rust `jsonschema-rs`), and a
recursive cycle check that failed on graphs of about a thousand nodes. After
the fixes:

![Speed-up after profiling](img/bench-speedup.png)
