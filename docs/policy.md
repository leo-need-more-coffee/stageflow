# Policy: what a pipeline may be made of

!!! tip "Building one?"
    [Step 3 of the backend track](backend/3-policy.md) puts this page to work
    in a running backend: a policy per caller, both endpoints narrowed by it,
    and what the editor then shows the author.

The registry says what the **process** can execute. That is a different
question from what a **given pipeline** may use. A platform that runs
pipelines on behalf of several customers hands each of them a subset — these
stages, these node types — and that subset is the boundary the author of the
graph cannot argue with, because they only write the graph.

```python
from stageflow import Context, Policy, Session, capabilities

basic = Policy(
    stages={"SetValueStage", "CopyValueStage", "TemplateStage"},
    node_types={"entry", "stage", "condition", "switch", "terminal"},
)

session = Session(id="run-1", pipeline=pipeline, context=Context(),
                  policy=basic)
```

A policy is given to the session by the **host**, next to the debugger. It is
not read from the pipeline JSON and nothing in the JSON can widen it — a graph
that could raise its own allowance would not be an allowance.

## `None` is not the empty set

The two mean opposite things, and the difference is the point:

| Written | Means |
|---|---|
| `Policy()` | no opinion — everything the process has registered |
| `Policy(stages=set())` | no stages |
| `Policy(stages={"A"})` | stage `A`, and no other |

Both `stages` and `node_types` default to `None`. To keep newly registered
stages private, list the permitted stages explicitly. Cycles along graph
edges are disabled by default.

## Refused twice: at validation and while running

```python
pipeline.validate(basic)
# PipelineValidationError: Pipeline validation failed:
#   work: stage 'LlmReply' is not allowed by the policy
#   loop: node type 'map' is not allowed by the policy
```

Validation collects **everything** the policy refuses rather than stopping at
the first, because somebody saving a graph wants the list of what to change.
`Session` validates on construction, so a pipeline with a forbidden stage
never begins — the stage is not reached rather than stopped halfway.

The session also checks the policy at each node and before each stage.
These checks apply to [compiled plans](performance.md) too.

A refusal at run time is a `PolicyViolationError`, which is a `PermissionError`
as well as a `StageFlowError`.

## A subpipeline is not a way out

The child graph of a [`subpipeline`](subpipeline-node.md) node is checked
twice, for different reasons. Validation walks the declared `subpipelines` in
the JSON, nested ones included, and says where the trouble is:

```
[inner] w: stage 'LlmReply' is not allowed by the policy
```

Without that, "you may save this" and "you may not run it" would be hours
apart. At run time the child graph becomes a `Pipeline` of its own and is
validated again, with the parent's policy, which travels down exactly as the
debugger does — so a nested graph is not a way out at either moment.

## Telling a client what it may use

[`capabilities()`](schema-and-stage-specs.md) takes a policy and narrows its
answer to it:

```python
capabilities(basic)
# {"stageflow": "0.20.0", "format": 1,
#  "node_types": ["condition", "entry", "stage", "switch", "terminal"],
#  "stages": 3, "locales": ["en", "ru"], "cycles": False}
```

That is what a backend should serve to an editor: the editor needs to know
what **this** caller may draw, and whether a node type is missing because the
core is older or because the allowance is narrower is not a distinction it
has to make.

## Loops along graph edges

By default, validation rejects an edge that closes a loop. Use
[`map`](map-node.md) to walk a list. When a condition determines how many
times to repeat, the host can enable a loop with `allow_cycles=True`.

Here `enough` sends control back to `bump` while `n` is below three. The
`steps` limit protects against a mistake in the condition. Every node visit
counts, including `entry` and `terminal`. Three turns take eight steps.

```python
import asyncio
from stageflow import Limits, Pipeline, Policy

pipeline = Pipeline.from_dict({
    "nodes": [
        {"id": "start", "type": "entry", "variables": {"n": 0}, "next": "bump"},
        {"id": "bump", "type": "stage", "stage": "IncrementStage",
         "arguments": {"vars": {"current": "n"}}, "outputs": {"value": "n"},
         "next": "enough"},
        {"id": "enough", "type": "condition", "condition": "vars.n >= 3",
         "then": "done", "else": "bump"},
        {"id": "done", "type": "terminal", "artifacts": ["n"]},
    ],
})
policy = Policy(allow_cycles=True, limits=Limits(counters={"steps": 20}))
plan = pipeline.compile()
plan.validate(policy)
result = asyncio.run(plan.run("count", policy=policy))
print(result.artifacts)  # {'n': 3}
```

Try reducing `steps` to 7. Validation passes, but on the eighth step the
run returns `result.result["status"] == "budget_exceeded"` and
`result.result["meter"] == "steps"`. A `try` block cannot catch
[budget exhaustion](limits.md).

`compile()` preserves the back edge. Pass the policy on every run, even
after `plan.validate(policy)`. Without it the session rejects the loop.
Editors can check `capabilities(policy)["cycles"]`. For
[recursive subpipeline calls](subpipeline-node.md), set `depth`.

## Run costs

`stages` and `node_types` determine which operations are available. Their cost
depends on the data, the number of attempts and the number of parallel
branches. Use [`Policy(limits=...)`](limits.md) to bound spending across
the entire run, including nested calls.
