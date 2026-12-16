# The subpipeline node

A whole graph behind one card. The child runs in its own session with a
**fresh frame**: nothing crosses the boundary that was not named.

```json
{
  "id": "write_reply",
  "type": "subpipeline",
  "subpipeline_id": "reply",
  "inputs": { "topic": "topic", "text": "ticket_text" },
  "artifact_outputs": { "reply": "answer" },
  "result_output": "reply_status",
  "next": "send"
}
```

The child graph is declared in the header of the pipeline, next to `nodes`:

```json
{
  "entry": "start",
  "nodes": [ … ],
  "subpipelines": {
    "reply": {
      "entry": "compose",
      "nodes": [
        { "id": "compose", "type": "stage", "stage": "TemplateStage",
          "arguments": { "const": { "template": "About {topic}: we are on it" },
                         "vars": { "topic": "topic" } },
          "outputs": { "value": "answer" }, "next": "done" },
        { "id": "done", "type": "terminal",
          "result": { "status": "written" }, "artifacts": ["answer"] }
      ]
    }
  }
}
```

![A subpipeline node and the graph behind it](img/tut-subpipeline.png){ width="657" }

## What crosses the boundary

| Field | Direction | Reads as |
|---|---|---|
| `inputs` | in | `{ "name inside the child": "variable of the parent" }` |
| `artifact_outputs` | out | `{ "variable of the parent": "artifact of the child" }` |
| `result_output` | out | one variable ← the `result` of the child's terminal |

Note that the two directions are written the other way round from each other:
in both cases the **child's** name is the one next to the word `child` in the
table — `inputs` is keyed by it, `artifact_outputs` is valued by it. The rule
behind it is that the parent's variable is always on the side the value moves
towards.

Everything else stays where it is. The child cannot see the parent's frame,
and a write inside the child is invisible outside unless its terminal exports
it as an artifact.

## A signature, like a function's

A subpipeline can say what it takes and what it gives back:

```json
"subpipelines": {
  "reply": {
    "params": ["answer", "customer_name", "text", "ticket_id"],
    "returns": ["reply"],
    "entry": "start",
    "nodes": [ … ]
  }
}
```

Then every call is checked against it, as a function call is: an input it does
not take, a parameter left out that has no default (a parameter the entry node
gives a value is optional, and that value is its default), an artifact it does
not return, and a terminal that does not return all of `returns`. A
subpipeline without `params` and `returns` is checked as before. The editor
shows a call as `ƒ reply(answer, customer_name, text, ticket_id) → reply` and
offers the pipeline's functions next to its stages.

## Several ways in and out

A block cut out of a graph with branches rarely has one road in and one out.
Two fields keep the roads the graph had:

| Field | Reads as |
|---|---|
| `start` | a node of the child to begin at, instead of where its entry leads. The entry still sets its variables first. |
| `exits` | `{ "terminal of the child": "node of the parent" }` — where to go when the child ends at that terminal. Any other ending goes to `next`. |

```json
{ "id": "act_options", "type": "subpipeline", "subpipeline_id": "act",
  "start": "options",
  "exits": { "context_after": "answer", "ask_id": "ask_id" } }
```

A block entered at two places is two cards calling the same subpipeline, one
of them with `start`. A block with two ways out is one card with two `exits`;
the editor draws each as a port of the card, so no `switch` on a result is
needed after it. The terminal the run ended at is also in
`SessionResult.terminal`.

Validation checks that `start` is a node of the subpipeline, that each key of
`exits` is one of its terminals, and that each value is a node of this graph.

## The rest of the contract

- An artifact asked for and not returned is an `ArtifactNotFoundError` naming
  what the child did return — like a missing stage output, it fails at the
  cause.
- [Type declarations](variable-typing.md) of the parent are inherited by a
  child that declares none of its own, so `ticket_id` means the same thing on
  both sides. The `subpipelines` map is passed down as well: a child may use
  a subpipeline node itself.
- The child's events reach the parent's stream, each tagged with
  `subpipeline_node: "<id>"`, and the session id is `parent:node` — a nested
  run is readable in the log without being confused with the outer one.
- The [debugger](step-debugging.md) is inherited too: stepping walks into the
  child node by node, it is not one opaque jump.
- So are the [policy](policy.md) and the [budget](limits.md), and they have
  to be: a child with its own allowance would be a way out of both. The child
  graph is validated against the policy when its session is built, and the
  meters it moves are the parent's.
- The child can [wait](wait-node.md) for input. An input sent to the run
  reaches the wait wherever it is, and a run saved there goes on inside the
  child when restored. Not inside a `try`, `map` or `parallel`, though: a
  subpipeline with a wait cannot be called from a block.
- The [debugger](step-debugging.md) events of a node inside a subpipeline
  carry `path`: the calls it is in, outermost first, as
  `[{"node": "<calling node>", "subpipeline": "<its subpipeline>"}]`. A node
  id alone does not say which graph it is in (every graph may have a `start`).
- `retry` on the node repeats the whole child run.
- The id must be a key of `subpipelines`, and it may not be the id of the
  root entry node — validation says so before the run.

## Recursive calls

A subpipeline can call itself directly or through another subpipeline
(`A → B → A`). In both cases [`compile()`](performance.md) builds a finite
plan. The `allow_cycles` flag only applies to [loops along edges within a
graph](policy.md).

Give the graph a stopping condition and set a [limit](limits.md) on the host.
There is no depth ceiling by default.

```python
from stageflow import Limits, Policy

policy = Policy(limits=Limits(gauges={"depth": 8}, counters={"steps": 500}))
```

Validation checks call chains and skips recursive back references. At run
time each call holds one unit of `depth` until it returns. The root holds
zero. Parallel branches share the budget, so their active calls add up.

When all eight units are in use, the next call ends the run with status
`budget_exceeded` and `meter: "depth"`. Read the peak in
`result.meters["peak_depth"]`.
