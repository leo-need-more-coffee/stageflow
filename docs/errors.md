# Errors: retry and try/except

Two mechanisms, deliberately separate. Retrying is a property of an
**operation**, so `retry` is a field of a node. Catching is a property of a
**region**, so it is a node of its own — the [`try` block](try-node.md).

## retry

```json
{
  "id": "fetch",
  "type": "stage",
  "stage": "HttpGetStage",
  "retry": [
    { "error_equals": ["TimeoutError"], "max_attempts": 3, "interval_seconds": 1.0,
      "backoff_rate": 2.0, "max_delay_seconds": 30 }
  ],
  "next": "parse"
}
```

| Field | Default | Means |
|---|---|---|
| `error_equals` | `["*"]` | which errors this policy answers for |
| `max_attempts` | `3` | runs **including the first**: `3` is one run and two retries |
| `interval_seconds` | `1.0` | the pause before the first retry |
| `backoff_rate` | `2.0` | each further pause is multiplied by this |
| `max_delay_seconds` | none | a ceiling for the pause |

`retry` is a list, and each policy keeps its own counter: a node can be
patient with `TimeoutError` and give up at once on everything else. The first
policy whose `error_equals` matches is the one that answers.

Every node type accepts `retry`, and it always repeats **the whole node** —
for a [`subpipeline`](subpipeline-node.md) the entire child run, for a
[`map`](map-node.md) the entire loop rather than the element that failed.

The delay counts towards the [`seconds` budget](limits.md). If time runs
out, the run ends with `budget_exceeded` before the next attempt. A retry of
the same operation keeps the stage's [`self.idempotency_key`](wait-node.md).
Pass it to the external service so it can recognise a duplicate request.
A new visit to the same node in a loop gets a new key.

## How an error travels

1. The node's own `retry` policies are exhausted.
2. The error propagates to the nearest enclosing [`try`](try-node.md) block,
   and the first handler whose `error_equals` matches takes it.
3. An error nobody matches keeps going outwards, and out of the session — the
   exception surfaces from `session.run()`.

Inside a [`parallel`](parallel-branches.md) node the first failing branch
raises `BranchError`; inside a [`map`](map-node.md) loop the error of the
element is raised unchanged.

## The exceptions of the core

Every error raised by StageFlow inherits `StageFlowError` **and** a builtin
type, so `except ValueError` keeps working on code that never heard of this
package:

| Exception | Also a | Raised when |
|---|---|---|
| `PipelineDefinitionError` | `ValueError` | the JSON does not describe a pipeline |
| `PipelineValidationError` | `ValueError` | `validate()` collected problems |
| `StageContractError` | `ValueError` | a stage broke its own contract |
| `StageOutputError` | `KeyError` | an output field asked for was not returned |
| `ArtifactNotFoundError` | `KeyError` | a subpipeline did not return an artifact |
| `ExpressionError` | `RuntimeError` | a CEL expression failed to evaluate |
| `BranchError` | `RuntimeError` | a parallel branch failed, or two wrote the same name |
| `TypeCheckError` | `TypeError` | a value did not match a declared type |
| `TypeDeclarationError` | `ValueError` | the type declarations themselves are broken |
| `PayloadValidationError` | `ValueError` | an event or input payload failed its schema |
| `RegistryError` | `ValueError` | an unknown stage or node type |
| `PolicyViolationError` | `PermissionError` | a stage or node type the [policy](policy.md) does not allow |

## Both halves of a refusal name the place

A graph is checked twice — the JSON Schema for its shape, the cross-graph rules
for everything the shape cannot express — and both answer the same way: every
problem at once, each with the place it belongs to in front of it.

```
PipelineDefinitionError: Pipeline schema validation failed:
  guard.except[0]: 'next' is a required property;
  guard.except[0]: Additional properties are not allowed ('then' was unexpected);
  risky.arguments: Additional properties are not allowed ('oops' was unexpected)
```

The place is the node's `id` where there is one — what the author typed, and
what a card shows in an editor; `nodes[4]` appears only when there is no id to
use instead. Ten are listed and the rest are counted, because a list longer
than that has stopped being a list.

This is for whoever is fixing the graph, and they may be a long way from here:
a status bar in an editor, or an assistant writing JSON through an API. One
sentence about one problem with no location sends them to read the schema.

One error is deliberately **not** in that tree. `BudgetExceeded` inherits
`BaseException`, so `except Exception` does not see it and neither do `try`
blocks or the retry machinery — a [budget](limits.md) a pipeline could catch
would be no budget. It is caught in one place, `Session.run`, and comes back
as a result rather than as an exception.
