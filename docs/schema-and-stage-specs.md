# Schema and stage specifications

The pipeline JSON Schema and the specifications of registered stages:

```python
from stageflow.docs import generate_pipeline_schema, generate_stages_json, load_pipeline_schema
from stageflow import get_stages

schema = generate_pipeline_schema(get_stages())   # schema with the stage-name enum
stages = generate_stages_json(get_stages())       # stage specs for an editor
```

`load_pipeline_schema()` returns the schema without the injected enum; it is
the one `Pipeline.validate()` uses. These two functions supply everything an
external tool needs: an editor, a CI validator, a documentation generator.

The editor is one such tool. It holds no stages of its own: it asks a backend
for the specs and draws the palette, the cards and the argument forms from
them.

The prose in those specs — a stage's description and the description of each of
its arguments and outputs — comes out in **every** language the build has, as a
`{locale: text}` mapping, and the tool drawing it picks one. So a single dump
serves every reader, and a language is not a reason to generate the file again.
`generate_stages_json(registry, locale="ru")` collapses the prose to one
language for a file meant to be read rather than drawn from — see
[Localization](localization.md).

## What this build can do

An editor is written against one version of the core and then pointed at
whatever backend is running. The question it needs answered is not "which
release is this" but "may I offer a `map` node here", so the core answers that
one directly:

```python
from stageflow import capabilities, __version__

capabilities()
# {"stageflow": "0.20.0", "format": 1,
#  "node_types": ["condition", "entry", "map", "parallel", "stage",
#                 "subpipeline", "switch", "terminal", "try", "wait"],
#  "stages": 17, "locales": ["en", "ru"], "cycles": False}
```

Pass the caller's [policy](policy.md) to `capabilities(policy)` to tell the
editor which features to offer. The `cycles` field indicates whether loops
along graph edges are allowed.

`node_types` is the registry itself, not a list written down beside it: a type
registered by a plugin appears here too, and a name missing from it is exactly
a name `Pipeline.from_dict` will reject with `Unknown node type`. That makes
it something a client can branch on, which a version range is not — a build
with a custom node type belongs to no range.

A backend is expected to hand this to its clients. The example backend serves
it at `GET /api/meta`, together with the version of its own HTTP contract.
Here is part of the response for the `basic` plan.

```json
{
  "api": 1, "plan": "basic", "stageflow": "0.20.0", "format": 1,
  "node_types": ["condition", "entry", "stage", "switch", "terminal", "wait"],
  "stages": 11, "locales": ["en", "ru"], "cycles": false
}
```

`__version__` is read from the installed distribution. In a source checkout
that was never installed it reads `0.0.0+unknown` — deliberately not a
plausible number, so that nobody compares it with one.

![The editor working off a backend's specs](img/tut-final.png)

## Format version

A pipeline document may say which format it is written in:

```json
{ "version": 1, "nodes": [ … ] }
```

A document without `version` is version 1. `capabilities()["format"]` is the
version this core reads and writes, and an editor should put it in every
document it saves.

When the format changes incompatibly, the version goes up and the core gets
an upgrade from the previous one (`stageflow/core/migrations.py`).
`Pipeline.from_dict` applies the upgrades in turn, so a pipeline saved years
ago still loads; `pipeline.raw_json` holds the upgraded document, ready to be
saved back. A document of a version newer than the core is refused with a
message that says so — "saved by a newer StageFlow" — rather than with a
complaint about whichever unknown field the schema trips on first.

```python
from stageflow.core.migrations import FORMAT_VERSION, migrate

migrate(old_document)          # a copy at FORMAT_VERSION; the input is untouched
```
