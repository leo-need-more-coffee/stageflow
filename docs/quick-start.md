# Quick start

## Installation

```bash
pip install stageflow-framework
```

From a checkout, for development:

```bash
python -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
```

## Writing a stage

Register a stage:

```python
from stageflow import BaseStage, register_stage

@register_stage("HelloStage")
class HelloStage(BaseStage):
    """
    description: "Custom stage example"
    icon: "👋"
    arguments:
      name: string
    outputs:
      greeting: string
    """
    async def run(self):
        name = self.get_arguments().get("name", "world")
        self.set_outputs({"greeting": f"Hello, {name}!"})
```

## Describing a pipeline

```python
pipeline_dict = {
    "nodes": [
        {
            "id": "start",
            "type": "entry",
            "variables": {"user_name": "Alice"},
            "next": "hello",
        },
        {
            "id": "hello",
            "type": "stage",
            "stage": "HelloStage",
            "arguments": {"vars": {"name": "user_name"}},
            "outputs": {"greeting": "greeting"},
            "next": "finish",
        },
        {
            "id": "finish",
            "type": "terminal",
            "result": {"status": "ok"},
            "artifacts": ["greeting"],
        },
    ],
}
```

## In the editor

The pipeline above, opened in the [editor](tutorial/7-debugger.md) against a
backend that has `HelloStage` registered:

![The quick start pipeline](img/ref-quick-start.png){ width="294" }

## Running it

```python
import asyncio
from stageflow import Pipeline, Session

pipeline = Pipeline.from_dict(pipeline_dict)
pipeline.validate()

async def main():
    session = Session(id="demo", pipeline=pipeline)
    result = await session.run()
    print(result.result)     # {'status': 'ok'}
    print(result.artifacts)  # {'greeting': 'Hello, Alice!'}

asyncio.run(main())
```

## One graph, several runs

The values in `entry` are defaults. Pass a name in `Context` to change the
greeting for one run. Since 0.20.0 you can prepare the graph once and run
it for different users.

```python
from stageflow import Context

plan = pipeline.compile()

async def greet():
    bob = await plan.run("greet-bob", context=Context({"user_name": "Bob"}))
    alice = await plan.run("greet-alice")
    print(bob.artifacts["greeting"])    # Hello, Bob!
    print(alice.artifacts["greeting"])  # Hello, Alice!

asyncio.run(greet())
```

Each `plan.run()` creates a separate session. To pause a run or send it input,
create the [session](session-control.md) explicitly with
`Session("greet-carol", plan, context=Context({"user_name": "Carol"}))`. For a short one-off run, a regular
`Pipeline` is enough. See [Performance](performance.md) for measurements of
both options.
