"""Static checks of the flat namespace produced by stage argument bindings."""
import unittest

from stageflow import BaseStage, Pipeline, register_stage
from stageflow.exceptions import PipelineValidationError


@register_stage("ContractProbe")
class ContractProbe(BaseStage):
    """
    arguments:
      items: {type: list, required: true}
      label: string
      enabled: {type: bool, optional: true}
      custom: Money
    """


@register_stage("OpenProbe")
class OpenProbe(BaseStage):
    """
    arguments:
      label: string
      "*": int
    """


@register_stage("NoSpecProbe")
class NoSpecProbe(BaseStage):
    pass


def graph(arguments, stage="ContractProbe", **kwargs):
    return Pipeline.from_dict({"entry": "s", "nodes": [
        {"id": "s", "type": "stage", "stage": stage, "arguments": arguments},
    ], **kwargs})


class ArgumentContractTests(unittest.TestCase):
    def test_typo_and_missing_binding_reported_together(self):
        for arguments in ({"vars": ["itmes"]}, {"const": {"itmes.$": "vars.x"}}):
            with self.subTest(arguments=arguments):
                errors = graph(arguments).collect_errors()
                self.assertEqual(len(errors), 2)
                self.assertIn("unknown argument 'itmes'", errors[0])
                self.assertIn("required argument 'items'", errors[1])

    def test_required_checked_by_name_only(self):
        for arguments in ({"vars": ["items"]}, {"const": {"items.$": "vars.x"}},
                          {"vars": {"items.$": "[]"}}, {"const": {"items": [], "custom": 42}}):
            with self.subTest(arguments=arguments):
                graph(arguments).validate()

    def test_conflicts_after_stripping_suffix(self):
        for arguments in ({"const": {"items.$": "[]"}, "vars": ["items"]},
                          {"const": {"items": [], "items.$": "[]"}},
                          {"vars": ["items", "items"]}):
            with self.subTest(arguments=arguments), self.assertRaisesRegex(
                    PipelineValidationError, "bound more than once"):
                graph(arguments).validate()

    def test_literal_types_checked_without_variable_declarations(self):
        for key, value in (("items", {}), ("enabled", 1), ("label", None)):
            with self.subTest(key=key), self.assertRaisesRegex(PipelineValidationError, "got literal"):
                graph({"const": {"items": [], key: value}}).validate()

    def test_open_specs(self):
        graph({"vars": ["anything"]}, "NoSpecProbe").validate()
        graph({"const": {"label": "a", "price": 5}}, "OpenProbe").validate()
        with self.assertRaisesRegex(PipelineValidationError, "expects 'int'"):
            graph({"const": {"price": True}}, "OpenProbe").validate()
        with self.assertRaisesRegex(PipelineValidationError, "expects 'int'"):
            graph({"vars": ["price"]}, "OpenProbe", variables={"price": "bool"}).validate()
