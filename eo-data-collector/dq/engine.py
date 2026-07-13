"""Configuration-driven data quality validation engine."""

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Literal, cast

import yaml

from common.exceptions import ConfigurationError
from dq.validator import DataQualityValidator, ValidationResult
from models.observability import Observation

RuleType = Literal["completeness", "consistency", "required_fields", "regex", "datatype"]
_RULE_TYPES: frozenset[str] = frozenset({"completeness", "consistency", "required_fields", "regex", "datatype"})
_MISSING = object()


@dataclass(frozen=True, slots=True)
class RuleDefinition:
    """A validated declarative rule loaded from a YAML document."""

    name: str
    rule_type: RuleType
    field: str | None = None
    fields: tuple[str, ...] = ()
    minimum_ratio: float = 1.0
    pattern: str | None = None
    data_type: str | None = None
    allowed_values: tuple[Any, ...] = ()
    equals_field: str | None = None


class DQEngine(DataQualityValidator):
    """Evaluate configured validation rules without external service dependencies."""

    def __init__(self, rules: Sequence[RuleDefinition], max_failure_examples: int = 10) -> None:
        if max_failure_examples < 1:
            raise ValueError("max_failure_examples must be positive")
        self._rules = tuple(rules)
        self._max_failure_examples = max_failure_examples

    @classmethod
    def from_yaml_file(cls, path: str | Path, max_failure_examples: int = 10) -> "DQEngine":
        """Load a rules document from `dq/rules/` or another trusted local path."""
        try:
            document = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
        except (OSError, yaml.YAMLError) as exc:
            raise ConfigurationError(f"Unable to load DQ rules from {path}") from exc
        return cls(load_rules(document), max_failure_examples)

    def validate(self, observations: Sequence[Observation]) -> tuple[ValidationResult, ...]:
        """Apply every configured rule and retain bounded, actionable failures."""
        return tuple(self._evaluate(rule, observations) for rule in self._rules)

    def _evaluate(self, rule: RuleDefinition, observations: Sequence[Observation]) -> ValidationResult:
        if rule.rule_type == "completeness":
            return self._completeness(rule, observations)
        failures = [message for index, observation in enumerate(observations) if (message := self._failure(rule, observation, index))]
        return self._result(rule, len(observations), failures)

    def _completeness(self, rule: RuleDefinition, observations: Sequence[Observation]) -> ValidationResult:
        assert rule.field is not None
        failures = [f"record {index}: {rule.field} is missing or blank" for index, observation in enumerate(observations) if not _is_present(_field_value(observation, rule.field))]
        evaluated = len(observations)
        ratio = 1.0 if evaluated == 0 else (evaluated - len(failures)) / evaluated
        passed = ratio >= rule.minimum_ratio
        message = None if passed else f"Completeness {ratio:.2%} is below required {rule.minimum_ratio:.2%}"
        return ValidationResult(rule.name, passed, message, rule.rule_type, evaluated, len(failures), tuple(failures[:self._max_failure_examples]))

    def _failure(self, rule: RuleDefinition, observation: Observation, index: int) -> str | None:
        if rule.rule_type == "required_fields":
            missing = [field for field in rule.fields if not _is_present(_field_value(observation, field))]
            return f"record {index}: missing required fields {', '.join(missing)}" if missing else None
        assert rule.field is not None
        value = _field_value(observation, rule.field)
        if rule.rule_type == "regex":
            if not isinstance(value, str) or not re.fullmatch(rule.pattern or "", value):
                return f"record {index}: {rule.field} does not match required pattern"
        elif rule.rule_type == "datatype":
            if not _matches_type(value, rule.data_type or ""):
                return f"record {index}: {rule.field} is not {rule.data_type}"
        elif rule.rule_type == "consistency":
            if rule.equals_field is not None:
                if value != _field_value(observation, rule.equals_field):
                    return f"record {index}: {rule.field} does not equal {rule.equals_field}"
            elif value not in rule.allowed_values:
                return f"record {index}: {rule.field} is not an allowed value"
        return None

    def _result(self, rule: RuleDefinition, evaluated: int, failures: Sequence[str]) -> ValidationResult:
        return ValidationResult(
            rule.name,
            not failures,
            None if not failures else f"{len(failures)} of {evaluated} records failed",
            rule.rule_type,
            evaluated,
            len(failures),
            tuple(failures[:self._max_failure_examples]),
        )


def load_rules(document: Any) -> tuple[RuleDefinition, ...]:
    """Validate and parse the `rules` list from a YAML document."""
    if not isinstance(document, Mapping) or not isinstance(document.get("rules"), list):
        raise ConfigurationError("DQ rules document must contain a rules list")
    return tuple(_parse_rule(raw, index) for index, raw in enumerate(document["rules"]))


def _parse_rule(raw: Any, index: int) -> RuleDefinition:
    if not isinstance(raw, Mapping):
        raise ConfigurationError(f"DQ rule {index} must be a mapping")
    name = _required_str(raw, "name")
    rule_type = _required_str(raw, "type")
    if rule_type not in _RULE_TYPES:
        raise ConfigurationError(f"DQ rule {name} has unsupported type {rule_type}")
    field = raw.get("field")
    fields = raw.get("fields", [])
    if field is not None and not isinstance(field, str):
        raise ConfigurationError(f"DQ rule {name} field must be a string")
    if not isinstance(fields, list) or not all(isinstance(item, str) and item for item in fields):
        raise ConfigurationError(f"DQ rule {name} fields must be a list of strings")
    if rule_type == "required_fields" and not fields:
        raise ConfigurationError(f"DQ rule {name} requires fields")
    if rule_type != "required_fields" and not field:
        raise ConfigurationError(f"DQ rule {name} requires field")
    minimum_ratio = raw.get("minimum_ratio", 1.0)
    if not isinstance(minimum_ratio, (int, float)) or isinstance(minimum_ratio, bool) or not 0 <= minimum_ratio <= 1:
        raise ConfigurationError(f"DQ rule {name} minimum_ratio must be between 0 and 1")
    pattern = raw.get("pattern")
    data_type = raw.get("data_type")
    allowed_values = raw.get("allowed_values", [])
    equals_field = raw.get("equals_field")
    if rule_type == "regex":
        if not isinstance(pattern, str):
            raise ConfigurationError(f"DQ regex rule {name} requires pattern")
        try:
            re.compile(pattern)
        except re.error as exc:
            raise ConfigurationError(f"DQ regex rule {name} has invalid pattern") from exc
    if rule_type == "datatype" and data_type not in {"string", "integer", "number", "boolean", "datetime", "object", "array"}:
        raise ConfigurationError(f"DQ datatype rule {name} has invalid data_type")
    if rule_type == "consistency":
        if bool(allowed_values) == bool(equals_field):
            raise ConfigurationError(f"DQ consistency rule {name} requires exactly one of allowed_values or equals_field")
        if not isinstance(allowed_values, list) or (equals_field is not None and not isinstance(equals_field, str)):
            raise ConfigurationError(f"DQ consistency rule {name} has invalid options")
    return RuleDefinition(name, cast(RuleType, rule_type), field, tuple(fields), float(minimum_ratio), pattern, data_type, tuple(allowed_values), equals_field)


def _required_str(raw: Mapping[str, Any], key: str) -> str:
    value = raw.get(key)
    if not isinstance(value, str) or not value.strip():
        raise ConfigurationError(f"DQ rule requires non-empty {key}")
    return value


def _field_value(observation: Observation, field: str) -> Any:
    if field in {"name", "observation_type", "timestamp", "value"}:
        return getattr(observation, field)
    if field.startswith("attributes."):
        value: Any = observation.attributes
        for part in field.removeprefix("attributes.").split("."):
            if not isinstance(value, Mapping) or part not in value:
                return _MISSING
            value = value[part]
        return value
    return _MISSING


def _is_present(value: Any) -> bool:
    return value is not _MISSING and value is not None and (not isinstance(value, str) or bool(value.strip()))


def _matches_type(value: Any, expected: str) -> bool:
    if value is _MISSING or value is None:
        return False
    checks: Mapping[str, type[Any] | tuple[type[Any], ...]] = {
        "string": str, "integer": int, "number": (int, float), "boolean": bool,
        "datetime": datetime, "object": Mapping, "array": (list, tuple),
    }
    if expected in {"integer", "number"} and isinstance(value, bool):
        return False
    return isinstance(value, checks[expected])
