"""Declarative Schema Definition, Type Coercion, and Validation Engine."""

from dataclasses import dataclass, field
from datetime import date, datetime
from enum import Enum
from typing import Any, Callable, Dict, List, Optional, Type, Union

class FieldType(str, Enum):
    STRING = "string"
    INTEGER = "integer"
    FLOAT = "float"
    BOOLEAN = "boolean"
    DATE = "date"
    DATETIME = "datetime"
    EMAIL = "email"
    LIST = "list"
    DICT = "dict"

@dataclass
class SchemaFieldDefinition:
    field_name: str
    field_type: FieldType
    required: bool = True
    default_value: Any = None
    min_length: Optional[int] = None
    max_length: Optional[int] = None
    min_value: Optional[float] = None
    max_value: Optional[float] = None
    regex_pattern: Optional[str] = None
    validator_fn: Optional[Callable[[Any], bool]] = None
    error_message: Optional[str] = None

@dataclass
class SchemaValidationResult:
    is_valid: bool
    cleaned_data: Dict[str, Any] = field(default_factory=dict)
    errors: Dict[str, str] = field(default_factory=dict)

class DeclarativeSchema:
    def __init__(self, fields: List[SchemaFieldDefinition]):
        self.fields = {f.field_name: f for f in fields}

    def validate(self, input_dict: Dict[str, Any]) -> SchemaValidationResult:
        cleaned: Dict[str, Any] = {}
        errors: Dict[str, str] = {}
        for name, fdef in self.fields.items():
            raw_val = input_dict.get(name)
            if raw_val is None or raw_val == "":
                if fdef.required and fdef.default_value is None:
                    errors[name] = f"Field '{name}' is required."
                    continue
                cleaned[name] = fdef.default_value
                continue
            coerced, err = self._coerce_type(raw_val, fdef.field_type)
            if err:
                errors[name] = fdef.error_message or err
                continue
            if isinstance(coerced, (str, list, dict)):
                if fdef.min_length is not None and len(coerced) < fdef.min_length:
                    errors[name] = f"Minimum length is {fdef.min_length}."
                    continue
                if fdef.max_length is not None and len(coerced) > fdef.max_length:
                    errors[name] = f"Maximum length is {fdef.max_length}."
                    continue
            if isinstance(coerced, (int, float)):
                if fdef.min_value is not None and coerced < fdef.min_value:
                    errors[name] = f"Minimum value is {fdef.min_value}."
                    continue
                if fdef.max_value is not None and coerced > fdef.max_value:
                    errors[name] = f"Maximum value is {fdef.max_value}."
                    continue
            if fdef.validator_fn and not fdef.validator_fn(coerced):
                errors[name] = fdef.error_message or "Custom validation failed."
                continue
            cleaned[name] = coerced
        return SchemaValidationResult(is_valid=len(errors) == 0, cleaned_data=cleaned, errors=errors)

    def _coerce_type(self, val: Any, ftype: FieldType) -> tuple[Any, Optional[str]]:
        try:
            if ftype == FieldType.STRING:
                return str(val), None
            elif ftype == FieldType.INTEGER:
                return int(val), None
            elif ftype == FieldType.FLOAT:
                return float(val), None
            elif ftype == FieldType.BOOLEAN:
                if isinstance(val, bool):
                    return val, None
                return str(val).lower() in ("true", "1", "yes", "t"), None
            elif ftype == FieldType.DATETIME:
                if isinstance(val, datetime):
                    return val, None
                return datetime.fromisoformat(str(val)), None
            elif ftype == FieldType.DATE:
                if isinstance(val, date):
                    return val, None
                return date.fromisoformat(str(val)), None
            return val, None
        except Exception as e:
            return None, f"Cannot coerce value to {ftype.value}: {str(e)}"
